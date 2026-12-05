package consoleapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	neturl "net/url"
	"strings"
	"sync"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/replicastmt"
)

// The replication statements an admin connection runs (#3257), through the
// web interface's API with the console session its login opened: the
// console decides what that login may do, as it does in a browser. The
// channel a statement names is looked up there too, never in this process's
// copy of the registry, which reads the file every few seconds and would not
// know a server added a moment before.

// adminStatementTimeout bounds one replication statement, every request it
// makes included.
const adminStatementTimeout = 30 * time.Second

// MySQL's and MariaDB's errors for a channel that is not there (verified on
// MySQL 8.0.46 and 8.4.13, MariaDB 10.11.20 and 11.4.14).
const (
	errnoReplicaChannelMissing = 3074 // "Replica channel 'x' does not exist."
	errnoMasterConnMissing     = 1617 // "There is no master connection 'x'"
)

// apiServer is the part of GET /api/servers a replication statement reads
// (console's serverDTO; never a password).
type apiServer struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Flavor     string `json:"flavor"`
	HasSource  bool   `json:"has_source"`
	SourceHost string `json:"source_host"`
	SourcePort string `json:"source_port"`
	SourceUser string `json:"source_user"`
	Schemas    string `json:"schemas"`
	// MonitorDesired: the web interface is to capture this source, and
	// starts it again at its next boot (STOP clears it, as Stop does).
	MonitorDesired bool `json:"monitor_desired"`
	// SSLMode and SSLCA: the TLS to the source, which a CHANGE that names
	// one of MySQL's TLS options rebuilds the mode from (sslModeFor).
	SSLMode string `json:"ssl_mode"`
	SSLCA   string `json:"ssl_ca"`
}

// apiError is a request to the web interface that did not answer what was
// asked, as the MySQL error the client gets.
func (a *adminLogin) apiError(resp *http.Response, err error) error {
	if err != nil {
		slog.Warn("router: the web interface did not answer a replication statement on the MySQL port", "console", a.base, "error", err.Error())
		return gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR,
			"Fatal error: DBTrail's web interface does not answer at "+a.base+" (BINTRAIL_ROUTER_CONSOLE_URL), and this statement needs it")
	}
	msg := apiErrorText(resp)
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR,
			"Fatal error: this connection's web console session has ended; connect again to log in")
	case http.StatusForbidden:
		// The login's permissions, or a web interface that does not run
		// capture: its own words say which.
		return gomysql.NewError(gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR,
			"Access denied: DBTrail's web interface answered 403"+suffix(msg))
	}
	return gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR,
		fmt.Sprintf("Fatal error: DBTrail's web interface answered %d%s", resp.StatusCode, suffix(msg)))
}

func suffix(msg string) string {
	if msg == "" {
		return ""
	}
	return ": " + msg
}

// apiErrorText is the error the web interface wrote in its answer, cut short.
func apiErrorText(resp *http.Response) string {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &e) != nil {
		return ""
	}
	msg := strings.TrimSpace(e.Error)
	if len(msg) > 300 {
		msg = msg[:300] + "..."
	}
	return msg
}

// apiGet reads path from the web interface with the connection's console
// session into out.
func (a *adminLogin) apiGet(ctx context.Context, s *adminSession, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.base+path, nil)
	if err != nil {
		return gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, "Fatal error: "+err.Error())
	}
	req.Header.Set("Accept", "application/json")
	req.AddCookie(s.cookie)
	resp, err := a.hc.Do(req)
	if err != nil {
		return a.apiError(nil, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return a.apiError(resp, nil)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(out); err != nil {
		return gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR,
			"Fatal error: DBTrail's web interface answered "+path+" with something this router cannot read: "+err.Error())
	}
	return nil
}

// replicaChannels is the sources a statement names among servers: the MySQL
// and MariaDB sources DBTrail records (a registry server with a source;
// never the command-line server nor a PostgreSQL one), every one of them
// when no channel is named, else the one whose name is the channel's when
// case is ignored, as MySQL compares channels.
func replicaChannels(st *replicastmt.Statement, servers []apiServer) ([]apiServer, error) {
	var sources []apiServer
	for _, s := range servers {
		if s.Kind == "registry" && s.HasSource {
			sources = append(sources, s)
		}
	}
	isPG := func(s apiServer) bool { return s.Flavor == console.FlavorPostgres }
	if st.All || !st.ChannelGiven || st.Channel == "" {
		var out []apiServer
		for _, s := range sources {
			if !isPG(s) {
				out = append(out, s)
			}
		}
		return out, nil
	}
	var match []apiServer
	for _, s := range sources {
		if strings.ToLower(s.Name) == st.Channel {
			match = append(match, s)
		}
	}
	switch {
	case len(match) == 0:
		if st.ConnectionName {
			return nil, gomysql.NewError(errnoMasterConnMissing, fmt.Sprintf("There is no master connection '%s'", st.Channel))
		}
		return nil, gomysql.NewError(errnoReplicaChannelMissing, fmt.Sprintf("Replica channel '%s' does not exist.", st.Channel))
	case len(match) > 1:
		names := make([]string, len(match))
		for i, s := range match {
			names[i] = "'" + s.Name + "'"
		}
		return nil, gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET, fmt.Sprintf(
			"channel '%s' names %d sources, %s: MySQL compares channel names ignoring case and DBTrail's names do not; rename all but one (web console, Servers) to name it as a channel",
			st.Channel, len(match), strings.Join(names, " and ")))
	case isPG(match[0]):
		return nil, gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET, fmt.Sprintf(
			"channel '%s' is a PostgreSQL source; replication statements are for MySQL and MariaDB sources", st.Channel))
	}
	return match, nil
}

// replicaShapeOf is the answer's columns for a SHOW statement.
func replicaShapeOf(st *replicastmt.Statement) replicaShape {
	switch {
	case st.All:
		return shapeMariaDBAll
	case st.ConnectionName:
		return shapeMariaDB
	case st.Spelling == replicastmt.SpellingSlave:
		return shapeSlave
	}
	return shapeReplica
}

// replicaFollowWait is how long a source the web interface lists and this
// process's copy of the registry does not have yet is waited for, before
// its row says the index could not be read: a little more than one reading
// of the file.
var replicaFollowWait = console.DefaultFollowInterval + time.Second

// replicaReadsAtOnce bounds the sources read at the same time.
const replicaReadsAtOnce = 8

// showReplicaStatus answers SHOW REPLICA STATUS and its spellings for the
// admin connection s.
func (a *adminLogin) showReplicaStatus(s *adminSession, st *replicastmt.Statement) (*gomysql.Result, error) {
	ctx, cancel := context.WithTimeout(context.Background(), adminStatementTimeout)
	defer cancel()
	var list struct {
		Servers []apiServer `json:"servers"`
	}
	if err := a.apiGet(ctx, s, "/api/servers", &list); err != nil {
		return nil, err
	}
	chosen, err := replicaChannels(st, list.Servers)
	if err != nil {
		return nil, err
	}
	srcs := make([]replicaSource, len(chosen))
	sem := make(chan struct{}, replicaReadsAtOnce)
	var wg sync.WaitGroup
	for i, sv := range chosen {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			srcs[i] = a.replicaSourceOf(ctx, s, sv)
		}()
	}
	wg.Wait()
	rs, err := replicaResultset(replicaShapeOf(st), srcs)
	if err != nil {
		return nil, gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, "Fatal error: "+err.Error())
	}
	slog.Debug("router: SHOW REPLICA STATUS on the MySQL port", "user", s.user, "remote", s.remote, "channel", st.Channel, "rows", len(srcs))
	return &gomysql.Result{Status: gomysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}, nil
}

// replicaSourceOf reads one source's row: its capture's state from the web
// interface, its checkpoint from its index. A part that cannot be read is
// said in the row, never in an error of the whole statement.
func (a *adminLogin) replicaSourceOf(ctx context.Context, s *adminSession, sv apiServer) replicaSource {
	src := replicaSource{name: sv.Name, host: sv.SourceHost, user: sv.SourceUser, schemas: sv.Schemas, port: parsePort(sv.SourcePort)}
	var mon struct {
		Monitor console.MonitorStatus `json:"monitor"`
	}
	if err := a.apiGet(ctx, s, "/api/servers/"+neturl.PathEscape(sv.ID)+"/monitor", &mon); err != nil {
		var me *gomysql.MyError
		if errors.As(err, &me) {
			src.monitorErr = me.Message
		} else {
			src.monitorErr = err.Error()
		}
	} else {
		src.monitor = mon.Monitor
	}
	cp, err := a.checkpointOf(ctx, sv.ID)
	switch {
	case errors.Is(err, console.ErrReplicaUnknown):
		src.checkpointErr = "the router does not know this source yet; it reads the server list every few seconds"
	case err != nil:
		src.checkpointErr = err.Error()
	default:
		src.checkpoint = cp
	}
	src.ssl, _ = a.srv.ReplicaSourceSSL(sv.ID)
	return src
}

// checkpointOf reads server id's checkpoint, waiting up to replicaFollowWait
// for this process's copy of the registry to know the server.
func (a *adminLogin) checkpointOf(ctx context.Context, id string) (console.ReplicaCheckpoint, error) {
	deadline := time.Now().Add(replicaFollowWait)
	for {
		cp, err := a.srv.ReplicaCheckpoint(ctx, id)
		if !errors.Is(err, console.ErrReplicaUnknown) || !time.Now().Before(deadline) {
			return cp, err
		}
		select {
		case <-ctx.Done():
			return cp, err
		case <-time.After(200 * time.Millisecond):
		}
	}
}
