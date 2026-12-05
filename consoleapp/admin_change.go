package consoleapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	neturl "net/url"
	"strconv"
	"strings"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/replicastmt"
)

// CHANGE REPLICATION SOURCE TO and CHANGE MASTER TO on the admin connection
// (#3257): a channel that does not exist is added the way the web
// interface's Connect screen and `server add` add a server (the same
// /api/servers/check, with its startup checks), and saved with its capture
// stopped until START REPLICA; a channel that exists is edited the way the
// server's page edits it (PATCH /api/servers/{id}). What each option does
// in DBTrail is readChange's table. The source's password travels in the
// statement and in the request to the web interface, and nowhere else: not
// in the router's log, an error, a warning, SHOW REPLICA STATUS or the
// port's statement table (an admin connection never reaches it). The
// router's own copy of the server list learns an added server at its next
// reading of the file (every 2 seconds); nothing here reads that copy.

// MySQL's and MariaDB's errors for a CHANGE they will not run (measured on
// MySQL 8.0.46 and 8.4.13 and MariaDB 11.4.14, 2026-12-04).
const (
	// errnoReplicaIORunning: MySQL, a channel whose IO thread runs.
	errnoReplicaIORunning = 3021
	// errnoSlaveMustStop: MariaDB, a connection that runs (and MySQL's old
	// ER_SLAVE_MUST_STOP).
	errnoSlaveMustStop = gomysql.ER_SLAVE_MUST_STOP
	// errnoMultipleChannels: a CHANGE without a channel while there are
	// several.
	errnoMultipleChannels = 3079
	// errnoAutoPositionNeedsGTID: SOURCE_AUTO_POSITION = 1 without GTIDs.
	errnoAutoPositionNeedsGTID = 1777
	// errnoWrongArguments: ER_WRONG_ARGUMENTS, "Incorrect arguments to
	// SOURCE_HOST" for an empty host.
	errnoWrongArguments = gomysql.ER_WRONG_ARGUMENTS
)

// changePlan is what one CHANGE asks of DBTrail, read: the fields it sets
// (nil: not named, kept as they are), and the warnings for what it ignores.
type changePlan struct {
	host, port, user, password *string
	// TLS: what the statement said of each MySQL option. The mode DBTrail
	// stores is worked out from them over the server's current one
	// (sslModeFor), as MySQL keeps each of these options apart.
	ssl, verify    *bool
	ca, cert, key  *string
	autoPosition   bool
	notes          []adminNote
	names          []string // every option named, once, in order: for the log
	spellingOldest bool     // the statement wrote MASTER_ options
}

// changes says whether the plan sets anything a server stores.
func (p *changePlan) changes() bool {
	return p.host != nil || p.port != nil || p.user != nil || p.password != nil ||
		p.ssl != nil || p.verify != nil || p.ca != nil || p.cert != nil || p.key != nil
}

// optLabel is how the client wrote an option's name.
func optLabel(o replicastmt.Option, oldNames map[string]string) string {
	if o.OldName {
		if n, ok := oldNames[o.Name]; ok {
			return n
		}
	}
	return o.Name
}

// oldNameOf maps an option's name to its MASTER_ keyword.
var oldNameOf = func() map[string]string {
	m := map[string]string{}
	for _, n := range []string{"HOST", "USER", "PASSWORD", "PORT", "BIND", "CONNECT_RETRY", "RETRY_COUNT", "DELAY",
		"HEARTBEAT_PERIOD", "LOG_FILE", "LOG_POS", "AUTO_POSITION", "SSL", "SSL_CA", "SSL_CAPATH", "SSL_CERT", "SSL_CRL",
		"SSL_CRLPATH", "SSL_KEY", "SSL_CIPHER", "SSL_VERIFY_SERVER_CERT", "TLS_VERSION", "TLS_CIPHERSUITES",
		"PUBLIC_KEY_PATH", "COMPRESSION_ALGORITHMS", "ZSTD_COMPRESSION_LEVEL", "CONNECTION_AUTO_FAILOVER"} {
		m["SOURCE_"+n] = "MASTER_" + n
	}
	m["GET_SOURCE_PUBLIC_KEY"] = "GET_MASTER_PUBLIC_KEY"
	return m
}()

// changeStartRefusal is a starting point asked for (#3257, decision of
// 2026-11-29): DBTrail starts at START, never at a position given.
func changeStartRefusal(label string) error {
	return gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET, label+
		" is not supported: DBTrail does not start from a position you give. Its capture copies from the moment START REPLICA starts it, as when a server is added in the web console")
}

// numberValue reads an option's number: MySQL takes 3306.0 for 3306.
func numberValue(v string) (float64, bool) {
	f, err := strconv.ParseFloat(v, 64)
	return f, err == nil
}

func wrongArgs(label, why string) error {
	msg := "Incorrect arguments to " + label
	if why != "" {
		msg += ": " + why
	}
	return gomysql.NewError(errnoWrongArguments, msg)
}

// plainValue: a host or user name as DBTrail can keep it.
func plainValue(v string) string {
	switch {
	case v == "":
		return ""
	case v != strings.TrimSpace(v):
		return "it starts or ends with a space, which DBTrail would not keep"
	case strings.ContainsAny(v, "\x00\r\n\t"):
		return "it holds a control character"
	}
	return "ok"
}

// readChange reads what st asks, before anything is sent anywhere. The
// errors never hold an option's value.
func readChange(st *replicastmt.Statement) (*changePlan, error) {
	p := &changePlan{}
	// MySQL 8.4 knows the SOURCE_ keywords alone: a statement that mixes
	// them with the MASTER_ ones is a syntax error there (8.0 takes it).
	firstOld, firstNew := 0, 0
	for i, o := range st.Options {
		if _, hasOld := oldNameOf[o.Name]; !hasOld {
			continue
		}
		if o.OldName && firstOld == 0 {
			firstOld = i + 1
		}
		if !o.OldName && firstNew == 0 {
			firstNew = i + 1
		}
	}
	if firstOld > 0 && firstNew > 0 {
		return nil, gomysql.NewError(gomysql.ER_PARSE_ERROR, fmt.Sprintf(
			"You have an error in your SQL syntax: option %d has its MASTER_ name and option %d its SOURCE_ name; write them all one way (MySQL 8.4 takes the SOURCE_ names only) "+
				"(DBTrail does not repeat the statement's text, which can hold a password)", firstOld, firstNew))
	}
	p.spellingOldest = firstOld > 0
	seen := map[string]bool{}
	for _, first := range st.Options {
		if seen[first.Name] {
			continue
		}
		seen[first.Name] = true
		// A name given twice: the last value counts, as on MySQL (verified).
		o, _ := st.Option(first.Name)
		label := optLabel(o, oldNameOf)
		p.names = append(p.names, label)
		num, _ := numberValue(o.Value)
		warn := func(why string) {
			p.notes = append(p.notes, adminNote{"Warning", gomysql.ER_NOT_SUPPORTED_YET, label + " is ignored: " + why})
		}
		refuse := func(why string) error {
			return gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET, label+" is not supported: "+why)
		}
		empty := !o.Null && o.Value == "" && len(o.List) == 0
		switch o.Name {
		case "SOURCE_HOST", "SOURCE_USER":
			switch why := plainValue(o.Value); why {
			case "":
				return nil, wrongArgs(label, "")
			case "ok":
			default:
				return nil, wrongArgs(label, why)
			}
			v := o.Value
			if o.Name == "SOURCE_HOST" {
				p.host = &v
			} else {
				p.user = &v
			}
		case "SOURCE_PASSWORD":
			v := o.Value
			p.password = &v
		case "SOURCE_PORT":
			if num != float64(int(num)) || num < 1 || num > 65535 {
				return nil, wrongArgs(label, "a TCP port is a whole number from 1 to 65535")
			}
			v := strconv.Itoa(int(num))
			p.port = &v
		case "SOURCE_SSL":
			b := num != 0
			p.ssl = &b
		case "SOURCE_SSL_VERIFY_SERVER_CERT":
			b := num != 0
			p.verify = &b
		case "SOURCE_SSL_CA", "SOURCE_SSL_CERT", "SOURCE_SSL_KEY":
			if why := plainValue(o.Value); why != "" && why != "ok" {
				return nil, wrongArgs(label, why)
			}
			v := o.Value
			switch o.Name {
			case "SOURCE_SSL_CA":
				p.ca = &v
			case "SOURCE_SSL_CERT":
				p.cert = &v
			default:
				p.key = &v
			}
		case "SOURCE_AUTO_POSITION":
			if num != 0 {
				p.autoPosition = true
			} else {
				warn("DBTrail follows GTIDs whenever the source has them (gtid_mode=ON), and binary log positions when it does not")
			}
		case "MASTER_USE_GTID":
			if o.Value != "no" {
				return nil, changeStartRefusal(label + " = " + o.Value)
			}
			warn("DBTrail follows GTIDs whenever the source has them, and binary log positions when it does not")
		case "SOURCE_LOG_FILE", "SOURCE_LOG_POS", "RELAY_LOG_FILE", "RELAY_LOG_POS":
			return nil, changeStartRefusal(label)
		case "GTID_ONLY":
			if num != 0 {
				return nil, changeStartRefusal(label + " = 1")
			}
		case "SOURCE_SSL_CAPATH":
			if !empty {
				return nil, refuse("DBTrail checks the source's certificate against one CA file (SOURCE_SSL_CA); ignoring it would check the source less than you asked")
			}
		case "SOURCE_SSL_CRL", "SOURCE_SSL_CRLPATH":
			if !empty {
				return nil, refuse("DBTrail does not check whether the source's certificate was revoked; ignoring it would check the source less than you asked")
			}
		case "SOURCE_SSL_CIPHER", "SOURCE_TLS_VERSION", "SOURCE_TLS_CIPHERSUITES":
			if !empty && !o.Null {
				return nil, refuse("DBTrail does not pin the TLS version or ciphers of its connection to the source; ignoring it would allow what you meant to rule out")
			}
		case "SOURCE_PUBLIC_KEY_PATH":
			if !empty {
				return nil, refuse("DBTrail reads no public key file for the source; ignoring it would trust a key you did not give")
			}
		case "SOURCE_BIND", "NETWORK_NAMESPACE":
			if !empty {
				return nil, refuse("DBTrail does not choose the address or network it connects to the source from")
			}
		case "SOURCE_CONNECTION_AUTO_FAILOVER":
			if num != 0 {
				return nil, refuse("DBTrail does not move to another source on its own")
			}
		case "MASTER_DEMOTE_TO_SLAVE":
			if num != 0 {
				return nil, refuse("DBTrail applies no change, so it has nothing to demote")
			}
		case "SOURCE_CONNECT_RETRY", "SOURCE_RETRY_COUNT":
			warn("DBTrail retries the source on its own (after 15 seconds, then twice as long each time, up to 5 minutes)")
		case "SOURCE_HEARTBEAT_PERIOD":
			warn("DBTrail's capture asks the source for its own heartbeat (every 30 seconds)")
		case "SOURCE_DELAY":
			warn("DBTrail records the changes as they come; it does not hold them back")
		case "SOURCE_COMPRESSION_ALGORITHMS", "SOURCE_ZSTD_COMPRESSION_LEVEL":
			warn("DBTrail does not compress its connection to the source")
		case "GET_SOURCE_PUBLIC_KEY":
			warn("DBTrail connects with the account's own authentication method")
		case "PRIVILEGE_CHECKS_USER", "REQUIRE_ROW_FORMAT", "REQUIRE_TABLE_PRIMARY_KEY_CHECK", "ASSIGN_GTIDS_TO_ANONYMOUS_TRANSACTIONS":
			warn("it is for a replica that applies the changes it reads, and DBTrail applies none")
		case "IGNORE_SERVER_IDS":
			warn("DBTrail records the changes of every server in the source's binary log")
		case "DO_DOMAIN_IDS", "IGNORE_DOMAIN_IDS":
			warn("DBTrail does not filter what it records by GTID domain")
		default:
			return nil, refuse("DBTrail does not know what to do with it")
		}
	}
	return p, nil
}

// sslModeFor is the TLS mode a source stores after p, over the one it has:
// MySQL keeps SOURCE_SSL, SOURCE_SSL_CA and SOURCE_SSL_VERIFY_SERVER_CERT
// apart, and DBTrail keeps one mode that says the three. Each the statement
// left out is read back from the current mode. "" when p names none of
// them.
func sslModeFor(p *changePlan, curMode, curCA string) string {
	if p.ssl == nil && p.verify == nil && p.ca == nil {
		return ""
	}
	cur := strings.ToLower(curMode)
	required := cur == "required" || cur == "verify-ca" || cur == "verify-identity"
	verify := cur == "verify-identity"
	ca := curCA
	if p.ssl != nil {
		required = *p.ssl
	}
	if p.verify != nil {
		verify = *p.verify
	}
	if p.ca != nil {
		ca = *p.ca
	}
	switch {
	case verify:
		return "verify-identity"
	case ca != "":
		return "verify-ca"
	case required:
		return "required"
	case cur == "disabled" && p.ssl == nil:
		return "disabled"
	}
	return "preferred"
}

// sslFields adds the TLS fields p sets to body.
func (p *changePlan) sslFields(body map[string]any, curMode, curCA string) {
	if m := sslModeFor(p, curMode, curCA); m != "" {
		body["ssl_mode"] = m
	}
	if p.ca != nil {
		body["ssl_ca"] = *p.ca
	}
	if p.cert != nil {
		body["ssl_cert"] = *p.cert
	}
	if p.key != nil {
		body["ssl_key"] = *p.key
	}
}

// scrub removes the source's password from text that came back from the web
// interface, in the forms an error could carry it.
func (p *changePlan) scrub(text string) string {
	if p.password == nil || *p.password == "" {
		return text
	}
	pw := *p.password
	forms := []string{pw, neturl.QueryEscape(pw), neturl.PathEscape(pw)}
	if j, err := json.Marshal(pw); err == nil {
		forms = append(forms, strings.Trim(string(j), `"`))
	}
	for _, f := range forms {
		if f != "" {
			text = strings.ReplaceAll(text, f, "<the password>")
		}
	}
	return text
}

// captureLive: the server's capture runs, or will on its own: a running,
// starting, stalled or lost-position capture is the same live stream, and a
// failed one that retries starts again with the settings it had (#3257).
// Only a capture that is stopped, or that gave up, is not live.
func captureLive(m console.MonitorStatus) bool {
	switch m.State {
	case "running", "pending", "stalled", "lost_position":
		return true
	case "failed":
		return m.Retrying
	}
	return false
}

// mustStop is the error for a CHANGE on a channel whose capture runs: what
// MySQL says for a running IO thread, or MariaDB for a running connection.
func mustStop(st *replicastmt.Statement, name string) error {
	if st.ConnectionName {
		return gomysql.NewError(errnoSlaveMustStop, fmt.Sprintf(
			"This operation cannot be performed as you have a running slave '%s'; run STOP SLAVE '%s' first", name, name))
	}
	return gomysql.NewError(errnoReplicaIORunning, fmt.Sprintf(
		"This operation cannot be performed with a running replica io thread; run STOP REPLICA IO_THREAD FOR CHANNEL '%s' first.", name))
}

// changeTarget is the server a CHANGE edits, or none when it adds one.
func changeTarget(st *replicastmt.Statement, servers []apiServer) (*apiServer, error) {
	isPG := func(s apiServer) bool { return s.Flavor == console.FlavorPostgres }
	if !st.ChannelGiven || st.Channel == "" {
		var sources []apiServer
		for _, s := range servers {
			if s.Kind == "registry" && s.HasSource && !isPG(s) {
				sources = append(sources, s)
			}
		}
		switch len(sources) {
		case 0:
			return nil, nil
		case 1:
			return &sources[0], nil
		}
		return nil, gomysql.NewError(errnoMultipleChannels, "Multiple channels exist on the replica. Please provide channel name as an argument.")
	}
	var match []apiServer
	for _, s := range servers {
		if s.Kind == "registry" && strings.ToLower(s.Name) == st.Channel {
			match = append(match, s)
		}
	}
	switch {
	case len(match) == 0:
		return nil, nil
	case len(match) > 1:
		names := make([]string, len(match))
		for i, s := range match {
			names[i] = "'" + s.Name + "'"
		}
		return nil, gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET, fmt.Sprintf(
			"channel '%s' names %d servers, %s: MySQL compares channel names ignoring case and DBTrail's names do not; rename all but one (web console, Servers) to name it as a channel",
			st.Channel, len(match), strings.Join(names, " and ")))
	case isPG(match[0]):
		return nil, gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET, fmt.Sprintf(
			"channel '%s' is a PostgreSQL source; replication statements are for MySQL and MariaDB sources", st.Channel))
	}
	return &match[0], nil
}

// apiSend sends body as JSON to path with the connection's console session
// and decodes a 200 answer into out. Any other status comes back with the
// error the web interface wrote (cut short), for the caller to name.
func (a *adminLogin) apiSend(ctx context.Context, s *adminSession, method, path string, body, out any) (int, string, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return 0, "", gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, "Fatal error: "+err.Error())
	}
	req, err := http.NewRequestWithContext(ctx, method, a.base+path, bytes.NewReader(raw))
	if err != nil {
		return 0, "", gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, "Fatal error: "+err.Error())
	}
	// The console's CSRF belt for a cookie session: the JSON marker.
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.AddCookie(s.cookie)
	resp, err := a.slow.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return 0, "", gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf(
				"Fatal error: DBTrail's web interface did not answer within %s; what was asked may still be happening there: see SHOW REPLICA STATUS", adminStartTimeout))
		}
		return 0, "", a.apiError(nil, err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		if out != nil {
			if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(out); err != nil {
				return resp.StatusCode, "", gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR,
					"Fatal error: DBTrail's web interface answered "+path+" with something this router cannot read: "+err.Error())
			}
		}
		return resp.StatusCode, "", nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return resp.StatusCode, "", a.apiError(resp, nil)
	}
	return resp.StatusCode, apiErrorText(resp), nil
}

// changeReplicationSource runs CHANGE REPLICATION SOURCE TO / CHANGE MASTER
// TO for the admin connection s. It returns the notes SHOW WARNINGS lists.
func (a *adminLogin) changeReplicationSource(s *adminSession, st *replicastmt.Statement) ([]adminNote, error) {
	plan, err := readChange(st)
	if err != nil {
		return nil, err
	}
	// The channel's turn first, then the reading of the list and the choice
	// of what this CHANGE edits or adds, so two CHANGEs on one channel (or
	// two with none, on an installation with no source) cannot both read
	// "it does not exist" and both add it. A CHANGE with no channel takes a
	// lock of its own, then the edited server's. Order: that lock, then a
	// channel's; nothing takes a channel's and then that one, so no two
	// wait for each other.
	key := st.Channel
	if !st.ChannelGiven || key == "" {
		key = "\x00no channel"
	}
	defer a.channelLock(key)()
	ctx, cancel := context.WithTimeout(context.Background(), adminStatementTimeout)
	var list struct {
		Servers []apiServer `json:"servers"`
	}
	err = a.apiGet(ctx, s, "/api/servers", &list)
	cancel()
	if err != nil {
		return nil, err
	}
	target, err := changeTarget(st, list.Servers)
	if err != nil {
		return nil, err
	}
	var notes []adminNote
	if target != nil {
		if strings.ToLower(target.Name) != key {
			defer a.channelLock(target.Name)()
		}
		notes, err = a.changeEdit(s, st, plan, *target)
	} else {
		notes, err = a.changeAdd(s, st, plan)
	}
	result := "done"
	if err != nil {
		result = "refused"
	}
	slog.Info("router: CHANGE REPLICATION SOURCE on the MySQL port", "user", s.user, "remote", s.remote,
		"channel", st.Channel, "adds", target == nil, "options", strings.Join(plan.names, ","), "result", result)
	return notes, err
}

// changeEdit applies plan to the existing server sv.
func (a *adminLogin) changeEdit(s *adminSession, st *replicastmt.Statement, plan *changePlan, sv apiServer) ([]adminNote, error) {
	ctx, cancel := context.WithTimeout(context.Background(), adminStartTimeout)
	defer cancel()
	notes := plan.notes
	id := neturl.PathEscape(sv.ID)
	if plan.changes() {
		var cur struct {
			Monitor console.MonitorStatus `json:"monitor"`
		}
		if err := a.apiGet(ctx, s, "/api/servers/"+id+"/monitor", &cur); err != nil {
			return nil, channelErr(sv.Name, err)
		}
		if captureLive(cur.Monitor) {
			return nil, mustStop(st, sv.Name)
		}
	}
	if plan.autoPosition {
		n, err := a.autoPositionOn(ctx, sv)
		if err != nil {
			return nil, err
		}
		if n != nil {
			notes = append(notes, *n)
		}
	}
	if !plan.changes() {
		return notes, nil
	}
	body := map[string]any{}
	if plan.host != nil {
		body["source_host"] = *plan.host
	}
	if plan.port != nil {
		body["source_port"] = *plan.port
	}
	if plan.user != nil {
		body["source_user"] = *plan.user
	}
	if plan.password != nil {
		body["source_password"] = *plan.password
	}
	plan.sslFields(body, sv.SSLMode, sv.SSLCA)
	status, msg, err := a.apiSend(ctx, s, http.MethodPatch, "/api/servers/"+id, body, nil)
	switch {
	case err != nil:
		return nil, scrubErr(plan, channelErr(sv.Name, err))
	case status == http.StatusOK:
	case status == http.StatusConflict && strings.Contains(msg, "being monitored"):
		// Started by someone else between the two readings.
		return nil, mustStop(st, sv.Name)
	case status == http.StatusBadRequest:
		return nil, wrongArgs("CHANGE REPLICATION SOURCE TO", fmt.Sprintf("channel '%s': %s", sv.Name, plan.scrub(msg)))
	default:
		return nil, gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf(
			"Fatal error: channel '%s': DBTrail's web interface answered %d%s", sv.Name, status, suffix(plan.scrub(msg))))
	}
	return notes, nil
}

// autoPositionOn answers SOURCE_AUTO_POSITION = 1 on an existing source: a
// capture that runs by binary log position is refused as MySQL refuses it
// without GTIDs; one by GTID is what was asked; one that has not captured
// yet gets a note (whether the source has GTIDs is read when capture
// starts).
func (a *adminLogin) autoPositionOn(ctx context.Context, sv apiServer) (*adminNote, error) {
	cp, err := a.checkpointOf(ctx, sv.ID)
	switch {
	case err == nil && cp.Saved && strings.EqualFold(cp.Mode, "position"):
		return nil, gomysql.NewError(errnoAutoPositionNeedsGTID, fmt.Sprintf(
			"CHANGE REPLICATION SOURCE TO SOURCE_AUTO_POSITION = 1 cannot be executed because channel '%s' is captured by binary log position: its source did not have gtid_mode ON when capture began. DBTrail follows GTIDs whenever the source has them", sv.Name))
	case err == nil && cp.Saved && strings.EqualFold(cp.Mode, "gtid"):
		return nil, nil
	}
	return autoPositionNote(), nil
}

func autoPositionNote() *adminNote {
	return &adminNote{"Note", noteDBTrail,
		"SOURCE_AUTO_POSITION = 1: DBTrail follows GTIDs whenever the source has them (gtid_mode=ON), and binary log positions when it does not; which one is read when its capture starts, and SHOW REPLICA STATUS says it (Auto_Position)"}
}

// checkResponse is the part of /api/servers/check a CHANGE reads. The
// port's password, which the answer carries when the first server turned
// the port on, has no field here: it is never decoded.
type checkResponse struct {
	OK     bool                  `json:"ok"`
	Name   string                `json:"name"`
	Doctor *console.DoctorReport `json:"doctor"`
	Error  string                `json:"error"`
	Kept   bool                  `json:"kept"`
	Server *struct {
		HasRoute                  bool `json:"has_route"`
		ForwardWithCaptureAccount bool `json:"forward_with_capture_account"`
	} `json:"server"`
	Port *struct {
		TurnedOn bool `json:"turned_on"`
	} `json:"port"`
	SchemasReadable []string `json:"schemas_readable"`
	SchemasUnlisted []string `json:"schemas_unlisted"`
}

// portTurnedOnNote is the warning of the CHANGE that added the first source
// and so turned the MySQL port on (#3257, decision of 2026-12-04): the
// password made for it is not sent over this connection.
const portTurnedOnNote = "the MySQL port was turned on by this first source, with a new password, which is not sent over this connection: " +
	"get one with `sudo dbtrail port new-password` (`./dbtrail port new-password` with Docker)"

// changeAdd adds the channel st names (or one named after its address) as
// a new server, checked and saved with its capture stopped.
func (a *adminLogin) changeAdd(s *adminSession, st *replicastmt.Statement, plan *changePlan) ([]adminNote, error) {
	var missing []string
	for _, f := range []struct {
		v    *string
		name string
	}{{plan.host, "SOURCE_HOST"}, {plan.user, "SOURCE_USER"}, {plan.password, "SOURCE_PASSWORD"}} {
		if f.v == nil {
			n := f.name
			if plan.spellingOldest {
				n = oldNameOf[n]
			}
			missing = append(missing, n)
		}
	}
	name := st.Channel
	what := "a new channel"
	if name != "" {
		what = fmt.Sprintf("channel '%s' does not exist yet, and a new channel", name)
	}
	if len(missing) > 0 {
		return nil, wrongArgs("CHANGE REPLICATION SOURCE TO", fmt.Sprintf(
			"%s needs %s: DBTrail checks the source before it saves it", what, strings.Join(missing, ", ")))
	}
	if name == "default" {
		return nil, gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET,
			"channel 'default' is the name of the server given on DBTrail's command line, which is set there; name the channel otherwise")
	}
	// The channel's lock is held by changeReplicationSource.
	ctx, cancel := context.WithTimeout(context.Background(), adminStartTimeout)
	defer cancel()
	notes := append([]adminNote(nil), plan.notes...)
	host, port := *plan.host, "3306"
	if plan.port != nil {
		port = *plan.port
	}
	// What answers there, as `server add` asks: MySQL or MariaDB, and a
	// 127.0.0.1 that inside DBTrail's container is the container itself.
	flavor := ""
	var id doctor.Identification
	status, _, err := a.apiSend(ctx, s, http.MethodPost, "/api/servers/identify",
		map[string]string{"source_host": host, "source_port": port}, &id)
	switch {
	case err != nil:
		return nil, err
	case status == http.StatusOK:
		if id.Kind == doctor.KindLoopbackInContainer && id.Suggest != "" {
			if h, p, serr := net.SplitHostPort(id.Suggest); serr == nil {
				notes = append(notes, adminNote{"Note", noteDBTrail, fmt.Sprintf(
					"DBTrail runs in a container, where %s is the container itself; a database answers at %s, so the source was added there", host, id.Suggest)})
				host, port = h, p
			}
		}
		flavor = id.Flavor
	}
	if flavor == "" && st.ConnectionName {
		flavor = doctor.FlavorMariaDB
	}
	if flavor == "" {
		flavor = doctor.FlavorMySQL
	}
	body := map[string]any{
		"flavor": flavor, "name": name,
		"source_host": host, "source_port": port,
		"source_user": *plan.user, "source_password": *plan.password,
		// Saved with its capture stopped, as MySQL keeps a new channel until
		// START REPLICA; and not the Connect screen's form.
		"start": false, "no_draft": true,
	}
	plan.sslFields(body, "", "")
	var res checkResponse
	status, msg, err := a.apiSend(ctx, s, http.MethodPost, "/api/servers/check", body, &res)
	label := "channel '" + name + "'"
	if name == "" {
		label = "the new channel"
	}
	switch {
	case err != nil:
		return nil, scrubErr(plan, err)
	case status == http.StatusBadRequest:
		return nil, wrongArgs("CHANGE REPLICATION SOURCE TO", plan.scrub(msg))
	case status == http.StatusConflict:
		return nil, gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET, fmt.Sprintf("%s cannot be added: %s", label, plan.scrub(msg)))
	case status != http.StatusOK:
		return nil, gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf(
			"Fatal error: %s: DBTrail's web interface answered %d%s", label, status, suffix(plan.scrub(msg))))
	}
	if res.Name != "" {
		label = "channel '" + res.Name + "'"
	}
	if !res.OK {
		if res.Doctor != nil && res.Doctor.Failed > 0 {
			return nil, scrubErr(plan, checksRefusedAdd(label, res.Doctor))
		}
		why := res.Error
		if why == "" {
			why = "the web interface did not add it and said no reason; see its log"
		}
		return nil, gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf("Fatal error: %s was not added: %s", label, plan.scrub(why)))
	}
	if len(res.SchemasReadable) > 0 {
		// The statement cannot name databases: say which are recorded.
		server := res.Name
		if server == "" {
			server = name
		}
		notes = append(notes, adminNote{"Note", noteDBTrail, readableSchemasLine(server, *plan.user,
			"`"+editSchemasCommand("server edit", server, res.SchemasReadable)+"`", res.SchemasReadable, res.SchemasUnlisted)})
	}
	if plan.autoPosition {
		notes = append(notes, *autoPositionNote())
	}
	if res.Server != nil && !res.Server.HasRoute && !res.Server.ForwardWithCaptureAccount {
		notes = append(notes, adminNote{"Note", noteDBTrail, fmt.Sprintf(
			"%s has no forwarding user, so on this port the copy answers its statements alone; give it one in the web console (the server's page) or with `server forward-user`", label)})
	}
	if res.Port != nil && res.Port.TurnedOn {
		notes = append(notes, adminNote{"Warning", noteDBTrail, portTurnedOnNote})
	}
	return notes, nil
}

// checksRefusedAdd is a new channel whose source failed the startup checks:
// error 1593 naming the first failed check and its fix, one Error row per
// failed check for SHOW WARNINGS. Nothing was saved.
func checksRefusedAdd(label string, report *console.DoctorReport) error {
	var rows []adminNote
	for _, c := range report.Checks {
		if c.Status != "fail" {
			continue
		}
		msg := c.Name
		if c.Detail != "" {
			msg += ": " + c.Detail
		}
		if c.Remediation != "" {
			msg += ". Fix: " + c.Remediation
		}
		rows = append(rows, adminNote{"Error", gomysql.ER_SLAVE_FATAL_ERROR, msg})
	}
	if len(rows) == 0 {
		return gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf("Fatal error: %s was not added: a startup check failed; see the web interface's log", label))
	}
	more := ""
	if len(rows) > 1 {
		more = fmt.Sprintf(" (%d checks failed; SHOW WARNINGS lists each)", len(rows))
	}
	return &adminFailure{
		MyError:   gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf("Fatal error: %s was not added, a startup check failed: %s%s", label, rows[0].msg, more)),
		more:      rows,
		rowsSayIt: true,
	}
}

// scrubErr removes the password from an error's message and from the rows
// that follow it.
func scrubErr(p *changePlan, err error) error {
	var f *adminFailure
	if errors.As(err, &f) {
		more := make([]adminNote, len(f.more))
		for i, n := range f.more {
			more[i] = adminNote{n.level, n.code, p.scrub(n.msg)}
		}
		return &adminFailure{MyError: gomysql.NewError(f.Code, p.scrub(f.Message)), more: more, rowsSayIt: f.rowsSayIt}
	}
	var me *gomysql.MyError
	if errors.As(err, &me) {
		return gomysql.NewError(me.Code, p.scrub(me.Message))
	}
	return errors.New(p.scrub(err.Error()))
}

// changeReplicationFilter answers CHANGE REPLICATION FILTER: DBTrail
// filters nothing this way, so each filter is accepted with a warning that
// says so (#3257, decision of 2026-11-29). A channel named must exist.
func (a *adminLogin) changeReplicationFilter(s *adminSession, st *replicastmt.Statement) ([]adminNote, error) {
	if st.ChannelGiven && st.Channel != "" {
		ctx, cancel := context.WithTimeout(context.Background(), adminStatementTimeout)
		defer cancel()
		var list struct {
			Servers []apiServer `json:"servers"`
		}
		if err := a.apiGet(ctx, s, "/api/servers", &list); err != nil {
			return nil, err
		}
		if _, err := replicaChannels(st, list.Servers); err != nil {
			return nil, err
		}
	}
	var notes []adminNote
	seen := map[string]bool{}
	for _, o := range st.Options {
		if seen[o.Name] {
			continue
		}
		seen[o.Name] = true
		why := "DBTrail does not filter what it records this way"
		if o.Name == "REPLICATE_DO_DB" {
			why = "to record some schemas only, set Schemas in the web console (the server's page) or with `server edit --schemas`"
		}
		notes = append(notes, adminNote{"Warning", gomysql.ER_NOT_SUPPORTED_YET, o.Name + " is ignored: " + why})
	}
	slog.Info("router: CHANGE REPLICATION FILTER on the MySQL port", "user", s.user, "remote", s.remote, "channel", st.Channel, "filters", len(seen))
	return notes, nil
}
