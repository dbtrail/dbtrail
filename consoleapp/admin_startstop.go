package consoleapp

import (
	"bytes"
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

// START REPLICA and STOP REPLICA on the admin connection (#3257): the same
// calls as the web interface's Start and Stop buttons
// (POST /api/servers/{id}/monitor/start and /stop), with the login's console
// session, so the checks Start runs, the intent it records and the loss Stop
// acknowledges are the button's.

// adminStartTimeout bounds one channel's START or STOP. A start runs the
// startup checks against the source first, which can take a while for a
// source far away; each channel is given this long before the client is told
// it is still going, so a statement over several channels is not cut short
// by the first slow one.
var adminStartTimeout = 2 * time.Minute

// The answers MySQL 8.0.46 and 8.4.13 and MariaDB 11.4.14 give (measured on
// the test box, 2026-12-04), kept word for word, MySQL's misspelling of
// "running" included, as tools match on them. One is left out on purpose:
// MySQL 8.0 adds warning 1287 ("'START SLAVE' is deprecated ...") to the old
// spelling, which SHOW SLAVE STATUS here does not add either.
const (
	errnoReplicaNotConfigured = 1200 // ER_BAD_SLAVE
	noteAlreadyRunningMySQL   = 3083 // "Replication thread(s) for channel 'x' are already runnning."
	noteAlreadyStoppedMySQL   = 3084 // "Replication thread(s) for channel 'x' are already stopped."
	noteAlreadyRunningMariaDB = 1254 // ER_SLAVE_WAS_RUNNING
	noteAlreadyStoppedMariaDB = 1255 // ER_SLAVE_WAS_NOT_RUNNING
	noteStartedMariaDB        = 1937 // ER_SLAVE_STARTED
	noteStoppedMariaDB        = 1938 // ER_SLAVE_STOPPED
	// noteDBTrail is the code of a note that is DBTrail's own.
	noteDBTrail = gomysql.ER_UNKNOWN_ERROR
)

const (
	replicaNotConfiguredText        = "The server is not configured as replica; fix in config file or with CHANGE REPLICATION SOURCE TO"
	replicaNotConfiguredTextMariaDB = "Misconfigured slave: MASTER_HOST was not set; Fix in config file or with CHANGE MASTER TO"
)

// apiPost sends an empty JSON POST to path with the connection's console
// session and decodes the answer into out. A request the web interface did
// not answer within the statement's time may still be running there, and
// is said so.
func (a *adminLogin) apiPost(ctx context.Context, s *adminSession, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base+path, bytes.NewReader([]byte("{}")))
	if err != nil {
		return gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, "Fatal error: "+err.Error())
	}
	// The console's CSRF belt for a cookie session: the JSON marker.
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.AddCookie(s.cookie)
	resp, err := a.slow.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf(
				"Fatal error: DBTrail's web interface did not answer within %s; what was asked may still be happening there: see SHOW REPLICA STATUS", adminStartTimeout))
		}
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

// channelLock is held around one channel's status read and its start or
// stop, so two admin connections on this router do not interleave them on
// the same channel. Keyed by the name lower-cased, as channels compare.
// Only one is held at a time (channels are done one after the other), so no
// two of them can wait for each other.
func (a *adminLogin) channelLock(name string) func() {
	key := strings.ToLower(name)
	a.mu.Lock()
	if a.channels == nil {
		a.channels = map[string]*sync.Mutex{}
	}
	l, ok := a.channels[key]
	if !ok {
		l = &sync.Mutex{}
		a.channels[key] = l
	}
	a.mu.Unlock()
	l.Lock()
	return l.Unlock
}

// startStopReplica runs START or STOP REPLICA (and SLAVE, and MariaDB's
// forms) for the channels st names, one after the other. It returns the
// notes SHOW WARNINGS lists; an error is an *adminFailure when rows follow
// it.
func (a *adminLogin) startStopReplica(s *adminSession, st *replicastmt.Statement) ([]adminNote, error) {
	verb := "START"
	if st.Verb == replicastmt.VerbStop {
		verb = "STOP"
	}
	if st.Until {
		return nil, gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET,
			"START REPLICA UNTIL is not supported: DBTrail's capture does not stop at a position of its own. START REPLICA starts it and STOP REPLICA stops it")
	}
	if len(st.ConnectionOptions) > 0 {
		// The names only: PASSWORD's value is never repeated.
		return nil, gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET, fmt.Sprintf(
			"START REPLICA with %s is not supported: DBTrail connects to the source with the account saved for it; set it with CHANGE REPLICATION SOURCE TO, or in the web console",
			strings.Join(st.ConnectionOptions, ", ")))
	}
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
	whole := !st.ChannelGiven || st.Channel == ""
	if len(chosen) == 0 && !st.All {
		// No source: what MySQL, or MariaDB for its own syntax, says with no
		// replication configured.
		switch {
		case verb == "START" && st.ConnectionName:
			return nil, gomysql.NewError(errnoReplicaNotConfigured, replicaNotConfiguredTextMariaDB)
		case verb == "START":
			return nil, gomysql.NewError(errnoReplicaNotConfigured, replicaNotConfiguredText)
		case st.ConnectionName:
			return []adminNote{{"Note", noteAlreadyStoppedMariaDB, "Slave already has been stopped"}}, nil
		}
		return []adminNote{{"Note", noteAlreadyStoppedMySQL, "Replication thread(s) for channel '' are already stopped."}}, nil
	}
	var notes []adminNote
	if st.IOThread != st.SQLThread {
		notes = append(notes, adminNote{"Warning", gomysql.ER_NOT_SUPPORTED_YET,
			"DBTrail reads and records in one step, so " + verb + " REPLICA " + map[bool]string{true: "IO_THREAD", false: "SQL_THREAD"}[st.IOThread] +
				" " + strings.ToLower(verb) + "s its capture whole"})
	}
	var failures []*gomysql.MyError
	var failRows []adminNote
	var done []string
	for _, sv := range chosen {
		n, err := a.startStopOne(s, st, verb, sv)
		notes = append(notes, n...)
		if err != nil {
			var f *adminFailure
			var me *gomysql.MyError
			switch {
			case errors.As(err, &f):
				failures = append(failures, f.MyError)
				if len(chosen) > 1 && !f.rowsSayIt {
					failRows = append(failRows, adminNote{"Error", f.Code, f.Message})
				}
				failRows = append(failRows, f.more...)
			default:
				if !errors.As(err, &me) {
					me = gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, "Fatal error: "+err.Error())
				}
				failures = append(failures, me)
				if len(chosen) > 1 {
					// One channel's: SHOW WARNINGS already shows it as the error.
					failRows = append(failRows, adminNote{"Error", me.Code, me.Message})
				}
			}
			continue
		}
		done = append(done, sv.Name)
	}
	slog.Info("router: "+verb+" REPLICA on the MySQL port", "user", s.user, "remote", s.remote,
		"channel", st.Channel, "every_channel", whole, "done", strings.Join(done, ","), "failed", len(failures))
	if len(failures) == 0 {
		return notes, nil
	}
	first := failures[0]
	if len(chosen) > 1 {
		// The rest of the channels were done; say which were not.
		first = gomysql.NewError(first.Code, fmt.Sprintf("%s (%d of %d channels failed; SHOW WARNINGS lists each)", first.Message, len(failures), len(chosen)))
	}
	return nil, &adminFailure{MyError: first, more: append(notes, failRows...)}
}

// startStopOne starts or stops one source, within its own adminStartTimeout.
func (a *adminLogin) startStopOne(s *adminSession, st *replicastmt.Statement, verb string, sv apiServer) ([]adminNote, error) {
	// The channel's turn first, then its time: a wait behind another
	// connection's START does not eat into this one's.
	defer a.channelLock(sv.Name)()
	ctx, cancel := context.WithTimeout(context.Background(), adminStartTimeout)
	defer cancel()
	id := neturl.PathEscape(sv.ID)
	var cur struct {
		Monitor console.MonitorStatus `json:"monitor"`
	}
	if err := a.apiGet(ctx, s, "/api/servers/"+id+"/monitor", &cur); err != nil {
		return nil, channelErr(sv.Name, err)
	}
	running := ioRunning(cur.Monitor) != "No"
	maria := st.ConnectionName || st.All
	if verb == "START" {
		if running {
			switch {
			case st.All:
				return nil, nil // MariaDB says nothing for one already running
			case maria:
				return []adminNote{{"Note", noteAlreadyRunningMariaDB, "Slave is already running"}}, nil
			}
			return []adminNote{{"Note", noteAlreadyRunningMySQL, fmt.Sprintf("Replication thread(s) for channel '%s' are already runnning.", sv.Name)}}, nil
		}
		var out struct {
			Doctor  *console.DoctorReport  `json:"doctor"`
			Started bool                   `json:"started"`
			Monitor *console.MonitorStatus `json:"monitor"`
		}
		if err := a.apiPost(ctx, s, "/api/servers/"+id+"/monitor/start", &out); err != nil {
			return nil, channelErr(sv.Name, err)
		}
		if !out.Started {
			return nil, checksFailed(sv.Name, out.Doctor)
		}
		if st.All {
			return []adminNote{{"Note", noteStartedMariaDB, fmt.Sprintf("SLAVE '%s' started", sv.Name)}}, nil
		}
		return nil, nil
	}
	// What MySQL says of a channel that is not running, by the threads SHOW
	// REPLICA STATUS showed as not running.
	var notes []adminNote
	if !running {
		switch {
		case st.All:
		case maria:
			notes = append(notes, adminNote{"Note", noteAlreadyStoppedMariaDB, "Slave already has been stopped"})
		default:
			notes = append(notes, adminNote{"Note", noteAlreadyStoppedMySQL, fmt.Sprintf("Replication thread(s) for channel '%s' are already stopped.", sv.Name)})
		}
	}
	// A capture that is not running can still be meant to run: one that gave
	// up waits for Start, and the web interface starts again at its next boot
	// every source whose intent is on. The web interface's Stop clears that
	// intent; so does this, the same call, unless there is nothing to stop
	// and no intent to clear.
	if cur.Monitor.State == "stopped" && !sv.MonitorDesired {
		return notes, nil
	}
	// Stop acknowledges a recorded loss of events, as the web interface's
	// button does (#3257, B9): read first whether one is on record unseen,
	// and again after, so a script's STOP and START do not silence that alarm
	// unsaid, and STOP says it was acknowledged only when it was (with no
	// capture to stop, Stop acknowledges nothing). The state shows such a
	// loss as lost_position only while capture runs and is not stalled; the
	// index says it in every state.
	before, beforeErr := a.readLoss(ctx, sv.ID)
	var out struct {
		Monitor console.MonitorStatus `json:"monitor"`
	}
	if err := a.apiPost(ctx, s, "/api/servers/"+id+"/monitor/stop", &out); err != nil {
		err = channelErr(sv.Name, err)
		var me *gomysql.MyError
		more := append([]adminNote(nil), notes...)
		if n := lossMaybe(sv, before, beforeErr, cur.Monitor); n != nil {
			more = append(more, *n)
		}
		if len(more) > 0 && errors.As(err, &me) {
			return nil, &adminFailure{MyError: me, more: more}
		}
		return nil, err
	}
	if st.All && running {
		notes = append(notes, adminNote{"Note", noteStoppedMariaDB, fmt.Sprintf("SLAVE '%s' stopped", sv.Name)})
	}
	if n := a.lossAfterStop(ctx, sv, before, beforeErr, cur.Monitor); n != nil {
		notes = append(notes, *n)
	}
	return notes, nil
}

// lostWhat is "had lost events", with what capture wrote of them.
func lostWhat(detail string) string {
	if detail != "" {
		return "had lost events (" + detail + ")"
	}
	return "had lost events"
}

// lossBefore is what was known of an unacknowledged loss before STOP:
// whether one was on record, its detail, and whether that is known at all.
func lossBefore(before console.ReplicaLoss, beforeErr error, m console.MonitorStatus) (lost bool, detail string, known bool) {
	switch {
	case beforeErr == nil:
		return before.Lost, before.Detail, true
	case m.State == "lost_position":
		return true, m.LastError, true
	}
	return false, "", false
}

// lossMaybe is the row a STOP the web interface answered with an error adds:
// that Stop may or may not have acknowledged a loss; nil when none was on
// record.
func lossMaybe(sv apiServer, before console.ReplicaLoss, beforeErr error, m console.MonitorStatus) *adminNote {
	lost, detail, known := lossBefore(before, beforeErr, m)
	switch {
	case known && !lost:
		return nil
	case known:
		return &adminNote{"Warning", noteDBTrail, fmt.Sprintf(
			"channel '%s' %s that nobody had acknowledged; the Stop that answered this error may have acknowledged that loss, as the web console's Stop does: see its server page",
			sv.Name, lostWhat(detail))}
	}
	return &adminNote{"Warning", noteDBTrail, fmt.Sprintf(
		"could not read whether channel '%s' had lost events (%v); if it had, the Stop that answered this error may have acknowledged that loss: see its server page",
		sv.Name, beforeErr)}
}

// lossAfterStop is the row STOP adds about a loss of events: read again
// after stopping, it says the loss was acknowledged only when the record
// says so now; nil when there was none.
func (a *adminLogin) lossAfterStop(ctx context.Context, sv apiServer, before console.ReplicaLoss, beforeErr error, m console.MonitorStatus) *adminNote {
	lost, detail, known := lossBefore(before, beforeErr, m)
	if known && !lost {
		return nil
	}
	after, afterErr := a.readLoss(ctx, sv.ID)
	switch {
	case afterErr == nil && after.Lost:
		if after.Detail != "" {
			detail = after.Detail
		}
		return &adminNote{"Warning", noteDBTrail, fmt.Sprintf(
			"channel '%s' %s, and that loss is still not acknowledged: no capture was running to stop, and the web console's Stop acknowledges a loss when it stops one; it stays on the server's page",
			sv.Name, lostWhat(detail))}
	case afterErr == nil && known:
		return &adminNote{"Note", noteDBTrail, fmt.Sprintf(
			"channel '%s' %s; stopping it acknowledged that loss, as the web console's Stop does: the loss stays recorded, and a snapshot update or reconstruction across it is still refused",
			sv.Name, lostWhat(detail))}
	case afterErr == nil:
		return &adminNote{"Warning", noteDBTrail, fmt.Sprintf(
			"could not read before stopping it whether channel '%s' had lost events (%v); none is unacknowledged now, so if it had, stopping it acknowledged that loss, as the web console's Stop does",
			sv.Name, beforeErr)}
	case known:
		return &adminNote{"Warning", noteDBTrail, fmt.Sprintf(
			"channel '%s' %s that nobody had acknowledged; could not read whether stopping it acknowledged that loss (%v): see its server page",
			sv.Name, lostWhat(detail), afterErr)}
	}
	return &adminNote{"Warning", noteDBTrail, fmt.Sprintf(
		"could not read whether channel '%s' had lost events (%v); if it had, stopping it may have acknowledged that loss, as the web console's Stop does: see its server page",
		sv.Name, beforeErr)}
}

// channelErr names the channel in an error from the web interface.
func channelErr(name string, err error) error {
	var me *gomysql.MyError
	if errors.As(err, &me) {
		return gomysql.NewError(me.Code, fmt.Sprintf("channel '%s': %s", name, me.Message))
	}
	return gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf("Fatal error: channel '%s': %v", name, err))
}

// checksFailed is a START the startup checks refused: error 1593 naming the
// first failed check and how to fix it, and one Error row per failed check
// for SHOW WARNINGS.
func checksFailed(name string, report *console.DoctorReport) error {
	var rows []adminNote
	if report != nil {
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
			rows = append(rows, adminNote{"Error", gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf("channel '%s': %s", name, msg)})
		}
	}
	if len(rows) == 0 {
		return gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf(
			"Fatal error: channel '%s': the web interface did not start its capture and gave no failed check; see its server page", name))
	}
	first := strings.TrimPrefix(rows[0].msg, fmt.Sprintf("channel '%s': ", name))
	more := ""
	if len(rows) > 1 {
		more = fmt.Sprintf(" (%d checks failed; SHOW WARNINGS lists each)", len(rows))
	}
	return &adminFailure{
		MyError:   gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, fmt.Sprintf("Fatal error: channel '%s' did not start, a startup check failed: %s%s", name, first, more)),
		more:      rows,
		rowsSayIt: true,
	}
}
