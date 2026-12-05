package consoleapp

import (
	"errors"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/replicastmt"
	"github.com/dbtrail/dbtrail/internal/shim"
)

// A connection opened with the web console's login (#3257). It is bound to
// no server and answers the replication statements, the questions clients
// ask on their own as they connect, SHOW WARNINGS and PING; everything else
// is refused, as on the monitor login's connection. It answers the same
// whether the MySQL port is turned on or off: with the port off it is the
// only login the port takes.

// errAdminOnly answers anything that is not a replication statement.
var errAdminOnly = gomysql.NewError(gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR,
	"this connection logged in with the web console's login, which answers replication statements only "+
		"(CHANGE REPLICATION SOURCE TO, START REPLICA, STOP REPLICA, SHOW REPLICA STATUS); log in with a server's name to query it")

// errResetAll and errReset answer RESET REPLICA ALL and RESET REPLICA
// (#3257): removing a source deletes what DBTrail recorded of it, which is
// asked and confirmed where it is shown, not done by a statement.
var (
	errResetAll = gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET,
		"RESET REPLICA ALL is not supported: to remove a source, use the web console (Servers) or `bintrail-console server remove <name>`, which asks before deleting")
	errReset = gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET,
		"RESET REPLICA is not supported: DBTrail keeps where its capture is on its own, and starting it over leaves a gap in what it recorded, so it is not done by a statement; "+
			"to start a source over, remove it (web console, Servers) and add it again with CHANGE REPLICATION SOURCE TO")
)

// errAdminPrepared answers a replication statement sent as a prepared
// statement: MySQL takes some of them that way, this port does not.
var errAdminPrepared = gomysql.NewError(gomysql.ER_UNSUPPORTED_PS,
	"This command is not supported in the prepared statement protocol yet: send replication statements as text")

// adminNote is one row SHOW WARNINGS lists after a statement: its level
// (Note, Warning or Error), code and message.
type adminNote struct {
	level string
	code  uint16
	msg   string
}

// adminFailure is a statement's error and the rows SHOW WARNINGS lists after
// it (each failed check of a START, the notes of the channels that were
// started before one failed).
type adminFailure struct {
	*gomysql.MyError
	more []adminNote
	// rowsSayIt: more already says this error, one row per cause (each
	// failed check), so a statement over several channels lists no row of
	// its own for it.
	rowsSayIt bool
}

func (f *adminFailure) Unwrap() error { return f.MyError }

// adminAnswer is what the admin connection answers query with.
func (r *routingHandler) adminAnswer(query string) (*gomysql.Result, error) {
	if replicationShowWarningsRE.MatchString(query) {
		var rows [][]any
		for _, n := range r.adminDiag {
			rows = append(rows, []any{n.level, int64(n.code), n.msg})
		}
		r.adminDiag = nil
		rs, err := gomysql.BuildSimpleTextResultset([]string{"Level", "Code", "Message"}, rows)
		if err != nil {
			return nil, err
		}
		return &gomysql.Result{Status: gomysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}, nil
	}
	r.adminDiag = nil
	if res, ok := shim.SysVarAnswer(query); ok {
		return res, nil
	}
	// SELECT DATABASE() and the like get a row, as on every other
	// connection of the port: the mysql client sends it before each USE and
	// takes no row for a lost connection (#3437).
	if res, ok := shim.ConnInfoAnswer(query, r.currentDB); ok {
		return res, nil
	}
	if shim.IsHandshakeNoise(query) {
		return &gomysql.Result{Status: gomysql.SERVER_STATUS_AUTOCOMMIT}, nil
	}
	res, notes, err := r.adminStatement(query)
	var me *gomysql.MyError
	if errors.As(err, &me) {
		r.adminDiag = []adminNote{{"Error", me.Code, me.Message}}
		var f *adminFailure
		if errors.As(err, &f) {
			r.adminDiag = append(r.adminDiag, f.more...)
			err = f.MyError
		}
		return nil, err
	}
	r.adminDiag = notes
	if err == nil && res == nil {
		res = &gomysql.Result{Status: gomysql.SERVER_STATUS_AUTOCOMMIT}
	}
	if res != nil {
		res.Warnings = uint16(min(len(notes), 65535))
	}
	return res, err
}

// adminStatement answers a statement that is not the client's own chatter:
// SHOW REPLICA STATUS and its spellings, START and STOP REPLICA, CHANGE
// REPLICATION SOURCE TO and CHANGE REPLICATION FILTER; RESET's refusal; the
// reader's refusal for a replication statement it cannot read;
// errAdminOnly for anything else. notes are what SHOW WARNINGS lists after
// a statement that ran.
func (r *routingHandler) adminStatement(query string) (*gomysql.Result, []adminNote, error) {
	st, err := replicastmt.Parse(query)
	var re *replicastmt.Error
	switch {
	case err == nil && st.Verb == replicastmt.VerbReset && st.ResetAll:
		return nil, nil, errResetAll
	case err == nil && st.Verb == replicastmt.VerbReset:
		return nil, nil, errReset
	case err == nil:
		if r.adminVia == nil {
			return nil, nil, gomysql.NewError(gomysql.ER_SLAVE_FATAL_ERROR, "Fatal error: this connection has no web interface to ask")
		}
		var notes []adminNote
		switch st.Verb {
		case replicastmt.VerbShow:
			res, err := r.adminVia.showReplicaStatus(r.admin, st)
			return res, nil, err
		case replicastmt.VerbChangeSource:
			notes, err = r.adminVia.changeReplicationSource(r.admin, st)
		case replicastmt.VerbChangeFilter:
			notes, err = r.adminVia.changeReplicationFilter(r.admin, st)
		default:
			notes, err = r.adminVia.startStopReplica(r.admin, st)
		}
		return nil, notes, err
	case errors.As(err, &re):
		return nil, nil, gomysql.NewError(re.Code, re.Message)
	}
	return nil, nil, errAdminOnly
}

// adminPrepare answers COM_STMT_PREPARE on the admin connection.
func adminPrepare(query string) error {
	if _, err := replicastmt.Parse(query); !errors.Is(err, replicastmt.ErrNotReplication) {
		return errAdminPrepared
	}
	return errAdminOnly
}
