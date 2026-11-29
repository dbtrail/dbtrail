package consoleapp

import (
	"regexp"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/replicastmt"
)

// The replication statements on the MySQL port (#3257). CHANGE REPLICATION
// SOURCE / MASTER / FILTER, START, STOP and RESET of a replica change which
// databases DBTrail records, so the port answers them itself and never sends
// them on: before this, a connection with forwarding on and the read-only
// screen off sent them to the source as written, password and all, where
// they could run, and where the source's process list and logs kept the
// text. The answer is MySQL's to an account without the privilege.
//
// SHOW REPLICA STATUS changes nothing and is not answered here: on a
// connection to a server it goes on as before.

// errReplicationDenied is what every connection gets for a replication
// statement that changes something. The first sentence is MySQL 8.0/8.4's
// own (verified), so tools that match on it read it as they would there.
var errReplicationDenied = gomysql.NewError(gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, replicationDeniedText)

const replicationDeniedText = "Access denied; you need (at least one of) the SUPER or REPLICATION_SLAVE_ADMIN privilege(s) for this operation. " +
	"DBTrail's MySQL port does not send replication statements to your MySQL: add, start and stop the databases DBTrail records in the web interface, " +
	"or with bintrail-console server add, server start and server stop"

// replicationShowWarningsRE: the SHOW WARNINGS a client sends after the
// refusal, to read it again.
var replicationShowWarningsRE = regexp.MustCompile(`(?is)^\s*show\s+warnings\s*;?\s*$`)

// replicationGate is one connection's half of the refusal: it answers a
// changing replication statement with errReplicationDenied, and the SHOW
// WARNINGS right after it with that refusal, as MySQL does; anything else
// passes. A connection's commands run one at a time, so it needs no lock.
type replicationGate struct {
	denied bool
}

// screen returns the answer to query when the gate answers it, handled false
// when the query goes on to the connection as before.
func (g *replicationGate) screen(query string) (res *gomysql.Result, handled bool, err error) {
	if g.denied && replicationShowWarningsRE.MatchString(query) {
		g.denied = false
		rs, err := gomysql.BuildSimpleTextResultset([]string{"Level", "Code", "Message"},
			[][]any{{"Error", int64(gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR), replicationDeniedText}})
		if err != nil {
			return nil, true, err
		}
		return &gomysql.Result{Status: gomysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}, true, nil
	}
	g.denied = false
	if replicastmt.Changes(query) {
		g.denied = true
		return nil, true, errReplicationDenied
	}
	return nil, false, nil
}

// screenPrepare is screen for COM_STMT_PREPARE: a changing replication
// statement is refused the same way, so it is never prepared on the source.
func (g *replicationGate) screenPrepare(query string) error {
	g.denied = false
	if replicastmt.Changes(query) {
		g.denied = true
		return errReplicationDenied
	}
	return nil
}

// reset forgets the last refusal: a new session has no diagnostics.
func (g *replicationGate) reset() { g.denied = false }
