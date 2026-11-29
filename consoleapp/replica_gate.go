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
//
// The screen reads text. A statement built at run time (CONCAT into a
// variable, then PREPARE FROM it) is one it cannot read, so with the
// read-only screen off such a PREPARE is refused too; with it on, the
// read-only screen already refuses every PREPARE and EXECUTE (1290), and
// that answer is kept. What the screen cannot see at all (a stored routine
// that runs the statement) is the forwarding account's grants to stop: it
// must not hold REPLICATION_SLAVE_ADMIN or SUPER.

// errReplicationDenied is what every connection gets for a replication
// statement that changes something. The first sentence is MySQL 8.0/8.4's
// own (verified), so tools that match on it read it as they would there.
var errReplicationDenied = gomysql.NewError(gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, replicationDeniedText)

const replicationDeniedText = "Access denied; you need (at least one of) the SUPER or REPLICATION_SLAVE_ADMIN privilege(s) for this operation. " +
	"DBTrail's MySQL port does not send replication statements to your MySQL, and it refuses any statement whose text holds the words of one " +
	"(CHANGE MASTER, CHANGE REPLICATION, START or STOP REPLICA or SLAVE, RESET REPLICA), a quoted value included. " +
	"The web console's login may run them, over an encrypted connection, on a router given the web interface's address (BINTRAIL_ROUTER_CONSOLE_URL). " +
	"Add, start and stop the databases DBTrail records in the web interface, or with bintrail-console server add, server start and server stop"

// errUnreadSQL answers a PREPARE ... FROM a variable or an expression, and a
// MariaDB EXECUTE IMMEDIATE of one, on a port that forwards writes.
var errUnreadSQL = gomysql.NewError(gomysql.ER_NOT_SUPPORTED_YET, unreadSQLText)

const unreadSQLText = "DBTrail's MySQL port does not forward a PREPARE ... FROM a variable or an expression, an EXECUTE IMMEDIATE of one, " +
	"or a compound statement (BEGIN NOT ATOMIC, IF, CASE, LOOP, REPEAT, WHILE, FOR): " +
	"it cannot read the statement that would run, which could be a replication statement. Write the statement itself: PREPARE s FROM '...'"

// replicationShowWarningsRE: the SHOW WARNINGS a client sends after the
// refusal, to read it again.
var replicationShowWarningsRE = regexp.MustCompile(`(?is)^\s*show\s+warnings\s*;?\s*$`)

// replicationGate is one connection's half of the refusal: it answers a
// changing replication statement with errReplicationDenied, and the SHOW
// WARNINGS right after a refusal with that refusal, as MySQL does; anything
// else passes. A connection's commands run one at a time, so it needs no
// lock.
type replicationGate struct {
	// readOnly: the port's read-only screen is on (--route-read-only), so it
	// refuses PREPARE and EXECUTE itself.
	readOnly bool
	// last is the refusal the previous statement got, nil when none.
	last *gomysql.MyError
}

// refusal is the gate's answer to query, nil when it lets it pass.
func (g *replicationGate) refusal(query string) *gomysql.MyError {
	switch {
	case replicastmt.Changes(query):
		return errReplicationDenied
	case !g.readOnly && replicastmt.RunsUnreadSQL(query):
		return errUnreadSQL
	}
	return nil
}

// screen returns the answer to query when the gate answers it, handled false
// when the query goes on to the connection as before.
func (g *replicationGate) screen(query string) (res *gomysql.Result, handled bool, err error) {
	if last := g.last; last != nil && replicationShowWarningsRE.MatchString(query) {
		g.last = nil
		rs, err := gomysql.BuildSimpleTextResultset([]string{"Level", "Code", "Message"},
			[][]any{{"Error", int64(last.Code), last.Message}})
		if err != nil {
			return nil, true, err
		}
		return &gomysql.Result{Status: gomysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}, true, nil
	}
	g.last = g.refusal(query)
	if g.last != nil {
		return nil, true, g.last
	}
	return nil, false, nil
}

// screenPrepare is screen for COM_STMT_PREPARE: a refused statement is
// refused the same way, so it is never prepared on the source.
func (g *replicationGate) screenPrepare(query string) error {
	g.last = g.refusal(query)
	if g.last != nil {
		return g.last
	}
	return nil
}

// reset forgets the last refusal: a new session has no diagnostics.
func (g *replicationGate) reset() { g.last = nil }
