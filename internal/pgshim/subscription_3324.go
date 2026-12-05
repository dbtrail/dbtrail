package pgshim

import (
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/dbtrail/dbtrail/internal/pgsubstmt"
)

// CREATE, ALTER and DROP SUBSCRIPTION on the PostgreSQL port (#3324). A
// connection string carries the source's password, so the port answers
// these statements itself, first, before anything else reads the text:
// before it is routed, fingerprinted into the port's status, logged,
// audited, run on the copy or sent to the source. The answer is
// PostgreSQL's own to a role without the privilege (42501), on every
// connection, whatever login opened it.
//
// The screen is pgsubstmt.Changes, which reads conservatively: the words in
// any statement of the message and inside any quoted value refuse the whole
// message, with an error that says why. Nothing of the refused text is kept:
// the statement is not counted in the port's status, and the extended
// protocol's Parse keeps no statement to bind.

// subscriptionDetail says what the port does with these statements.
const subscriptionDetail = "DBTrail's PostgreSQL port does not run CREATE, ALTER or DROP SUBSCRIPTION and does not send them to your PostgreSQL. " +
	"It refuses every message whose text holds those words, a quoted value included."

// subscriptionHint is where the servers DBTrail records are changed.
const subscriptionHint = "Add, start and stop the servers DBTrail records in the web interface, or with bintrail-console server add --flavor postgres, server start and server stop."

// maxParseBytes bounds the text read whole for the refusal's words: past it
// the refusal names no subscription. Parse keeps every token of what it
// reads, and a message may be megabytes.
const maxParseBytes = 64 << 10

// subscriptionRefusal is the port's answer to a message that holds a
// subscription statement, nil when it holds none.
func subscriptionRefusal(qstr string) *pgproto3.ErrorResponse {
	if !pgsubstmt.Changes(qstr) {
		return nil
	}
	e := &pgproto3.ErrorResponse{Severity: "ERROR", SeverityUnlocalized: "ERROR", Code: "42501", Detail: subscriptionDetail, Hint: subscriptionHint}
	st, err := (*pgsubstmt.Statement)(nil), error(pgsubstmt.ErrNotSubscription)
	if len(qstr) <= maxParseBytes {
		st, err = pgsubstmt.Parse(qstr)
	}
	switch {
	case err == nil && st.Verb == pgsubstmt.Create:
		// PostgreSQL 16 to 18's words (15 says "must be superuser to
		// create subscriptions").
		e.Message = "permission denied to create subscription"
	case err == nil && st.Verb == pgsubstmt.Alter:
		e.Message = "must be owner of subscription " + st.Name
	case err == nil && st.Verb == pgsubstmt.Drop:
		e.Message = "must be owner of subscription " + st.Name
		e.Hint = dropSubscriptionHint(st.Name)
	case errors.Is(err, pgsubstmt.ErrSeveral):
		e.Message = "permission denied to run a subscription statement"
		e.Detail = subscriptionDetail + " This message holds more than one statement, and none of them was run."
	default:
		// The words inside a value, or a statement PostgreSQL would not
		// read: no name to give.
		e.Message = "permission denied to run a subscription statement"
	}
	return e
}

// dropSubscriptionHint is the way to stop recording a server, and what it
// leaves on the source.
func dropSubscriptionHint(name string) string {
	return "To stop recording a server and take it off the list, remove it in the web interface or with bintrail-console server remove " + shellWord(name) + ". " +
		"That does not drop its replication slot on your PostgreSQL, which keeps WAL until it is dropped there: " +
		"SELECT pg_drop_replication_slot('<slot>'); with the slot name the server's settings show (by default bintrail_<database>)."
}

// shellWord is name as a shell reads it back: as it is when it holds only
// letters, digits and _ . -, in single quotes otherwise.
func shellWord(name string) string {
	plain := name != ""
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '.' || r == '-') {
			plain = false
			break
		}
	}
	if plain {
		return name
	}
	return "'" + strings.ReplaceAll(name, "'", `'\''`) + "'"
}

// subscriptionRefusal is subscriptionRefusal for this connection. The admin
// login (admin_3324.go) may run these statements once the port runs them,
// so it is not told it lacks the privilege: it is told they cannot be run
// yet (0A000), with the same detail and hint. Every other login gets the
// privilege's refusal, 42501.
func (s *session) subscriptionRefusal(qstr string) *pgproto3.ErrorResponse {
	e := subscriptionRefusal(qstr)
	if e != nil && s.bound != nil && s.bound.Admin {
		e.Code, e.Message = "0A000", adminSubscriptionMessage
	}
	return e
}

// hasCopy says whether the connection has a copy to run statements on: one
// bound to a server. The monitor's and the admin's connections open none.
func (s *session) hasCopy() bool { return s.bound != nil && !s.bound.Monitor && !s.bound.Admin }

// refuseSubscription sends e as a statement's error: in a transaction block
// the block fails with it, as on PostgreSQL.
func (s *session) refuseSubscription(e *pgproto3.ErrorResponse) {
	s.be.Send(e)
	s.markFailed()
}
