package pgshim

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
)

// A text of comments only is an empty query on a server's connection too, the
// one with a copy and no forwarding account, as on PostgreSQL (#3614): pgx's
// Ping, which a dashboard's "test the connection" runs, sends "-- ping".

// Ping on a server's connection answers, and the copy runs nothing.
func TestEmptyQuery_pgxPingOnAServersConnection_3614(t *testing.T) {
	e := &echoLogin{}
	conn := dialEcho(t, e, pgx.QueryExecModeCacheStatement)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if ran := e.statements(); len(ran) != 0 {
		t.Fatalf("a comment reached the copy: %q", ran)
	}
}

// On the wire a text of comments is answered exactly as a text of blanks and
// semicolons, by the simple protocol and the extended one, outside a block
// and inside a failed one, and the copy runs none of them.
func TestEmptyQuery_commentsAnsweredAsBlanks_3614(t *testing.T) {
	e := &echoLogin{}
	r := dialRaw(t, e.login)
	blank := " ; "
	for _, q := range []string{"-- ping", "/* ping */", "/* a /* b */ c */ -- d\n ;", "-- ping\r\n"} {
		want(t, "simple "+q, r.send(&pgproto3.Query{String: q}), r.send(&pgproto3.Query{String: blank})...)
		want(t, "extended "+q, r.send(
			&pgproto3.Parse{Query: q}, &pgproto3.Describe{ObjectType: 'S'}, &pgproto3.Bind{},
			&pgproto3.Describe{ObjectType: 'P'}, &pgproto3.Execute{}, &pgproto3.Sync{}),
			"ParseComplete", "ParameterDescription []", "NoData", "BindComplete", "NoData", "EmptyQueryResponse", "ReadyForQuery I")
	}
	if ran := e.statements(); len(ran) != 0 {
		t.Fatalf("a comment reached the copy: %q", ran)
	}

	// In a failed block: the same answer as blanks, and the block stays
	// failed.
	want(t, "begin", r.send(&pgproto3.Query{String: "BEGIN"}), "CommandComplete BEGIN", "ReadyForQuery T")
	got := r.send(&pgproto3.Query{String: "DELETE FROM t"})
	if got[len(got)-1] != "ReadyForQuery E" {
		t.Fatalf("the block did not fail: %v", got)
	}
	want(t, "comment in a failed block", r.send(&pgproto3.Query{String: "-- ping"}), r.send(&pgproto3.Query{String: blank})...)
	want(t, "still failed", r.send(&pgproto3.Query{String: "-- ping"}), "EmptyQueryResponse", "ReadyForQuery E")
	want(t, "rollback", r.send(&pgproto3.Query{String: "ROLLBACK"}), "CommandComplete ROLLBACK", "ReadyForQuery I")

	// A statement after a comment, and a comment that does not close, are
	// not empty: the first is run, the second is not an empty answer.
	n := len(e.statements())
	got = r.send(&pgproto3.Query{String: "-- ping\nSELECT stmt FROM t"})
	if len(e.statements()) != n+1 {
		t.Fatalf("a statement after a comment was not run: %v", got)
	}
	if got := r.send(&pgproto3.Query{String: "/* unclosed"}); got[0] == "EmptyQueryResponse" {
		t.Fatalf("an unclosed comment was answered as empty: %v", got)
	}
	if got := r.send(&pgproto3.Query{String: "-- ping \xff"}); got[0] == "EmptyQueryResponse" {
		t.Fatalf("a comment that is not valid UTF-8 was answered as empty: %v", got)
	}
}
