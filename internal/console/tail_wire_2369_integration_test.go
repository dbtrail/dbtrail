//go:build integration

package console

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// #2369 end to end: a statement on the port reads a table with its tail
// over it, so it sees a change capture indexed after the snapshot, and says
// how far that was indexed; with tails off, or for a table capture does not
// record, it reads the published copy.
func TestIntegrationPortReadsTheTail(t *testing.T) {
	t.Setenv("BINTRAIL_SQL_TAILS", "on") // tails are opt-in: the fresh mode
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r, _ := newTailRig(t)
	r.s.sqlRunner = sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
	r.s.sqlLimits = resolveSQLLimits(sqlsandbox.Limits{})
	r.b.baselineConfigured = true
	captured := true
	r.s.tailCapturesHook = func(string) (func(string, string) bool, bool) {
		return func(string, string) bool { return captured }, true
	}
	tbl := r.table(nil) // 1=new in the published copy
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	r.change(tbl.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, at)
	r.change(tbl.Table, event.EventInsert, "2", "two", "binlog.000008", 200, at)

	q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
	read := func(t *testing.T) []string {
		t.Helper()
		res, err := q.Run(context.Background(), "SELECT CAST(id AS VARCHAR) || '=' || status FROM shop."+tbl.Table+" ORDER BY id", "", sqlsandbox.Session{})
		if err != nil {
			t.Fatal(err)
		}
		q.NoteRoute("copy")
		var out []string
		for _, row := range res.Rows {
			out = append(out, row[0].(string))
		}
		return out
	}
	// settled reads once, so the keeper builds the table's tail in the
	// background (#2483: no statement waits for one) and its follower
	// publishes it (no statement brings it up to date either), and waits for
	// both: an update that starts the build, the build, an update that
	// publishes it.
	settled := func(t *testing.T) []string {
		t.Helper()
		read(t)
		r.s.tails.mu.Lock()
		k := r.s.tails.by[bootServerID]
		r.s.tails.mu.Unlock()
		if k != nil {
			k.followOnce(context.Background(), time.Minute)
			k.settle()
			k.followOnce(context.Background(), time.Minute)
		}
		return read(t)
	}
	status := func() map[string]string {
		out := map[string]string{}
		for _, p := range q.lastAnswerStatus(context.Background()) {
			out[p[0]] = p[1]
		}
		return out
	}

	if got := settled(t); len(got) != 2 || got[0] != "1=paid" || got[1] != "2=two" {
		t.Fatalf("with its tail: %v", got)
	}
	if st := status(); st["last_answer_indexed_through"] != at.Format(time.RFC3339) {
		t.Errorf("indexed through %q, want the newest event's %s", st["last_answer_indexed_through"], at.Format(time.RFC3339))
	}

	// A WITH that reads another WITH reads the table's tail (#3043): the
	// parse reports the inner WITH's name as a relation, which is no table
	// of the copy and has no tail, and the table the statement names has.
	res, err := q.Run(context.Background(), "WITH a AS (SELECT * FROM shop."+tbl.Table+"), b AS (SELECT * FROM a) SELECT CAST(id AS VARCHAR) || '=' || status FROM b ORDER BY id", "", sqlsandbox.Session{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 2 || res.Rows[0][0].(string) != "1=paid" || res.Rows[1][0].(string) != "2=two" {
		t.Errorf("a WITH that reads another WITH: %v, want the table with its tail", res.Rows)
	}
	// A statement the parse cannot tell the tables of reads no tail: it
	// would build one for every table of the copy. A table function can
	// read a table the statement does not name.
	res, err = q.Run(context.Background(), "SELECT CAST(id AS VARCHAR) || '=' || status FROM shop."+tbl.Table+", range(1) ORDER BY id", "", sqlsandbox.Session{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0].(string) != "1=new" {
		t.Errorf("a statement whose tables the parse could not tell: %v", res.Rows)
	}

	t.Setenv("BINTRAIL_SQL_TAILS", "off")
	if got := read(t); len(got) != 1 || got[0] != "1=new" {
		t.Fatalf("tails off: %v", got)
	}
	os.Setenv("BINTRAIL_SQL_TAILS", "on")

	captured = false
	r.s.tails = tailKeepers{} // a keeper made again, with the filters now
	if got := settled(t); len(got) != 1 || got[0] != "1=new" {
		t.Fatalf("a table capture does not record: %v", got)
	}
}

// Fresh mode over a table that cannot have a tail (capture does not record
// it) reads its snapshot as without fresh mode, with a warning that says so
// (#3215), and a routing connection is not sent to MySQL for it (its lag, in
// the answer's numbers, is the snapshot's). Only a tail on its way is
// waited for.
func TestIntegrationFreshOverATableThatCannotHaveATail(t *testing.T) {
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r, _ := newTailRig(t)
	r.s.sqlRunner = sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
	r.s.sqlLimits = resolveSQLLimits(sqlsandbox.Limits{})
	r.b.baselineConfigured = true
	r.s.tailCapturesHook = func(string) (func(string, string) bool, bool) {
		return func(string, string) bool { return false }, true // capture records none: no tail
	}
	tbl := r.table(nil)
	r.change(tbl.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, time.Now().UTC().Add(-time.Hour).Truncate(time.Second))
	q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
	stmt := "SELECT CAST(id AS VARCHAR) || '=' || status FROM shop." + tbl.Table + " ORDER BY id"
	for _, sess := range []sqlsandbox.Session{{}, {StrictStar: true}} {
		start := time.Now()
		res, err := q.Run(context.Background(), stmt, "", sess)
		if err != nil {
			t.Fatalf("routing %v: %v", sess.StrictStar, err)
		}
		if len(res.Rows) != 1 || res.Rows[0][0].(string) != "1=new" || !strings.Contains(res.Note, "cannot all be laid over the snapshot now") {
			t.Fatalf("routing %v: rows %v, note %q", sess.StrictStar, res.Rows, res.Note)
		}
		if took := time.Since(start); took >= freshTailsWait {
			t.Fatalf("routing %v: waited %v over a table that cannot have a tail", sess.StrictStar, took)
		}
	}
}
