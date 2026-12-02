package pgshim

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/audittest"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// Every statement the port serves leaves one shim/sql.run record, whichever
// side answers it, with the side in route (#3256). Before, a statement the
// source answered left none: it ran as the forwarding account, so neither
// the statement nor the client that sent it was in the audit trail.
//
// The edge cases, each a case below:
//   - a statement the source answers: one record, route source;
//   - one the copy answers after the source was asked for its plan: one
//     record, route copy (the port's EXPLAIN is not the client's);
//   - one the source refuses before any row: none, as the copy records
//     none for a statement it refuses;
//   - one the source answers rows of and then fails: one record, its rows
//     and its error (the rows reached the client);
//   - two statements in one text: one record, the text the client sent;
//   - a transaction block on the source: one record per statement in it,
//     none for its BEGIN and COMMIT;
//   - a statement the copy fails and the source then answers: one record,
//     route source;
//   - a portal executed twice, or a few rows at a time: one record;
//   - a connection whose server has no forwarding account: the copy's
//     records only, none for what is refused.
//
// No t.Parallel(): the audit sink is process-wide.

// sqlRunEvents are the shim/sql.run records rec holds.
func sqlRunEvents(rec *audittest.Recorder) []ext.AuditEvent {
	var out []ext.AuditEvent
	for _, ev := range rec.Events() {
		if ev.Surface == "shim" && ev.Action == "sql.run" {
			out = append(out, ev)
		}
	}
	return out
}

// wantRecords checks the records rec holds since its last Reset against
// want, one map of detail per record, in order: each key of a want must be
// in its record with that value ("" for a key that must be absent).
func wantRecords(t *testing.T, what string, rec *audittest.Recorder, want ...map[string]string) {
	t.Helper()
	got := sqlRunEvents(rec)
	if len(got) != len(want) {
		var details []map[string]string
		for _, ev := range got {
			details = append(details, ev.Detail)
		}
		t.Errorf("%s: %d sql.run records %v, want %d", what, len(got), details, len(want))
		return
	}
	for i, ev := range got {
		if ev.Actor != "server:orders" {
			t.Errorf("%s: record %d actor %q, want the one the login bound", what, i, ev.Actor)
		}
		if ev.Detail["protocol"] != "postgresql" || ev.Detail["schema"] != "public" {
			t.Errorf("%s: record %d detail %v, want protocol postgresql and schema public", what, i, ev.Detail)
		}
		for k, v := range want[i] {
			if g, ok := ev.Detail[k]; v == "" && ok {
				t.Errorf("%s: record %d has %s=%q, want none", what, i, k, g)
			} else if v != "" && g != v {
				t.Errorf("%s: record %d %s=%q, want %q (detail %v)", what, i, k, g, v, ev.Detail)
			}
		}
	}
}

func TestAudit_aStatementTheSourceAnswersIsRecorded(t *testing.T) {
	rec := audittest.Install(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	src := startFakeSource(t, costPlans)
	l := &costLogin{src: src}
	c := costPortConn(t, ctx, l)

	for _, tc := range []struct {
		name, stmt string
		side, code string
		want       []map[string]string
	}{
		{"the source answers", "SELECT n FROM t WHERE id = 1", RouteSource, "",
			[]map[string]string{{"sql": "SELECT n FROM t WHERE id = 1", "route": RouteSource, "route_reason": ReasonCheapPlan, "rows": "1", "truncated": "false", "error": ""}}},
		{"the copy answers after the source's plan was asked", "SELECT sum(n) FROM big", RouteCopy, "",
			[]map[string]string{{"sql": "SELECT sum(n) FROM big", "route": RouteCopy, "route_reason": ReasonAnswersTheSame, "rows": "1"}}},
		{"the source refuses it before any row", "SELECT count(*) FROM nosuch", RouteSource, "42P01", nil},
		{"the source sends a row, then fails", "SELECT rowsthenfail FROM t WHERE id = 1", RouteSource, "22012",
			[]map[string]string{{"sql": "SELECT rowsthenfail FROM t WHERE id = 1", "route": RouteSource, "rows": "1", "error": "22012"}}},
		{"two statements in one text", "SELECT sum(n) FROM big; SELECT sum(n) FROM big", RouteSource, "",
			[]map[string]string{{"sql": "SELECT sum(n) FROM big; SELECT sum(n) FROM big", "route": RouteSource, "route_reason": ReasonExplainFailed}}},
	} {
		rec.Reset()
		got := costSimple(ctx, c, l, tc.stmt)
		if got.side != tc.side || got.code != tc.code {
			t.Errorf("%s: answered by %s with %q, want %s with %q", tc.name, got.side, got.code, tc.side, tc.code)
		}
		wantRecords(t, tc.name, rec, tc.want...)
	}

	// A block on the source: each statement in it, not its BEGIN or COMMIT.
	rec.Reset()
	for _, stmt := range []string{"BEGIN", "SELECT sum(n) FROM big", "SELECT n FROM t WHERE id = 1", "COMMIT"} {
		if _, err := c.Exec(ctx, stmt).ReadAll(); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	inBlock := map[string]string{"route": RouteSource, "route_reason": ReasonInTransaction, "rows": "1"}
	wantRecords(t, "a block on the source", rec,
		map[string]string{"sql": "SELECT sum(n) FROM big", "route": RouteSource, "route_reason": ReasonInTransaction},
		inBlock)
}

// The copy fails a statement before any row was sent, and the source
// answers it instead: one record, the source's. Over both protocols.
func TestAudit_aStatementTheCopyFailsAndTheSourceAnswers(t *testing.T) {
	rec := audittest.Install(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	src := startFakeSource(t, costPlans)
	// Routing by plan off: the copy is tried first.
	l := &costLogin{src: src, cost: &CostPolicy{}, copyErr: func(st string) error {
		if strings.Contains(st, "missing") {
			return &sqlsandbox.QueryError{Message: "Catalog Error: Table with name missing does not exist!"}
		}
		return nil
	}}
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT * FROM missing"); got != (costOutcome{"42", "", RouteSource, ReasonTableNotOnCopy}) {
		t.Fatalf("simple: %+v", got)
	}
	wantRecords(t, "simple", rec, map[string]string{"sql": "SELECT * FROM missing", "route": RouteSource, "route_reason": ReasonTableNotOnCopy, "rows": "1"})

	rec.Reset()
	res := c.ExecParams(ctx, "SELECT * FROM missing", nil, nil, nil, nil).Read()
	if res.Err != nil || len(res.Rows) != 1 || string(res.Rows[0][0]) != "42" {
		t.Fatalf("extended: %v %q", res.Err, res.Rows)
	}
	wantRecords(t, "extended", rec, map[string]string{"sql": "SELECT * FROM missing", "route": RouteSource, "route_reason": ReasonTableNotOnCopy, "rows": "1"})
}

// A portal the source answers is one statement, recorded once however many
// times it is executed: once in full and again, or a few rows at a time.
// A second portal of the same statement is a statement of its own.
func TestAudit_aPortalTheSourceAnswersIsRecordedOnce(t *testing.T) {
	rec := audittest.Install(t)
	const stmt = "SELECT n FROM t WHERE id = 1"
	for _, mode := range []struct {
		name    string
		suspend bool
		max     uint32
		want    map[string]string
	}{
		{"executed twice", false, 0, map[string]string{"sql": stmt, "route": RouteSource, "route_reason": ReasonCheapPlan, "rows": "1", "portal_suspended": ""}},
		// Two Executes of one row each, then the Sync ends the portal with
		// rows left: one record with both rows, written at its end.
		{"a row at a time", true, 1, map[string]string{"sql": stmt, "route": RouteSource, "rows": "2", "portal_suspended": "true"}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			rec.Reset()
			src := startFakeSourceWith(t, &fakeSource{plans: costPlans, suspend: mode.suspend})
			l := &costLogin{src: src}
			r := dialRaw(t, l.login)
			r.send(&pgproto3.Parse{Name: "p", Query: stmt}, &pgproto3.Bind{DestinationPortal: "a", PreparedStatement: "p"},
				&pgproto3.Execute{Portal: "a", MaxRows: mode.max}, &pgproto3.Execute{Portal: "a", MaxRows: mode.max}, &pgproto3.Sync{})
			if n := l.last(); n.Side != RouteSource {
				t.Fatalf("the portal was answered by %q (%s), want the source", n.Side, n.Reason)
			}
			wantRecords(t, "one portal", rec, mode.want)
			rec.Reset()
			r.send(&pgproto3.Bind{DestinationPortal: "b", PreparedStatement: "p"}, &pgproto3.Execute{Portal: "b", MaxRows: mode.max}, &pgproto3.Sync{})
			want := maps.Clone(mode.want)
			if mode.suspend {
				want["rows"] = "1"
			}
			wantRecords(t, "a second portal", rec, want)
		})
	}
}

// A portal read a few rows at a time is recorded with every row its
// Executes relayed, at its end, whichever way it ends: read to its last
// row, closed, ended by the Sync, or left open when the connection ends.
func TestAudit_aPortalReadInPiecesCountsEveryRow(t *testing.T) {
	rec := audittest.Install(t)
	const stmt = "SELECT n FROM t WHERE id = 1"
	src := startFakeSourceWith(t, &fakeSource{plans: costPlans, suspend: true})
	l := &costLogin{src: src}
	r := dialRaw(t, l.login)
	parse := &pgproto3.Parse{Name: "p", Query: stmt}
	one := func(portal string) *pgproto3.Execute { return &pgproto3.Execute{Portal: portal, MaxRows: 1} }

	// Read to its end: two rows a row at a time, then the rest (one row).
	r.send(parse, &pgproto3.Bind{DestinationPortal: "a", PreparedStatement: "p"}, one("a"), one("a"), &pgproto3.Execute{Portal: "a"}, &pgproto3.Sync{})
	wantRecords(t, "read to its end", rec, map[string]string{"sql": stmt, "rows": "3", "portal_suspended": ""})

	// Closed with rows left.
	rec.Reset()
	r.send(&pgproto3.Bind{DestinationPortal: "b", PreparedStatement: "p"}, one("b"), one("b"), one("b"), &pgproto3.Close{ObjectType: 'P', Name: "b"}, &pgproto3.Sync{})
	wantRecords(t, "closed", rec, map[string]string{"sql": stmt, "rows": "3", "portal_suspended": "true"})

	// Left open in a block when the client goes away.
	rec.Reset()
	r.send(&pgproto3.Query{String: "BEGIN"})
	r.send(&pgproto3.Bind{DestinationPortal: "c", PreparedStatement: "p"}, one("c"), one("c"), &pgproto3.Sync{})
	if n := len(sqlRunEvents(rec)); n != 0 {
		t.Fatalf("%d records while the portal is still open in its block, want none yet", n)
	}
	r.c.Close()
	deadline := time.Now().Add(10 * time.Second)
	for len(sqlRunEvents(rec)) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	wantRecords(t, "the connection ended", rec, map[string]string{"sql": stmt, "rows": "2", "portal_suspended": "true"})
}

// The record of a prepared statement the source answers names it as the
// copy's record does: with its arguments written in. One whose arguments
// cannot be written in, or that is too long with them, is named as the
// client wrote it, with its arguments listed apart, each one bounded.
func TestAudit_aPreparedStatementTheSourceAnswersNamesItsArguments(t *testing.T) {
	rec := audittest.Install(t)
	const stmt = "SELECT n FROM t WHERE id = $1"
	bind := func(name string, params [][]byte, formats ...int16) []pgproto3.FrontendMessage {
		return []pgproto3.FrontendMessage{
			&pgproto3.Parse{Name: name, Query: stmt, ParameterOIDs: []uint32{oidInt4}},
			&pgproto3.Bind{PreparedStatement: name, Parameters: params, ParameterFormatCodes: formats},
			&pgproto3.Execute{}, &pgproto3.Sync{},
		}
	}
	// The copy's record of the same Bind: what the source's must match.
	copyPort := &costLogin{}
	dialRaw(t, copyPort.login).send(bind("v", [][]byte{[]byte("5")})...)
	copyRecs := sqlRunEvents(rec)
	if len(copyRecs) != 1 || copyRecs[0].Detail["route"] != RouteCopy {
		t.Fatalf("the copy's records: %v", copyRecs)
	}
	copySQL := copyRecs[0].Detail["sql"]
	if strings.Contains(copySQL, "$1") || !strings.Contains(copySQL, "5") {
		t.Fatalf("the copy's record names %q: not with its argument written in", copySQL)
	}

	src := startFakeSource(t, costPlans)
	l := &costLogin{src: src}
	r := dialRaw(t, l.login)
	rec.Reset()
	r.send(bind("v", [][]byte{[]byte("5")})...)
	wantRecords(t, "an argument the copy reads", rec, map[string]string{"sql": copySQL, "route": RouteSource, "params": ""})

	// Binary, and not an int4 (3 bytes): named by its length.
	rec.Reset()
	r.send(bind("b", [][]byte{{1, 2, 3}}, 1)...)
	wantRecords(t, "an argument the copy does not read", rec, map[string]string{"sql": stmt, "route": RouteSource, "params": "$1=<3 bytes, not text>"})

	// A text argument that makes the statement longer than the record names
	// with it: cut, with its length said.
	rec.Reset()
	long := strings.Repeat("x", 70000)
	r.send(&pgproto3.Parse{Name: "w", Query: stmt, ParameterOIDs: []uint32{oidText}},
		&pgproto3.Bind{PreparedStatement: "w", Parameters: [][]byte{[]byte(long)}}, &pgproto3.Execute{}, &pgproto3.Sync{})
	evs := sqlRunEvents(rec)
	if len(evs) != 1 {
		t.Fatalf("%d records of the long argument, want 1", len(evs))
	}
	if d := evs[0].Detail; d["sql"] != stmt || !strings.HasSuffix(d["params"], "... (70000 bytes)") || len(d["params"]) > 2*auditParamMax {
		t.Errorf("the long argument's record: sql %q, params of %d bytes ending %q", d["sql"], len(d["params"]), d["params"][max(0, len(d["params"])-40):])
	}
}

func TestAuditParams_bounded(t *testing.T) {
	m := &pgproto3.Bind{Parameters: [][]byte{nil, []byte("it's"), {0xff, 0xfe}, []byte(strings.Repeat("€", 150))}}
	got := auditParams(m)
	if !strings.HasPrefix(got, "$1=NULL, $2='it''s', $3=<2 bytes, not text>, $4='") || !strings.HasSuffix(got, "... (450 bytes)") {
		t.Errorf("auditParams = %q", got)
	}
	if !utf8.ValidString(got) {
		t.Errorf("auditParams cut a character in two: %q", got)
	}
	many := &pgproto3.Bind{Parameters: make([][]byte, auditParamsMax+5)}
	if got := auditParams(many); !strings.HasSuffix(got, ", and 5 more") {
		t.Errorf("auditParams of %d arguments ends %q", auditParamsMax+5, got[len(got)-30:])
	}
}

// A server with no forwarding account: the copy answers, and only its
// records are written; what is refused leaves none.
func TestAudit_noForwardingAccount(t *testing.T) {
	rec := audittest.Install(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	l := &costLogin{}
	c := costPortConn(t, ctx, l)
	for _, stmt := range []string{"BEGIN", "SELECT n FROM t WHERE id = 1", "COMMIT"} {
		if _, err := c.Exec(ctx, stmt).ReadAll(); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	// Refused by the port itself, before either side.
	_, err := c.Exec(ctx, "SET ROLE admin").ReadAll()
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || pe.Code != "0A000" {
		t.Fatalf("SET ROLE: %v, want it refused with 0A000", err)
	}
	wantRecords(t, "no forwarding account", rec,
		map[string]string{"sql": "SELECT n FROM t WHERE id = 1", "route": RouteCopy, "route_reason": ReasonNoForwardAccount, "rows": "1"})
}

// forwardServed is the rule of which statements sent to the source are
// recorded.
func TestForwardServed(t *testing.T) {
	for _, tc := range []struct {
		rows   int
		failed bool
		want   bool
	}{
		{0, false, true}, // answered, no row: a read of nothing is a read
		{3, false, true},
		{0, true, false}, // refused before any row
		{2, true, true},  // rows, then an error: the rows were handed over
	} {
		if got := forwardServed(tc.rows, tc.failed); got != tc.want {
			t.Errorf("forwardServed(%d, %v) = %v, want %v", tc.rows, tc.failed, got, tc.want)
		}
	}
	if got := forwardErrCode(nil, &errSourceLost{"gone"}); got != "08006" {
		t.Errorf("a lost connection: %q, want 08006", got)
	}
	if got := forwardErrCode(&pgErr{"42P01", "x"}, &errSourceLost{"gone"}); got != "42P01" {
		t.Errorf("the source's error, then a lost connection: %q, want the source's", got)
	}
	if got := forwardErrCode(nil, nil); got != "" {
		t.Errorf("an answer that ended: %q", got)
	}
}
