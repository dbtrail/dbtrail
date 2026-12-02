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
//   - one PostgreSQL refuses with an error and no row: one record, rows 0
//     and the error: it ran there, and an error's text can carry a value
//     (SELECT secret::int names the secret);
//   - one the source answers rows of and then fails: one record, its rows
//     and its error (the rows reached the client);
//   - two statements in one text: one record, the text the client sent;
//   - a transaction block on the source: one record per statement in it,
//     none for its BEGIN and COMMIT;
//   - a statement the copy fails and the source then answers: one record,
//     route source;
//   - a portal executed twice, or a few rows at a time: one record;
//   - a connection whose server has no forwarding account: the copy's
//     records only, none for what is refused;
//   - a statement the copy runs and fails: one record, route copy, rows 0
//     and the error; one the copy refuses before it runs, or the port
//     refuses before it is sent to the source: none;
//   - a statement the copy fails and the source then fails too: one
//     record, the source's.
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
		{"PostgreSQL refuses it with no row", "SELECT count(*) FROM nosuch", RouteSource, "42P01",
			[]map[string]string{{"sql": "SELECT count(*) FROM nosuch", "route": RouteSource, "rows": "0", "error": "42P01"}}},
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

// forwardErrCode is the error a record of the source names.
func TestForwardErrCode(t *testing.T) {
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

// A statement that ran and failed is recorded, on either side, with no row
// and its error (the owner's decision on #3256): an error's text can carry
// a value, and repeated row by row it reads a column. A statement refused
// before it ran is not: the copy's refusals before running, and the port's
// own before anything is sent to the source. One record per statement,
// also when the copy fails and the source answers.
func TestAudit_aStatementThatRanAndFailedIsRecorded(t *testing.T) {
	rec := audittest.Install(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	copyErr := func(st string) error {
		switch {
		case strings.Contains(st, "secret"):
			return &sqlsandbox.QueryError{Message: `Conversion Error: Could not convert string 'hunter2' to INT32`}
		case strings.Contains(st, "notaread"):
			return &sqlsandbox.RefusedError{Reason: "not a SELECT"}
		case strings.Contains(st, "behind"):
			return &sqlsandbox.BehindSourceError{Reason: "the copy is behind"}
		case strings.Contains(st, "toolarge"):
			return sqlsandbox.ErrResultTooLarge
		case strings.Contains(st, "missing"):
			return &sqlsandbox.QueryError{Message: "Catalog Error: Table with name missing does not exist!"}
		}
		return nil
	}
	failed := func(t *testing.T, what string, side string) map[string]string {
		t.Helper()
		evs := sqlRunEvents(rec)
		if len(evs) != 1 {
			t.Errorf("%s: %d records, want 1", what, len(evs))
			return nil
		}
		d := evs[0].Detail
		if d["route"] != side || d["rows"] != "0" || d["error"] == "" {
			t.Errorf("%s: record %v, want route %s, rows 0 and its error", what, d, side)
		}
		return d
	}

	// The copy alone: no forwarding account.
	l := &costLogin{copyErr: copyErr}
	c := costPortConn(t, ctx, l)
	rec.Reset()
	if got := costSimple(ctx, c, l, "SELECT secret::int FROM t"); got.code == "" {
		t.Fatalf("the copy's failure: %+v", got)
	}
	if d := failed(t, "the copy ran it and failed", RouteCopy); d != nil && (d["sql"] != "SELECT secret::int FROM t" || d["route_reason"] != ReasonNoForwardAccount) {
		t.Errorf("the copy's failure: %v", d)
	}
	rec.Reset()
	r := dialRaw(t, l.login)
	r.send(&pgproto3.Parse{Query: "SELECT secret::int FROM t"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	failed(t, "extended: the copy ran it and failed", RouteCopy)
	for _, stmt := range []string{"SELECT notaread FROM t", "SELECT behind FROM t", "SET ROLE admin"} {
		rec.Reset()
		if got := costSimple(ctx, c, l, stmt); got.code == "" {
			t.Fatalf("%s: %+v, want it refused", stmt, got)
		}
		wantRecords(t, stmt+": refused before it ran", rec)
	}

	// With a source.
	src := startFakeSource(t, costPlans)
	f := &costLogin{src: src, cost: &CostPolicy{}, copyErr: copyErr}
	d := costPortConn(t, ctx, f)
	rec.Reset()
	if got := costSimple(ctx, d, f, "SELECT toolarge FROM t"); got.side != RouteCopy || got.code == "" {
		t.Fatalf("too large on the copy: %+v", got)
	}
	failed(t, "the copy ran it, and its answer is too large", RouteCopy)
	rec.Reset()
	if got := costSimple(ctx, d, f, "DELETE FROM t"); got.code != "25006" {
		t.Fatalf("a write: %+v", got)
	}
	wantRecords(t, "the port refuses it before it is sent", rec)
	// The copy fails it, the source then fails it too: one record, the
	// source's.
	rec.Reset()
	if got := costSimple(ctx, d, f, "SELECT * FROM missing_nosuch"); got.side != RouteSource || got.code != "42P01" {
		t.Fatalf("copy then source: %+v", got)
	}
	failed(t, "the copy fails it, then the source", RouteSource)
	rec.Reset()
	r = dialRaw(t, f.login)
	r.send(&pgproto3.Parse{Query: "SELECT * FROM missing_nosuch"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	// (The fake source answers every Execute with a row.)
	wantRecords(t, "extended: the copy fails it, the source answers", rec,
		map[string]string{"sql": "SELECT * FROM missing_nosuch", "route": RouteSource, "rows": "1", "error": ""})

	// The copy fails it, and the source cannot be reached to run it after:
	// the copy's run is its record.
	h := &costLogin{src: src, cost: &CostPolicy{}, copyErr: copyErr, refuse: true}
	e := costPortConn(t, ctx, h)
	rec.Reset()
	if got := costSimple(ctx, e, h, "SELECT * FROM missing"); got.side != RouteSource || got.code == "" {
		t.Fatalf("copy, then no source: %+v", got)
	}
	failed(t, "the copy fails it, and nothing reaches the source", RouteCopy)
	rec.Reset()
	dialRaw(t, h.login).send(&pgproto3.Parse{Query: "SELECT * FROM missing"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	failed(t, "extended: the copy fails it, and nothing reaches the source", RouteCopy)

	// A portal PostgreSQL fails with no row.
	g := &costLogin{src: src}
	rec.Reset()
	dialRaw(t, g.login).send(&pgproto3.Parse{Query: "SELECT failexec FROM t WHERE id = 1"}, &pgproto3.Bind{}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if dd := failed(t, "a portal PostgreSQL fails", RouteSource); dd != nil && dd["error"] != "22012" {
		t.Errorf("a portal PostgreSQL fails: %v", dd)
	}
}
