package shim

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// fakeRouter records what the handler asked of the source and answers with
// canned verdicts; forwarded statements come back as a one-cell "mysql" row
// so a test can tell which side answered.
type fakeRouter struct {
	toCopy bool
	reason string
	rule   readrouter.Rule
	// resultRows is the plan's estimate of the statement's result (#2115).
	resultRows int64
	decideErr  error
	inTxn      bool
	// inTxnAfterDecide: the session is in a transaction once Decide has
	// run, as a source whose sessions open with autocommit off reports it
	// only in the first answer of the connection Decide opens (#2607).
	inTxnAfterDecide bool
	// clockFrozenAt, when set, is the source session's SET timestamp
	// (#2611); clockOff moves its clock that many seconds from this host's.
	clockFrozenAt float64
	clockOff      float64
	clockProbes   int
	// clockAnswer, when set, is the probe's answer instead: its rows, or
	// its failure.
	clockAnswer func() ([][]any, error)
	useDBErr    error
	// forwardErr, when set, is what Forward answers (MySQL's own error).
	forwardErr error
	// forwardWaits makes Forward wait for its context to end before it
	// answers forwardErr, as a statement that runs out of time does.
	forwardWaits bool
	forwarded    []string
	explained    []string
	useDBs       []string
	closed       int
	// Prepared statements: what the source was asked to prepare, the
	// placeholder count it answers (the statement's `?` count unless
	// paramsOverride is set), and its refusal when prepareErr is set.
	prepared       []*fakeStmt
	prepareErr     error
	paramsOverride int
	// srcNames is what ColumnNames answers for a statement, by its text;
	// one with no entry is answered namesDefault (nil: the source says
	// nothing, and the copy's names stay). namesErr fails every call.
	// namesAsked records the statements asked about.
	srcNames     map[string][]string
	namesDefault []string
	namesErr     error
	namesAsked   []string
	// namesCtxErr is the state of the context each ColumnNames call was
	// given, at the moment of the call: nil for one still running.
	namesCtxErr []error
	// stmtColumns, when set, is what a prepared statement's ColumnFields
	// answers: real column definitions, as the source sends them.
	stmtColumns [][]byte
	// The source session's status flags (Status): sessStatus when sessKnown.
	// resultStatus, when set, is the status the source's answers carry in
	// place of plain autocommit; forwardOK makes Forward answer an OK packet
	// instead of a row; onForward runs before each forwarded statement is
	// answered (to move the session's state the way the statement would).
	sessStatus   uint16
	sessKnown    bool
	resultStatus *uint16
	forwardOK    bool
	onForward    func(stmt string)
	// src is the source's session, as the read-back reports it; nil is a
	// stock MySQL 8.4 on a UTC host. The read-back is the port's own
	// statement: it is counted in readBacks and kept out of forwarded.
	// sessionErr fails it; sessionRows answers it with other rows.
	src         *fakeSource
	readBacks   int
	sessionErr  error
	sessionRows [][]any
	// lostErr is what Lost answers; pings counts the PINGs sent to the
	// source, pingErr is what they answer, onPing runs on each.
	lostErr error
	pings   int
	pingErr error
	onPing  func()
	// answer, when set, answers a forwarded statement its own way (ok
	// true): through the sink, as the source streams, or with warnings of
	// MySQL's own on the result.
	answer func(stmt string, sink readrouter.RowSink) (*mysql.Result, error, bool)
	// The copy hint's question about views and stored functions
	// (copyHintReadsMayWriteSQL): counted in writerProbes, kept out of
	// forwarded, answered writerAnswer (one cell), or failed with
	// writerErr.
	writerProbes int
	writerAnswer string
	writerErr    error
	// onExecute runs before each execution of a statement prepared on the
	// source is answered, with its template.
	onExecute func(query string)
}

func (r *fakeRouter) ColumnNames(ctx context.Context, stmt string) ([]string, error) {
	r.namesAsked = append(r.namesAsked, stmt)
	r.namesCtxErr = append(r.namesCtxErr, ctx.Err())
	if r.namesErr != nil {
		return nil, r.namesErr
	}
	if names, ok := r.srcNames[stmt]; ok {
		return names, nil
	}
	return r.namesDefault, nil
}

func (r *fakeRouter) Status() (uint16, bool) { return r.sessStatus, r.sessKnown }
func (r *fakeRouter) Lost() error            { return r.lostErr }
func (r *fakeRouter) Ping(context.Context) error {
	r.pings++
	if r.onPing != nil {
		r.onPing()
	}
	return r.pingErr
}

func (r *fakeRouter) answerStatus() uint16 {
	if r.resultStatus != nil {
		return *r.resultStatus
	}
	return mysql.SERVER_STATUS_AUTOCOMMIT
}

// fakeStmt is a statement "prepared on the source": it records every
// execution's arguments and answers one row saying mysql answered.
type fakeStmt struct {
	r        *fakeRouter
	query    string
	params   int
	executed [][]any
	decided  [][]any
	closed   int
}

func (s *fakeStmt) Params() int           { return s.params }
func (s *fakeStmt) Columns() int          { return 1 }
func (s *fakeStmt) ParamFields() [][]byte { return [][]byte{[]byte("param-def")} }
func (s *fakeStmt) ColumnFields() [][]byte {
	if s.r.stmtColumns != nil {
		return s.r.stmtColumns
	}
	return [][]byte{[]byte("column-def")}
}
func (s *fakeStmt) Close() { s.closed++ }

func (s *fakeStmt) Decide(_ context.Context, args []any) (readrouter.Decision, error) {
	s.decided = append(s.decided, args)
	return readrouter.Decision{ToCopy: s.r.toCopy, Reason: s.r.reason, Rule: s.r.rule, ResultRows: s.r.resultRows}, s.r.decideErr
}

func (s *fakeStmt) Execute(_ context.Context, args []any, sink readrouter.RowSink) (*mysql.Result, error) {
	s.executed = append(s.executed, args)
	if s.r.onExecute != nil {
		s.r.onExecute(s.query)
	}
	if s.r.forwardErr != nil {
		return nil, s.r.forwardErr
	}
	f := &mysql.Field{Name: []byte("side"), Type: mysql.MYSQL_TYPE_VAR_STRING}
	if err := sink.Header([]*mysql.Field{f}); err != nil {
		return nil, err
	}
	if err := sink.Row([]any{[]byte("mysql")}); err != nil {
		return nil, err
	}
	rs := mysql.NewResultset(1)
	rs.Fields = []*mysql.Field{f}
	rs.Streaming, rs.StreamingDone = mysql.StreamingSelect, true
	return &mysql.Result{Status: s.r.answerStatus(), Resultset: rs}, nil
}

func (r *fakeRouter) Prepare(_ context.Context, stmt string) (readrouter.Stmt, error) {
	if r.prepareErr != nil {
		return nil, r.prepareErr
	}
	params := len(splitPlaceholders(stmt, true)) - 1
	if r.paramsOverride != 0 {
		params = r.paramsOverride
	}
	s := &fakeStmt{r: r, query: stmt, params: params}
	r.prepared = append(r.prepared, s)
	return s, nil
}

func (r *fakeRouter) Decide(_ context.Context, stmt string) (readrouter.Decision, error) {
	r.explained = append(r.explained, stmt)
	if r.inTxnAfterDecide {
		r.inTxn = true
	}
	return readrouter.Decision{ToCopy: r.toCopy, Reason: r.reason, Rule: r.rule, ResultRows: r.resultRows}, r.decideErr
}

func (r *fakeRouter) Forward(ctx context.Context, stmt string, sink readrouter.RowSink) (*mysql.Result, error) {
	if r.forwardWaits && !isSessionReadBack(stmt) {
		<-ctx.Done()
	}
	if isSessionReadBack(stmt) {
		r.readBacks++
		switch {
		case r.forwardErr != nil:
			return nil, r.forwardErr
		case r.sessionErr != nil:
			return nil, r.sessionErr
		case r.sessionRows != nil:
			names := make([]string, 0, 11)
			if len(r.sessionRows) > 0 {
				for i := range r.sessionRows[0] {
					names = append(names, "c"+strconv.Itoa(i))
				}
			}
			return sourceRows(sink, names, r.sessionRows)
		}
		src := r.src
		if src == nil {
			src = stockSource()
		}
		return sourceRows(sink, []string{"tz", "mode", "lim", "lc", "div", "ain", "big", "cs", "csconn", "coll", "probe"}, [][]any{src.sessionRow(stmt)})
	}
	if stmt == copyHintReadsMayWriteSQL {
		r.writerProbes++
		if r.writerErr != nil {
			return nil, r.writerErr
		}
		return sourceRows(sink, []string{"writers"}, [][]any{{[]byte(r.writerAnswer)}})
	}
	if stmt == clockProbeSQL {
		r.clockProbes++
		if r.clockAnswer != nil {
			rows, err := r.clockAnswer()
			if err != nil {
				return nil, err
			}
			return sourceRows(sink, []string{"lag", "ts"}, rows)
		}
		now := float64(time.Now().UnixMicro())/1e6 + r.clockOff
		lag, ts := 0.0, now
		if r.clockFrozenAt != 0 {
			lag, ts = r.clockFrozenAt-now, r.clockFrozenAt
		}
		return sourceRows(sink, []string{"lag", "ts"}, [][]any{{[]byte(strconv.FormatFloat(lag, 'f', 6, 64)), []byte(strconv.FormatFloat(ts, 'f', 6, 64))}})
	}
	r.forwarded = append(r.forwarded, stmt)
	if r.forwardErr != nil {
		return nil, r.forwardErr
	}
	if r.answer != nil {
		if res, err, ok := r.answer(stmt, sink); ok {
			return res, err
		}
	}
	if r.onForward != nil {
		r.onForward(stmt)
	}
	if r.forwardOK {
		return &mysql.Result{Status: r.answerStatus(), AffectedRows: 1}, nil
	}
	rs, err := mysql.BuildSimpleTextResultset([]string{"side"}, [][]any{{"mysql"}})
	if err != nil {
		return nil, err
	}
	return &mysql.Result{Status: r.answerStatus(), Resultset: rs}, nil
}

func (r *fakeRouter) UseDB(_ context.Context, db string) error {
	r.useDBs = append(r.useDBs, db)
	return r.useDBErr
}
func (r *fakeRouter) InTransaction() bool { return r.inTxn }
func (r *fakeRouter) Close()              { r.closed++ }

func routingHandler(t *testing.T, r *fakeRouter, f *fakeFreeSQL, maxAge time.Duration) *Handler {
	t.Helper()
	h := NewHandler(nil, nil)
	h.BindFreeSQL(f)
	h.BindRouter(r, RouterConfig{MaxCopyAge: maxAge})
	return h
}

func firstCell(t *testing.T, res *mysql.Result) string {
	t.Helper()
	if res == nil || res.Resultset == nil {
		t.Fatal("no resultset")
	}
	return textRows(t, res.Resultset)[0][0]
}

// The ladder, one rung per case: everything that is not an expensive SELECT
// on a fresh copy is MySQL's.
func TestRouter_forwardsEverythingButExpensiveSelects(t *testing.T) {
	fresh := time.Now().Add(-10 * time.Second)
	cases := []struct {
		name       string
		stmt       string
		router     fakeRouter
		copyAge    time.Time
		maxAge     time.Duration
		wantSide   string
		wantNoEXPL bool // the plan was never asked for (freshness is checked AFTER the plan)
	}{
		{"not a select", "SHOW TABLES", fakeRouter{toCopy: true}, fresh, time.Minute, "mysql", true},
		{"a write", "UPDATE t SET a = 1", fakeRouter{toCopy: true}, fresh, time.Minute, "mysql", true},
		{"handshake noise", "SELECT @@version_comment LIMIT 1", fakeRouter{toCopy: true}, fresh, time.Minute, "mysql", true},
		{"vetoed", "SELECT CURTIME()", fakeRouter{toCopy: true}, fresh, time.Minute, "mysql", true},
		{"in transaction", "SELECT count(*) FROM t", fakeRouter{toCopy: true, inTxn: true}, fresh, time.Minute, "mysql", true},
		{"copy age unknown", "SELECT count(*) FROM t", fakeRouter{toCopy: true}, time.Time{}, time.Minute, "mysql", false},
		{"copy too old", "SELECT count(*) FROM t", fakeRouter{toCopy: true}, time.Now().Add(-time.Hour), time.Minute, "mysql", false},
		{"routing off", "SELECT count(*) FROM t", fakeRouter{toCopy: true}, fresh, 0, "mysql", true},
		{"cheap plan", "SELECT * FROM t WHERE id = 1", fakeRouter{toCopy: false, reason: "cheap"}, fresh, time.Minute, "mysql", false},
		{"explain failed", "SELECT * FROM t WHERE id = 1", fakeRouter{decideErr: errors.New("boom")}, fresh, time.Minute, "mysql", false},
		{"expensive plan", "SELECT status, count(*) FROM t GROUP BY status", fakeRouter{toCopy: true, reason: "plan cost 20146 >= 10000"}, fresh, time.Minute, "copy", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.router
			f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: tc.copyAge}
			h := routingHandler(t, &r, f, tc.maxAge)
			res, err := h.HandleQuery(tc.stmt)
			if err != nil {
				t.Fatalf("HandleQuery: %v", err)
			}
			if got := firstCell(t, res); got != tc.wantSide {
				t.Errorf("answered by %s, want %s", got, tc.wantSide)
			}
			if tc.wantNoEXPL && len(r.explained) != 0 {
				t.Errorf("EXPLAIN ran (%v) on a statement decided before the plan", r.explained)
			}
			if tc.wantSide == "mysql" && (len(r.forwarded) != 1 || r.forwarded[0] != tc.stmt) {
				t.Errorf("forwarded = %v, want the statement verbatim", r.forwarded)
			}
			if tc.wantSide == "copy" && f.calls != 1 {
				t.Errorf("copy ran %d times, want 1", f.calls)
			}
		})
	}
}

// The copy refusing is a fallback, not an error: MySQL runs the statement and
// the client never sees the copy's error.
func TestRouter_copyRefusalFallsBackToMySQL(t *testing.T) {
	r := &fakeRouter{toCopy: true, reason: "expensive"}
	f := &fakeFreeSQL{err: errors.New("Binder Error: function group_concat does not exist"), updatedAt: time.Now()}
	h := routingHandler(t, r, f, time.Minute)
	res, err := h.HandleQuery("SELECT a, count(*) FROM t GROUP BY a")
	if err != nil {
		t.Fatalf("the copy's error reached the client: %v", err)
	}
	if firstCell(t, res) != "mysql" {
		t.Error("the refused statement was not forwarded")
	}
	if f.calls != 1 || len(r.forwarded) != 1 {
		t.Errorf("copy calls %d, forwarded %d; want 1 and 1", f.calls, len(r.forwarded))
	}
}

// The copy gets the statement exactly as the client wrote it, backticks
// included: nothing is translated on the way, and what the copy then refuses
// goes to MySQL. Both USE paths reach the router.
func TestRouter_sendsTheCopyRewrittenNamesAndFollowsUSE(t *testing.T) {
	r := &fakeRouter{toCopy: true, reason: "expensive"}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	h := routingHandler(t, r, f, time.Minute)
	if err := h.UseDB("shop"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.HandleQuery("USE `shop2`"); err != nil {
		t.Fatal(err)
	}
	if strings.Join(r.useDBs, ",") != "shop,shop2" {
		t.Errorf("router saw USE %v, want shop then shop2", r.useDBs)
	}
	if _, err := h.HandleQuery("SELECT `status`, count(*) FROM `orders` GROUP BY `status`"); err != nil {
		t.Fatal(err)
	}
	// One of the two things translated for the copy: backtick-quoted names
	// (#2081).
	if want := `SELECT "status", count(*) FROM "orders" GROUP BY "status"`; f.gotStmt != want {
		t.Errorf("copy got %q, want the client's text with its names in double quotes %q", f.gotStmt, want)
	}
	// The other: STRAIGHT_JOIN, written as the join it means. EXPLAIN on
	// MySQL still reads the client's text.
	const sj = "SELECT count(*) FROM `orders` STRAIGHT_JOIN `items` WHERE `orders`.`id` = `items`.`order_id`"
	if _, err := h.HandleQuery(sj); err != nil {
		t.Fatal(err)
	}
	if want := `SELECT count(*) FROM "orders" CROSS JOIN "items" WHERE "orders"."id" = "items"."order_id"`; f.gotStmt != want {
		t.Errorf("copy got %q, want %q", f.gotStmt, want)
	}
	if r.explained[len(r.explained)-1] != sj {
		t.Errorf("EXPLAIN did not get the client's text: %q", r.explained[len(r.explained)-1])
	}
	if f.gotSchema != "shop2" {
		t.Errorf("copy schema = %q, want shop2", f.gotSchema)
	}
	if r.explained[0] != "SELECT `status`, count(*) FROM `orders` GROUP BY `status`" {
		t.Errorf("EXPLAIN did not get the client's text: %q", r.explained[0])
	}
	h.Close()
	if r.closed != 1 {
		t.Errorf("Close closed the router %d times, want 1", r.closed)
	}
	// Close on a handler with no router is a no-op.
	NewHandler(nil, nil).Close()
}

// Backtick-quoted names under routing (#2081): the copy gets them in double
// quotes and every other byte as written; MySQL always gets the client's
// text; a name the rewrite will not guess is a veto, so the copy is not
// tried and no failed attempt is paid.
func TestRouter_backtickNames(t *testing.T) {
	type obs struct {
		side   RouteSide
		reason RouteReason
	}
	newH := func(toCopy bool) (*Handler, *fakeRouter, *fakeFreeSQL, *[]obs) {
		r := &fakeRouter{toCopy: toCopy, reason: "expensive"}
		f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
		h := NewHandler(nil, nil)
		h.BindFreeSQL(f)
		var seen []obs
		h.BindRouter(r, RouterConfig{MaxCopyAge: time.Minute, Observe: func(side RouteSide, reason RouteReason) {
			seen = append(seen, obs{side, reason})
		}})
		return h, r, f, &seen
	}

	const stmt = "SELECT `o`.`id` AS `the id` FROM `shop`.`orders` `o` WHERE `o`.`note` = 'a `b` c' /* `d` */ ORDER BY `o`.`id` LIMIT 20"
	h, r, f, seen := newH(true)
	res, err := h.HandleQuery(stmt)
	if err != nil {
		t.Fatal(err)
	}
	if got := firstCell(t, res); got != "copy" {
		t.Fatalf("answered by %s, want the copy", got)
	}
	if want := "SELECT \"o\".\"id\" AS \"the id\" FROM \"shop\".\"orders\" \"o\" WHERE \"o\".\"note\" = 'a `b` c' /* `d` */ ORDER BY \"o\".\"id\" LIMIT 20"; f.gotStmt != want {
		t.Errorf("copy got\n %q\nwant\n %q", f.gotStmt, want)
	}
	if len(r.explained) != 1 || r.explained[0] != stmt {
		t.Errorf("EXPLAIN got %q, want the client's text", r.explained)
	}
	if len(*seen) != 1 || (*seen)[0] != (obs{RouteCopy, RouteReasonExpensivePlan}) {
		t.Errorf("observed %v, want one copy/expensive_plan", *seen)
	}

	// A cheap plan: MySQL gets the client's bytes, backticks and all.
	h, r, f, _ = newH(false)
	if _, err := h.HandleQuery(stmt); err != nil {
		t.Fatal(err)
	}
	if len(r.forwarded) != 1 || r.forwarded[0] != stmt || f.calls != 0 {
		t.Errorf("forwarded %q with %d copy calls, want the client's text and no copy call", r.forwarded, f.calls)
	}

	// What the rewrite refuses stays on MySQL without trying the copy.
	for _, refused := range []string{
		"SELECT `a``b` FROM `t`",
		"SELECT `a` AS `x\"y` FROM `t`",
		"SELECT `a` AS `` FROM `t`",
		"SELECT `sum`(`a`) FROM `t`",
		"SELECT U&`a` FROM `t`",
		"SELECT `a` FROM `t` /* x /* y */ WHERE `a` = 1 -- */",
		"SELECT `a` FROM `t` WHERE `b` = \"x\"",
		"SELECT `a` FROM `t` WHERE `b` = 'x\\'y'",
		"SELECT `a` FROM `information_schema`.`tables`",
	} {
		h, r, f, seen = newH(true)
		res, err := h.HandleQuery(refused)
		if err != nil {
			t.Fatalf("%q: %v", refused, err)
		}
		if got := firstCell(t, res); got != "mysql" || f.calls != 0 || len(r.explained) != 0 {
			t.Errorf("%q: answered by %s, %d copy calls, %d EXPLAINs; want mysql, 0, 0", refused, got, f.calls, len(r.explained))
		}
		if len(r.forwarded) != 1 || r.forwarded[0] != refused {
			t.Errorf("%q: MySQL got %q, want the client's text", refused, r.forwarded)
		}
		if len(*seen) != 1 || (*seen)[0] != (obs{RouteMySQL, RouteReasonVeto}) {
			t.Errorf("%q: observed %v, want one mysql/veto", refused, *seen)
		}
	}
}

// Without routing the port reads MySQL's names too (plainport_names_test.go
// has the edge cases): backtick-quoted names reach the copy in double quotes.
func TestRouter_unboundPortRewritesNames(t *testing.T) {
	f := &fakeFreeSQL{res: oneCell("x", "INTEGER", json.Number("1"))}
	h := NewHandler(nil, nil)
	h.BindFreeSQL(f)
	const stmt = "SELECT `x` FROM `t` WHERE id = 1"
	if _, err := h.HandleQuery(stmt); err != nil {
		t.Fatal(err)
	}
	if want := `SELECT "x" FROM "t" WHERE id = 1`; f.gotStmt != want {
		t.Errorf("copy got %q, want %q", f.gotStmt, want)
	}
}

// Without a router nothing changes: the copy answers, as since #2025.
func TestRouter_unboundKeepsTheCopyPath(t *testing.T) {
	f := &fakeFreeSQL{res: oneCell("x", "INTEGER", json.Number("1"))}
	h := NewHandler(nil, nil)
	h.BindFreeSQL(f)
	if _, err := h.HandleQuery("SELECT x FROM t WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if f.calls != 1 {
		t.Errorf("copy calls = %d, want 1", f.calls)
	}
}

// The copy cutting a result at the cap is a refusal under routing: MySQL
// answers whole, and the client never sees a warning-counted partial result.
func TestRouter_truncatedCopyResultFallsBackToMySQL(t *testing.T) {
	for name, res := range map[string]sqlsandbox.Result{
		"rows":  {Columns: oneCell("side", "VARCHAR", "copy").Columns, Rows: oneCell("side", "VARCHAR", "copy").Rows, Truncated: true},
		"cells": {Columns: oneCell("side", "VARCHAR", "copy").Columns, Rows: oneCell("side", "VARCHAR", "copy").Rows, TruncatedCells: 1},
	} {
		r := &fakeRouter{toCopy: true, reason: "expensive"}
		f := &fakeFreeSQL{res: res, updatedAt: time.Now()}
		h := routingHandler(t, r, f, time.Minute)
		out, err := h.HandleQuery("SELECT a, count(*) FROM t GROUP BY a")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if firstCell(t, out) != "mysql" || len(r.forwarded) != 1 {
			t.Errorf("%s: cut copy result was served (forwarded %d)", name, len(r.forwarded))
		}
		if out.Warnings != 0 {
			t.Errorf("%s: the copy's truncation warning leaked onto MySQL's result", name)
		}
	}
}

// SHOW WARNINGS follows the side that answered the last statement: the
// copy's after a copy-served one (MySQL's would be the EXPLAIN's note), and
// MySQL's after a forwarded one.
func TestRouter_showWarningsFollowsTheLastSide(t *testing.T) {
	r := &fakeRouter{toCopy: true, reason: "expensive"}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	h := routingHandler(t, r, f, time.Minute)
	if _, err := h.HandleQuery("SELECT a, count(*) FROM t GROUP BY a"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.HandleQuery("SHOW WARNINGS"); err != nil {
		t.Fatal(err)
	}
	if len(r.forwarded) != 0 {
		t.Errorf("SHOW WARNINGS after a copy-served statement went to MySQL: %v", r.forwarded)
	}
	r.toCopy = false
	if _, err := h.HandleQuery("SELECT * FROM t WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.HandleQuery("SHOW WARNINGS"); err != nil {
		t.Fatal(err)
	}
	if n := len(r.forwarded); n == 0 || r.forwarded[n-1] != "SHOW WARNINGS" {
		t.Errorf("SHOW WARNINGS after a forwarded statement stayed local: %v", r.forwarded)
	}
}

// A USE that MySQL refuses changes nothing: the copy and MySQL stay on the
// same schema.
func TestRouter_refusedUSEKeepsTheSchema(t *testing.T) {
	r := &fakeRouter{useDBErr: mysql.NewError(mysql.ER_BAD_DB_ERROR, "Unknown database 'nope'")}
	f := &fakeFreeSQL{res: oneCell("x", "INTEGER", json.Number("1"))}
	h := routingHandler(t, r, f, time.Minute)
	r.useDBErr = nil
	if err := h.UseDB("shop"); err != nil {
		t.Fatal(err)
	}
	r.useDBErr = mysql.NewError(mysql.ER_BAD_DB_ERROR, "Unknown database 'nope'")
	if err := h.UseDB("nope"); err == nil {
		t.Fatal("USE nope: MySQL's refusal did not reach the client")
	}
	h.mu.Lock()
	db := h.db
	h.mu.Unlock()
	if db != "shop" {
		t.Errorf("after a refused USE the schema is %q, want shop", db)
	}
}

// Freshness is checked only for a statement the plan sends to the copy: a
// cheap read never pays the snapshot listing.
func TestRouter_freshnessOnlyAfterThePlan(t *testing.T) {
	r := &fakeRouter{toCopy: false, reason: "cheap"}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	h := routingHandler(t, r, f, time.Minute)
	if _, err := h.HandleQuery("SELECT * FROM t WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if f.ageCalls != 0 {
		t.Errorf("CopyUpdatedAt called %d times for a cheap plan, want 0", f.ageCalls)
	}
	r.toCopy = true
	if _, err := h.HandleQuery("SELECT a, count(*) FROM t GROUP BY a"); err != nil {
		t.Fatal(err)
	}
	if f.ageCalls != 1 {
		t.Errorf("CopyUpdatedAt called %d times for an expensive plan, want 1", f.ageCalls)
	}
}
