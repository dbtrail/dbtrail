package shim

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// hintRig is a routed connection whose decisions and answers are kept in
// the order they were told.
type hintRig struct {
	h    *Handler
	r    *fakeRouter
	f    *fakeFreeSQL
	told []string // "observe:side/reason" and "answered:side/reason"
	// stmts is the statement each Answered was told.
	stmts []string
}

func newHintRig(t *testing.T, r *fakeRouter, f *fakeFreeSQL, cfg RouterConfig) *hintRig {
	t.Helper()
	rig := &hintRig{r: r, f: f}
	cfg.Observe = func(side RouteSide, reason RouteReason) {
		rig.told = append(rig.told, "observe:"+string(side)+"/"+string(reason))
	}
	cfg.Answered = func(side RouteSide, reason RouteReason, stmt string, _ time.Duration, failed, _ bool) {
		rig.stmts = append(rig.stmts, stmt)
		s := "answered:" + string(side) + "/" + string(reason)
		if failed {
			s += "/failed"
		}
		rig.told = append(rig.told, s)
	}
	rig.h = NewHandler(nil, nil)
	rig.h.BindFreeSQL(f)
	rig.h.BindRouter(r, cfg)
	return rig
}

// aloneHandler is a connection the copy answers alone (<server>@copy):
// no router.
func aloneHandler(f *fakeFreeSQL) *Handler {
	h := NewHandler(nil, nil)
	h.BindFreeSQL(f)
	return h
}

const hintedCheap = "SELECT /*+ DBTRAIL_COPY */ `status` FROM `orders` WHERE id = 1"

// With the hint, a statement whose plan is cheap, which the router sends to
// MySQL, is answered by the copy: no EXPLAIN, nothing forwarded, counted
// under copy_hint, answered before observed. Without it, as today.
func TestCopyHint_cheapStatementToTheCopy_3436(t *testing.T) {
	r := &fakeRouter{toCopy: false, reason: "cheap"}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
	res, err := rig.h.HandleQuery(hintedCheap)
	if err != nil {
		t.Fatal(err)
	}
	if got := firstCell(t, res); got != "copy" {
		t.Fatalf("answered by %s, want the copy", got)
	}
	if len(r.explained) != 0 || len(r.forwarded) != 0 {
		t.Errorf("MySQL was asked: EXPLAIN %q, forwarded %q", r.explained, r.forwarded)
	}
	// The copy gets the statement without the hint, read as a connection
	// the copy answers alone reads it: its names in double quotes.
	if want := `SELECT "status" FROM "orders" WHERE id = 1`; f.gotStmt != want {
		t.Errorf("the copy got %q, want %q", f.gotStmt, want)
	}
	if want := []string{"answered:copy/copy_hint", "observe:copy/copy_hint"}; !reflect.DeepEqual(rig.told, want) {
		t.Errorf("told %q, want %q", rig.told, want)
	}
	// As on a connection the copy answers alone: no shape-picked join
	// order, no strict star, no implied filters.
	if f.gotSess.StrictStar || f.gotSess.JoinOrderByShape || f.gotSess.ImpliedInFilters || f.gotSess.HeavyOnCopy {
		t.Errorf("the copy ran under the routed session's switches: %+v", f.gotSess)
	}
	if rig.h.copyAlone {
		t.Error("copyAlone was left set after the statement")
	}

	// Without the hint: MySQL, as today.
	rig.told = nil
	res, err = rig.h.HandleQuery("SELECT `status` FROM `orders` WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	if got := firstCell(t, res); got != "mysql" || len(r.explained) != 1 || len(r.forwarded) != 1 {
		t.Errorf("without the hint: answered by %s, %d EXPLAIN, %d forwarded; want mysql, 1, 1", got, len(r.explained), len(r.forwarded))
	}
	if want := []string{"observe:mysql/cheap_plan", "answered:mysql/cheap_plan"}; !reflect.DeepEqual(rig.told, want) {
		t.Errorf("without the hint: told %q, want %q", rig.told, want)
	}
}

// A statement the copy cannot run gets the error a <server>@copy connection
// gets for it, and MySQL gets nothing: not the statement, not an EXPLAIN.
// The copy is sent what that connection sends it.
func TestCopyHint_sameAsCopyAlone_3436(t *testing.T) {
	cases := []struct {
		name string
		stmt string // without the hint; written in after SELECT
		err  error  // the copy's answer
	}{
		{"a table the copy lacks", "SELECT a FROM only_live", &sqlsandbox.QueryError{Message: "Catalog Error: Table with name only_live does not exist!"}},
		{"backticks and LIMIT offset, count", "SELECT `a` FROM `t` LIMIT 5, 10", nil},
		{"DATE_FORMAT", "SELECT DATE_FORMAT(d, '%Y-%m') AS m, COUNT(*) FROM t GROUP BY m", nil},
		{"a construct the copy answers otherwise", "SELECT 0x41 FROM t", nil},
		{"MySQL's executable comment", "SELECT /*!50000 a */ FROM t", nil},
		{"the server's lag limit", "SELECT a, count(*) FROM t GROUP BY a", &sqlsandbox.BehindSourceError{Reason: "the copy is 900 seconds behind the source, more than this server's limit of 60 seconds"}},
		{"the copy busy", "SELECT a, count(*) FROM t GROUP BY a", sqlsandbox.ErrBusy},
		{"the copy stopped it", "SELECT a, count(*) FROM t GROUP BY a", &sqlsandbox.TimeoutError{Limit: 30 * time.Second}},
		{"a value it declines", "SELECT a FROM t", &sqlsandbox.ColumnsDifferError{Reason: "UNIX_TIMESTAMP of a value the copy does not answer exactly"}},
		{"a worker failure", "SELECT a FROM t", &sqlsandbox.WorkerError{Err: errors.New("/var/lib/x: broken")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hinted := strings.Replace(tc.stmt, "SELECT ", "SELECT /*+ DBTRAIL_COPY */ ", 1)
			alone := &fakeFreeSQL{res: oneCell("a", "INTEGER", 1), err: tc.err}
			wantRes, wantErr := aloneHandler(alone).HandleQuery(tc.stmt)

			r := &fakeRouter{toCopy: true, reason: "expensive"}
			f := &fakeFreeSQL{res: oneCell("a", "INTEGER", 1), err: tc.err, updatedAt: time.Now()}
			rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
			gotRes, gotErr := rig.h.HandleQuery(hinted)

			if f.gotStmt != alone.gotStmt || f.calls != alone.calls {
				t.Errorf("the copy got %q (%d calls), the @copy connection sends %q (%d calls)", f.gotStmt, f.calls, alone.gotStmt, alone.calls)
			}
			if !sameError(gotErr, wantErr) {
				t.Errorf("error %v, want what @copy gets: %v", gotErr, wantErr)
			}
			if (gotRes == nil) != (wantRes == nil) {
				t.Errorf("result %v, want %v", gotRes, wantRes)
			}
			if len(r.explained) != 0 || len(r.forwarded) != 0 || len(r.prepared) != 0 {
				t.Errorf("MySQL was asked: EXPLAIN %q, forwarded %q, prepared %d", r.explained, r.forwarded, len(r.prepared))
			}
			want := "observe:copy/copy_hint"
			if wantErr != nil {
				want = "observe:refused/copy_hint"
			}
			if n := len(rig.told); n == 0 || rig.told[n-1] != want {
				t.Errorf("told %q, want it to end with %s", rig.told, want)
			}
		})
	}
}

// sameError: both nil, or the same wire error (code, state, message), or
// the same text for an error that is not one.
func sameError(a, b error) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	var ma, mb *mysql.MyError
	if errors.As(a, &ma) != errors.As(b, &mb) {
		return false
	}
	if ma != nil {
		return ma.Code == mb.Code && ma.State == mb.State && ma.Message == mb.Message
	}
	return a.Error() == b.Error()
}

// The maximum copy age, on a connection that has one: too old and not
// vouched for, or of unknown age, is refused, never forwarded. Within it, or
// with no maximum (AnyCopyAge), the copy answers.
func TestCopyHint_maxCopyAge_3436(t *testing.T) {
	cases := []struct {
		name      string
		updatedAt time.Time
		cfg       RouterConfig
		unchanged bool
		wantSide  string
		wantInErr string
		wantAge   int
	}{
		{"fresh", time.Now(), RouterConfig{MaxCopyAge: time.Minute}, false, "copy", "", 1},
		{"too old, tables changed", time.Now().Add(-time.Hour), RouterConfig{MaxCopyAge: time.Minute}, false, "", "old, max 1m0s, and shop.orders changed since its snapshot", 1},
		{"too old, tables unchanged", time.Now().Add(-time.Hour), RouterConfig{MaxCopyAge: time.Minute}, true, "copy", "", 1},
		{"age unknown", time.Time{}, RouterConfig{MaxCopyAge: time.Minute}, false, "", "the copy's age is unknown", 1},
		{"no maximum copy age", time.Time{}, RouterConfig{AnyCopyAge: true}, false, "copy", "", 0},
		{"routing to the copy off", time.Now(), RouterConfig{}, false, "", "no maximum copy age", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &fakeRouter{toCopy: true}
			f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: tc.updatedAt, unchanged: tc.unchanged}
			rig := newHintRig(t, r, f, tc.cfg)
			res, err := rig.h.HandleQuery("SELECT /*+ DBTRAIL_COPY */ status, count(*) FROM t GROUP BY status")
			if tc.wantSide != "" {
				if err != nil {
					t.Fatal(err)
				}
				if got := firstCell(t, res); got != tc.wantSide {
					t.Errorf("answered by %s", got)
				}
			} else {
				var me *mysql.MyError
				if !errors.As(err, &me) || me.Code != mysql.ER_NOT_SUPPORTED_YET || !strings.Contains(me.Message, tc.wantInErr) ||
					!strings.HasSuffix(me.Message, "The statement was not sent to MySQL.") {
					t.Errorf("error %v, want 1235 saying %q", err, tc.wantInErr)
				}
			}
			if f.ageCalls != tc.wantAge {
				t.Errorf("the copy's age was asked %d times, want %d", f.ageCalls, tc.wantAge)
			}
			if len(r.explained) != 0 || len(r.forwarded) != 0 {
				t.Errorf("MySQL was asked: EXPLAIN %q, forwarded %q", r.explained, r.forwarded)
			}
		})
	}
}

// The copy answers under the session the client has on MySQL: a setting it
// does not reproduce refuses the statement and names it; a session that
// cannot be read refuses it; a lost one answers 2006; a source that never
// let the connection in holds no session, and the copy answers.
func TestCopyHint_session_3436(t *testing.T) {
	lost := mysql.NewError(readrouter.CodeUpstreamLost, "the connection to the source was lost (gone away)")
	cases := []struct {
		name      string
		set       func(r *fakeRouter)
		wantSide  string
		wantInErr string
		wantCode  uint16
	}{
		{"a stock session", func(*fakeRouter) {}, "copy", "", 0},
		{"a setting the copy does not reproduce", func(r *fakeRouter) { r.src = stockSource(); r.src.lc = "es_ES" }, "",
			"the session on MySQL holds a setting the copy does not reproduce: lc_time_names = es_ES", mysql.ER_NOT_SUPPORTED_YET},
		{"the session not read", func(r *fakeRouter) { r.sessionErr = mysql.NewError(mysql.ER_UNKNOWN_ERROR, "no") }, "",
			"the session's settings on MySQL could not be read", mysql.ER_NOT_SUPPORTED_YET},
		{"the session lost", func(r *fakeRouter) { r.sessionErr = lost; r.lostErr = lost }, "", "gone away", readrouter.CodeUpstreamLost},
		{"never let in", func(r *fakeRouter) { r.sessionErr = lost }, "copy", "", 0},
		// One that changed nothing: TestCopyHint_transaction_3436 has the
		// rest.
		{"inside a transaction", func(r *fakeRouter) { r.inTxn = true }, "copy", "", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &fakeRouter{toCopy: true}
			tc.set(r)
			f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
			rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
			res, err := rig.h.HandleQuery("SELECT /*+ DBTRAIL_COPY */ status FROM t WHERE id = 1")
			if r.readBacks != 1 {
				t.Errorf("the session was read %d times, want 1", r.readBacks)
			}
			if len(r.explained) != 0 || len(r.forwarded) != 0 {
				t.Errorf("MySQL was asked: EXPLAIN %q, forwarded %q", r.explained, r.forwarded)
			}
			if tc.wantSide != "" {
				if err != nil {
					t.Fatal(err)
				}
				if got := firstCell(t, res); got != tc.wantSide {
					t.Errorf("answered by %s", got)
				}
				return
			}
			var me *mysql.MyError
			if !errors.As(err, &me) || me.Code != tc.wantCode || !strings.Contains(me.Message, tc.wantInErr) {
				t.Errorf("error %v, want %d saying %q", err, tc.wantCode, tc.wantInErr)
			}
			if f.calls != 0 {
				t.Errorf("the copy was asked %d times", f.calls)
			}
			if want := []string{"observe:refused/copy_hint"}; !reflect.DeepEqual(rig.told, want) {
				t.Errorf("told %q, want %q", rig.told, want)
			}
		})
	}
}

// A hint comment that also holds time travel's hint is refused on any
// connection: neither of the two is dropped silently.
func TestCopyHint_withTimeTravelsHint_3436(t *testing.T) {
	const stmt = "SELECT /*+ DBTRAIL_COPY DBTRAIL_AT='2026-01-01 00:00:00' */ * FROM t WHERE id = 1"
	r := &fakeRouter{toCopy: true}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
	alone := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy")}
	for name, h := range map[string]*Handler{"routed": rig.h, "alone": aloneHandler(alone)} {
		_, err := h.HandleQuery(stmt)
		var me *mysql.MyError
		if !errors.As(err, &me) || me.Code != mysql.ER_NOT_SUPPORTED_YET || !strings.Contains(me.Message, "DBTRAIL_AT") {
			t.Errorf("%s: %v, want a 1235 naming DBTRAIL_AT", name, err)
		}
	}
	if f.calls+alone.calls != 0 || len(r.forwarded)+len(r.explained)+r.readBacks != 0 {
		t.Errorf("something was asked: copy %d+%d, MySQL %q %q %d", f.calls, alone.calls, r.forwarded, r.explained, r.readBacks)
	}
}

// What does not carry the hint is routed as today.
func TestCopyHint_notAHint_3436(t *testing.T) {
	for _, stmt := range []string{
		"SELECT '/*+ DBTRAIL_COPY */' FROM t WHERE id = 1",
		"SELECT /* DBTRAIL_COPY */ a FROM t WHERE id = 1",
		"SELECT /* COPY */ a FROM t WHERE id = 1",
		"SELECT /*+ COPY */ a FROM t WHERE id = 1",
		"SELECT a FROM (SELECT /*+ DBTRAIL_COPY */ a FROM t) d WHERE id = 1",
	} {
		r := &fakeRouter{toCopy: false, reason: "cheap"}
		f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
		rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
		res, err := rig.h.HandleQuery(stmt)
		if err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
		if got := firstCell(t, res); got != "mysql" || f.calls != 0 {
			t.Errorf("%s: answered by %s, %d copy calls; want MySQL as today", stmt, got, f.calls)
		}
		if len(r.forwarded) != 1 || r.forwarded[0] != stmt {
			t.Errorf("%s: forwarded %q, want the client's text", stmt, r.forwarded)
		}
	}
}

// On a connection the copy answers alone the hint's comment is taken out,
// so the statement reads as it does without it (its backticks rewritten).
func TestCopyHint_aloneTakesTheCommentOut_3436(t *testing.T) {
	with := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy")}
	without := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy")}
	if _, err := aloneHandler(with).HandleQuery(hintedCheap); err != nil {
		t.Fatal(err)
	}
	if _, err := aloneHandler(without).HandleQuery("SELECT `status` FROM `orders` WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if with.gotStmt != without.gotStmt || !strings.Contains(with.gotStmt, `"orders"`) {
		t.Errorf("with the hint the copy got %q, without it %q", with.gotStmt, without.gotStmt)
	}
}

// SHOW WARNINGS after a statement the copy answered for its hint is the
// port's, not forwarded; the note, on a terminal's connection, says the copy
// answered.
func TestCopyHint_warningsAndNote_3436(t *testing.T) {
	r := &fakeRouter{toCopy: false, reason: "cheap"}
	f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}}
	h, conn := notedRouting(t, r, f, true)
	// A statement MySQL answers first, so SHOW WARNINGS would go there if
	// the hinted one were taken for MySQL's.
	if _, err := h.HandleQuery(cheapStmt); err != nil {
		t.Fatal(err)
	}
	res, err := h.HandleQuery("SELECT /*+ DBTRAIL_COPY */ status FROM t WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	if got := firstCell(t, res); got != "copy" {
		t.Fatalf("answered by %s", got)
	}
	h.ReleaseResult()
	if conn.warnings != 1 {
		t.Errorf("count %d, want the note's 1", conn.warnings)
	}
	sw, err := h.HandleQuery("SHOW WARNINGS")
	if err != nil {
		t.Fatal(err)
	}
	if got := warningRows(t, sw); !reflect.DeepEqual(got, []string{"Note|1105|answered by the copy"}) {
		t.Errorf("SHOW WARNINGS %q", got)
	}
	if len(r.forwarded) != 1 || r.forwarded[0] != cheapStmt {
		t.Errorf("forwarded %q, want the first statement alone", r.forwarded)
	}
	// After a refusal, nothing of MySQL's either.
	f.err = &sqlsandbox.QueryError{Message: "Catalog Error: no such table"}
	if _, err := h.HandleQuery("SELECT /*+ DBTRAIL_COPY */ status FROM t WHERE id = 1"); err == nil {
		t.Fatal("no error")
	}
	if _, err := h.HandleQuery("SHOW WARNINGS"); err != nil {
		t.Fatal(err)
	}
	if len(r.forwarded) != 1 {
		t.Errorf("SHOW WARNINGS after a refused hinted statement went to MySQL: %q", r.forwarded)
	}
}

// A prepared statement with the hint is a template, as on a connection the
// copy answers alone: never prepared on the source, and each execution runs
// on the copy with its arguments written in.
func TestCopyHint_prepared_3436(t *testing.T) {
	r := &fakeRouter{toCopy: false, reason: "cheap"}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
	const q = "SELECT /*+ DBTRAIL_COPY */ `status` FROM `orders` WHERE id = ? AND note = ?"
	params, _, stmt, err := rig.h.HandleStmtPrepare(q)
	if err != nil {
		t.Fatal(err)
	}
	if params != 2 || len(r.prepared) != 0 {
		t.Fatalf("%d params, %d prepared on the source; want 2 and none", params, len(r.prepared))
	}
	res, err := rig.h.HandleStmtExecute(stmt, "", []any{int64(7), []byte("it's")})
	if err != nil {
		t.Fatal(err)
	}
	if res == nil || res.Resultset == nil {
		t.Fatal("no resultset")
	}
	// What a <server>@copy connection sends the copy for the same
	// statement without the hint, with the same arguments.
	alone := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy")}
	ah := aloneHandler(alone)
	_, _, ast, err := ah.HandleStmtPrepare("SELECT `status` FROM `orders` WHERE id = ? AND note = ?")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ah.HandleStmtExecute(ast, "", []any{int64(7), []byte("it's")}); err != nil {
		t.Fatal(err)
	}
	if f.gotStmt != alone.gotStmt || !strings.Contains(f.gotStmt, `"orders"`) || !strings.Contains(f.gotStmt, `'it''s'`) {
		t.Errorf("the copy got %q, the @copy connection sends %q", f.gotStmt, alone.gotStmt)
	}
	if len(r.explained) != 0 || len(r.forwarded) != 0 {
		t.Errorf("MySQL was asked: EXPLAIN %q, forwarded %q", r.explained, r.forwarded)
	}
	if want := []string{"answered:copy/copy_hint", "observe:copy/copy_hint"}; !reflect.DeepEqual(rig.told, want) {
		t.Errorf("told %q, want %q", rig.told, want)
	}
	// The answer is recorded under the template, never the values it ran
	// with (#2360).
	if !reflect.DeepEqual(rig.stmts, []string{q}) {
		t.Errorf("answered under %q, want the template %q", rig.stmts, q)
	}
	// Without the hint the statement is prepared on the source, as today.
	if _, _, _, err := rig.h.HandleStmtPrepare("SELECT status FROM orders WHERE id = ?"); err != nil {
		t.Fatal(err)
	}
	if len(r.prepared) != 1 {
		t.Errorf("without the hint: %d prepared on the source, want 1", len(r.prepared))
	}
}

// A template whose placeholders MySQL and the copy read in different places
// is refused at PREPARE, and nothing is prepared on the source.
func TestCopyHint_preparedReadTwoWays_3436(t *testing.T) {
	for _, q := range []string{
		"SELECT /*+ DBTRAIL_COPY */ a FROM t # ?\nWHERE id = ?",
		"SELECT /*+ DBTRAIL_COPY */ a FROM t WHERE b = 'x\\' AND id = ? -- '",
	} {
		r := &fakeRouter{}
		f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
		rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
		_, _, _, err := rig.h.HandleStmtPrepare(q)
		var me *mysql.MyError
		if !errors.As(err, &me) || me.Code != mysql.ER_NOT_SUPPORTED_YET || !strings.Contains(me.Message, "placeholders") {
			t.Errorf("%q: %v, want a 1235 about its placeholders", q, err)
		}
		if len(r.prepared)+len(r.forwarded)+len(r.explained) != 0 {
			t.Errorf("%q: the source was asked", q)
		}
	}
}

// An execution of a hinted template whose text no longer carries the hint
// is refused, and never reaches the routing ladder or MySQL.
func TestCopyHint_executionThatLostTheHint_3436(t *testing.T) {
	r := &fakeRouter{toCopy: false, reason: "cheap"}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	rig := newHintRig(t, r, f, RouterConfig{AnyCopyAge: true})
	st := &preparedStmt{parts: []string{"SELECT a FROM t WHERE id = ", ""}, query: "SELECT /*+ DBTRAIL_COPY */ a FROM t WHERE id = ?", copyHint: true}
	_, err := rig.h.HandleStmtExecute(st, "", []any{int64(1)})
	var me *mysql.MyError
	if !errors.As(err, &me) || me.Code != mysql.ER_WRONG_ARGUMENTS {
		t.Errorf("%v, want 1210", err)
	}
	if f.calls+len(r.forwarded)+len(r.explained)+r.readBacks != 0 {
		t.Errorf("something was asked: copy %d, MySQL %q %q %d", f.calls, r.forwarded, r.explained, r.readBacks)
	}
}
