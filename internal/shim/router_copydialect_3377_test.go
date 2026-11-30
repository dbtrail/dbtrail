package shim

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// #3377: a SELECT written in the copy's SQL reaches MySQL on a routed
// connection and fails there. The error keeps MySQL's code, state and text,
// and says after it why: the call MySQL does not have, and the connection
// that takes the copy's SQL. Everything else MySQL answers passes unchanged.
func TestRouter_copyDialectErrorSaysWhy(t *testing.T) {
	const q04 = "SELECT time_bucket(to_seconds(1800), o.o_entry_d, TIMESTAMP '1970-01-01') AS period_start, " +
		"ROUND(SUM(ol.ol_amount) / NULLIF(COUNT(*), 0), 2) AS v FROM orders o JOIN order_line ol ON ol.ol_o_id = o.o_id GROUP BY 1 ORDER BY 1"
	mysql1525 := &mysql.MyError{Code: 1525, State: "HY000", Message: "Incorrect DATETIME value: '1970-01-01'"}
	cases := []struct {
		name       string
		stmt       string
		router     fakeRouter
		wantCode   uint16
		wantMsg    string // the whole message, when the hint is not expected
		wantHint   string // a piece of the hint, when it is
		wantAnswer bool
	}{
		{name: "tplytics Q04, the plan not read", stmt: q04,
			router:   fakeRouter{decideErr: errors.New("explain: no plan returned"), forwardErr: mysql1525},
			wantCode: 1525, wantHint: "(DBTrail: time_bucket is DuckDB SQL, for the copy."},
		{name: "a cheap plan, MySQL refuses the run", stmt: "SELECT strftime(d, '%Y') FROM t WHERE id = 1",
			router:   fakeRouter{reason: "cheap", forwardErr: &mysql.MyError{Code: 1305, State: "42000", Message: "FUNCTION db.strftime does not exist"}},
			wantCode: 1305, wantHint: "(DBTrail: strftime is DuckDB SQL"},
		{name: "the copy's cast", stmt: "SELECT d::DATE FROM t",
			router:   fakeRouter{decideErr: errors.New("explain: no plan returned"), forwardErr: &mysql.MyError{Code: 1064, State: "42000", Message: "You have an error in your SQL syntax"}},
			wantCode: 1064, wantHint: "(DBTrail: a :: cast is DuckDB SQL"},
		{name: "a statement written for MySQL", stmt: "SELECT TIMESTAMP '1970-01-01' FROM t",
			router:   fakeRouter{decideErr: fmt.Errorf("explain: %w", mysql1525), forwardErr: mysql1525},
			wantCode: 1525, wantMsg: "Incorrect DATETIME value: '1970-01-01'"},
		{name: "a function of the client's own, answered", stmt: "SELECT time_bucket(1, d) FROM t",
			router:     fakeRouter{decideErr: errors.New("explain: 1345")},
			wantAnswer: true},
		{name: "stopped while it ran", stmt: "SELECT time_bucket(1, d) FROM t",
			router:   fakeRouter{reason: "cheap", forwardErr: &mysql.MyError{Code: mysql.ER_QUERY_INTERRUPTED, State: "70100", Message: "Query execution was interrupted"}},
			wantCode: mysql.ER_QUERY_INTERRUPTED, wantMsg: "Query execution was interrupted"},
		{name: "a privilege refused", stmt: "SELECT date_trunc('day', d) FROM secret",
			router:   fakeRouter{decideErr: errors.New("explain: no plan returned"), forwardErr: &mysql.MyError{Code: 1142, State: "42000", Message: "SELECT command denied to user 'fwd'@'%' for table 'secret'"}},
			wantCode: 1142, wantMsg: "SELECT command denied to user 'fwd'@'%' for table 'secret'"},
		{name: "past max_execution_time", stmt: "SELECT time_bucket(1, d) FROM t",
			router:   fakeRouter{reason: "cheap", forwardErr: &mysql.MyError{Code: 3024, State: "HY000", Message: "Query execution was interrupted, maximum statement execution time exceeded"}},
			wantCode: 3024, wantMsg: "Query execution was interrupted, maximum statement execution time exceeded"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.router
			f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
			h := routingHandler(t, &r, f, time.Minute)
			res, err := h.HandleQuery(tc.stmt)
			if tc.wantAnswer {
				if err != nil {
					t.Fatalf("HandleQuery: %v", err)
				}
				if got := firstCell(t, res); got != "mysql" {
					t.Errorf("answered by %s, want mysql", got)
				}
				return
			}
			var me *mysql.MyError
			if !errors.As(err, &me) {
				t.Fatalf("error = %v (%T), want MySQL's", err, err)
			}
			if f.calls != 0 {
				t.Errorf("the copy ran %d times", f.calls)
			}
			if len(r.forwarded) != 1 || r.forwarded[0] != tc.stmt {
				t.Errorf("forwarded = %v, want the statement verbatim", r.forwarded)
			}
			if me.Code != tc.wantCode {
				t.Errorf("code = %d, want %d", me.Code, tc.wantCode)
			}
			want := r.forwardErr.(*mysql.MyError)
			if me.State != want.State {
				t.Errorf("state = %q, want MySQL's %q", me.State, want.State)
			}
			if tc.wantMsg != "" {
				if me.Message != tc.wantMsg {
					t.Errorf("message = %q, want MySQL's own %q", me.Message, tc.wantMsg)
				}
				return
			}
			t.Logf("message: %s", me.Message)
			if !strings.HasPrefix(me.Message, want.Message+" (DBTrail: ") {
				t.Errorf("message = %q, want MySQL's text first", me.Message)
			}
			for _, part := range []string{tc.wantHint, "This connection is routed, so the statement went to the source.", "connect as <server>@copy with the port's password)"} {
				if !strings.Contains(me.Message, part) {
					t.Errorf("message = %q, missing %q", me.Message, part)
				}
			}
		})
	}
}

// The mysql client shows 511 bytes of a message: a long one of MySQL's is
// cut, not the end of the hint, which names the connection to use. The
// message of a 1064 is about 230 bytes with its "near" part.
func TestRouter_copyDialectHintFitsTheClient(t *testing.T) {
	near := "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near '::DATE, time_bucket(INTERVAL 1 HOUR, d) AS p, count(*) AS n FROM t GROUP BY 1 OR' at line 1"
	for _, mysqlMsg := range []string{near, strings.Repeat("é", 300)} {
		r := &fakeRouter{decideErr: errors.New("explain: no plan returned"), forwardErr: &mysql.MyError{Code: 1064, State: "42000", Message: mysqlMsg}}
		h := routingHandler(t, r, &fakeFreeSQL{updatedAt: time.Now()}, time.Minute)
		h.BindActor("server:" + strings.Repeat("s", 64))
		_, err := h.HandleQuery("SELECT d::DATE, time_bucket(INTERVAL 1 HOUR, d) FROM t")
		var me *mysql.MyError
		if !errors.As(err, &me) {
			t.Fatalf("error = %v", err)
		}
		t.Logf("%d bytes: %s", len(me.Message), me.Message)
		if len(me.Message) > maxErrMsg {
			t.Errorf("message is %d bytes, the client shows %d", len(me.Message), maxErrMsg)
		}
		if !strings.HasSuffix(me.Message, "connect as "+strings.Repeat("s", 64)+"@copy with the port's password)") {
			t.Errorf("message %q lost the end of the hint", me.Message)
		}
		if !utf8.ValidString(me.Message) {
			t.Errorf("message %q is not valid UTF-8 after the cut", me.Message)
		}
		if len(mysqlMsg) < maxErrMsg-200 && !strings.HasPrefix(me.Message, mysqlMsg+" (DBTrail: ") {
			t.Errorf("a short message of MySQL's was cut: %q", me.Message)
		}
	}
}

// A SELECT in the copy's SQL sent as a prepared statement is refused by the
// source when it is prepared: that error says so too. A write is not the
// copy's to answer and keeps MySQL's error as it is.
func TestRouter_copyDialectPrepareSaysWhy(t *testing.T) {
	refused := &mysql.MyError{Code: 1305, State: "42000", Message: "FUNCTION db.time_bucket does not exist"}
	for _, c := range []struct {
		stmt string
		hint bool
	}{
		{"SELECT time_bucket(INTERVAL 1 HOUR, d), count(*) FROM t WHERE k = ? GROUP BY 1", true},
		{"SELECT a FROM t WHERE k = ?", false},
		{"UPDATE t SET d = time_bucket(INTERVAL 1 HOUR, d) WHERE k = ?", false},
	} {
		r := &fakeRouter{prepareErr: refused}
		h := routingHandler(t, r, &fakeFreeSQL{updatedAt: time.Now()}, time.Minute)
		h.BindActor("server:shop")
		_, _, _, err := h.HandleStmtPrepare(c.stmt)
		var me *mysql.MyError
		if !errors.As(err, &me) || me.Code != refused.Code || me.State != refused.State {
			t.Fatalf("%s: error = %v, want MySQL's code and state", c.stmt, err)
		}
		t.Logf("%s: %s", c.stmt, me.Message)
		if c.hint && me.Message != refused.Message+" (DBTrail: time_bucket is DuckDB SQL, for the copy. This connection is routed, so the statement went to the source. To use the copy, connect as shop@copy with the port's password)" {
			t.Errorf("%s: message %q, want MySQL's and the hint", c.stmt, me.Message)
		}
		if !c.hint && me.Message != refused.Message {
			t.Errorf("%s: message %q, want MySQL's own", c.stmt, me.Message)
		}
	}
}

// A lost connection is not MySQL's answer: it stays the port's own error.
func TestRouter_copyDialectLostConnectionUnchanged(t *testing.T) {
	lost := &mysql.MyError{Code: readrouter.CodeUpstreamLost, State: "08S01", Message: "the connection to the source was lost"}
	r := &fakeRouter{decideErr: fmt.Errorf("explain: %w", lost), forwardErr: lost}
	h := routingHandler(t, r, &fakeFreeSQL{updatedAt: time.Now()}, time.Minute)
	_, err := h.HandleQuery("SELECT time_bucket(1, d) FROM t")
	var me *mysql.MyError
	if !errors.As(err, &me) || me.Message != lost.Message {
		t.Errorf("error = %v, want the lost connection as it was", err)
	}
}

// #3377, the owner's decision: a SELECT sent as text in the copy's SQL that
// the source refused to plan is answered by the copy, counted as
// copy_dialect, when the copy can take it. Each case is one guard: what does
// not pass it is decided as before, forwarded, and MySQL's error says why.
func TestRouter_copyDialectAnsweredByCopy(t *testing.T) {
	// Q04's shape without its division, whose veto is decided apart (and
	// read again by #3377's integration test with the division).
	const q04 = "SELECT time_bucket(to_seconds(1800), o_entry_d, TIMESTAMP '1970-01-01') AS p, COUNT(*), SUM(a) FROM orders GROUP BY 1 ORDER BY 1"
	refused := &mysql.MyError{Code: 1525, State: "HY000", Message: "Incorrect DATETIME value: '1970-01-01'"}
	planRefused := fmt.Errorf("explain: %w", refused)
	lost := &mysql.MyError{Code: readrouter.CodeUpstreamLost, State: "08S01", Message: "the connection to the source was lost"}
	denied1142 := &mysql.MyError{Code: 1142, State: "42000", Message: "SELECT command denied to user 'fwd'@'%' for table 'orders'"}
	denied1143 := &mysql.MyError{Code: 1143, State: "42000", Message: "SELECT command denied to user 'fwd'@'%' for column 'a' in table 'orders'"}
	denied1044 := &mysql.MyError{Code: 1044, State: "42000", Message: "Access denied for user 'fwd'@'%' to database 'shop'"}
	missing1146 := &mysql.MyError{Code: 1146, State: "42S02", Message: "Table 'shop.orders' doesn't exist"}
	fresh := time.Now()
	cases := []struct {
		name     string
		stmt     string
		router   fakeRouter
		copyErr  error
		copyAge  time.Time
		want     string // the observed decision
		wantSide string // "copy", or "error" for MySQL's error with the hint, "error-as-is" without it
	}{
		{"tplytics Q04", q04, fakeRouter{decideErr: planRefused, stmtErr: refused}, nil, fresh, "copy/copy_dialect", "copy"},
		{"a :: cast", "SELECT d::DATE, count(*) FROM t GROUP BY 1", fakeRouter{decideErr: fmt.Errorf("explain: %w", &mysql.MyError{Code: 1064, State: "42000", Message: "syntax"}), stmtErr: refused}, nil, fresh, "copy/copy_dialect", "copy"},
		{"written for MySQL", "SELECT COUNT(*) FROM orders WHERE o_entry_d >= TIMESTAMP '1970-01-01'", fakeRouter{decideErr: planRefused, stmtErr: refused}, nil, fresh, "mysql/explain_failed", "error-as-is"},
		{"the plan was not read", q04, fakeRouter{decideErr: errors.New("explain: no plan returned"), stmtErr: refused}, nil, fresh, "mysql/explain_failed", "error"},
		{"the source was lost", q04, fakeRouter{decideErr: fmt.Errorf("explain: %w", lost), stmtErr: lost}, nil, fresh, "mysql/upstream_lost", "error-as-is"},
		{"the copy refuses it", q04, fakeRouter{decideErr: planRefused, stmtErr: refused}, errors.New("Catalog Error: Table with name orders does not exist"), fresh, "mysql/copy_refused", "error"},
		{"the copy's age is unknown", q04, fakeRouter{decideErr: planRefused, stmtErr: refused}, nil, time.Time{}, "mysql/copy_age_unknown", "error"},
		{"the source refuses a privilege", q04, fakeRouter{decideErr: fmt.Errorf("explain: %w", denied1142), stmtErr: denied1142}, nil, fresh, "mysql/explain_failed", "error-as-is"},
		{"a column privilege", q04, fakeRouter{decideErr: fmt.Errorf("explain: %w", denied1143), stmtErr: denied1143}, nil, fresh, "mysql/explain_failed", "error-as-is"},
		{"a table that does not exist", q04, fakeRouter{decideErr: fmt.Errorf("explain: %w", missing1146), stmtErr: missing1146}, nil, fresh, "mysql/explain_failed", "error-as-is"},
		{"a database refused", q04, fakeRouter{decideErr: fmt.Errorf("explain: %w", denied1044), stmtErr: denied1044}, nil, fresh, "mysql/explain_failed", "error-as-is"},
		{"in a transaction", q04, fakeRouter{decideErr: planRefused, stmtErr: refused, inTxn: true}, nil, fresh, "mysql/in_transaction", "error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got []string
			r := tc.router
			f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), err: tc.copyErr, updatedAt: tc.copyAge}
			h := observedHandler(t, &r, f, time.Minute, &got)
			h.BindActor("server:shop")
			res, err := h.HandleQuery(tc.stmt)
			if len(got) != 1 || got[0] != tc.want {
				t.Errorf("observed %v, want [%s]", got, tc.want)
			}
			switch tc.wantSide {
			case "copy":
				if err != nil {
					t.Fatalf("HandleQuery: %v", err)
				}
				if c := firstCell(t, res); c != "copy" {
					t.Errorf("answered by %s, want the copy", c)
				}
				if len(r.forwarded) != 0 {
					t.Errorf("forwarded %v as well", r.forwarded)
				}
				// As a connection to the copy alone runs it: the text as
				// written, none of the routed checks of MySQL's meaning.
				if f.gotStmt != tc.stmt || f.gotSess.StrictStar || f.gotSess.HeavyOnCopy || f.gotSess.Types != nil || f.gotSess.JoinOrderByShape || f.gotSess.ImpliedInFilters {
					t.Errorf("the copy ran %q under %+v, want the statement as written, as on a connection to the copy alone", f.gotStmt, f.gotSess)
				}
				// No EXPLAIN vouched for the privileges: the copy is to ask.
				if f.gotCanRead == nil {
					t.Error("the copy was not given the source's privilege check")
				}
				// The source cannot name the columns of what it cannot plan.
				if len(r.namesAsked) != 0 {
					t.Errorf("the source was asked for the column names: %v", r.namesAsked)
				}
			case "error", "error-as-is":
				var me *mysql.MyError
				if !errors.As(err, &me) {
					t.Fatalf("error = %v, want MySQL's", err)
				}
				want := r.stmtErr.(*mysql.MyError)
				hinted := strings.Contains(me.Message, "(DBTrail: ")
				if me.Code != want.Code || !strings.HasPrefix(me.Message, want.Message) || hinted != (tc.wantSide == "error") {
					t.Errorf("error %d %q, want MySQL's %d %q (hint: %v)", me.Code, me.Message, want.Code, want.Message, tc.wantSide == "error")
				}
			}
		})
	}
}

// A prepared statement is not answered this way: its executions are typed by
// the source's PREPARE. One the source did prepare (a function of the
// client's own, say) whose plan then fails at an execution stays MySQL's.
func TestRouter_copyDialectPreparedStaysOnMySQL(t *testing.T) {
	var got []string
	r := &fakeRouter{decideErr: fmt.Errorf("explain: %w", &mysql.MyError{Code: 1525, State: "HY000", Message: "Incorrect DATETIME value: '1970-01-01'"})}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	h := observedHandler(t, r, f, time.Minute, &got)
	_, _, ctx, err := h.HandleStmtPrepare("SELECT time_bucket(INTERVAL 1 HOUR, d), count(*) FROM t WHERE k = ? GROUP BY 1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.HandleStmtExecute(ctx, "", []any{int64(1)}); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if f.calls != 0 || len(got) == 0 || got[len(got)-1] == "copy/copy_dialect" {
		t.Errorf("copy calls %d, observed %v: a prepared statement went to the copy", f.calls, got)
	}
}

// The privilege check the copy is given asks the source, on the client's own
// session with it, for every table, with a statement that reads no row; a
// refusal of any one refuses the statement. An expensive statement in
// MySQL's SQL is not given it: its EXPLAIN already needed the privilege.
func TestRouter_copyDialectAsksTheSourceForPrivileges(t *testing.T) {
	r := &fakeRouter{}
	h := routingHandler(t, r, &fakeFreeSQL{updatedAt: time.Now()}, time.Minute)
	err := h.sourceCanRead(t.Context(), []sqlsandbox.TableRef{{Schema: "shop", Name: "orders"}, {Schema: "we`ird", Name: "t"}})
	if err != nil {
		t.Fatalf("sourceCanRead: %v", err)
	}
	want := []string{"SELECT * FROM `shop`.`orders` LIMIT 0", "SELECT * FROM `we``ird`.`t` LIMIT 0"}
	if strings.Join(r.forwarded, "\n") != strings.Join(want, "\n") {
		t.Errorf("asked %q, want %q", r.forwarded, want)
	}
	denied := &mysql.MyError{Code: 1142, State: "42000", Message: "SELECT command denied"}
	r = &fakeRouter{stmtErr: denied}
	h = routingHandler(t, r, &fakeFreeSQL{updatedAt: time.Now()}, time.Minute)
	if err := h.sourceCanRead(t.Context(), []sqlsandbox.TableRef{{Schema: "shop", Name: "secret"}}); !errors.Is(err, denied) {
		t.Errorf("a refused table: %v, want the source's refusal", err)
	}
	for _, empty := range [][]sqlsandbox.TableRef{nil, {{Name: "orders"}}} {
		if err := h.sourceCanRead(t.Context(), empty); err == nil {
			t.Errorf("%v: no error, want a refusal", empty)
		}
	}

	r = &fakeRouter{toCopy: true, reason: "expensive"}
	f := &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}
	h = routingHandler(t, r, f, time.Minute)
	if _, err := h.HandleQuery("SELECT a, count(*) FROM t GROUP BY a"); err != nil {
		t.Fatal(err)
	}
	if f.calls != 1 || f.gotCanRead != nil {
		t.Errorf("an expensive statement (copy calls %d) was given the privilege check", f.calls)
	}
}

// #3377: a statement in the copy's SQL runs as a connection to the copy
// alone runs it. None of the translations from MySQL's SQL the routing
// ladder makes for the copy (LIKE as ILIKE where the server asks for it, AVG
// as MySQL's) is applied to it, and a date and time column whose digits
// MySQL would declare cannot be told is answered all the same: MySQL
// declares no columns for what it could not plan. An expensive statement in
// MySQL's SQL keeps both.
func TestRouter_copyDialectRunsAsOnTheCopyAlone(t *testing.T) {
	refused := fmt.Errorf("explain: %w", &mysql.MyError{Code: 1305, State: "42000", Message: "FUNCTION db.date_trunc does not exist"})
	at := time.Date(2026, 11, 29, 6, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name, stmt string
		router     fakeRouter
		wantSide   string // "copy", or "mysql" for a forward
		wantText   bool   // the copy ran the client's text as written
	}{
		{"LIKE in the copy's SQL", "SELECT date_trunc('day', d) AS p, count(*) FROM t WHERE a LIKE 'x%' GROUP BY 1", fakeRouter{decideErr: refused}, "copy", true},
		{"AVG in the copy's SQL", "SELECT date_trunc('day', d) AS p, avg(n) FROM t GROUP BY 1", fakeRouter{decideErr: refused}, "copy", true},
		{"an expensive statement in MySQL's SQL", "SELECT d AS p, count(*) FROM t WHERE a LIKE 'x%' GROUP BY 1", fakeRouter{toCopy: true, reason: "expensive"}, "mysql", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := c.router
			f := &fakeFreeSQL{res: oneCell("p", "TIMESTAMP", at), updatedAt: time.Now(), noDateScales: true}
			h := routingHandler(t, &r, f, time.Minute)
			h.routerCfg.LikeIgnoresCase = true
			res, err := h.HandleQuery(c.stmt)
			if err != nil {
				t.Fatalf("HandleQuery: %v", err)
			}
			if f.calls != 1 {
				t.Fatalf("copy calls %d, want 1", f.calls)
			}
			if (f.gotStmt == c.stmt) != c.wantText {
				t.Errorf("the copy ran %q; as written: %v", f.gotStmt, c.wantText)
			}
			side := "copy"
			if len(r.forwarded) > 0 {
				side = "mysql"
			}
			if side != c.wantSide {
				t.Errorf("answered by %s (forwarded %v), want %s", side, r.forwarded, c.wantSide)
			}
			if side == "copy" && (res == nil || res.Resultset == nil || len(res.Resultset.RowDatas) != 1) {
				t.Errorf("the copy's date and time answer did not reach the client: %+v", res)
			}
		})
	}
}

// The question to the source has the statement's own time limit, as its
// EXPLAIN does: a source that does not answer in time (a table waiting on
// a metadata lock under an ALTER) refuses the copy, it does not wait on.
func TestRouter_copyDialectPrivilegeCheckEndsWithTheStatement(t *testing.T) {
	r := &fakeRouter{forwardWaits: true, stmtErr: context.DeadlineExceeded}
	h := routingHandler(t, r, &fakeFreeSQL{updatedAt: time.Now()}, time.Minute)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := h.sourceCanRead(ctx, []sqlsandbox.TableRef{{Schema: "shop", Name: "orders"}})
	if err == nil || time.Since(start) > 5*time.Second {
		t.Errorf("sourceCanRead past its deadline: %v after %v, want a refusal at the deadline", err, time.Since(start))
	}
}
