package shim

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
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
		{name: "tplytics Q04, the plan refused", stmt: q04,
			router:   fakeRouter{decideErr: errors.New("explain: " + mysql1525.Error()), forwardErr: mysql1525},
			wantCode: 1525, wantHint: "It calls time_bucket, a function of the copy's SQL"},
		{name: "a cheap plan, MySQL refuses the run", stmt: "SELECT strftime(d, '%Y') FROM t WHERE id = 1",
			router:   fakeRouter{reason: "cheap", forwardErr: &mysql.MyError{Code: 1305, State: "42000", Message: "FUNCTION db.strftime does not exist"}},
			wantCode: 1305, wantHint: "It calls strftime, a function"},
		{name: "the copy's cast", stmt: "SELECT d::DATE FROM t",
			router:   fakeRouter{decideErr: errors.New("explain: 1064"), forwardErr: &mysql.MyError{Code: 1064, State: "42000", Message: "You have an error in your SQL syntax"}},
			wantCode: 1064, wantHint: "It holds a :: cast, a construct of the copy's SQL"},
		{name: "a statement written for MySQL", stmt: "SELECT TIMESTAMP '1970-01-01' FROM t",
			router:   fakeRouter{decideErr: errors.New("explain: " + mysql1525.Error()), forwardErr: mysql1525},
			wantCode: 1525, wantMsg: "Incorrect DATETIME value: '1970-01-01'"},
		{name: "a function of the client's own, answered", stmt: "SELECT time_bucket(1, d) FROM t",
			router:     fakeRouter{decideErr: errors.New("explain: 1345")},
			wantAnswer: true},
		{name: "stopped while it ran", stmt: "SELECT time_bucket(1, d) FROM t",
			router:   fakeRouter{reason: "cheap", forwardErr: &mysql.MyError{Code: mysql.ER_QUERY_INTERRUPTED, State: "70100", Message: "Query execution was interrupted"}},
			wantCode: mysql.ER_QUERY_INTERRUPTED, wantMsg: "Query execution was interrupted"},
		{name: "past max_execution_time", stmt: "SELECT time_bucket(1, d) FROM t",
			router:   fakeRouter{reason: "cheap", forwardErr: &mysql.MyError{Code: erQueryTimeout, State: "HY000", Message: "Query execution was interrupted, maximum statement execution time exceeded"}},
			wantCode: erQueryTimeout, wantMsg: "Query execution was interrupted, maximum statement execution time exceeded"},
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
			for _, part := range []string{tc.wantHint, "this connection is routed", "connect as <server>@copy with the port's password)"} {
				if !strings.Contains(me.Message, part) {
					t.Errorf("message = %q, missing %q", me.Message, part)
				}
			}
		})
	}
}

// A lost connection is not MySQL's answer: it stays the port's own error.
func TestRouter_copyDialectLostConnectionUnchanged(t *testing.T) {
	lost := &mysql.MyError{Code: readrouter.CodeUpstreamLost, State: "08S01", Message: "the connection to the source was lost"}
	r := &fakeRouter{decideErr: errors.New("explain: boom"), forwardErr: lost}
	h := routingHandler(t, r, &fakeFreeSQL{updatedAt: time.Now()}, time.Minute)
	_, err := h.HandleQuery("SELECT time_bucket(1, d) FROM t")
	var me *mysql.MyError
	if !errors.As(err, &me) || me.Message != lost.Message {
		t.Errorf("error = %v, want the lost connection as it was", err)
	}
}
