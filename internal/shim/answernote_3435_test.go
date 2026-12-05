package shim

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// #3435: only the mysql client and MySQL Shell, by the exact name they send.
// Every other value, the ones a careless match would let through first,
// leaves the connection as it was.
func TestTerminalClient_3435(t *testing.T) {
	cases := []struct {
		name  string
		attrs map[string]string
		want  bool
	}{
		{"no attributes", nil, false},
		{"empty attributes", map[string]string{}, false},
		{"a driver's own", map[string]string{"_client_name": "Go-MySQL-Driver", "_os": "linux"}, false},
		{"empty name", map[string]string{"program_name": ""}, false},
		{"mysql", map[string]string{"program_name": "mysql", "_client_name": "libmysql"}, true},
		{"mysqlsh", map[string]string{"program_name": "mysqlsh"}, true},
		{"another case", map[string]string{"program_name": "MySQL"}, false},
		{"upper case", map[string]string{"program_name": "MYSQLSH"}, false},
		{"leading space", map[string]string{"program_name": " mysql"}, false},
		{"trailing space", map[string]string{"program_name": "mysql "}, false},
		{"two lines", map[string]string{"program_name": "mysql\nmysqlsh"}, false},
		{"trailing newline", map[string]string{"program_name": "mysql\n"}, false},
		{"mysqldump", map[string]string{"program_name": "mysqldump"}, false},
		{"mysqladmin", map[string]string{"program_name": "mysqladmin"}, false},
		{"mysqlslap", map[string]string{"program_name": "mysqlslap"}, false},
		{"mysqlsh with more", map[string]string{"program_name": "mysqlsh2"}, false},
		{"a path", map[string]string{"program_name": "/usr/bin/mysql"}, false},
		{"the name under another key", map[string]string{"_program_name": "mysql", "client": "mysqlsh"}, false},
	}
	for _, c := range cases {
		if got := TerminalClient(c.attrs); got != c.want {
			t.Errorf("%s: TerminalClient(%q) = %v, want %v", c.name, c.attrs, got, c.want)
		}
	}
}

func TestAnswerNoteText_3435(t *testing.T) {
	at := time.Date(2026, 12, 2, 14, 3, 11, 0, time.FixedZone("x", -5*3600))
	cases := []struct {
		name  string
		a     stmtAnswer
		age   time.Duration
		known bool
		want  string
	}{
		{"copy, known", stmtAnswer{side: RouteCopy, reason: RouteReasonExpensivePlan}, 42*time.Second + 900*time.Millisecond, true,
			"answered by the copy, data indexed through 2026-12-02T19:03:11Z (42 seconds old)"},
		{"copy, one second", stmtAnswer{side: RouteCopy}, time.Second, true,
			"answered by the copy, data indexed through 2026-12-02T19:03:11Z (1 second old)"},
		{"copy, no age", stmtAnswer{side: RouteCopy}, 0, true,
			"answered by the copy, data indexed through 2026-12-02T19:03:11Z (0 seconds old)"},
		{"copy, unknown", stmtAnswer{side: RouteCopy}, 0, false, "answered by the copy"},
		{"mysql", stmtAnswer{side: RouteMySQL, reason: RouteReasonCheapPlan}, 0, false, "answered by MySQL: cheap_plan"},
		{"mysql, no reason", stmtAnswer{side: RouteMySQL}, 0, false, "answered by MySQL"},
		{"refused", stmtAnswer{side: RouteRefused, reason: RouteReasonCancelled}, 0, false, ""},
		{"nobody decided", stmtAnswer{}, 0, false, ""},
	}
	for _, c := range cases {
		if got := answerNoteText(c.a, at, c.age, c.known); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	if addWarning(math.MaxUint16) != math.MaxUint16 || addWarning(0) != 1 || addWarning(2) != 3 {
		t.Error("addWarning does not add one, or wraps past the most a count can say")
	}
}

// agingFreeSQL is a fakeFreeSQL that says how old its last answer was, as
// the console's SQLOnCopy does from what SHOW ROUTER STATUS reads.
type agingFreeSQL struct {
	*fakeFreeSQL
	through time.Time
	age     time.Duration
	known   bool
	asked   int
}

func (a *agingFreeSQL) LastAnswerAge(context.Context) (time.Time, time.Duration, bool) {
	a.asked++
	return a.through, a.age, a.known
}

// warningRows is SHOW WARNINGS as text rows, "Level|Code|Message".
func warningRows(t *testing.T, res *mysql.Result) []string {
	t.Helper()
	if res == nil || res.Resultset == nil {
		t.Fatal("SHOW WARNINGS: no resultset")
	}
	var out []string
	for _, r := range textRows(t, res.Resultset) {
		out = append(out, strings.Join(r, "|"))
	}
	return out
}

// mysqlWarnings answers a forwarded statement as MySQL does when it raised
// warnings of its own: a resultset streamed through the sink, or an OK, with
// n on its count, and SHOW WARNINGS with MySQL's rows.
func mysqlWarnings(n uint16, ok bool) func(string, readrouter.RowSink) (*mysql.Result, error, bool) {
	return func(stmt string, sink readrouter.RowSink) (*mysql.Result, error, bool) {
		if showWarningsRE.MatchString(stmt) {
			// MySQL's own column definitions: Code is a number.
			fields := []*mysql.Field{
				{Name: []byte("Level"), Type: mysql.MYSQL_TYPE_VAR_STRING},
				{Name: []byte("Code"), Type: mysql.MYSQL_TYPE_LONG, Flag: mysql.UNSIGNED_FLAG},
				{Name: []byte("Message"), Type: mysql.MYSQL_TYPE_VAR_STRING},
			}
			if err := sink.Header(fields); err != nil {
				return nil, err, true
			}
			for range n {
				if err := sink.Row([]any{[]byte("Warning"), []byte("1287"), []byte("MySQL's own")}); err != nil {
					return nil, err, true
				}
			}
			rs := mysql.NewResultset(len(fields))
			rs.Fields = fields
			rs.Streaming, rs.StreamingDone = mysql.StreamingSelect, true
			return &mysql.Result{Status: mysql.SERVER_STATUS_AUTOCOMMIT, Resultset: rs}, nil, true
		}
		if ok {
			return &mysql.Result{Status: mysql.SERVER_STATUS_AUTOCOMMIT, AffectedRows: 1, Warnings: n}, nil, true
		}
		res, err := sourceRows(sink, []string{"side"}, [][]any{{[]byte("mysql")}})
		if res != nil {
			res.Warnings = n
		}
		return res, err, true
	}
}

const (
	cheapStmt   = "SELECT status FROM t WHERE id = 1"
	scanStmt    = "SELECT status, count(*) FROM t GROUP BY status"
	noteTimeout = time.Minute
)

// notedRouting is a routing connection with the note on (or off), bound to
// a connection that keeps its warning count.
func notedRouting(t *testing.T, r *fakeRouter, f *agingFreeSQL, on bool) (*Handler, *warningsConn) {
	t.Helper()
	h := NewHandler(nil, nil)
	h.BindFreeSQL(f)
	h.BindRouter(r, RouterConfig{MaxCopyAge: noteTimeout})
	conn := &warningsConn{}
	h.BindConn(conn)
	h.SetAnswerNotes(on)
	return h, conn
}

// A statement MySQL answers: its own warnings stay, the note comes after
// them, and the count on the closing packet says one more. SHOW WARNINGS is
// MySQL's rows and then the note, as often as it is asked, and is no
// statement of its own.
func TestAnswerNote_mysqlKeepsItsWarnings_3435(t *testing.T) {
	for _, own := range []uint16{0, 2} {
		r := &fakeRouter{reason: "cheap", answer: mysqlWarnings(own, false)}
		f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{updatedAt: time.Now()}}
		h, conn := notedRouting(t, r, f, true)
		if _, err := h.HandleQuery(cheapStmt); err != nil {
			t.Fatal(err)
		}
		if conn.warnings != own+1 {
			t.Errorf("own %d: the count is %d, want %d", own, conn.warnings, own+1)
		}
		want := make([]string, 0, own+1)
		for range own {
			want = append(want, "Warning|1287|MySQL's own")
		}
		want = append(want, "Note|1105|answered by MySQL: cheap_plan")
		for i := range 2 {
			res, err := h.HandleQuery("SHOW WARNINGS")
			if err != nil {
				t.Fatal(err)
			}
			if got := warningRows(t, res); !reflect.DeepEqual(got, want) {
				t.Errorf("own %d, SHOW WARNINGS #%d: %q, want %q", own, i+1, got, want)
			}
			// MySQL's column definitions, not text ones guessed from the cells.
			if f := res.Resultset.Fields[1]; f.Type != mysql.MYSQL_TYPE_LONG || f.Flag&mysql.UNSIGNED_FLAG == 0 {
				t.Errorf("Code column type %d flag %d, want the source's unsigned LONG", f.Type, f.Flag)
			}
			if conn.warnings != 0 {
				t.Errorf("own %d: SHOW WARNINGS #%d carries %d warnings of its own", own, i+1, conn.warnings)
			}
		}
		if f.asked != 0 {
			t.Errorf("the copy's age was asked %d times for MySQL's answers", f.asked)
		}
		if got := len(r.forwarded); got != 3 || r.forwarded[1] != "SHOW WARNINGS" {
			t.Errorf("forwarded %q, want the statement and SHOW WARNINGS twice", r.forwarded)
		}
	}
}

// An OK packet carries its own count: one more than MySQL's.
func TestAnswerNote_okPacketCount_3435(t *testing.T) {
	for _, own := range []uint16{0, 3} {
		r := &fakeRouter{answer: mysqlWarnings(own, true)}
		f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{updatedAt: time.Now()}}
		h, _ := notedRouting(t, r, f, true)
		res, err := h.HandleQuery("UPDATE t SET status = 'x' WHERE id = 1")
		if err != nil {
			t.Fatal(err)
		}
		if res.Warnings != own+1 || res.AffectedRows != 1 {
			t.Errorf("own %d: OK says %d warnings, %d rows; want %d and 1", own, res.Warnings, res.AffectedRows, own+1)
		}
		if own == 0 {
			// No result at all from the source: the OK the port writes for it
			// carries the count.
			answer := r.answer
			r.answer = func(stmt string, sink readrouter.RowSink) (*mysql.Result, error, bool) {
				if strings.HasPrefix(stmt, "DELETE") {
					return nil, nil, true
				}
				return answer(stmt, sink)
			}
			res, err := h.HandleQuery("DELETE FROM t WHERE id = 9")
			if err != nil || res == nil || res.Warnings != 1 || res.Resultset != nil {
				t.Errorf("no result from the source: %+v, %v; want an OK with 1 warning", res, err)
			}
			r.answer = answer
		}
		res, err = h.HandleQuery("SHOW WARNINGS")
		if err != nil {
			t.Fatal(err)
		}
		got := warningRows(t, res)
		if len(got) != int(own)+1 || got[len(got)-1] != "Note|1105|answered by MySQL: write" {
			t.Errorf("own %d: SHOW WARNINGS %q", own, got)
		}
	}
}

// A statement the copy answers: the note says so, with the instant and age
// the copy's last answer reports, after the copy's own warnings.
func TestAnswerNote_copyAnswerWithItsAge_3435(t *testing.T) {
	through := time.Date(2026, 12, 2, 14, 3, 11, 0, time.UTC)
	cases := []struct {
		name     string
		known    bool
		copyNote string
		want     []string
		count    uint16
	}{
		{"known age", true, "", []string{"Note|1105|answered by the copy, data indexed through 2026-12-02T14:03:11Z (42 seconds old)"}, 1},
		{"unknown age", false, "", []string{"Note|1105|answered by the copy"}, 1},
		{"with a warning of the copy's own", true, "from an earlier copy",
			[]string{"Warning|1105|from an earlier copy", "Note|1105|answered by the copy, data indexed through 2026-12-02T14:03:11Z (42 seconds old)"}, 2},
	}
	for _, c := range cases {
		r := &fakeRouter{toCopy: true, reason: "full scan"}
		res := oneCell("side", "VARCHAR", "copy")
		res.Note = c.copyNote
		f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{res: res, updatedAt: time.Now()}, through: through, age: 42 * time.Second, known: c.known}
		h, conn := notedRouting(t, r, f, true)
		out, err := h.HandleQuery(scanStmt)
		if err != nil {
			t.Fatal(err)
		}
		if got := firstCell(t, out); got != "copy" {
			t.Fatalf("%s: answered by %s", c.name, got)
		}
		h.ReleaseResult()
		if conn.warnings != c.count || f.asked != 1 {
			t.Errorf("%s: count %d (want %d), age asked %d times (want 1)", c.name, conn.warnings, c.count, f.asked)
		}
		sw, err := h.HandleQuery("SHOW WARNINGS")
		if err != nil {
			t.Fatal(err)
		}
		if got := warningRows(t, sw); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: SHOW WARNINGS %q, want %q", c.name, got, c.want)
		}
		if len(r.forwarded) != 0 {
			t.Errorf("%s: forwarded %q after the copy's answer", c.name, r.forwarded)
		}
	}
}

// What the port answers itself, a refusal and an error carry no note, and
// leave none from the statement before them for SHOW WARNINGS.
func TestAnswerNote_noNoteWithoutAnAnswer_3435(t *testing.T) {
	r := &fakeRouter{reason: "cheap", answer: mysqlWarnings(0, false)}
	f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{updatedAt: time.Now()}}
	h, conn := notedRouting(t, r, f, true)
	h.BindRouter(r, RouterConfig{MaxCopyAge: noteTimeout, Status: func(context.Context) [][2]string { return [][2]string{{"server", "x"}} }})

	if _, err := h.HandleQuery(cheapStmt); err != nil || conn.warnings != 1 {
		t.Fatalf("the note's statement: count %d, %v", conn.warnings, err)
	}
	// SHOW ROUTER STATUS is the port's: no note, and the one before is gone.
	if _, err := h.HandleQuery("SHOW ROUTER STATUS"); err != nil {
		t.Fatal(err)
	}
	if conn.warnings != 0 || h.pendingAnswerNote() != "" {
		t.Errorf("after SHOW ROUTER STATUS: count %d, note %q", conn.warnings, h.pendingAnswerNote())
	}
	sw, err := h.HandleQuery("SHOW WARNINGS")
	if err != nil {
		t.Fatal(err)
	}
	if got := warningRows(t, sw); len(got) != 0 {
		t.Errorf("SHOW WARNINGS after SHOW ROUTER STATUS: %q", got)
	}

	// A USE (COM_INIT_DB) is a statement too.
	if _, err := h.HandleQuery(cheapStmt); err != nil {
		t.Fatal(err)
	}
	if err := h.UseDB("shop"); err != nil {
		t.Fatal(err)
	}
	if h.pendingAnswerNote() != "" || conn.warnings != 0 {
		t.Errorf("after USE: note %q, count %d", h.pendingAnswerNote(), conn.warnings)
	}

	// MySQL's error: no note, and SHOW WARNINGS is MySQL's alone.
	if _, err := h.HandleQuery(cheapStmt); err != nil {
		t.Fatal(err)
	}
	r.forwardErr = mysql.NewError(1146, "Table 'shop.nope' doesn't exist")
	if _, err := h.HandleQuery("SELECT * FROM nope"); err == nil {
		t.Fatal("no error")
	}
	if h.pendingAnswerNote() != "" {
		t.Errorf("an error left the note %q", h.pendingAnswerNote())
	}
	r.forwardErr = nil

	// The copy busy and the port refusing: an error, no note.
	r.toCopy = true
	f.err = sqlsandbox.ErrBusy
	h.BindRouter(r, RouterConfig{MaxCopyAge: noteTimeout, BusyRefuses: true})
	if _, err := h.HandleQuery(scanStmt); err == nil {
		t.Fatal("a busy copy was not refused")
	}
	if h.pendingAnswerNote() != "" || f.asked != 0 {
		t.Errorf("a refusal left the note %q (age asked %d times)", h.pendingAnswerNote(), f.asked)
	}
}

// A prepared statement's answer is as it was: the note is for the two
// clients, which send their statements as text.
func TestAnswerNote_preparedUnchanged_3435(t *testing.T) {
	r := &fakeRouter{reason: "cheap"}
	f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{updatedAt: time.Now()}}
	h, conn := notedRouting(t, r, f, true)
	_, _, st, err := h.HandleStmtPrepare("SELECT status FROM t WHERE id = ?")
	if err != nil {
		t.Fatal(err)
	}
	res, err := h.HandleStmtExecute(st, "", []any{int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if res.Warnings != 0 || conn.warnings != 0 || h.pendingAnswerNote() != "" {
		t.Errorf("a prepared statement got the note: %d/%d, %q", res.Warnings, conn.warnings, h.pendingAnswerNote())
	}
}

// Every other connection is as it was: same counts, SHOW WARNINGS sent to
// MySQL as it is, the copy's age never asked.
func TestAnswerNote_offChangesNothing_3435(t *testing.T) {
	run := func(on bool) (counts []uint16, forwarded []string, shown [][]string, streamed []bool, asked int) {
		r := &fakeRouter{reason: "cheap", answer: mysqlWarnings(2, false)}
		f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy"), updatedAt: time.Now()}, known: true, age: time.Second}
		h, conn := notedRouting(t, r, f, on)
		for _, q := range []string{cheapStmt, "SHOW WARNINGS", scanStmt, "SHOW WARNINGS"} {
			if q == scanStmt {
				r.toCopy = true
			}
			res, err := h.HandleQuery(q)
			if err != nil {
				t.Fatal(err)
			}
			// As the packet that closes the answer carries it, before the answer
			// is let go of.
			counts = append(counts, conn.warnings, res.Warnings)
			h.ReleaseResult()
			if showWarningsRE.MatchString(q) {
				// A SHOW WARNINGS MySQL answers is streamed to the wire as it
				// comes, its rows never in the result; one the port answers or
				// adds to is in it.
				streamed = append(streamed, res.Resultset.StreamingDone)
				if !res.Resultset.StreamingDone {
					shown = append(shown, warningRows(t, res))
				}
			}
		}
		return counts, r.forwarded, shown, streamed, f.asked
	}
	counts, forwarded, shown, streamed, asked := run(false)
	if want := []uint16{2, 2, 0, 0, 0, 0, 0, 0}; !reflect.DeepEqual(counts, want) {
		t.Errorf("off: counts %v, want %v", counts, want)
	}
	if want := []string{cheapStmt, "SHOW WARNINGS"}; !reflect.DeepEqual(forwarded, want) {
		t.Errorf("off: forwarded %q, want %q", forwarded, want)
	}
	if want := [][]string{nil}; !reflect.DeepEqual(shown, want) || !reflect.DeepEqual(streamed, []bool{true, false}) {
		t.Errorf("off: SHOW WARNINGS %q (streamed %v), want MySQL's streamed and then the port's empty", shown, streamed)
	}
	if asked != 0 {
		t.Errorf("off: the copy's age was asked %d times", asked)
	}
	// The same statements with the note: the difference is the note alone.
	counts, forwarded, shown, streamed, _ = run(true)
	if want := []uint16{3, 2, 0, 0, 1, 0, 0, 0}; !reflect.DeepEqual(counts, want) {
		t.Errorf("on: counts %v, want %v", counts, want)
	}
	if want := []string{cheapStmt, "SHOW WARNINGS"}; !reflect.DeepEqual(forwarded, want) {
		t.Errorf("on: forwarded %q, want %q", forwarded, want)
	}
	if !reflect.DeepEqual(streamed, []bool{false, false}) || len(shown) != 2 || len(shown[0]) != 3 || shown[0][2] != "Note|1105|answered by MySQL: cheap_plan" ||
		len(shown[1]) != 1 || !strings.HasPrefix(shown[1][0], "Note|1105|answered by the copy, data indexed through ") {
		t.Errorf("on: SHOW WARNINGS %q", shown)
	}
}

// Where the copy answers alone (<server>@copy, routing off): its answers get
// the note, what the port answers itself (a driver's SELECT @@..., SELECT
// DATABASE()) does not, nor a refusal.
func TestAnswerNote_copyAlone_3435(t *testing.T) {
	through := time.Date(2026, 12, 2, 14, 3, 11, 0, time.UTC)
	f := &agingFreeSQL{fakeFreeSQL: &fakeFreeSQL{res: oneCell("side", "VARCHAR", "copy")}, through: through, age: 5 * time.Second, known: true}
	h := NewHandler(nil, nil)
	h.BindFreeSQL(f)
	conn := &warningsConn{}
	h.BindConn(conn)
	h.SetAnswerNotes(true)

	if _, err := h.HandleQuery("SELECT id FROM orders"); err != nil {
		t.Fatal(err)
	}
	h.ReleaseResult()
	count := conn.warnings
	sw, err := h.HandleQuery("SHOW WARNINGS")
	if err != nil {
		t.Fatal(err)
	}
	if got := warningRows(t, sw); len(got) != 1 || got[0] != "Note|1105|answered by the copy, data indexed through 2026-12-02T14:03:11Z (5 seconds old)" || count != 1 || conn.warnings != 0 {
		t.Errorf("copy alone: %q, count %d then %d after SHOW WARNINGS", got, count, conn.warnings)
	}
	for _, q := range []string{"SELECT @@version_comment LIMIT 1", "SELECT DATABASE()"} {
		res, err := h.HandleQuery(q)
		if err != nil {
			t.Fatal(err)
		}
		if conn.warnings != 0 || res.Warnings != 0 || h.pendingAnswerNote() != "" {
			t.Errorf("%s, answered by the port: count %d/%d, note %q", q, conn.warnings, res.Warnings, h.pendingAnswerNote())
		}
	}
	f.err = errors.New("the copy failed")
	if _, err := h.HandleQuery("SELECT id FROM orders"); err == nil {
		t.Fatal("no error")
	}
	if h.pendingAnswerNote() != "" {
		t.Errorf("a refusal left the note %q", h.pendingAnswerNote())
	}
}
