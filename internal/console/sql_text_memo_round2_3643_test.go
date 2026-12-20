package console

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// twoTables is two tables of one copy, a and b, and the two checks a
// statement over both is planned with: checks[0] reads a, checks[1] b.
type twoTables struct {
	a, b   *memoCase
	in     views.Input
	guards []sqlTextGuard
	checks []sqlTextViewCheck
}

func newTwoTables(t *testing.T) twoTables {
	t.Helper()
	dir := t.TempDir()
	tt := twoTables{a: newMemoCase(t, dir, "a"), b: newMemoCase(t, dir, "b")}
	tt.in = views.Input{Baselines: []views.BaselineTable{tt.a.table, tt.b.table}}
	_, tt.guards = sqlTextCheck(tt.in, colRefs("country"))
	tt.checks = sqlTextChecks(tt.guards)
	if len(tt.checks) != 2 || tt.checks[0].view == tt.checks[1].view {
		t.Fatalf("%d checks, want one per table", len(tt.checks))
	}
	return tt
}

// learnClean records both checks as finding nothing.
func (tt twoTables) learnClean(t *testing.T, m *sqlTextMemo) {
	t.Helper()
	p, _ := m.plan(tt.in, tt.a.script, tt.guards, false)
	if err := m.record(p, nil); err != nil {
		t.Fatalf("learning: %v", err)
	}
}

// guardsOf is the guards of one view: a statement over that table only.
func guardsOf(guards []sqlTextGuard, view string) []sqlTextGuard {
	var out []sqlTextGuard
	for _, g := range guards {
		if g.view == view {
			out = append(out, g)
		}
	}
	return out
}

// #3643: the first of two checks declines. It alone is stored, as a decline;
// the second never ran, so it is not remembered as finding nothing.
func TestSQLTextMemo_firstOfTwoDeclines_3643(t *testing.T) {
	tt := newTwoTables(t)
	var m sqlTextMemo
	p, _ := m.plan(tt.in, tt.a.script, tt.guards, false)
	m.record(p, &sqlsandbox.QueryError{Message: "Invalid Input Error: " + tt.checks[0].what + " is not answered by the copy", Check: true})
	if n := len(m.entries); n != 1 {
		t.Errorf("%d entries, want the first check's decline only", n)
	}
	if _, sql := m.plan(tt.in, tt.a.script, tt.guards, false); sql != sqlsandbox.DeclineSQL("true", tt.checks[0].what) {
		t.Errorf("both again: %q, want the first's decline without a read", sql)
	}
	onlyB := guardsOf(tt.guards, tt.checks[1].view)
	if _, sql := m.plan(tt.in, tt.a.script, onlyB, false); sql != tt.checks[1].sql() {
		t.Errorf("b alone: %q, want its check read: it never ran", sql)
	}
}

// #3643: both remembered as finding nothing, both left out; the files of one
// of them rewritten while the statement ran: declined, naming that table.
func TestSQLTextMemo_bothSkippedOneChanges_3643(t *testing.T) {
	for _, which := range []string{"a", "b"} {
		t.Run(which, func(t *testing.T) {
			tt := newTwoTables(t)
			var m sqlTextMemo
			tt.learnClean(t, &m)
			p, sql := m.plan(tt.in, tt.a.script, tt.guards, false)
			if sql != "" {
				t.Fatalf("both remembered, yet %q", sql)
			}
			changed := map[string]*memoCase{"a": tt.a, "b": tt.b}[which]
			changed.write("written again while the statement ran")
			err := m.record(p, nil)
			if !sqlsandbox.DeclinedValue(err) || !strings.Contains(err.Error(), "the files of shop."+which+" changed or could not be read") {
				t.Errorf("record = %v, want a decline naming shop.%s", err, which)
			}
		})
	}
}

// #3643: both learned clean, then only b written again: the next statement
// reads b's check and only it.
func TestSQLTextMemo_oneOfTwoRewritten_3643(t *testing.T) {
	tt := newTwoTables(t)
	var m sqlTextMemo
	tt.learnClean(t, &m)
	before := m.scans.Load()
	tt.b.write("written again by a refresh")
	if _, sql := m.plan(tt.in, tt.a.script, tt.guards, false); sql != tt.checks[1].sql() {
		t.Errorf("after b was written again: %q, want b's check alone", sql)
	}
	if got := m.scans.Load() - before; got != 1 {
		t.Errorf("%d checks read, want 1", got)
	}
}

// #3643: a plan that ends in a remembered decline cannot end with no error;
// if it does, the statement is declined with that decline's text.
func TestSQLTextMemo_forcedEndsWithoutError_3643(t *testing.T) {
	c := newMemoCase(t, t.TempDir(), "orders")
	g := c.guards(colRefs("country"))
	var m sqlTextMemo
	p, _ := m.plan(c.in, c.script, g, false)
	m.record(p, declineOf(g, true))
	p, sql := m.plan(c.in, c.script, g, false)
	what := sqlTextChecks(g)[0].what
	if sql != sqlsandbox.DeclineSQL("true", what) {
		t.Fatalf("plan = %q, want the remembered decline", sql)
	}
	err := m.record(p, nil)
	if !sqlsandbox.DeclinedValue(err) || !sqlsandbox.DeclinedBy(err, what) {
		t.Errorf("record = %v, want the remembered decline", err)
	}
}

// #3643: a run that ended with no error and that the memo declined hands back
// no result; one spooled to a file is closed, its folder removed.
func TestSQLTextDeclinedRun_closesTheSpool_3643(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "spool")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	sp, err := sqlsandbox.WriteSpool(dir, [][]any{{"1"}})
	if err != nil {
		t.Fatal(err)
	}
	decline := sqlsandbox.DeclineError("x,")
	res, err := sqlTextDeclinedRun(sqlsandbox.Result{Spool: sp}, nil, decline)
	if err != decline || res.Spool != nil {
		t.Errorf("= %+v, %v; want no result and the decline", res, err)
	}
	if _, serr := os.Stat(dir); !os.IsNotExist(serr) {
		t.Errorf("the result's folder is still there: %v", serr)
	}

	// A run's own error, and a run left as it ended, keep what they had.
	sp2, err := sqlsandbox.WriteSpool(t.TempDir(), [][]any{{"1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer sp2.Close()
	if res, err := sqlTextDeclinedRun(sqlsandbox.Result{Spool: sp2}, nil, nil); err != nil || res.Spool != sp2 {
		t.Errorf("no decline: %+v, %v", res, err)
	}
}

// #3643 through runSQL and the real worker: a result past the memory cap goes
// to a file; a statement declined after its run (its table written again
// meanwhile) leaves no result file behind.
func TestSQL_realWorkerDeclinedSpool_3643(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	spill := t.TempDir()
	var sent atomic.Int64
	var after func()
	runner := checkCountingRunner{sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, SpillDir: spill,
		Limits: sqlsandbox.Limits{Timeout: 60 * time.Second, MaxResultBytes: 4 << 10}})}, &sent, &after}
	f := newSQLFixture(t, runner, false)
	const create = "CREATE TABLE `big` (\n  `id` int NOT NULL,\n  `country` varchar(20) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;\n"
	writeSQLStarTable(t, f.root, "big", create, []string{"1", "abc"})
	const stmt = "SELECT repeat(country, 20000) AS s FROM shop.big WHERE country <> 'x'"
	run := func() (sqlOutcome, error) {
		t.Helper()
		sess := sqlsandbox.Session{StrictStar: true, ResultToFile: true, Types: readrouter.ShapeOf(stmt)}
		return f.s.runSQL(context.Background(), f.s.cm.boot, "u", stmt, "", 0, sess)
	}
	resultDirs := func() []string {
		t.Helper()
		m, err := filepath.Glob(filepath.Join(spill, "bintrail-sql-result-*"))
		if err != nil {
			t.Fatal(err)
		}
		return m
	}

	out, err := run()
	if err != nil {
		t.Fatalf("first statement: %v", err)
	}
	if out.Result.Spool == nil || sent.Load() != 1 {
		t.Fatalf("first statement: in a file %v, checks read %d; the case needs a result in a file and its check read", out.Result.Spool != nil, sent.Load())
	}
	out.Result.Spool.Close()

	after = func() {
		after = nil
		if n := len(resultDirs()); n != 1 {
			t.Errorf("%d result folders while the statement is answered, want 1: the case needs its result in a file", n)
		}
		time.Sleep(10 * time.Millisecond)
		writeSQLStarTable(t, f.root, "big", create, []string{"1", "abcd"})
	}
	out, err = run()
	if !sqlsandbox.DeclinedValue(err) || !strings.Contains(err.Error(), "the files of shop.big changed or could not be read") {
		t.Fatalf("second statement: %v, want a decline", err)
	}
	if out.Result.Spool != nil {
		out.Result.Spool.Close()
		t.Error("a declined statement handed back a result file")
	}
	if dirs := resultDirs(); len(dirs) != 0 {
		t.Errorf("result folders left behind: %v", dirs)
	}
}

// #3643: the decline of a statement whose files changed is logged at info
// once a minute, naming the view and what happened to its files; the rest
// at debug.
func TestLogSQLTextChanged_3643(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)
	sqlTextChangedLoggedAt.Store(0)
	logSQLTextChanged(`"shop"."a"`, "changed")
	logSQLTextChanged(`"shop"."b"`, "could not be read")
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("%d lines:\n%s", len(lines), buf.String())
	}
	if !strings.Contains(lines[0], "level=INFO") || !strings.Contains(lines[0], `shop`) || !strings.Contains(lines[0], "files=changed") {
		t.Errorf("first: %s", lines[0])
	}
	if !strings.Contains(lines[1], "level=DEBUG") || !strings.Contains(lines[1], `files="could not be read"`) {
		t.Errorf("second, within the minute: %s", lines[1])
	}
}
