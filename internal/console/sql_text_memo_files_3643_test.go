package console

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// writeMemoFile puts content in the file at path under its name, as a writer
// that renames a new file over it does, with a time of last write of its own.
func writeMemoFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
	later := time.Now().Add(time.Duration(len(content)) * time.Second)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatal(err)
	}
}

// memoMultiCase is a table whose view reads more than its file: a tail of two
// files (fresh mode), or a chain of two pairs. last is the file the case
// rewrites alone: the tail's second file, or the second pair's upserts.
type memoMultiCase struct {
	*memoCase
	extra []string
	last  string
}

func newMemoMultiCase(t *testing.T, kind string) memoMultiCase {
	t.Helper()
	dir := t.TempDir()
	c := memoMultiCase{memoCase: newMemoCase(t, dir, "orders")}
	switch kind {
	case "tail":
		a, b := filepath.Join(dir, "tails", "a.upserts"), filepath.Join(dir, "tails", "b.upserts")
		c.table.Tail = &views.TableTail{Paths: []string{a, b}, PK: []string{"id"}}
		c.extra, c.last = []string{a, b}, b
	case "chain":
		p0, u0 := baseline.TableDeltaPaths(c.path, 0)
		p1, u1 := baseline.TableDeltaPaths(c.path, 1)
		c.table.Delta = true
		c.table.DeltaFiles = []baseline.TableDeltaFile{{Seq: 0, SeqLo: 0, Posdel: p0, Upserts: u0}, {Seq: 1, SeqLo: 1, Posdel: p1, Upserts: u1}}
		c.extra, c.last = []string{p0, u0, p1, u1}, u1
	}
	for _, f := range c.extra {
		writeMemoFile(t, f, "first")
	}
	c.in = views.Input{Baselines: []views.BaselineTable{c.table}}
	if files, ok := c.in.StateFiles(c.table); !ok || len(files) != 1+len(c.extra) {
		t.Fatalf("StateFiles = %q, %v: the case needs every file named", files, ok)
	}
	return c
}

// #3643: a table whose view reads several files is remembered over all of
// them: a change to one of them, the last, reads again; a change while the
// check reads, or a file gone, stores nothing.
func TestSQLTextMemo_severalFiles_3643(t *testing.T) {
	for _, kind := range []string{"tail", "chain"} {
		t.Run(kind, func(t *testing.T) {
			t.Run("the same files, no read", func(t *testing.T) {
				c := newMemoMultiCase(t, kind)
				g := c.guards(colRefs("country"))
				var m sqlTextMemo
				p, _ := m.plan(c.in, c.script, g, false)
				if err := m.record(p, nil); err != nil {
					t.Fatal(err)
				}
				if _, sql := m.plan(c.in, c.script, g, false); sql != "" || m.scans.Load() != 1 {
					t.Errorf("again over the same files: %q (scans %d)", sql, m.scans.Load())
				}
			})
			t.Run("only the last file written again, read again", func(t *testing.T) {
				c := newMemoMultiCase(t, kind)
				g := c.guards(colRefs("country"))
				var m sqlTextMemo
				p, _ := m.plan(c.in, c.script, g, false)
				m.record(p, nil)
				writeMemoFile(t, c.last, "second, longer")
				if _, sql := m.plan(c.in, c.script, g, false); sql == "" || m.scans.Load() != 2 {
					t.Errorf("after %s was written again: %q (scans %d), want a new read", c.last, sql, m.scans.Load())
				}
			})
			t.Run("the last file written again during the read, nothing stored", func(t *testing.T) {
				c := newMemoMultiCase(t, kind)
				g := c.guards(colRefs("country"))
				var m sqlTextMemo
				p, _ := m.plan(c.in, c.script, g, false)
				writeMemoFile(t, c.last, "second, longer")
				m.record(p, nil)
				if len(m.entries) != 0 {
					t.Errorf("stored over a file written during the read: %v", m.entries)
				}
			})
			t.Run("one file gone, nothing stored", func(t *testing.T) {
				c := newMemoMultiCase(t, kind)
				if err := os.Remove(c.extra[0]); err != nil {
					t.Fatal(err)
				}
				g := c.guards(colRefs("country"))
				var m sqlTextMemo
				p, _ := m.plan(c.in, c.script, g, false)
				m.record(p, nil)
				if len(m.entries) != 0 {
					t.Errorf("stored with %s gone: %v", c.extra[0], m.entries)
				}
			})
			t.Run("the last file written again after a remembered check was left out, declined", func(t *testing.T) {
				c := newMemoMultiCase(t, kind)
				g := c.guards(colRefs("country"))
				var m sqlTextMemo
				p, _ := m.plan(c.in, c.script, g, false)
				m.record(p, nil)
				p, sql := m.plan(c.in, c.script, g, false)
				if sql != "" {
					t.Fatalf("the check was not left out: %q", sql)
				}
				writeMemoFile(t, c.last, "second, longer")
				err := m.record(p, nil)
				if !sqlsandbox.DeclinedValue(err) || !strings.Contains(err.Error(), "the files of shop.orders changed") {
					t.Errorf("record = %v, want a decline that says the files changed", err)
				}
			})
		})
	}
}

// #3643: a statement that ended with no error over the files a left-out check
// remembered is answered as it was; over files that changed it is declined,
// and nothing is stored for that decline.
func TestSQLTextMemo_skippedCheckLookedAtAgain_3643(t *testing.T) {
	c := newMemoCase(t, t.TempDir(), "orders")
	g := c.guards(colRefs("country"))
	var m sqlTextMemo
	p, _ := m.plan(c.in, c.script, g, false)
	m.record(p, nil)
	p, _ = m.plan(c.in, c.script, g, false)
	if err := m.record(p, nil); err != nil {
		t.Errorf("the same files: record = %v, want no error", err)
	}
	p, _ = m.plan(c.in, c.script, g, false)
	c.write("changed")
	err := m.record(p, nil)
	if !sqlsandbox.DeclinedValue(err) || !strings.Contains(err.Error(), "the files of shop.orders changed or could not be read while the statement ran") {
		t.Fatalf("record = %v, want a decline", err)
	}
	if n := len(m.entries); n != 1 {
		t.Errorf("%d entries after the decline, want only the first answer", n)
	}
	// Another error stays the statement's.
	other := &sqlsandbox.QueryError{Message: "Out of Memory Error"}
	p, _ = m.plan(c.in, c.script, g, false)
	if got := m.record(p, other); got != other {
		t.Errorf("record = %v, want the statement's own error", got)
	}
}

// #3643: what the statement's log line counts.
func TestSQLTextPlan_counts_3643(t *testing.T) {
	dir := t.TempDir()
	a, b := newMemoCase(t, dir, "a"), newMemoCase(t, dir, "b")
	in := views.Input{Baselines: []views.BaselineTable{a.table, b.table}}
	_, g := sqlTextCheck(in, colRefs("country"))
	checks := sqlTextChecks(g)
	var nilPlan *sqlTextPlan
	if s, f, r := nilPlan.counts(); s+f+r != 0 {
		t.Errorf("no plan counts %d %d %d", s, f, r)
	}
	var m sqlTextMemo
	p, _ := m.plan(in, a.script, g, false)
	if s, f, r := p.counts(); s != 0 || f != 0 || r != 2 {
		t.Errorf("nothing known: skipped %d, forced %d, run %d", s, f, r)
	}
	m.record(p, &sqlsandbox.QueryError{Message: checks[1].what + " is not answered by the copy", Check: true})
	p, _ = m.plan(in, a.script, g, false)
	if s, f, r := p.counts(); s != 1 || f != 1 || r != 0 {
		t.Errorf("one clean, one declined: skipped %d, forced %d, run %d", s, f, r)
	}
}

// #3643: a check left out as remembered is not one a decline can name.
// Its text is not in the script, so an error that holds it and another
// check's names the other one only.
func TestSQLTextMemo_skippedIsNotNamed_3643(t *testing.T) {
	dir := t.TempDir()
	a, b := newMemoCase(t, dir, "a"), newMemoCase(t, dir, "b")
	in := views.Input{Baselines: []views.BaselineTable{a.table, b.table}}
	_, g := sqlTextCheck(in, colRefs("country"))
	checks := sqlTextChecks(g)
	var m sqlTextMemo
	// a clean, b unknown.
	p, _ := m.plan(in, a.script, g[:1], false)
	m.record(p, nil)
	p, sql := m.plan(in, a.script, g, false)
	if sql != checks[1].sql() {
		t.Fatalf("plan = %q", sql)
	}
	m.record(p, &sqlsandbox.QueryError{Message: checks[0].what + " is not answered by the copy; " + checks[1].what + " is not answered by the copy", Check: true})
	if _, sql := m.plan(in, a.script, g, false); sql != sqlsandbox.DeclineSQL("true", checks[1].what) {
		t.Errorf("after the decline of the check that ran: %q, want it remembered", sql)
	}
}

// #3643: the key drops only the comment block the script opens with. A line
// that starts with -- inside a quoted string further down is what a view
// reads, and two scripts that differ there are read apart.
func TestSQLTextMemo_headerOnly_3643(t *testing.T) {
	c := newMemoCase(t, t.TempDir(), "orders")
	g := c.guards(colRefs("country"))
	script := func(inside string) string {
		return "-- DuckDB views over a bintrail archive layout.\n-- Generated by bintrail test at 2026-12-19T17:40:53Z.\n--\n\n" +
			"CREATE VIEW x AS SELECT 'one\n" + inside + "\n' AS v;\n"
	}
	var m sqlTextMemo
	p, _ := m.plan(c.in, script("-- a"), g, false)
	m.record(p, nil)
	if _, sql := m.plan(c.in, script("-- b"), g, false); sql == "" {
		t.Errorf("two scripts that differ inside a quoted string read as the same")
	}
	if _, sql := m.plan(c.in, strings.Replace(script("-- a"), "17:40:53Z", "18:00:00Z", 1), g, false); sql != "" {
		t.Errorf("a script that differs only in its header was read again")
	}
	if got := sqlTextWithoutHeader("-- x\n\n  -- y\nSELECT 1;\n-- z\n"); got != "SELECT 1;\n-- z\n" {
		t.Errorf("sqlTextWithoutHeader = %q", got)
	}
	if got := sqlTextWithoutHeader("-- only a comment\n"); got != "" {
		t.Errorf("sqlTextWithoutHeader of a comment = %q", got)
	}
}
