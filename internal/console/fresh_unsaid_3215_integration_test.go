//go:build integration

package console

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3215: in fresh mode, with capture caught up, a MySQL port statement that
// reads a table whose recent changes cannot be laid over its snapshot now is
// answered from the snapshot, every table of it, with the warning that says
// so, on a connection that routes and on one that does not. It is never
// refused (a routed one is not sent to MySQL), and a routed one is counted
// under heavy_older_on_copy. The case of a table capture does not record is
// TestIntegrationPGTailsUnsaid_3116.

const unsaid3215 = "cannot all be laid over the snapshot now"

// newUnsaidRig is newTailRig whose statements run on a real engine, with
// every table captured, and the tables of textKeys keyed by text in the
// schema snapshot (the copy's own key is the file's, tableWithKey).
func newUnsaidRig(t *testing.T) *unchangedRig {
	t.Helper()
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r, _ := newTailRig(t)
	r.s.sqlRunner = sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
	r.s.sqlLimits = resolveSQLLimits(sqlsandbox.Limits{})
	r.b.baselineConfigured = true
	r.s.tailCapturesHook = func(string) (func(string, string) bool, bool) { return nil, true }
	if r.s.routing == nil {
		r.s.routing = newRoutingStats(time.Now(), nil)
	}
	return r
}

// textKeyTable is a table of r whose key is text, in its copy and in the
// index's schema snapshot: it never has a tail (reconstruct.TailKeyRefusal).
func textKeyTable(r *unchangedRig) views.BaselineTable {
	r.t.Helper()
	var md map[string]string
	tbl := r.table(func(m map[string]string) { md = m })
	ddl := "CREATE TABLE `" + tbl.Table + "` (\n  `id` varchar(32) NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	md[baseline.MetaKeyCreateTableSQL] = ddl
	r.write(tbl.Path, ddl, md)
	tables := map[string]*metadata.TableMeta{}
	for i := 1; i <= 20; i++ {
		name := "t" + strconv.Itoa(i)
		typ := "int"
		if name == tbl.Table {
			typ = "varchar"
		}
		tables["shop."+name] = &metadata.TableMeta{Schema: "shop", Table: name, PKColumns: []string{"id"}, Columns: []metadata.ColumnMeta{
			{Name: "id", OrdinalPosition: 1, IsPK: true, DataType: typ, ColumnType: typ},
			{Name: "status", OrdinalPosition: 2, DataType: "varchar", ColumnType: "varchar(32)"},
		}}
	}
	r.b.resolver = metadata.NewResolverFromTables(1, tables)
	return tbl
}

// runUntil runs stmt on q until done says its answer is the one waited for,
// or 30 s pass; the last answer either way.
func runUntil(t *testing.T, q *SQLOnCopy, stmt string, sess sqlsandbox.Session, done func(sqlsandbox.Result, error) bool) (sqlsandbox.Result, error) {
	t.Helper()
	limit := time.Now().Add(30 * time.Second)
	for {
		res, err := q.Run(context.Background(), stmt, "", sess)
		if done(res, err) || time.Now().After(limit) {
			return res, err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// said is whether a statement's answer came with the #3215 warning.
func said(res sqlsandbox.Result, err error) bool {
	return err == nil && strings.Contains(res.Note, unsaid3215)
}

// checkSaid checks an answer from the snapshot with the warning, counted on
// a routed connection once the port makes it the answer.
func checkSaid(t *testing.T, r *unchangedRig, q *SQLOnCopy, res sqlsandbox.Result, err error, sess sqlsandbox.Session, snapshot string) {
	t.Helper()
	checkSaidWith(t, r, q, res, err, sess, snapshot, unsaid3215)
}

// checkSaidWith is checkSaid for a warning whose reason holds reason.
func checkSaidWith(t *testing.T, r *unchangedRig, q *SQLOnCopy, res sqlsandbox.Result, err error, sess sqlsandbox.Session, snapshot, reason string) {
	t.Helper()
	var changed *sqlsandbox.MayHaveChangedError
	if errors.As(err, &changed) {
		t.Fatalf("refused (%s): the statement would go to MySQL", changed.Reason)
	}
	if err != nil {
		t.Fatalf("got %v, want the snapshot's answer", err)
	}
	if fmt.Sprint(res.Rows) != snapshot {
		t.Errorf("rows %v, want the snapshot's %s", res.Rows, snapshot)
	}
	if !strings.Contains(res.Note, reason) || !strings.HasPrefix(res.Note, "Answered from its snapshot") {
		t.Errorf("note %q, want the snapshot's warning", res.Note)
	}
	t.Logf("the warning: %s", res.Note)
	if PGOlderKind(res.Note) != PGOlderTailsNotReady {
		t.Errorf("the note's kind %q, want %q", PGOlderKind(res.Note), PGOlderTailsNotReady)
	}
	before := r.s.RouterNumbers().Servers[q.id].HeavyOlderOnCopy[PGOlderTailsNotReady]
	q.NoteRoute("copy")
	// last_answer: the copy's, with the snapshot's age (the snapshot is 72
	// hours old, the changes an hour), never the age of recent changes.
	status := q.lastAnswerStatus(context.Background())
	t.Logf("last_answer: %v", status)
	for _, row := range status {
		if row[0] == "last_answer" && row[1] != "copy" {
			t.Errorf("last_answer %q, want copy", row[1])
		}
		if row[0] == "last_answer_age_seconds" && row[1] != "unknown" {
			if secs, _ := strconv.Atoi(row[1]); secs < 2*3600 {
				t.Errorf("last_answer_age_seconds %s: the age of the recent changes, not the snapshot's", row[1])
			}
		}
	}
	after := r.s.RouterNumbers().Servers[q.id].HeavyOlderOnCopy[PGOlderTailsNotReady]
	want := before
	if sess.StrictStar {
		want++
	}
	if after != want {
		t.Errorf("heavy_older_on_copy tails_not_ready %d -> %d, want %d (routed %v)", before, after, want, sess.StrictStar)
	}
}

var sessions3215 = []struct {
	name string
	sess sqlsandbox.Session
}{
	{"routed", sqlsandbox.Session{StrictStar: true}},
	{"not routed", sqlsandbox.Session{}},
}

// A table keyed by text never has a tail: a statement over it alone, and
// one over it among tables whose recent changes are ready, is answered from
// the snapshot with the warning.
func TestIntegrationFreshTextKeyTableSaid_3215(t *testing.T) {
	r := newUnsaidRig(t)
	good1, good2 := r.table(nil), r.table(nil)
	text := textKeyTable(r)
	hourAgo := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	r.change(good1.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, hourAgo)
	r.change(good2.Table, event.EventUpdate, "1", "paid", "binlog.000008", 200, hourAgo)
	alone := "SELECT id, status FROM shop." + text.Table + " ORDER BY id"
	among := "SELECT a.id, a.status, b.status, c.status FROM shop." + good1.Table +
		" a JOIN shop." + good2.Table + " b ON b.id = a.id JOIN shop." + text.Table + " c ON c.id = '1' ORDER BY a.id"
	goodOnly := "SELECT a.id, a.status, b.status FROM shop." + good1.Table +
		" a JOIN shop." + good2.Table + " b ON b.id = a.id ORDER BY a.id"
	for _, sc := range sessions3215 {
		t.Run(sc.name, func(t *testing.T) {
			q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			// The two good tables alone read their recent changes, once
			// they are built: capture is caught up.
			res, err := runUntil(t, q, goodOnly, sc.sess, func(res sqlsandbox.Result, err error) bool {
				return err == nil && fmt.Sprint(res.Rows) == "[[1 paid paid]]"
			})
			if err != nil || fmt.Sprint(res.Rows) != "[[1 paid paid]]" || res.Note != "" {
				t.Fatalf("the good tables: %v %v %q, want their recent changes with no warning", res.Rows, err, res.Note)
			}
			q.NoteRoute("copy")
			t.Run("the text-keyed table alone", func(t *testing.T) {
				res, err := runUntil(t, q, alone, sc.sess, said)
				checkSaid(t, r, q, res, err, sc.sess, "[[1 new]]")
			})
			t.Run("one table keyed by text among two good ones", func(t *testing.T) {
				res, err := runUntil(t, q, among, sc.sess, said)
				// All or nothing: the good tables read as of their snapshot too.
				checkSaid(t, r, q, res, err, sc.sess, "[[1 new new new]]")
			})
		})
	}
}

// While the index holds no captured change (a new install, before the first
// write, or capture broken from its first day), a table that cannot have a
// tail is read from its snapshot with a warning in its own words, counted as
// the others. With the first change captured, of any table, the warning
// gives the usual reason.
func TestIntegrationFreshNothingCapturedSaid_3215(t *testing.T) {
	r := newUnsaidRig(t)
	text := textKeyTable(r)
	other := r.table(nil)
	stmt := "SELECT id, status FROM shop." + text.Table + " ORDER BY id"
	for _, sc := range sessions3215 {
		t.Run("nothing captured, "+sc.name, func(t *testing.T) {
			q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			res, err := runUntil(t, q, stmt, sc.sess, func(res sqlsandbox.Result, err error) bool {
				return err == nil && strings.Contains(res.Note, mysqlNothingCapturedReason)
			})
			checkSaidWith(t, r, q, res, err, sc.sess, "[[1 new]]", mysqlNothingCapturedReason)
		})
	}
	r.change(other.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, time.Now().UTC().Add(-time.Hour).Truncate(time.Second))
	for _, sc := range sessions3215 {
		t.Run("a change captured, "+sc.name, func(t *testing.T) {
			q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			res, err := runUntil(t, q, stmt, sc.sess, said)
			checkSaid(t, r, q, res, err, sc.sess, "[[1 new]]")
		})
	}
}

// A snapshot that does not record its binlog position has no tail, and is
// read as before #3215, with nothing said: alone, and beside a table whose
// changes are ready. Beside a table keyed by text, the text key's warning
// comes.
func TestIntegrationFreshUnanchoredSnapshotSilent_3215(t *testing.T) {
	r := newUnsaidRig(t)
	unanchored := r.table(func(md map[string]string) {
		delete(md, baseline.MetaKeyBinlogFile)
		delete(md, baseline.MetaKeyBinlogPos)
	})
	good := r.table(nil)
	text := textKeyTable(r)
	r.change(good.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, time.Now().UTC().Add(-time.Hour).Truncate(time.Second))
	silent := func(t *testing.T, q *SQLOnCopy, stmt string, sess sqlsandbox.Session, snapshot string) {
		t.Helper()
		res, err := runUntil(t, q, stmt, sess, func(res sqlsandbox.Result, err error) bool {
			return err == nil && !strings.Contains(res.Note, "not ready yet")
		})
		if err != nil || fmt.Sprint(res.Rows) != snapshot || res.Note != "" {
			t.Fatalf("%v %v %q, want %s with no warning", res.Rows, err, res.Note, snapshot)
		}
		before := r.s.RouterNumbers().Servers[q.id].HeavyOlderOnCopy[PGOlderTailsNotReady]
		q.NoteRoute("copy")
		if after := r.s.RouterNumbers().Servers[q.id].HeavyOlderOnCopy[PGOlderTailsNotReady]; after != before {
			t.Errorf("heavy_older_on_copy tails_not_ready %d -> %d for a snapshot with no binlog position", before, after)
		}
	}
	alone := "SELECT id, status FROM shop." + unanchored.Table + " ORDER BY id"
	withGood := "SELECT a.id, a.status, b.status FROM shop." + unanchored.Table + " a JOIN shop." + good.Table + " b ON b.id = a.id ORDER BY a.id"
	withText := "SELECT a.id, a.status, c.status FROM shop." + unanchored.Table + " a JOIN shop." + text.Table + " c ON c.id = '1' ORDER BY a.id"
	for _, sc := range sessions3215 {
		t.Run(sc.name, func(t *testing.T) {
			q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			t.Run("alone", func(t *testing.T) { silent(t, q, alone, sc.sess, "[[1 new]]") })
			t.Run("beside a table whose changes are ready", func(t *testing.T) {
				// All or nothing: the good table reads its snapshot too.
				silent(t, q, withGood, sc.sess, "[[1 new new]]")
			})
			t.Run("beside a table keyed by text", func(t *testing.T) {
				res, err := runUntil(t, q, withText, sc.sess, said)
				checkSaid(t, r, q, res, err, sc.sess, "[[1 new new]]")
			})
		})
	}
}

// A table capture does not record is warned of even when its snapshot also
// records no binlog position: capture not recording it is the reason it has
// no tail, as Start decides it, and that one is the issue's.
func TestIntegrationFreshUncapturedUnanchoredSaid_3215(t *testing.T) {
	r := newUnsaidRig(t)
	uncaptured := r.table(func(md map[string]string) {
		delete(md, baseline.MetaKeyBinlogFile)
		delete(md, baseline.MetaKeyBinlogPos)
	})
	good := r.table(nil)
	r.s.tailCapturesHook = func(string) (func(string, string) bool, bool) {
		return func(_, table string) bool { return table != uncaptured.Table }, true
	}
	r.change(good.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, time.Now().UTC().Add(-time.Hour).Truncate(time.Second))
	stmt := "SELECT id, status FROM shop." + uncaptured.Table + " ORDER BY id"
	for _, sc := range sessions3215 {
		t.Run(sc.name, func(t *testing.T) {
			q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			res, err := runUntil(t, q, stmt, sc.sess, said)
			checkSaid(t, r, q, res, err, sc.sess, "[[1 new]]")
		})
	}
}

// A tail over its budget stops advancing while the other table's goes on:
// tails at two instants, so a statement over both reads neither, and says so.
func TestIntegrationFreshTailOverBudgetSaid_3215(t *testing.T) {
	was := tailBudgetFromEnv
	tailBudgetFromEnv = func() tailBudget { return tailBudget{Keys: 2} }
	t.Cleanup(func() { tailBudgetFromEnv = was })
	r := newUnsaidRig(t)
	frozen, moving := r.table(nil), r.table(nil)
	hourAgo := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	r.change(frozen.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, hourAgo)
	r.change(moving.Table, event.EventUpdate, "1", "paid", "binlog.000008", 200, hourAgo)
	stmt := "SELECT a.id, a.status, b.status FROM shop." + frozen.Table +
		" a JOIN shop." + moving.Table + " b ON b.id = a.id ORDER BY a.id"
	q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
	res, err := runUntil(t, q, stmt, sqlsandbox.Session{}, func(res sqlsandbox.Result, err error) bool {
		return err == nil && fmt.Sprint(res.Rows) == "[[1 paid paid]]"
	})
	if err != nil || fmt.Sprint(res.Rows) != "[[1 paid paid]]" || res.Note != "" {
		t.Fatalf("before the budget: %v %v %q, want both tables' recent changes", res.Rows, err, res.Note)
	}
	// Three more keys: past the budget of 2, the tail stops advancing.
	now := time.Now().UTC().Truncate(time.Second)
	for i, key := range []string{"2", "3", "4"} {
		r.change(frozen.Table, event.EventInsert, key, "more", "binlog.000009", uint64(100*(i+1)), now)
	}
	r.change(moving.Table, event.EventUpdate, "1", "late", "binlog.000009", 900, now)
	for _, sc := range sessions3215 {
		t.Run(sc.name, func(t *testing.T) {
			q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			res, err := runUntil(t, q, stmt, sc.sess, said)
			checkSaid(t, r, q, res, err, sc.sess, "[[1 new new]]")
		})
	}
}
