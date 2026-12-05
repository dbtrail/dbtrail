//go:build integration

package console

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3547: in fresh mode, while the index holds no captured change, a MySQL
// port statement is answered from the snapshot with #3215's warning in its
// own words (mysqlNothingCapturedReason) unless capture is KNOWN to be caught
// up with the source and nothing changed since the snapshot: then nothing
// is missing, and nothing is said. Anything not known keeps the warning, in
// the same words.

// stampCaughtUp sets capture's caught-up stamp to ago before the index's
// clock (negative: ahead of it), and forgets the sample the server kept, so
// the next statement reads it.
func stampCaughtUp(r *unchangedRig, ago time.Duration) {
	r.t.Helper()
	testutil.MustExec(r.t, r.db, "UPDATE stream_state SET caught_up_at = UTC_TIMESTAMP(6) - INTERVAL ? MICROSECOND WHERE id = 1", ago.Microseconds())
	forgetCaptureSample(r)
}

func forgetCaptureSample(r *unchangedRig) {
	r.s.copyAges.mu.Lock()
	r.s.copyAges.by = nil
	r.s.copyAges.mu.Unlock()
}

// answerSettled runs stmt until its answer is not one still waiting on a tail.
func answerSettled(t *testing.T, q *SQLOnCopy, stmt string, sess sqlsandbox.Session) (sqlsandbox.Result, error) {
	t.Helper()
	return runUntil(t, q, stmt, sess, func(res sqlsandbox.Result, err error) bool {
		return err == nil && !strings.Contains(res.Note, "not ready yet")
	})
}

// checkSilent checks an answer from the snapshot with no warning, not
// counted as older data on a routed connection.
func checkSilent(t *testing.T, r *unchangedRig, q *SQLOnCopy, res sqlsandbox.Result, err error, snapshot string) {
	t.Helper()
	if err != nil {
		t.Fatalf("got %v, want the snapshot's answer", err)
	}
	if fmt.Sprint(res.Rows) != snapshot || res.Note != "" {
		t.Fatalf("%v with note %q, want %s with no warning", res.Rows, res.Note, snapshot)
	}
	before := r.s.RouterNumbers().Servers[q.id].HeavyOlderOnCopy[PGOlderTailsNotReady]
	q.NoteRoute("copy")
	if after := r.s.RouterNumbers().Servers[q.id].HeavyOlderOnCopy[PGOlderTailsNotReady]; after != before {
		t.Errorf("heavy_older_on_copy tails_not_ready %d -> %d for an answer that misses nothing", before, after)
	}
}

// Capture caught up, nothing captured: no warning. A table keyed by an
// integer in GTID mode, routed and not, and one keyed by text in position
// mode (the quickstart's), not routed. The same rig with no stamp gives the
// warning first. Kept to these statements on purpose: each runs on a real
// worker, and the package's CI shard runs close to its time limit; the
// decision's other cases are TestIntegrationMySQLNothingMissingKeeps_3547.
func TestIntegrationFreshCaughtUpNothingCapturedSilent_3547(t *testing.T) {
	cases := []struct {
		mode, key string
		sessions  int
	}{
		{"gtid", "int", len(sessions3215)},
		{"position", "text", 1},
	}
	for _, c := range cases {
		t.Run(c.mode+" mode, "+c.key+" key", func(t *testing.T) {
			r := newUnsaidRig(t)
			r.s.sourceLogScope = fakeLogScope{ok: true}
			if c.mode == "position" {
				testutil.MustExec(t, r.db, "UPDATE stream_state SET mode = 'position', gtid_set = NULL WHERE id = 1")
			}
			tbl := r.table(nil)
			if c.key == "text" {
				tbl = textKeyTable(r)
			}
			stmt := "SELECT id, status FROM shop." + tbl.Table + " ORDER BY id"
			for _, sc := range sessions3215[len(sessions3215)-c.sessions:] {
				t.Run(sc.name, func(t *testing.T) {
					q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
					testutil.MustExec(t, r.db, "UPDATE stream_state SET caught_up_at = NULL WHERE id = 1")
					forgetCaptureSample(r)
					res, err := answerSettled(t, q, stmt, sc.sess)
					checkSaidWith(t, r, q, res, err, sc.sess, "[[1 new]]", mysqlNothingCapturedReason)
					stampCaughtUp(r, 5*time.Second)
					res, err = answerSettled(t, q, stmt, sc.sess)
					checkSilent(t, r, q, res, err, "[[1 new]]")
				})
			}
		})
	}
}

// The warning stays, in the nothing-captured words, on real statements
// routed and not: with no stamp, and with a source that leaves a database out
// of its binary log (binlog-do-db) under a fresh stamp. Every other case is
// decided by mysqlNothingMissingWhy alone, TestIntegrationMySQLNothingMissingKeeps_3547.
func TestIntegrationFreshNothingCapturedNotKnownSaid_3547(t *testing.T) {
	r := newUnsaidRig(t)
	tbl := r.table(nil)
	stmt := "SELECT id, status FROM shop." + tbl.Table + " ORDER BY id"
	cases := []struct {
		name  string
		setup func()
	}{
		{"no stamp", func() {
			r.s.sourceLogScope = fakeLogScope{ok: true}
			testutil.MustExec(r.t, r.db, "UPDATE stream_state SET caught_up_at = NULL WHERE id = 1")
			forgetCaptureSample(r)
		}},
		{"source leaves a database out of its binary log (binlog-do-db)", func() {
			r.s.sourceLogScope = fakeLogScope{why: "the source writes only some databases to its binary log (binlog-do-db)"}
			stampCaughtUp(r, 5*time.Second)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.setup()
			for _, sc := range sessions3215 {
				t.Run(sc.name, func(t *testing.T) {
					q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
					res, err := answerSettled(t, q, stmt, sc.sess)
					checkSaidWith(t, r, q, res, err, sc.sess, "[[1 new]]", mysqlNothingCapturedReason)
				})
			}
		})
	}
}

// mysqlNothingMissingWhy keeps the warning for each thing the stamp does not
// cover, on one rig: each case is applied, asked, and undone, and the rig is
// asked again after it to show the undo left nothing missing.
func TestIntegrationMySQLNothingMissingKeeps_3547(t *testing.T) {
	r, k := newTailRig(t)
	r.s.sourceLogScope = fakeLogScope{ok: true}
	tbl := r.table(nil)
	stampCaughtUp(r, 5*time.Second)
	ctx := withTailsFor(context.Background(), bootServerID)
	tables := []views.BaselineTable{tbl}
	outside := newTailKeeper(newIndexTailSource(r.s, r.b).capturing(func(_, table string) bool { return table != tbl.Table }),
		t.TempDir(), tailBudget{Keys: 1000}, time.Minute, time.Hour)
	restamp := func() { stampCaughtUp(r, 5*time.Second) }
	cases := []struct {
		name   string
		keeper *tailKeeper
		apply  func() (undo func())
		want   string
	}{
		{"no stamp", nil, func() func() {
			testutil.MustExec(r.t, r.db, "UPDATE stream_state SET caught_up_at = NULL WHERE id = 1")
			forgetCaptureSample(r)
			return restamp
		}, "not known to be caught up"},
		{"stamp older than the window (capture cut or behind)", nil, func() func() {
			stampCaughtUp(r, 3*caughtUpWindow)
			return restamp
		}, "not known to be caught up"},
		{"stamp far ahead of the index's clock", nil, func() func() {
			stampCaughtUp(r, -3*caughtUpWindow)
			return restamp
		}, "not known to be caught up"},
		{"table outside what capture records", outside, func() func() { return func() {} }, "outside what capture records"},
		{"schema change since the snapshot", nil, func() func() {
			testutil.MustExec(r.t, r.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query) VALUES (UTC_TIMESTAMP(), 'binlog.000008', 40, 'shop', ?, 'ALTER TABLE', ?)`,
				tbl.Table, "ALTER TABLE "+tbl.Table+" ADD COLUMN note varchar(8)")
			return func() { testutil.MustExec(r.t, r.db, "DELETE FROM schema_changes") }
		}, "had a schema change"},
		{"source server changed since the snapshot", nil, func() func() {
			testutil.MustExec(r.t, r.db, `INSERT INTO bintrail_server_changes (bintrail_id, field_changed, old_value, new_value, detected_at) VALUES ('11111111-2222-3333-4444-555555555555', 'server_uuid', 'a', 'b', UTC_TIMESTAMP())`)
			return func() { testutil.MustExec(r.t, r.db, "DELETE FROM bintrail_server_changes") }
		}, "identity changed"},
		{"capture lost events since the snapshot", nil, func() func() {
			testutil.MustExec(r.t, r.db, "UPDATE stream_state SET gap_lost_at = UTC_TIMESTAMP() WHERE id = 1")
			return func() { testutil.MustExec(r.t, r.db, "UPDATE stream_state SET gap_lost_at = NULL WHERE id = 1") }
		}, "lost events"},
		{"index began after the snapshot", nil, func() func() {
			r.partitionFrom(time.Now().UTC().Add(-time.Hour))
			return func() { r.partitionFrom(r.stamp.Truncate(time.Hour).Add(-8 * time.Hour)) }
		}, "no longer holds every change"},
		{"source leaves a database out of its binary log (binlog-do-db)", nil, func() func() {
			r.s.sourceLogScope = fakeLogScope{why: "the source writes only some databases to its binary log (binlog-do-db)"}
			return func() { r.s.sourceLogScope = fakeLogScope{ok: true} }
		}, "binlog-do-db"},
		{"source's binary log scope not read here", nil, func() func() {
			r.s.sourceLogScope = nil
			return func() { r.s.sourceLogScope = fakeLogScope{ok: true} }
		}, "not read here"},
	}
	if why := r.s.mysqlNothingMissingWhy(ctx, r.b, k, tables); why != "" {
		t.Fatalf("before the cases: %q, want nothing missing", why)
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			keeper := k
			if c.keeper != nil {
				keeper = c.keeper
			}
			undo := c.apply()
			why := r.s.mysqlNothingMissingWhy(ctx, r.b, keeper, tables)
			undo()
			t.Logf("%s", why)
			if why == "" || !strings.Contains(why, c.want) {
				t.Errorf("%q, want the warning kept, saying %q", why, c.want)
			}
			if why := r.s.mysqlNothingMissingWhy(ctx, r.b, k, tables); why != "" {
				t.Fatalf("after undoing it: %q, want nothing missing", why)
			}
		})
	}
}

// With capture caught up, the first change captured (of another table) ends
// the nothing-captured case: a table that cannot have a tail gets #3215's
// usual warning, and one that can reads its tail, as before.
func TestIntegrationFreshCaughtUpFirstChange_3547(t *testing.T) {
	r := newUnsaidRig(t)
	r.s.sourceLogScope = fakeLogScope{ok: true}
	text := textKeyTable(r)
	good := r.table(nil)
	stampCaughtUp(r, 5*time.Second)
	r.change(good.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, time.Now().UTC().Add(-time.Hour).Truncate(time.Second))
	for _, sc := range sessions3215 {
		t.Run(sc.name, func(t *testing.T) {
			q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
			res, err := runUntil(t, q, "SELECT id, status FROM shop."+text.Table+" ORDER BY id", sc.sess, said)
			checkSaid(t, r, q, res, err, sc.sess, "[[1 new]]")
			res, err = runUntil(t, q, "SELECT id, status FROM shop."+good.Table+" ORDER BY id", sc.sess, func(res sqlsandbox.Result, err error) bool {
				return err == nil && fmt.Sprint(res.Rows) == "[[1 paid]]"
			})
			if err != nil || fmt.Sprint(res.Rows) != "[[1 paid]]" || res.Note != "" {
				t.Fatalf("the captured table: %v %v %q, want its recent change with no warning", res.Rows, err, res.Note)
			}
		})
	}
}

// mysqlNothingMissing on its own: the proof reads the index AFTER the stamp,
// so a change indexed after the statement found the index empty is seen;
// and it says nothing is missing only for a statement of a known server,
// over the index's tail source, with the tables capture records known.
func TestIntegrationMySQLNothingMissing_3547(t *testing.T) {
	r, k := newTailRig(t)
	r.s.sourceLogScope = fakeLogScope{ok: true}
	tbl := r.table(nil)
	stampCaughtUp(r, 5*time.Second)
	ctx := withTailsFor(context.Background(), bootServerID)
	tables := []views.BaselineTable{tbl}
	if why := r.s.mysqlNothingMissingWhy(ctx, r.b, k, tables); why != "" {
		t.Fatalf("caught up, nothing changed: %q, want nothing missing", why)
	}
	kept := func(name string, ctx context.Context, k *tailKeeper, tables []views.BaselineTable, want string) {
		t.Helper()
		why := r.s.mysqlNothingMissingWhy(ctx, r.b, k, tables)
		t.Logf("%s: %s", name, why)
		if !strings.Contains(why, want) || why == "" {
			t.Errorf("%s: %q, want the warning kept, saying %q", name, why, want)
		}
	}
	kept("no server id", context.Background(), k, tables, "names no server")
	unknown := newTailKeeper(newIndexTailSource(r.s, r.b), t.TempDir(), tailBudget{Keys: 1000}, time.Minute, time.Hour)
	kept("capture's tables not known", ctx, unknown, tables, "capture records is not known")
	kept("no table", ctx, k, nil, "no table")
	// The source's binary log scope: asked only once the stamp holds, so a
	// capture cut from a source that is down opens no connection to it.
	calls := &atomic.Int32{}
	r.s.sourceLogScope = fakeLogScope{why: "the source writes only some databases to its binary log (binlog-do-db)", calls: calls}
	kept("source filters its binary log", ctx, k, tables, "binlog-do-db")
	if calls.Load() != 1 {
		t.Errorf("the scope was asked %d times, want 1", calls.Load())
	}
	stampCaughtUp(r, 3*caughtUpWindow)
	kept("stamp too old", ctx, k, tables, "not known to be caught up")
	if calls.Load() != 1 {
		t.Errorf("the scope was asked with a stale stamp (%d calls): the stamp comes first", calls.Load())
	}
	stampCaughtUp(r, 5*time.Second)
	r.s.sourceLogScope = nil
	kept("scope not read here", ctx, k, tables, "not read here")
	r.s.sourceLogScope = fakeLogScope{ok: true}
	kept("server not known", withTailsFor(context.Background(), "no-such-server"), k, tables, "not known")
	// What the whole check costs a statement while the index is empty
	// (#3547): measured, not cached.
	const n = 20
	began := time.Now()
	for range n {
		if why := r.s.mysqlNothingMissingWhy(ctx, r.b, k, tables); why != "" {
			t.Fatalf("caught up, nothing changed: %q", why)
		}
	}
	t.Logf("cost: %v per statement over %d runs (index on the test MySQL)", time.Since(began)/n, n)
	// A change indexed after the statement read the index empty, before the
	// stamp is read: the proof's lookups find it.
	r.change(tbl.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, time.Now().UTC().Truncate(time.Second))
	forgetCaptureSample(r)
	kept("a change since the snapshot", ctx, k, tables, "changed since its snapshot")
}

// fakeLogScope is a SourceLogScopeReader that answers ok, or why not, and
// counts its calls when calls is set.
type fakeLogScope struct {
	ok    bool
	why   string
	calls *atomic.Int32
}

func (f fakeLogScope) SourceLogsEverything(context.Context, ServerEntry) (bool, string) {
	if f.calls != nil {
		f.calls.Add(1)
	}
	return f.ok, f.why
}
