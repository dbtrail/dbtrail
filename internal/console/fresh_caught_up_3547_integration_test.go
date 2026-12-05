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

// Capture caught up, nothing captured: no warning, for a table keyed by an
// integer and one keyed by text, routed and not, with capture in GTID mode
// and in position mode. The same rig with no stamp gives the warning first.
func TestIntegrationFreshCaughtUpNothingCapturedSilent_3547(t *testing.T) {
	for _, mode := range []string{"gtid", "position"} {
		for _, key := range []string{"int", "text"} {
			t.Run(mode+" mode, "+key+" key", func(t *testing.T) {
				r := newUnsaidRig(t)
				r.s.sourceLogScope = fakeLogScope{ok: true}
				if mode == "position" {
					testutil.MustExec(t, r.db, "UPDATE stream_state SET mode = 'position', gtid_set = NULL WHERE id = 1")
				}
				tbl := r.table(nil)
				if key == "text" {
					tbl = textKeyTable(r)
				}
				stmt := "SELECT id, status FROM shop." + tbl.Table + " ORDER BY id"
				for _, sc := range sessions3215 {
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
}

// Capture not known to be caught up, or something since the snapshot the
// stamp does not cover: the warning stays, in the nothing-captured words.
func TestIntegrationFreshNothingCapturedNotKnownSaid_3547(t *testing.T) {
	cases := []struct {
		name  string
		setup func(r *unchangedRig, tbl views.BaselineTable)
	}{
		{"no stamp", func(r *unchangedRig, _ views.BaselineTable) {
			testutil.MustExec(r.t, r.db, "UPDATE stream_state SET caught_up_at = NULL WHERE id = 1")
			forgetCaptureSample(r)
		}},
		{"stamp older than the window (capture cut or behind)", func(r *unchangedRig, _ views.BaselineTable) {
			stampCaughtUp(r, 3*caughtUpWindow)
		}},
		{"stamp far ahead of the index's clock", func(r *unchangedRig, _ views.BaselineTable) {
			stampCaughtUp(r, -3*caughtUpWindow)
		}},
		{"table outside what capture records", func(r *unchangedRig, tbl views.BaselineTable) {
			r.s.tailCapturesHook = func(string) (func(string, string) bool, bool) {
				return func(_, table string) bool { return table != tbl.Table }, true
			}
		}},
		{"schema change since the snapshot", func(r *unchangedRig, tbl views.BaselineTable) {
			testutil.MustExec(r.t, r.db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query) VALUES (UTC_TIMESTAMP(), 'binlog.000008', 40, 'shop', ?, 'ALTER TABLE', ?)`,
				tbl.Table, "ALTER TABLE "+tbl.Table+" ADD COLUMN note varchar(8)")
		}},
		{"source server changed since the snapshot", func(r *unchangedRig, _ views.BaselineTable) {
			testutil.MustExec(r.t, r.db, `INSERT INTO bintrail_server_changes (bintrail_id, field_changed, old_value, new_value, detected_at) VALUES ('11111111-2222-3333-4444-555555555555', 'server_uuid', 'a', 'b', UTC_TIMESTAMP())`)
		}},
		{"capture lost events since the snapshot", func(r *unchangedRig, _ views.BaselineTable) {
			testutil.MustExec(r.t, r.db, "UPDATE stream_state SET gap_lost_at = UTC_TIMESTAMP() WHERE id = 1")
		}},
		{"index began after the snapshot", func(r *unchangedRig, _ views.BaselineTable) {
			r.partitionFrom(time.Now().UTC().Add(-time.Hour))
		}},
		{"source leaves a database out of its binary log (binlog-do-db)", func(r *unchangedRig, _ views.BaselineTable) {
			r.s.sourceLogScope = fakeLogScope{why: "the source writes only some databases to its binary log (binlog-do-db)"}
		}},
		{"source's binary log scope not read here", func(r *unchangedRig, _ views.BaselineTable) {
			r.s.sourceLogScope = nil
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newUnsaidRig(t)
			r.s.sourceLogScope = fakeLogScope{ok: true}
			tbl := r.table(nil)
			stampCaughtUp(r, 5*time.Second)
			c.setup(r, tbl)
			stmt := "SELECT id, status FROM shop." + tbl.Table + " ORDER BY id"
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
