//go:build integration

package reconstruct_test

import (
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3527 through the real fold and a real index: a copy stamped on one index,
// then the index dropped and created again, whose ids start over. The next
// refresh must not floor its fetch on the old stamp, and must not carry it
// into the files it writes either.

// footerOf reads the footer the refresh left for the table: the newest pair's
// with deltas, the table file's without.
func footerOf(t *testing.T, base string, deltas bool) baseline.DumpMetadata {
	t.Helper()
	path := base
	if deltas {
		chain, err := baseline.ListTableDelta(t.Context(), base)
		if err != nil || chain == nil {
			t.Fatalf("ListTableDelta(%s): chain=%v err=%v", base, chain, err)
		}
		path = chain.Last().Upserts
	}
	m, err := baseline.ReadParquetMetadata(path)
	if err != nil {
		t.Fatalf("footer of %s: %v", path, err)
	}
	return m
}

// stampOnOldIndex makes the first copy: one change with id 40, stamped 40,
// its event mark naming that change. Then the index is emptied, as a drop
// and create leaves it.
func stampOnOldIndex(t *testing.T, r *floorRig, deltas bool) {
	t.Helper()
	markStreamCaptured(t, r.db)
	insertOrdersEvent(t, r.db, r.schema, 40, 100, r.h0.Add(10*time.Minute), 2, "1", `{"id":1,"status":"A"}`)
	base, _ := r.runWith(t, r.h0.Add(30*time.Minute), deltas)
	m := footerOf(t, base, deltas)
	if m.LastEventID != 40 {
		t.Fatalf("first refresh: stamp = %d, want 40", m.LastEventID)
	}
	// The check reads the mark; without one this would test the no-mark rule.
	if mk := reconstruct.ParseEventMark(m.EventMark); mk == nil || mk.ID != 40 {
		t.Fatalf("first refresh: event mark = %q, want one naming event 40", m.EventMark)
	}
	testutil.MustExec(t, r.db, `DELETE FROM binlog_events`)
}

func TestReconstructParquet_indexCreatedAgain_3527(t *testing.T) {
	for _, deltas := range []bool{false, true} {
		name := "table file"
		if deltas {
			name = "table delta"
		}
		t.Run(name, func(t *testing.T) {
			// The new index holds fewer events than the old floor.
			t.Run("fewer events than the floor", func(t *testing.T) {
				r := newFloorRig(t)
				stampOnOldIndex(t, r, deltas)
				hour := func(n int, d time.Duration) time.Time { return r.h0.Add(time.Duration(n)*time.Hour + d) }
				insertOrdersEvent(t, r.db, r.schema, 2, 300, hour(1, 10*time.Minute), 3, "2", "")
				insertOrdersEvent(t, r.db, r.schema, 3, 400, hour(2, 10*time.Minute), 1, "4", `{"id":4,"status":"D"}`)
				base, _ := r.runWith(t, hour(1, 30*time.Minute), deltas)
				if got := stateOf(t, base, deltas); !equalStrings(got, []string{"1=A", "3=shipped"}) {
					t.Fatalf("after the index was created again: state = %v, want order 2 deleted", got)
				}
				if got := footerOf(t, base, deltas).LastEventID; got != 2 {
					t.Fatalf("stamp = %d, want 2, the new index's id (the old 40 must not be carried)", got)
				}

				// The refresh after: its anchor now carries a stamp and a mark of
				// the new index. A stamp of 40 carried beside that mark would be
				// trusted here and skip ids 3 and 4.
				insertOrdersEvent(t, r.db, r.schema, 4, 500, hour(2, 20*time.Minute), 2, "1", `{"id":1,"status":"B"}`)
				insertOrdersEvent(t, r.db, r.schema, 5, 600, hour(3, 10*time.Minute), 1, "5", `{"id":5,"status":"E"}`)
				base, _ = r.runWith(t, hour(2, 30*time.Minute), deltas)
				if got := stateOf(t, base, deltas); !equalStrings(got, []string{"1=B", "3=shipped", "4=D"}) {
					t.Fatalf("second refresh on the new index: state = %v", got)
				}
				if got := footerOf(t, base, deltas).LastEventID; got != 4 {
					t.Fatalf("second refresh: stamp = %d, want 4", got)
				}
			})

			// The new index has already grown past the old floor: the mark's
			// id names another event.
			t.Run("grown past the floor", func(t *testing.T) {
				r := newFloorRig(t)
				stampOnOldIndex(t, r, deltas)
				hour := func(n int, d time.Duration) time.Time { return r.h0.Add(time.Duration(n)*time.Hour + d) }
				insertOrdersEvent(t, r.db, r.schema, 5, 300, hour(1, 10*time.Minute), 3, "2", "")
				insertOrdersEvent(t, r.db, r.schema, 40, 400, hour(1, 20*time.Minute), 2, "3", `{"id":3,"status":"X"}`)
				insertOrdersEvent(t, r.db, r.schema, 45, 500, hour(2, 10*time.Minute), 1, "4", `{"id":4,"status":"D"}`)
				base, _ := r.runWith(t, hour(1, 30*time.Minute), deltas)
				if got := stateOf(t, base, deltas); !equalStrings(got, []string{"1=A", "3=X"}) {
					t.Fatalf("after the index was created again: state = %v, want order 2 deleted and order 3 changed", got)
				}
			})
		})
	}
}

// stateOf reads the table as the refresh left it: through the chain with
// deltas, the table file alone without.
func stateOf(t *testing.T, base string, deltas bool) []string {
	t.Helper()
	if deltas {
		return readOrdersState(t, base)
	}
	return readOrders(t, base)
}
