//go:build integration

package reconstruct

import (
	"context"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// idsStillName is what keeps a window from being read by id when the ids no
// longer name what the snapshot recorded (#3497): an index dropped and
// created again restarts them.
func TestIdsStillName_3497(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	ctx := context.Background()
	ins := func(id uint64, file string, start uint64) {
		testutil.MustExec(t, db, `INSERT INTO binlog_events
			(event_id, binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values, row_after)
			VALUES (?, ?, ?, ?, '2026-12-04 14:00:00', 'shop', 'orders', 2, '1', '{"id":1}')`, id, file, start, start+100)
	}
	ins(5, "binlog.000007", 0)
	ins(10, "binlog.000007", 100)
	mark := &EventMark{ID: 10, File: "binlog.000007", End: 200}
	after := uint64(10)
	check := func(what string, wantStill, wantGone bool) {
		t.Helper()
		still, gone, err := idsStillName(ctx, db, mark, after)
		if err != nil {
			t.Fatal(err)
		}
		if still != wantStill || gone != wantGone {
			t.Fatalf("%s: still %v gone %v, want %v %v", what, still, gone, wantStill, wantGone)
		}
	}
	check("the mark's event in place", true, false)

	// A restarted capture's cleanup deleted it and indexed it again higher.
	testutil.MustExec(t, db, `DELETE FROM binlog_events WHERE event_id = 10`)
	ins(11, "binlog.000007", 100)
	check("deleted with older rows left, index past it", true, true)

	// The index dropped and created again: ids start over below the mark.
	testutil.MustExec(t, db, `DELETE FROM binlog_events`)
	ins(2, "binlog.000002", 100)
	check("ids started over below the mark", false, false)

	// ...and grew past it: the mark's id names another event.
	for id := uint64(3); id <= 12; id++ {
		ins(id, "binlog.000002", 100*id)
	}
	check("the mark's id names another event", false, false)

	// Rotation dropped the mark's hour with every older row.
	testutil.MustExec(t, db, `DELETE FROM binlog_events WHERE event_id <= 10`)
	mark = &EventMark{ID: 10, File: "binlog.000002", End: 1100}
	check("rotated away with every older row", true, false)

	// Gone, and the index has not reached the cut the window starts after
	// (a cut by id above the mark): not the index the cut was taken on.
	after = 20
	check("gone, index below the cut by id", false, false)
}
