//go:build integration

package consoleapp

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A statement that changes a column's type and a row changed after it, both
// written while capture is stopped (#3837), on the real capture. Capture
// reads the statement seconds after the row change's time, so the schema
// snapshot it takes is dated after the change. A reader of the row's changes
// must answer the value the source has, not the value as the index stores it
// read with the type from before the statement.
func TestIntegrationTypeChangeReadLate_3837(t *testing.T) {
	for _, c := range []struct{ name, before, after, val string }{
		{"varchar to text", "VARCHAR(40) NULL", "TEXT NULL", "'hello'"},
		{"varchar to blob", "VARCHAR(40) NULL", "BLOB NULL", "'hello'"},
		{"enum reordered", "ENUM('a','b') NULL", "ENUM('b','a') NULL", "'a'"},
		{"set reordered", "SET('a','b','c') NULL", "SET('c','b','a') NULL", "'a'"},
		{"text to varchar", "TEXT NULL", "VARCHAR(40) NULL", "'beef'"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRereadRig(t)
			testutil.MustExec(t, r.src, "ALTER TABLE orders ADD COLUMN memo "+c.before)
			r.captured(t)
			// A snapshot's time is rounded to the second: the one of the ADD
			// must not be dated after the row change below.
			time.Sleep(1100 * time.Millisecond)
			if err := r.capture.Stop(context.Background(), r.ent.ID); err != nil {
				t.Fatalf("stop the capture: %v", err)
			}
			testutil.MustExec(t, r.src, "ALTER TABLE orders MODIFY memo "+c.after)
			testutil.MustExec(t, r.src, "UPDATE orders SET memo = "+c.val+" WHERE id = 3")
			// Times in the index are whole seconds: the snapshot must fall in
			// a later second than the row change.
			time.Sleep(2 * time.Second)
			if err := r.capture.Start(r.ctx, r.ent); err != nil {
				t.Fatalf("start the capture again: %v", err)
			}
			r.captured(t)
			var late bool
			if err := r.index.QueryRow(`SELECT MAX(s.snapshot_time) > (SELECT MAX(event_timestamp) FROM binlog_events WHERE schema_name = ? AND table_name = 'orders')
				FROM schema_changes c JOIN schema_snapshots s ON s.snapshot_id = c.snapshot_id
				WHERE c.schema_name = ? AND c.table_name = 'orders'`, r.srcName, r.srcName).Scan(&late); err != nil || !late {
				t.Fatalf("the snapshot of the MODIFY is not dated after the row change (late=%v, err=%v): the test does not reach the case", late, err)
			}
			rows, err := query.New(r.index).Fetch(r.ctx, query.Options{Schema: r.srcName, Table: "orders", PKValues: "3"})
			if err != nil || len(rows) == 0 {
				t.Fatalf("the changes of row 3: %d, %v", len(rows), err)
			}
			// What every reader of one row does before it folds the changes.
			reconstruct.MapEventEnumLabels(r.index, nil, r.srcName, "orders", rows)
			reconstruct.DecodeEventBinaries(r.index, r.srcName, "orders", rows)
			last := rows[len(rows)-1]
			var want string
			if err := r.src.QueryRow("SELECT CAST(memo AS CHAR) FROM orders WHERE id = 3").Scan(&want); err != nil {
				t.Fatal(err)
			}
			got := last.RowAfter["memo"]
			if b, ok := got.([]byte); ok {
				got = string(b)
			}
			if fmt.Sprint(got) != want {
				t.Errorf("memo read from the index = %v (%T), the source has %q (stamped snapshot %d)", got, last.RowAfter["memo"], want, last.SchemaVersion)
			}
		})
	}
}
