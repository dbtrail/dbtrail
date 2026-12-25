//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// An ALTER TABLE ... ADD COLUMN and a row changed after it, both written
// while capture is stopped, then one ordinary update (#3817), end to end: the
// real mydumper, capture and fold. Capture reads the statement seconds after
// the row change's time, so the schema snapshot it takes is dated after the
// change. The copy must hold the value the source has, not the value as the
// index stores it (base64 for TEXT, BLOB and a JSON scalar, an ordinal for
// ENUM and SET).
func TestIntegrationAddedColumnReadLate_3817(t *testing.T) {
	for _, c := range []struct{ name, def, val string }{
		{"text", "TEXT NULL", "'hello'"},
		{"blob", "BLOB NULL", "'hello'"},
		{"json", "JSON NULL", `'"hello"'`},
		{"enum", "ENUM('a','b') NULL", "'b'"},
		{"set", "SET('a','b') NULL", "'a,b'"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRereadRig(t)
			r.captured(t)
			if err := r.capture.Stop(context.Background(), r.ent.ID); err != nil {
				t.Fatalf("stop the capture: %v", err)
			}
			testutil.MustExec(t, r.src, "ALTER TABLE orders ADD COLUMN memo "+c.def)
			testutil.MustExec(t, r.src, "UPDATE orders SET memo = "+c.val+" WHERE id = 3")
			// Times in the index are whole seconds: the snapshot must fall in
			// a later second than the row change.
			time.Sleep(2 * time.Second)
			if err := r.capture.Start(r.ctx, r.ent); err != nil {
				t.Fatalf("start the capture again: %v", err)
			}
			r.captured(t)
			waitReadSaved3757(t, r)
			var late bool
			if err := r.index.QueryRow(`SELECT MIN(s.snapshot_time) > (SELECT MAX(event_timestamp) FROM binlog_events WHERE schema_name = ? AND table_name = 'orders')
				FROM schema_changes c JOIN schema_snapshots s ON s.snapshot_id = c.snapshot_id
				WHERE c.schema_name = ? AND c.table_name = 'orders'`, r.srcName, r.srcName).Scan(&late); err != nil || !late {
				t.Fatalf("the snapshot of the ALTER TABLE is not dated after the row change (late=%v, err=%v): the test does not reach the case", late, err)
			}
			if st := r.refresh(r.req); st.State != "succeeded" {
				t.Fatalf("the update: %q (%s)", st.State, st.LastError)
			}
			p, _, _, err := reconstruct.FindBaseline(r.ctx, r.local, r.srcName, "orders", time.Now().UTC().Add(time.Minute))
			if err != nil {
				t.Fatalf("FindBaseline: %v", err)
			}
			ddb, err := sql.Open("duckdb", "")
			if err != nil {
				t.Fatal(err)
			}
			defer ddb.Close()
			var got, want sql.NullString
			if err := ddb.QueryRow(fmt.Sprintf("SELECT CAST(memo AS VARCHAR) FROM parquet_scan('%s') WHERE id = 3", p)).Scan(&got); err != nil {
				t.Fatalf("read memo from the copy: %v", err)
			}
			if err := r.src.QueryRow("SELECT CAST(memo AS CHAR) FROM orders WHERE id = 3").Scan(&want); err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Errorf("memo in the copy = %q, the source has %q", got.String, want.String)
			}
		})
	}
}
