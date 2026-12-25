//go:build integration

package reconstruct_test

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A change that follows an ALTER TABLE ... ADD COLUMN in the binlog can be
// dated before the schema snapshot capture took for that statement (#3817):
// the snapshot is dated when capture reads the statement. The values of the
// added column are then decoded with the snapshot capture stamped on the
// change, and a column both snapshots describe keeps the type of its time.
func TestDecode_columnOnlyInTheStampedSnapshot_3817(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatal(err)
	}
	h0 := time.Now().UTC().Truncate(time.Hour)
	stamp := func(d time.Duration) string { return h0.Add(d).Format("2006-01-02 15:04:05") }
	col := func(id int, at time.Duration, table, name string, ord int, dataType, columnType string) {
		t.Helper()
		key := ""
		if name == "id" {
			key = "PRI"
		}
		testutil.MustExec(t, db, `INSERT INTO schema_snapshots
			(snapshot_id, snapshot_time, schema_name, table_name, column_name, ordinal_position,
			 column_key, data_type, column_type, is_nullable)
			VALUES (?, ?, 'shop', ?, ?, ?, ?, ?, ?, 'YES')`, id, stamp(at), table, name, ord, key, dataType, columnType)
	}
	// Snapshot 1, before the statements: orders (id, note varchar).
	col(1, -time.Hour, "orders", "id", 1, "int", "int")
	col(1, -time.Hour, "orders", "note", 2, "varchar", "varchar(40)")
	// Snapshot 2, read at +20 min: note is now text, memo, blob, state and
	// tags were added, and the table fresh exists.
	col(2, 20*time.Minute, "orders", "id", 1, "int", "int")
	col(2, 20*time.Minute, "orders", "note", 2, "text", "text")
	col(2, 20*time.Minute, "orders", "memo", 3, "text", "text")
	col(2, 20*time.Minute, "orders", "bin", 4, "blob", "blob")
	col(2, 20*time.Minute, "orders", "state", 5, "enum", "enum('new','paid')")
	col(2, 20*time.Minute, "orders", "tags", 6, "set", "set('a','b')")
	col(2, 20*time.Minute, "fresh", "id", 1, "int", "int")
	col(2, 20*time.Minute, "fresh", "body", 2, "text", "text")

	// A change at +15 min, before snapshot 2's time, as the index stores it.
	image := func() map[string]any {
		return map[string]any{"id": float64(1), "note": "aGVsbG8=", "memo": "aGVsbG8=", "bin": "aGVsbG8=", "state": float64(2), "tags": float64(3)}
	}
	decode := func(table string, version uint32, at time.Duration, img map[string]any) (map[string]any, bool) {
		evs := []query.ResultRow{{EventTimestamp: h0.Add(at), SchemaName: "shop", TableName: table, RowAfter: img, SchemaVersion: version}}
		reconstruct.MapEventEnumLabels(db, nil, "shop", table, evs)
		typed := reconstruct.DecodeEventBinaries(db, "shop", table, evs)
		return evs[0].RowAfter, typed
	}
	show := func(m map[string]any) string {
		return fmt.Sprintf("note=%v memo=%v bin=%s state=%v tags=%v", m["note"], m["memo"], m["bin"], m["state"], m["tags"])
	}

	for _, c := range []struct {
		name    string
		version uint32
		at      time.Duration
		want    string
	}{
		// note stays as stored: snapshot 1, of the change's time, says varchar.
		{"stamped with the later snapshot", 2, 15 * time.Minute, "note=aGVsbG8= memo=hello bin=hello state=paid tags=a,b"},
		// A change indexed before schema_version existed: nothing to go by.
		{"no stamp", 0, 15 * time.Minute, "note=aGVsbG8= memo=aGVsbG8= bin=aGVsbG8= state=2 tags=3"},
		{"dated after the snapshot", 2, 25 * time.Minute, "note=hello memo=hello bin=hello state=paid tags=a,b"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, typed := decode("orders", c.version, c.at, image())
			if s := show(got); s != c.want || !typed {
				t.Errorf("decoded %s (typed %v)\n   want %s", s, typed, c.want)
			}
		})
	}

	// A table created by the statement: snapshot 1 does not have it at all.
	t.Run("table only in the stamped snapshot", func(t *testing.T) {
		got, typed := decode("fresh", 2, 15*time.Minute, map[string]any{"id": float64(1), "body": "aGVsbG8="})
		if got["body"] != "hello" || !typed {
			t.Errorf("body = %v (typed %v), want hello", got["body"], typed)
		}
		got, typed = decode("fresh", 0, 15*time.Minute, map[string]any{"id": float64(1), "body": "aGVsbG8="})
		if got["body"] != "aGVsbG8=" || typed {
			t.Errorf("with no stamp: body = %v (typed %v), want it left as stored and reported", got["body"], typed)
		}
	})
}

// The issue's table through the real fold: the ADD of a TEXT column read at
// +20 min, a row changed at +15 min, the update at +30 min.
func TestFold_addedTextColumnReadLate_3817(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3520(t)
			f.ddl(t, 20*time.Minute, 250, "ALTER TABLE orders ADD COLUMN memo TEXT NULL", 2)
			f.snapshot(t, 2, 20*time.Minute, false)
			testutil.MustExec(t, f.db, `INSERT INTO schema_snapshots
				(snapshot_id, snapshot_time, schema_name, table_name, column_name, ordinal_position,
				 column_key, data_type, column_type, character_set_name, is_nullable)
				VALUES (2, ?, 'shop', 'orders', 'memo', 3, '', 'text', 'text', 'utf8mb4', 'YES')`, f.stamp(20*time.Minute))
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"status":"c-after","memo":"aGVsbG8="}`)
			testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 2 WHERE start_pos = 400")
			_, failures, err := f.run(t, 30*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("the update: err=%v failures=%+v", err, failures)
			}
			base, _, _, err := reconstruct.FindBaseline(t.Context(), f.root, "shop", "orders", f.h0.Add(30*time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			ddb, err := sql.Open("duckdb", "")
			if err != nil {
				t.Fatal(err)
			}
			defer ddb.Close()
			var memo sql.NullString
			if err := ddb.QueryRow(fmt.Sprintf("SELECT memo FROM read_parquet('%s') WHERE id = 3", base)).Scan(&memo); err != nil {
				t.Fatal(err)
			}
			if memo.String != "hello" {
				t.Errorf("memo of the row changed after the ADD = %q, want hello", memo.String)
			}
		})
	}
}
