//go:build integration

package reconstruct_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A change is typed by the snapshot capture stamped on it, in place of the
// snapshot of its time, only when the statements the index recorded for the
// table show the stamped one describes the table as the change saw it
// (#3837). Every other change keeps the snapshot of its time.
func TestDecode_typeChangeBySnapshotOrder_3837(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	h0 := time.Now().UTC().Truncate(time.Hour)
	stamp := func(d time.Duration) string { return h0.Add(d).Format("2006-01-02 15:04:05") }
	// Snapshot 1 at -1h: note varchar, state enum('new','paid').
	// Snapshot 2 at +20 min: note blob, state enum('paid','new').
	// Snapshot 3 at +40 min, when it is there: as snapshot 2.
	type ddl struct {
		at       time.Duration
		file     string
		pos      int
		snapshot any
	}
	type change struct {
		at      time.Duration
		file    string
		pos     uint64
		version uint32
	}
	stored := func() map[string]any { return map[string]any{"id": float64(1), "note": "beef", "state": float64(2)} }
	const (
		before = "note=beef state=paid"     // typed by snapshot 1
		after  = "note=m\xe7\x9f state=new" // typed by snapshot 2: "beef" read as base64
	)
	for _, c := range []struct {
		name   string
		third  bool
		ddls   []ddl
		change change
		want   string
	}{
		{"after the statement, dated before its snapshot", false,
			[]ddl{{10 * time.Minute, "binlog.000002", 500, 2}},
			change{15 * time.Minute, "binlog.000002", 900, 2}, after},
		{"after the statement, in the next file", false,
			[]ddl{{10 * time.Minute, "binlog.000002", 500, 2}},
			change{15 * time.Minute, "binlog.000010", 4, 2}, after},
		{"before the statement, dated at its snapshot", false,
			[]ddl{{20 * time.Minute, "binlog.000002", 500, 2}},
			change{20 * time.Minute, "binlog.000002", 300, 1}, before},
		{"stamped with a snapshot taken for another table's statement", true,
			[]ddl{{10 * time.Minute, "binlog.000002", 500, 2}},
			change{15 * time.Minute, "binlog.000002", 900, 3}, after},
		// The cases the stamped snapshot is not shown to be the right one.
		{"no statement recorded", false, nil,
			change{15 * time.Minute, "binlog.000002", 900, 2}, before},
		{"the statement has no snapshot (binlog files indexed)", false,
			[]ddl{{10 * time.Minute, "binlog.000002", 500, nil}},
			change{15 * time.Minute, "binlog.000002", 900, 2}, before},
		{"a later statement had run when the snapshot was taken (#3838)", true,
			[]ddl{{10 * time.Minute, "binlog.000002", 500, 2}, {18 * time.Minute, "binlog.000002", 1500, 3}},
			change{15 * time.Minute, "binlog.000002", 900, 2}, before},
		{"a later statement run after the snapshot was taken", true,
			[]ddl{{10 * time.Minute, "binlog.000002", 500, 2}, {30 * time.Minute, "binlog.000002", 1500, 3}},
			change{15 * time.Minute, "binlog.000002", 900, 2}, after},
		{"the statement follows the change in the binlog", false,
			[]ddl{{10 * time.Minute, "binlog.000002", 500, 2}},
			change{15 * time.Minute, "binlog.000002", 300, 2}, before},
		{"binlog files of another series", false,
			[]ddl{{10 * time.Minute, "mysql-bin.000002", 500, 2}},
			change{15 * time.Minute, "binlog.000002", 900, 2}, before},
		{"a place that is not a binlog file's", false,
			[]ddl{{10 * time.Minute, "0/16B3748", 500, 2}},
			change{15 * time.Minute, "0/16B3999", 900, 2}, before},
		{"a statement before the change without a snapshot, after one with", true,
			[]ddl{{10 * time.Minute, "binlog.000002", 500, 2}, {12 * time.Minute, "binlog.000002", 700, nil}},
			change{15 * time.Minute, "binlog.000002", 900, 2}, before},
		{"no stamp", false,
			[]ddl{{10 * time.Minute, "binlog.000002", 500, 2}},
			change{15 * time.Minute, "binlog.000002", 900, 0}, before},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, _ := testutil.CreateTestDB(t)
			testutil.InitIndexTables(t, db)
			if err := indexer.EnsureSchema(db); err != nil {
				t.Fatal(err)
			}
			col := func(id int, at time.Duration, name string, ord int, dataType, columnType string) {
				t.Helper()
				key := ""
				if name == "id" {
					key = "PRI"
				}
				testutil.MustExec(t, db, `INSERT INTO schema_snapshots
					(snapshot_id, snapshot_time, schema_name, table_name, column_name, ordinal_position,
					 column_key, data_type, column_type, is_nullable)
					VALUES (?, ?, 'shop', 'orders', ?, ?, ?, ?, ?, 'YES')`, id, stamp(at), name, ord, key, dataType, columnType)
			}
			col(1, -time.Hour, "id", 1, "int", "int")
			col(1, -time.Hour, "note", 2, "varchar", "varchar(40)")
			col(1, -time.Hour, "state", 3, "enum", "enum('new','paid')")
			ids := []int{2}
			if c.third {
				ids = append(ids, 3)
			}
			for _, id := range ids {
				at := time.Duration(id)*20*time.Minute - 20*time.Minute
				col(id, at, "id", 1, "int", "int")
				col(id, at, "note", 2, "blob", "blob")
				col(id, at, "state", 3, "enum", "enum('paid','new')")
			}
			for _, d := range c.ddls {
				testutil.MustExec(t, db, `INSERT INTO schema_changes
					(detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query, snapshot_id)
					VALUES (?, ?, ?, 'shop', 'orders', 'ALTER TABLE', 'ALTER TABLE orders MODIFY note BLOB', ?)`,
					stamp(d.at), d.file, d.pos, d.snapshot)
			}
			evs := []query.ResultRow{{EventTimestamp: h0.Add(c.change.at), BinlogFile: c.change.file, StartPos: c.change.pos,
				SchemaName: "shop", TableName: "orders", RowAfter: stored(), SchemaVersion: c.change.version}}
			reconstruct.MapEventEnumLabels(db, nil, "shop", "orders", evs)
			typed := reconstruct.DecodeEventBinaries(db, "shop", "orders", evs)
			got := fmt.Sprintf("note=%s state=%v", evs[0].RowAfter["note"], evs[0].RowAfter["state"])
			if got != c.want || !typed {
				t.Errorf("decoded %q (typed %v), want %q", got, typed, c.want)
			}
		})
	}
}
