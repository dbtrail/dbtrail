//go:build integration

package reconstruct_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A column the snapshot of a change's time lacks is typed by the snapshot
// stamped on the change (#3817), unless a statement that follows the change
// in the binlog may have changed the column before that snapshot was taken
// (#3838): the value then stays as the index stores it and is reported.
func TestDecode_addedColumnChangedAgainBeforeTheSnapshot_3838(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	h0 := time.Now().UTC().Truncate(time.Hour)
	stamp := func(d time.Duration) string { return h0.Add(d).Format("2006-01-02 15:04:05") }
	// Snapshot 1 at -1h: orders (id). Snapshot 2 at +20 min: memo text and
	// state enum('paid','new') added. The change is at +15 min, at
	// binlog.000002:900, stamped 2. The ADD is at binlog.000002:500.
	type ddl struct {
		at   time.Duration
		file string
		pos  int
		text string
	}
	add := ddl{10 * time.Minute, "binlog.000002", 500, "ALTER TABLE orders ADD COLUMN memo VARCHAR(40), ADD COLUMN state ENUM('new','paid')"}
	const (
		typedBySnapshot = "memo=m\xe7\x9f state=new typed=true"
		memoLeft        = "memo=beef state=new typed=false"
		bothLeft        = "memo=beef state=2 typed=false"
	)
	for _, c := range []struct {
		name string
		ddls []ddl
		want string
	}{
		{"only the ADD", []ddl{add}, typedBySnapshot},
		{"no statement recorded", nil, typedBySnapshot},
		{"a later statement on the column, run before the snapshot",
			[]ddl{add, {17 * time.Minute, "binlog.000002", 1500, "ALTER TABLE orders MODIFY `Memo` TEXT"}}, memoLeft},
		{"in a later file",
			[]ddl{add, {17 * time.Minute, "binlog.000003", 4, "ALTER TABLE orders MODIFY memo TEXT"}}, memoLeft},
		{"in the second of the snapshot",
			[]ddl{add, {20 * time.Minute, "binlog.000002", 1500, "ALTER TABLE orders MODIFY memo TEXT"}}, memoLeft},
		{"a later statement on both columns",
			[]ddl{add, {17 * time.Minute, "binlog.000002", 1500, "ALTER TABLE orders MODIFY memo TEXT, MODIFY state ENUM('paid','new')"}}, bothLeft},
		{"a later statement whose text was cut",
			[]ddl{add, {17 * time.Minute, "binlog.000002", 1500, "ALTER TABLE orders ADD INDEX" + event.QueryTextTruncationMarker}}, bothLeft},
		{"a later statement on another column",
			[]ddl{add, {17 * time.Minute, "binlog.000002", 1500, "ALTER TABLE orders ADD COLUMN n INT"}}, typedBySnapshot},
		{"a later statement run after the snapshot was taken",
			[]ddl{add, {30 * time.Minute, "binlog.000002", 1500, "ALTER TABLE orders MODIFY memo TEXT"}}, typedBySnapshot},
		{"a statement on the column before the change",
			[]ddl{add, {12 * time.Minute, "binlog.000002", 700, "ALTER TABLE orders MODIFY memo TEXT"}}, typedBySnapshot},
		{"a statement in binlog files of another series",
			[]ddl{add, {17 * time.Minute, "mysql-bin.000002", 1500, "ALTER TABLE orders MODIFY memo TEXT"}}, typedBySnapshot},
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
			col(2, 20*time.Minute, "id", 1, "int", "int")
			col(2, 20*time.Minute, "memo", 2, "text", "text")
			col(2, 20*time.Minute, "state", 3, "enum", "enum('paid','new')")
			for i, d := range c.ddls {
				testutil.MustExec(t, db, `INSERT INTO schema_changes
					(detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query, snapshot_id)
					VALUES (?, ?, ?, 'shop', 'orders', 'ALTER TABLE', ?, ?)`, stamp(d.at), d.file, d.pos, d.text, 2+i)
			}
			evs := []query.ResultRow{{EventTimestamp: h0.Add(15 * time.Minute), BinlogFile: "binlog.000002", StartPos: 900,
				SchemaName: "shop", TableName: "orders", SchemaVersion: 2,
				RowAfter: map[string]any{"id": float64(1), "memo": "beef", "state": float64(2)}}}
			reconstruct.MapEventEnumLabels(db, nil, "shop", "orders", evs)
			typed := reconstruct.DecodeEventBinaries(db, "shop", "orders", evs)
			got := fmt.Sprintf("memo=%s state=%v typed=%v", evs[0].RowAfter["memo"], evs[0].RowAfter["state"], typed)
			if got != c.want {
				t.Errorf("decoded %q, want %q", got, c.want)
			}
		})
	}
}
