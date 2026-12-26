//go:build integration

package metadata

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// RewriteSnapshotTable stores a table of one snapshot with columns taken
// from that snapshot and from an earlier one, renumbered, and leaves every
// other table and snapshot as it was (#3851).
func TestRewriteSnapshotTable_3851(t *testing.T) {
	src, srcName := testutil.CreateTestDB(t)
	index, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, index)
	testutil.MustExec(t, src, "CREATE TABLE t (id BIGINT PRIMARY KEY, val VARCHAR(40) NOT NULL DEFAULT 'x', n INT UNSIGNED NULL)")
	testutil.MustExec(t, src, "CREATE TABLE other (id BIGINT PRIMARY KEY, a INT)")
	first, err := TakeSnapshot(src, index, []string{srcName})
	if err != nil {
		t.Fatal(err)
	}
	testutil.MustExec(t, src, "ALTER TABLE t DROP COLUMN val, ADD COLUMN memo ENUM('a','b') NULL AFTER id, ADD COLUMN late TEXT")
	second, err := TakeSnapshot(src, index, []string{srcName})
	if err != nil {
		t.Fatal(err)
	}
	names := func(id int, table string) string {
		r, err := NewResolver(index, id)
		if err != nil {
			t.Fatal(err)
		}
		tm, err := r.Resolve(srcName, table)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for i, c := range tm.Columns {
			if c.OrdinalPosition != i+1 {
				t.Errorf("snapshot %d, %s.%s has ordinal %d at place %d", id, table, c.Name, c.OrdinalPosition, i+1)
			}
			out = append(out, c.Name+" "+c.ColumnType)
		}
		return strings.Join(out, ", ") + " key " + strings.Join(tm.PKColumns, ",")
	}
	otherBefore, firstBefore := names(second.SnapshotID, "other"), names(first.SnapshotID, "t")

	// The table as it was before the statement, plus the column it added
	// after id: val comes from the first snapshot, memo from the second.
	if err := RewriteSnapshotTable(index, second.SnapshotID, srcName, "t", []SnapshotColumnFrom{
		{first.SnapshotID, "id"}, {second.SnapshotID, "memo"}, {first.SnapshotID, "val"}, {first.SnapshotID, "n"},
	}); err != nil {
		t.Fatal(err)
	}
	if got, want := names(second.SnapshotID, "t"), "id bigint, memo enum('a','b'), val varchar(40), n int unsigned key id"; got != want {
		t.Errorf("the table after the rewrite: %s; want %s", got, want)
	}
	if got := names(second.SnapshotID, "other"); got != otherBefore {
		t.Errorf("another table of the snapshot changed: %s, was %s", got, otherBefore)
	}
	if got := names(first.SnapshotID, "t"); got != firstBefore {
		t.Errorf("the earlier snapshot changed: %s, was %s", got, firstBefore)
	}
	var def string
	if err := index.QueryRow(`SELECT column_default FROM schema_snapshots WHERE snapshot_id = ? AND table_name = 't' AND column_name = 'val'`, second.SnapshotID).Scan(&def); err != nil || def != "x" {
		t.Errorf("val's default in the rewritten snapshot = %q (%v), want x", def, err)
	}

	// A column that is not stored: nothing changes.
	before := names(second.SnapshotID, "t")
	if err := RewriteSnapshotTable(index, second.SnapshotID, srcName, "t", []SnapshotColumnFrom{{first.SnapshotID, "id"}, {first.SnapshotID, "nope"}}); err == nil {
		t.Error("a column no snapshot stores was accepted")
	}
	if got := names(second.SnapshotID, "t"); got != before {
		t.Errorf("a refused rewrite changed the table: %s, was %s", got, before)
	}
	if err := RewriteSnapshotTable(index, second.SnapshotID, srcName, "absent", []SnapshotColumnFrom{{first.SnapshotID, "id"}}); err == nil {
		t.Error("a table the snapshot does not hold was accepted")
	}
}
