package metadata

import (
	"testing"
	"time"
)

var timeForTest3851 = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// A column with a place and no definition is left out of the row, and the
// columns after it keep their own values (#3851).
func TestMapRow_leavesOutAColumnWithNoDefinition_3851(t *testing.T) {
	tm := &TableMeta{Schema: "s", Table: "t", PKColumns: []string{"id"}, Columns: []ColumnMeta{
		{Name: "id", OrdinalPosition: 1, IsPK: true, DataType: "bigint", ColumnType: "bigint"},
		{Name: "memo", NotRecorded: true},
		{Name: "n", OrdinalPosition: 2, DataType: "int", ColumnType: "int"},
	}}
	r := NewResolverFromTables(7, map[string]*TableMeta{"s.t": tm})
	got, err := r.MapRow("s", "t", []any{int64(3), "not kept", int32(7)})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got["id"] != int64(3) || got["n"] != int32(7) {
		t.Errorf("MapRow = %v, want id 3 and n 7 only", got)
	}
	if _, err := r.MapRow("s", "t", []any{int64(3), int32(7)}); err == nil {
		t.Error("a row with one value fewer than the table's places was mapped")
	}
}

func TestResolverWithTables_3851(t *testing.T) {
	a := &TableMeta{Schema: "s", Table: "a"}
	b := &TableMeta{Schema: "s", Table: "b"}
	r := NewResolverFromTablesAtExcluding(7, timeForTest3851, map[string]*TableMeta{"s.a": a, "s.b": b}, map[string]string{"s.x": "no primary key"})
	a2 := &TableMeta{Schema: "s", Table: "a", Columns: []ColumnMeta{{Name: "id"}}}
	got := r.WithTables(map[string]*TableMeta{"s.a": a2})
	if tm, _ := got.Resolve("s", "a"); tm != a2 {
		t.Error("the table given did not replace the resolver's")
	}
	if tm, _ := got.Resolve("s", "b"); tm != b {
		t.Error("a table not given changed")
	}
	if tm, _ := r.Resolve("s", "a"); tm != a {
		t.Error("the resolver it was made from changed")
	}
	if got.SnapshotID() != 7 || !got.SnapshotTime().Equal(timeForTest3851) {
		t.Errorf("snapshot %d at %v, want 7 at %v", got.SnapshotID(), got.SnapshotTime(), timeForTest3851)
	}
	if _, ok := got.ExclusionReason("s", "x"); !ok {
		t.Error("the tables left out were lost")
	}
}
