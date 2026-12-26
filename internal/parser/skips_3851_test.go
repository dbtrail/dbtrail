package parser

import (
	"encoding/json"
	"fmt"
	"testing"
)

// Each table's newest skip is placed on its own, so a reader that judges one
// table is not told it was skipped again whenever another table is (#3851).
func TestSkipCounters_placesEachTablesNewestSkip_3851(t *testing.T) {
	c := NewSkipCounters(nil)
	c.RecordSkipAttributed(SkipColumnCountMismatch, SkipAttribution{File: "binlog.000001", Pos: 100, Schema: "s", Table: "a"})
	c.RecordSkipAttributed(SkipColumnCountMismatch, SkipAttribution{File: "binlog.000001", Pos: 200, Schema: "s", Table: "b"})
	c.RecordSkipAttributed(SkipColumnCountMismatch, SkipAttribution{File: "binlog.000001", Pos: 300, Schema: "s", Table: "b"})
	st := snapshotOf(t, c)[SkipColumnCountMismatch]
	if got := st.TableLast["s.a"]; got.File != "binlog.000001" || got.Pos != 100 || got.At.IsZero() {
		t.Errorf("s.a's newest skip = %+v, want binlog.000001:100", got)
	}
	if got := st.TableLast["s.b"]; got.Pos != 300 {
		t.Errorf("s.b's newest skip = %+v, want position 300", got)
	}
	if st.LastPos != 300 || st.UnnamedLast != nil {
		t.Errorf("the reason's newest skip = %d and the unnamed one %+v, want 300 and none", st.LastPos, st.UnnamedLast)
	}
	if c.Recorded() != 3 {
		t.Errorf("Recorded() = %d, want 3", c.Recorded())
	}
}

// A skip the list has no room to name, and one recorded with no table, are
// placed as the newest skip the list does not name.
func TestSkipCounters_placesTheSkipsItDoesNotName_3851(t *testing.T) {
	c := NewSkipCounters(nil)
	for i := range MaxLedgerTables {
		c.RecordSkipAttributed(SkipColumnCountMismatch, SkipAttribution{File: "binlog.000001", Pos: uint64(10 + i), Schema: "s", Table: fmt.Sprintf("t%d", i)})
	}
	if st := snapshotOf(t, c)[SkipColumnCountMismatch]; st.UnnamedLast != nil {
		t.Fatalf("every skip is of a table the list names, and the unnamed one is %+v", st.UnnamedLast)
	}
	c.RecordSkipAttributed(SkipColumnCountMismatch, SkipAttribution{File: "binlog.000001", Pos: 500, Schema: "s", Table: "one_too_many"})
	st := snapshotOf(t, c)[SkipColumnCountMismatch]
	if st.UnnamedLast == nil || st.UnnamedLast.Pos != 500 || !st.TablesTruncated {
		t.Errorf("the unnamed skip = %+v (list cut short: %v), want position 500 and a list cut short", st.UnnamedLast, st.TablesTruncated)
	}
	if _, ok := st.TableLast["s.one_too_many"]; ok {
		t.Error("a table the list does not name has a place of its own")
	}

	c = NewSkipCounters(nil)
	c.RecordSkip(SkipStatementFormatDML)
	if st := snapshotOf(t, c)[SkipStatementFormatDML]; st.UnnamedLast == nil || st.UnnamedLast.At.IsZero() {
		t.Errorf("a skip with no table: the unnamed one is %+v, want it dated", st.UnnamedLast)
	}
}

// A document written before skips were placed per table: each table it
// names, and the tables it does not, take the reason's newest skip, the
// latest theirs can be. A later skip of one table moves only that table.
func TestSkipCounters_seedPlacesAnOlderDocument_3851(t *testing.T) {
	c := NewSkipCounters(nil)
	old := `{"column_count_mismatch":{"count":4,"last_at":"2026-12-01T10:00:00Z","last_file":"binlog.000007","last_pos":900,"tables":["s.a","s.b"],"tables_truncated":true},
	         "row_map_failed":{"count":0,"last_at":"0001-01-01T00:00:00Z"}}`
	if err := c.Seed(old); err != nil {
		t.Fatal(err)
	}
	st := snapshotOf(t, c)[SkipColumnCountMismatch]
	for _, name := range []string{"s.a", "s.b"} {
		if got := st.TableLast[name]; got.File != "binlog.000007" || got.Pos != 900 || got.At.IsZero() {
			t.Errorf("%s = %+v, want the reason's newest skip, binlog.000007:900", name, got)
		}
	}
	if st.UnnamedLast == nil || st.UnnamedLast.Pos != 900 {
		t.Errorf("the list is cut short and the unnamed skip is %+v, want binlog.000007:900", st.UnnamedLast)
	}
	if got := snapshotOf(t, c)[SkipRowMapFailed]; got.UnnamedLast != nil || got.TableLast != nil {
		t.Errorf("a reason with no skip was placed: %+v", got)
	}
	c.RecordSkipAttributed(SkipColumnCountMismatch, SkipAttribution{File: "binlog.000009", Pos: 50, Schema: "s", Table: "b"})
	st = snapshotOf(t, c)[SkipColumnCountMismatch]
	if st.TableLast["s.a"].Pos != 900 || st.TableLast["s.b"].File != "binlog.000009" || st.UnnamedLast.Pos != 900 {
		t.Errorf("after a skip of s.b: s.a %+v, s.b %+v, unnamed %+v; want only s.b moved", st.TableLast["s.a"], st.TableLast["s.b"], st.UnnamedLast)
	}
}

func snapshotOf(t *testing.T, c *SkipCounters) map[string]SkipStat {
	t.Helper()
	raw, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]SkipStat{}
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatal(err)
	}
	return m
}
