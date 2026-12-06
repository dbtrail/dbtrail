package reconstruct

import (
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// #3497: in a window read by id, the later of two changes of one row is the
// one with the higher id. Capture wrote the ids in the order it read the
// changes, whichever server they came from; positions of two servers that
// number their binlog files apart do not compare.

func foldPagesByID(t *testing.T, byID bool, pages ...[]query.ResultRow) *foldResult {
	t.Helper()
	res := &foldResult{Changes: map[string]*query.ResultRow{}, byID: byID}
	for i, p := range pages {
		if err := foldPage(p, "mydb", "orders", pkColsIntID(), nil, foldOptions{byID: byID}, res); err != nil {
			t.Fatalf("foldPage(page %d): %v", i, err)
		}
	}
	return res
}

// The 1674/1848 case seen on a real cluster: node 3 (binlog.000009) changed
// the row, then node 1 (binlog.000007, numbered lower) changed it again.
func TestFoldPage_byID_keepsTheChangeCaptureReadLast_3497(t *testing.T) {
	node3 := orderEvent(30, 0, "binlog.000009", 300, "1", "1674")
	node1 := orderEvent(40, 5, "binlog.000007", 1000, "1", "1848")
	if got := keptValue(t, foldPagesByID(t, true, []query.ResultRow{node3, node1}), "1"); got != "1848" {
		t.Fatalf("by id: row 1 = %v, want 1848, the change capture read last", got)
	}
	if got := keptValue(t, foldPagesByID(t, true, []query.ResultRow{node3}, []query.ResultRow{node1}), "1"); got != "1848" {
		t.Fatalf("by id, two pages: row 1 = %v, want 1848", got)
	}
	// Control: by position the higher file name wins, which is the defect.
	if got := keptValue(t, foldPagesByID(t, false, []query.ResultRow{node3, node1}), "1"); got != "1674" {
		t.Fatalf("by position: row 1 = %v, want 1674 (what the rule by id corrects)", got)
	}
}

// #2151 still holds by id: a statement that started first and waited on a
// row lock is written to the binary log after the change it waited for, and
// capture indexes it after it too.
func TestFoldPage_byID_keepsTheBinlogOrderOfOneServer_2151(t *testing.T) {
	const f = "binlog.000007"
	b := orderEvent(2, 0, f, 300, "1", "B")
	a := orderEvent(1, 2, f, 100, "1", "A")
	for _, pages := range [][][]query.ResultRow{{{b, a}}, {{b}, {a}}} {
		if got := keptValue(t, foldPagesByID(t, true, pages...), "1"); got != "B" {
			t.Fatalf("row 1 = %v, want B", got)
		}
	}
}

// A fold that spilled keeps the same rule when it reads a group back.
func TestChangeSpill_byID_keepsTheHigherID_3497(t *testing.T) {
	row := func(id uint64, file string, pos uint64, v string) *query.ResultRow {
		return &query.ResultRow{EventType: event.EventUpdate, EventID: id, PKValues: "1", BinlogFile: file, StartPos: pos,
			RowAfter: map[string]any{"v": v}}
	}
	for _, tc := range []struct {
		byID bool
		want string
	}{{true, "1848"}, {false, "1674"}} {
		s, err := newChangeSpill(10)
		if err != nil {
			t.Fatal(err)
		}
		s.byID = tc.byID
		for _, d := range []map[string]*query.ResultRow{
			{"1": row(30, "binlog.000009", 300, "1674")},
			{"1": row(40, "binlog.000007", 1000, "1848")},
		} {
			if err := s.drain(d); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.finish(); err != nil {
			t.Fatal(err)
		}
		m, err := s.load(spillBucket("1"))
		_ = s.remove()
		if err != nil {
			t.Fatal(err)
		}
		if got := m["1"].RowAfter["v"]; got != tc.want {
			t.Fatalf("byID %v: row 1 = %v, want %s", tc.byID, got, tc.want)
		}
	}
}

// A window by id is empty when its last id is not past its first, whatever
// the positions say: after a move between servers numbered apart, the cut's
// position can sort before the anchor's with events between them.
func TestWindowEmpty_byID_3497(t *testing.T) {
	anchor := &query.BinlogPos{File: "binlog.000007", Pos: 200}
	cut := &query.BinlogPos{File: "binlog.000005", Pos: 1100}
	if !windowEmpty(query.Options{SincePos: anchor, UntilPos: cut}) {
		t.Fatal("control: by position this window reads as empty")
	}
	if windowEmpty(query.Options{SincePos: anchor, UntilPos: cut, ByEventID: true, SinceEventID: 10, UntilEventID: 30}) {
		t.Fatal("a window by id with ids 11 to 30 to read was skipped")
	}
	for _, until := range []uint64{0, 10} {
		if !windowEmpty(query.Options{SincePos: anchor, UntilPos: cut, ByEventID: true, SinceEventID: 10, UntilEventID: until}) {
			t.Fatalf("a window by id ending at %d after 10 was read", until)
		}
	}
}

// The record of how far each table's archives were checked keeps the cut by
// id beside the position, so the next update reads by id from it too.
func TestArchiveCuts_keepTheCutByID_3497(t *testing.T) {
	dir := t.TempDir()
	c := newArchiveCuts(false)
	cut := &query.BinlogPos{File: "binlog.000005", Pos: 900}
	c.record("shop", "q", true, cut, nil, 4600, 0)
	c.record("shop", "a", false, cut, &query.BinlogPos{File: "binlog.000002", Pos: 10}, 4600, 1200)
	if err := c.write(dir); err != nil {
		t.Fatal(err)
	}
	got := readArchiveCutFile(dir)
	if got["shop.q"].id != 4600 || got["shop.q"].pos != *cut {
		t.Errorf("checked table: %+v, want binlog.000005:900 and id 4600", got["shop.q"])
	}
	if got["shop.a"].id != 1200 {
		t.Errorf("table carried from its folder: %+v, want the id it was read with, 1200", got["shop.a"])
	}
}

// The first update after a full read resumes from the read's own place, read
// off the base or off a chain's start marker that repeats the base's footer.
func TestResumesFromFullRead_3497(t *testing.T) {
	dump := baseline.DumpMetadata{Producer: baseline.ProducerDump, BinlogFile: "binlog.000008", BinlogPos: 58526070,
		EventMark: `{"id":202077,"binlog_file":"binlog.000008","end_pos":58524869}`}
	marker := dump // a chain's start marker carries the base's footer
	pair := dump
	pair.BinlogFile, pair.BinlogPos, pair.CutEventID = "binlog.000011", 28489549, 207197
	pair.EventMark = `{"id":207197,"binlog_file":"binlog.000011","end_pos":28489549}`
	folded := dump
	folded.Producer = baseline.ProducerReconstruct
	for _, tc := range []struct {
		name         string
		base, anchor baseline.DumpMetadata
		want         bool
	}{
		{"the full read itself", dump, dump, true},
		{"a chain's start marker over it", dump, marker, true},
		{"a pair a refresh wrote", dump, pair, false},
		{"a base a refresh wrote", folded, folded, false},
	} {
		if got := resumesFromFullRead(tc.base, tc.anchor); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

// The same rule after the fold moved its changes to disk part way through a
// window read by id: built by newFoldResult from the fetch options, spilled
// by admit, the two changes of one row on either side of the drain, as
// foldEventWindow runs them. The later change by id is the earlier one by
// position (node 1 numbered lower), so a spill that read its group back by
// position would keep node 3's older value.
func TestFoldAdmit_spillKeepsTheRuleByID_3497(t *testing.T) {
	row := func(id uint64, pk, file string, pos uint64, v string) query.ResultRow {
		return query.ResultRow{EventType: event.EventUpdate, EventID: id, PKValues: pk, BinlogFile: file, StartPos: pos,
			SchemaName: "mydb", TableName: "orders", RowAfter: map[string]any{"id": pk, "v": v}}
	}
	for _, tc := range []struct {
		byID bool
		want string
	}{{true, "1848"}, {false, "1674"}} {
		res := newFoldResult(foldConfig{Schema: "mydb", Table: "orders", Opts: query.Options{ByEventID: tc.byID}})
		pages := [][]query.ResultRow{
			{row(30, "1", "binlog.000009", 300, "1674"), row(31, "2", "binlog.000009", 400, "x")},
			{row(40, "1", "binlog.000007", 1000, "1848")},
		}
		for i, p := range pages {
			if err := foldPage(p, "mydb", "orders", pkColsIntID(), nil, foldOptions{byID: res.byID}, res); err != nil {
				t.Fatalf("foldPage(page %d): %v", i, err)
			}
			// A limit of one row: the first page's two rows go to disk.
			if err := res.admit(1, 0, 1, true); err != nil {
				t.Fatalf("admit(page %d): %v", i, err)
			}
		}
		if res.Spill == nil {
			t.Fatal("the fold did not spill; the test does not reach the group read back from disk")
		}
		if err := res.Spill.finish(); err != nil {
			t.Fatal(err)
		}
		m, err := res.Spill.load(spillBucket("1"))
		_ = res.Spill.remove()
		if err != nil {
			t.Fatal(err)
		}
		if got := m["1"].RowAfter["v"]; got != tc.want {
			t.Fatalf("byID %v: row 1 = %v after the spill, want %s", tc.byID, got, tc.want)
		}
	}
}
