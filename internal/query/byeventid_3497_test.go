package query

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// #3497: a window read by id compares no binlog position. After capture's
// connection moved between two servers that number their binlog files apart,
// a position comparison drops the changes of one of them.
func TestBuildQuery_byEventID_3497(t *testing.T) {
	since := time.Date(2026, 12, 4, 14, 10, 0, 0, time.UTC)
	until := since.Add(time.Hour)
	base := Options{
		Schema: "shop", Table: "writes", Since: &since, Until: &until,
		SincePos: &BinlogPos{File: "binlog.000007", Pos: 200}, UntilPos: &BinlogPos{File: "binlog.000005", Pos: 1100},
		SinceEventID: 10, Limit: 100,
	}

	byID := base
	byID.ByEventID, byID.UntilEventID = true, 30
	q, args := buildQuery(byID)
	for _, absent := range []string{"binlog_file > ?", "binlog_file < ?", "start_pos >= ?", "end_pos <= ?"} {
		if strings.Contains(q, absent) {
			t.Errorf("a window read by id still compares positions (%q):\n%s", absent, q)
		}
	}
	for _, present := range []string{"event_id > ?", "event_id <= ?"} {
		if !strings.Contains(q, present) {
			t.Errorf("a window read by id lacks %q:\n%s", present, q)
		}
	}
	// The bounds bind in order: after the anchor's id, up to the cut's.
	i := slices.Index(args, any(uint64(10)))
	j := slices.Index(args, any(uint64(30)))
	if i < 0 || j < 0 || j < i {
		t.Errorf("binds %v: want the floor 10 before the cut 30", args)
	}
	// The coarse time floor stays: it is what lets the index range-scan.
	if !strings.Contains(q, "event_timestamp >= ?") {
		t.Errorf("a window read by id lost its time floor:\n%s", q)
	}

	// Control: the same options without ByEventID read by position as before.
	q, _ = buildQuery(base)
	for _, present := range []string{"binlog_file > ?", "end_pos <= ?"} {
		if !strings.Contains(q, present) {
			t.Errorf("a window read by position lacks %q:\n%s", present, q)
		}
	}
	if strings.Contains(q, "event_id <= ?") {
		t.Errorf("a window read by position has an upper bound by id:\n%s", q)
	}
}

// The partitions and archives a window by id must reach back to are those
// holding an id above its floor, whatever their newest event's position.
func TestPartitionHeads_byID_3497(t *testing.T) {
	h0 := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	h := &PartitionHeads{
		streamCaptured: true,
		parts: []partitionHead{
			// The newest row of p0 is on the server numbered higher, so by
			// position it sorts after the anchor; its id says it is old.
			{name: "p0", open: true, pos: BinlogPos{File: "binlog.000009", Pos: 500}, maxID: 8},
			// p1's newest row sorts BEFORE the anchor by position, and holds
			// an id after it: a late event from the server numbered lower.
			{name: "p1", lower: h0.Add(time.Hour), pos: BinlogPos{File: "binlog.000005", Pos: 100}, maxID: 25},
			{name: "p_future", lower: h0.Add(5 * time.Hour), empty: true},
		},
		archives: []archiveHead{
			{name: "p_2026120408", lower: h0.Add(-2 * time.Hour), recorded: true, maxID: 9, hasPos: true, pos: BinlogPos{File: "binlog.000009", Pos: 9}},
			{name: "p_2026120409", lower: h0.Add(-time.Hour), recorded: true, maxID: 21, hasPos: true, pos: BinlogPos{File: "binlog.000005", Pos: 9}},
		},
	}
	since := h0.Add(4 * time.Hour)
	if got := h.belowByID(since, 10); !slices.Equal(got, []string{"p1"}) {
		t.Errorf("belowByID = %v, want [p1]", got)
	}
	anchor := BinlogPos{File: "binlog.000007", Pos: 200}
	if got := h.below(since, anchor); !slices.Equal(got, []string{"p0"}) {
		t.Errorf("control: below by position = %v, want [p0] (the case the rule by id corrects)", got)
	}
	from, n := archivesMayHoldByID(h.archives, since, 10, 0)
	if n != 1 || !from.Equal(h0.Add(-time.Hour)) {
		t.Errorf("archivesMayHoldByID = %s, %d; want the 09 archive only", from, n)
	}
	// Checked through 21 by the previous refresh: nothing to read again.
	if _, n := archivesMayHoldByID(h.archives, since, 10, 21); n != 0 {
		t.Errorf("archives checked through id 21: %d to read, want 0", n)
	}
	// An archive with no record is read when written after the snapshot.
	unrecorded := []archiveHead{{name: "p_2026120409", lower: h0.Add(-time.Hour), archivedAt: since}}
	if _, n := archivesMayHoldByID(unrecorded, since, 10, 0); n != 1 {
		t.Errorf("an unrecorded archive written after the snapshot: %d, want 1", n)
	}
	// A `bintrail index` run still going: every older partition is reached.
	h.fileIndexingUnfinished = true
	if got := h.belowByID(since, 10); !slices.Equal(got, []string{"p0", "p1"}) {
		t.Errorf("unproven order: belowByID = %v, want [p0 p1]", got)
	}
}
