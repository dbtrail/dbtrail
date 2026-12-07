package reconstruct

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// #3497, the MySQL port's tails: behind a cluster address capture's
// connection moves between servers that number their binlog files apart. A
// tail ordered by position keeps, of two changes of one row, the one read
// from the server numbered higher, however much later the other came.

// onServer is tailEvent read from a server whose binary log is at file.
func onServer(ev query.ResultRow, file string) query.ResultRow {
	ev.BinlogFile = file
	return ev
}

func TestTail_orderByID_keepsTheChangeCaptureReadLast_3497(t *testing.T) {
	// Capture reads node 3 (binlog.000009), then node 1 again (binlog.000006):
	// ids 2 then 3.
	page := []query.ResultRow{
		onServer(tailEvent(2, event.EventUpdate, "1", "node3-old", 100), "binlog.000009"),
		onServer(tailEvent(3, event.EventUpdate, "1", "node1-new", 100), "binlog.000006"),
	}
	byID := func(reverse bool) string {
		tail, err := NewTail("shop", "orders", tailOrdersDDL, writeTailBase(t, t.TempDir(), "orders.parquet", tailOrdersDDL), tailOrdersPK)
		if err != nil {
			t.Fatal(err)
		}
		tail.OrderByID()
		if !tail.OrderedByID() {
			t.Fatal("OrderedByID false after OrderByID")
		}
		pages := [][]query.ResultRow{{page[0]}, {page[1]}}
		if reverse {
			pages[0], pages[1] = pages[1], pages[0]
		}
		for _, p := range pages {
			if err := tail.Apply(p); err != nil {
				t.Fatal(err)
			}
		}
		return tail.fold.Changes["1"].RowAfter["status"].(string)
	}
	for _, reverse := range []bool{false, true} {
		if got := byID(reverse); got != "node1-new" {
			t.Errorf("pages reversed %v: row 1 = %s, want node1-new (the higher id)", reverse, got)
		}
	}

	// Not ordered by id: the rule by position (the port orders every tail by
	// id since #3497; Tail keeps the rule for any other caller).
	tail, err := NewTail("shop", "orders", tailOrdersDDL, writeTailBase(t, t.TempDir(), "orders.parquet", tailOrdersDDL), tailOrdersPK)
	if err != nil {
		t.Fatal(err)
	}
	if err := tail.Apply(page); err != nil {
		t.Fatal(err)
	}
	if got := tail.fold.Changes["1"].RowAfter["status"]; got != "node3-old" {
		t.Errorf("by position: row 1 = %v, want node3-old (binlog.000009 sorts after binlog.000006)", got)
	}
}

func TestTail_pruneThroughID_3497(t *testing.T) {
	tail, err := NewTail("shop", "orders", tailOrdersDDL, writeTailBase(t, t.TempDir(), "orders.parquet", tailOrdersDDL), tailOrdersPK)
	if err != nil {
		t.Fatal(err)
	}
	// A position tail refuses a cut by id and drops nothing.
	if err := tail.Apply([]query.ResultRow{tailEvent(4, event.EventInsert, "1", "a", 100)}); err != nil {
		t.Fatal(err)
	}
	if n, err := tail.PruneThroughID(5); err == nil || n != 0 || tail.Keys() != 1 {
		t.Fatalf("a position tail pruned by id: n=%d err=%v keys=%d", n, err, tail.Keys())
	}

	tail, err = NewTail("shop", "orders", tailOrdersDDL, writeTailBase(t, t.TempDir(), "orders.parquet", tailOrdersDDL), tailOrdersPK)
	if err != nil {
		t.Fatal(err)
	}
	tail.OrderByID()
	// Key 1's last change is id 5, on a server numbered lower than the cut's;
	// key 2's is id 7, on one numbered higher; key 3's is id 6.
	if err := tail.Apply([]query.ResultRow{
		onServer(tailEvent(5, event.EventInsert, "1", "a", 100), "binlog.000002"),
		onServer(tailEvent(6, event.EventInsert, "3", "c", 100), "binlog.000009"),
		onServer(tailEvent(7, event.EventInsert, "2", "b", 100), "binlog.000002"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tail.PruneThroughID(0); err == nil {
		t.Fatal("pruned to a cut with no id")
	}
	// The newer cut is id 6, at binlog.000009: keys 1 and 3 are in it.
	n, err := tail.PruneThroughID(6)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for k := range tail.fold.Changes {
		keys = append(keys, k)
	}
	if n != 2 || strings.Join(keys, ",") != "2" {
		t.Fatalf("pruned %d, kept %v; want 2 pruned, key 2 kept", n, keys)
	}
	if !tail.needFull {
		t.Error("a prune must make the next file whole")
	}
}
