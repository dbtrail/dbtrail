package console

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3497, the MySQL port's tails over a snapshot cut by id: behind a cluster
// address (Percona XtraDB Cluster or Galera behind a proxy) capture's
// connection moves between servers that each number their own binlog files.
// A tail read after a cut by id must not compare positions anywhere: not to
// admit an event, not to stand for or prune to a newer cut, not to decide
// the numbering started over.

func TestTailFloor_admitsByID_3497(t *testing.T) {
	// The cut is on node 3 (binlog.000009); capture went back to node 1,
	// which numbers its files lower.
	byID := &tailFloor{anchor: query.BinlogPos{File: "binlog.000009", Pos: 500}, lastEventID: 3, cutID: 5}
	for _, c := range []struct {
		at   query.BinlogPos
		id   uint64
		want bool
	}{
		{query.BinlogPos{File: "binlog.000006", Pos: 100}, 6, true},  // after the cut, on a server numbered lower
		{query.BinlogPos{File: "binlog.000009", Pos: 900}, 5, false}, // the cut's own
		{query.BinlogPos{File: "binlog.000010", Pos: 100}, 4, false}, // in the cut, on a server numbered higher
	} {
		if got := byID.admits(c.at, c.id); got != c.want {
			t.Errorf("by id: admits(%v, %d) = %v, want %v", c.at, c.id, got, c.want)
		}
	}
	// A floor read by position keeps its rule: the same change is not admitted.
	byPos := &tailFloor{anchor: byID.anchor, lastEventID: 3}
	if byPos.admits(query.BinlogPos{File: "binlog.000006", Pos: 100}, 6) {
		t.Error("a floor by position admitted an event before its anchor")
	}
}

// addAt indexes one change of shop.<table> to key at a binlog coordinate on
// another server than add's.
func (f *fakeIndex) addAt(table, key, file string, pos uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := uint64(len(f.events) + 1)
	f.events = append(f.events, query.ResultRow{EventID: id, SchemaName: "shop", TableName: table, PKValues: key,
		BinlogFile: file, StartPos: pos,
		EventTimestamp: time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC).Add(time.Duration(id) * time.Minute)})
}

func TestTailKeeper_byID_3497(t *testing.T) {
	ctx := context.Background()
	orders := keeperTable("orders")
	ko := tailKey("shop", "orders")
	clock := time.Date(2026, 10, 14, 13, 0, 0, 0, time.UTC)
	newKeeper := func(f *fakeIndex) *tailKeeper {
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 10}, time.Minute, time.Hour)
		k.now = func() time.Time { return clock }
		k.retryMin, k.retryMax = 0, 0
		return k
	}
	keys := func(k *tailKeeper) string {
		var out []string
		for key := range k.tables[ko].tail.(*fakeTail).keys {
			out = append(out, key)
		}
		slices.Sort(out)
		return strings.Join(out, ",")
	}
	// started is a keeper whose tail of orders holds keys 1..4 (events 2..5)
	// over a cut at event 1, by id when byID, and the cursor at event 6
	// (another table's).
	started := func(t *testing.T, byID bool) (*fakeIndex, *tailKeeper) {
		t.Helper()
		f := &fakeIndex{anchors: true, cuts: map[string]uint64{ko: 1}, cutIDs: map[string]uint64{}}
		if byID {
			f.cutIDs[ko] = 1
		}
		f.add("orders", "0")
		for _, key := range []string{"1", "2", "3", "4"} {
			f.add("orders", key)
		}
		k := newKeeper(f)
		settled(t, ctx, k, orders)
		if e := k.tables[ko]; e == nil || e.tail == nil || keys(k) != "1,2,3,4" || f.fills != 1 {
			t.Fatalf("setup: %+v, %d fills", e, f.fills)
		}
		if got := k.tables[ko].from.cutID; got != f.cutIDs[ko] {
			t.Fatalf("setup: the tail's floor has cut id %d, want %d", got, f.cutIDs[ko])
		}
		f.add("customers", "9")
		return f, k
	}

	// The newer cut is event 3 (key 2), stamped on a server numbered lower
	// than the tail's events (binlog.000003), or higher. By position the
	// first sorts before the tail's own cut, and the second after every
	// change the tail holds, which a prune by position would all drop.
	for _, file := range []string{"binlog.000001", "binlog.000009"} {
		t.Run("a newer cut by id on "+file+" is pruned to, not rebuilt", func(t *testing.T) {
			f, k := started(t, true)
			f.cuts[ko], f.cutIDs[ko] = 3, 3
			f.cutAt = map[string]query.BinlogPos{ko: {File: file, Pos: 50}}
			settled(t, ctx, k, newerCut(orders))
			if f.fills != 1 {
				t.Errorf("filled %d times: the newer cut was read from the index", f.fills)
			}
			if got := keys(k); got != "3,4" {
				t.Errorf("kept %s, want 3,4", got)
			}
			if e := k.tables[ko]; e.tail.(*fakeTail).prunes != 1 || e.from == nil || e.from.cutID != 3 {
				t.Errorf("not pruned to the cut by id: %+v", e)
			}
		})
	}

	t.Run("a newer cut by id the cursor has not reached is rebuilt", func(t *testing.T) {
		f, k := started(t, true)
		f.cuts[ko], f.cutIDs[ko] = 7, 7 // past the cursor (6)
		settled(t, ctx, k, newerCut(orders))
		if f.fills != 2 {
			t.Errorf("filled %d times, want a rebuild", f.fills)
		}
	})

	t.Run("a newer cut older by id than the tail's own is rebuilt", func(t *testing.T) {
		f, k := started(t, true)
		k.tables[ko].from.cutID = 4 // as if the tail was read after a later cut
		f.cuts[ko], f.cutIDs[ko] = 3, 3
		settled(t, ctx, k, newerCut(orders))
		if f.fills != 2 {
			t.Errorf("filled %d times, want a rebuild", f.fills)
		}
	})

	t.Run("a tail read by position and a newer cut by id: rebuilt", func(t *testing.T) {
		f, k := started(t, false)
		f.cuts[ko], f.cutIDs[ko] = 3, 3
		settled(t, ctx, k, newerCut(orders))
		if f.fills != 2 {
			t.Errorf("filled %d times, want a rebuild", f.fills)
		}
	})

	t.Run("a tail by id and a newer cut by position: rebuilt", func(t *testing.T) {
		f, k := started(t, true)
		f.cuts[ko], f.cutIDs[ko] = 3, 0
		settled(t, ctx, k, newerCut(orders))
		if f.fills != 2 {
			t.Errorf("filled %d times, want a rebuild", f.fills)
		}
	})

	// The writer moves to a server that numbers its files lower: by id the
	// tail goes on folding, with no rebuild and no statement left without it.
	t.Run("the numbering goes back: a tail by id keeps advancing", func(t *testing.T) {
		f, k := started(t, true)
		f.addAt("orders", "1", "binlog.000001", 100)
		f.addAt("orders", "5", "binlog.000001", 200)
		got, err := k.refresh(ctx, []views.BaselineTable{orders}) // one statement, no settle
		k.settle()
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := got[ko]; !ok {
			t.Fatal("no tail for the statement: the tails were dropped")
		}
		if k.drops.Load() != 0 || f.fills != 1 {
			t.Errorf("dropped %d times, %d fills: the tail was rebuilt", k.drops.Load(), f.fills)
		}
		if got := keys(k); got != "1,2,3,4,5" {
			t.Errorf("kept %s", got)
		}
		if e := k.tables[ko].tail.(*fakeTail).keys["1"]; e.BinlogFile != "binlog.000001" {
			t.Errorf("key 1 holds %s:%d, want its change on binlog.000001", e.BinlogFile, e.StartPos)
		}
	})

	t.Run("the numbering goes back: a tail by position is rebuilt, as before", func(t *testing.T) {
		f, k := started(t, false)
		f.addAt("orders", "1", "binlog.000001", 100)
		if _, err := k.refresh(ctx, []views.BaselineTable{orders}); err != nil {
			t.Fatal(err)
		}
		k.settle()
		if k.drops.Load() != 1 {
			t.Errorf("dropped %d times, want 1", k.drops.Load())
		}
	})

	t.Run("one tail by position among tails by id: the numbering is checked, as before", func(t *testing.T) {
		f, k := started(t, true)
		customers := keeperTable("customers")
		kc := tailKey("shop", "customers")
		f.cuts[kc] = 0 // no cut id: read by position
		settled(t, ctx, k, orders, customers)
		if e := k.tables[kc]; e == nil || e.tail == nil || e.from.cutID != 0 {
			t.Fatalf("setup: %+v", e)
		}
		f.addAt("orders", "1", "binlog.000001", 100)
		if _, err := k.refresh(ctx, []views.BaselineTable{orders, customers}); err != nil {
			t.Fatal(err)
		}
		k.settle()
		if k.drops.Load() != 1 {
			t.Errorf("dropped %d times, want 1", k.drops.Load())
		}
	})
}
