//go:build integration

package console

import (
	"context"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/views"
)

// TestIntegrationPGTail_roomRetry (#3392), through the PostgreSQL tail
// source over a real index: a table refused for want of room while another
// tail, read recently, holds the bytes budget gets its tail on a read after
// roomRetry once that tail is idle, over the same cut, with no snapshot
// update in between.
func TestIntegrationPGTail_roomRetry(t *testing.T) {
	ctx := context.Background()
	r := newPGTailRig(t)
	big := r.table(nil, [2]string{"1", "one"}, [2]string{"2", "two"}, [2]string{"3", "three"})
	small := r.table(nil, [2]string{"1", "one"})
	r.change(big.Table, event.EventUpdate, "1", "uno", 0x600, 20*time.Minute)
	r.change(big.Table, event.EventUpdate, "2", "dos", 0x610, 20*time.Minute)
	r.change(big.Table, event.EventUpdate, "3", "tres", 0x620, 20*time.Minute)
	r.change(small.Table, event.EventUpdate, "1", "uno", 0x630, 21*time.Minute)
	r.checkpoint(0x630)

	// What each tail holds, from a keeper with no bytes budget: the budget
	// below fits either one alone, not both.
	sizes := map[string]int64{}
	probe := newTailKeeper(r.k.src, t.TempDir(), tailBudget{Keys: 1000}, time.Minute, time.Hour)
	t.Cleanup(probe.close)
	if _, err := settledRefresh(t, ctx, probe, []views.BaselineTable{big, small}); err != nil {
		t.Fatal(err)
	}
	probe.mu.Lock()
	for _, tbl := range []views.BaselineTable{big, small} {
		e := probe.tables[tailKey(tbl.Schema, tbl.Table)]
		if e == nil || e.tail == nil || e.refused != "" {
			probe.mu.Unlock()
			t.Fatalf("%s has no tail with no bytes budget: %+v", tbl.Table, e)
		}
		sizes[tbl.Table] = e.tail.Bytes()
	}
	probe.mu.Unlock()

	clock := time.Now()
	k := newTailKeeper(r.k.src, t.TempDir(), tailBudget{Keys: 1000, Bytes: sizes[big.Table] + sizes[small.Table] - 1}, time.Minute, time.Hour)
	t.Cleanup(k.close)
	k.retryMin, k.retryMax = 0, 0
	k.roomIdle, k.roomRetry = pgTailRoomIdle, pgTailRoomRetry
	k.now = func() time.Time { return clock } // moved only between settled calls
	start := clock
	if got, err := settledRefresh(t, ctx, k, []views.BaselineTable{big}); err != nil || len(got) != 1 {
		t.Fatalf("big alone: %+v, %v", got, err)
	}
	clock = start.Add(pgTailRoomIdle - time.Minute)
	if got, err := settledRefresh(t, ctx, k, []views.BaselineTable{small}); err != nil || len(got) != 0 {
		t.Fatalf("small beside big, read a minute short of roomIdle ago: %+v, %v; want it refused", got, err)
	}
	clock = start.Add(pgTailRoomIdle + pgTailRoomRetry)
	got, err := settledRefresh(t, ctx, k, []views.BaselineTable{small})
	if err != nil {
		t.Fatal(err)
	}
	v, ok := got[tailKey(small.Schema, small.Table)]
	if !ok {
		k.mu.Lock()
		why := k.tables[tailKey(small.Schema, small.Table)].refused
		k.mu.Unlock()
		t.Fatalf("small has no tail with big idle, over the same cut: %q", why)
	}
	if len(v.Paths) == 0 {
		t.Fatalf("small's tail has no file: its change is not laid over the copy: %+v", v)
	}
	k.mu.Lock()
	_, bigKept := k.tables[tailKey(big.Schema, big.Table)]
	k.mu.Unlock()
	if bigKept {
		t.Fatal("big, idle, still holds its tail beside small's: over the budget")
	}
}
