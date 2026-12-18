package console

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/views"
)

// #3682: a refresh every minute published cuts the follower never saw,
// because it only knew the cut the last statement read. Between two
// statements the tail held every change since that cut and stopped over its
// budget. The follower now lists the copy (followNewestCuts) and moves each
// table statements asked for onto its newest cut.
func TestTailFollowerFollowsTheNewestCut(t *testing.T) {
	ctx := context.Background()
	orders, customers := keeperTable("orders"), keeperTable("customers")
	ko, kc := tailKey("shop", "orders"), tailKey("shop", "customers")
	s := &Server{}
	var clockMu sync.Mutex
	clock := time.Date(2026, 12, 18, 13, 0, 0, 0, time.UTC)
	now := func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return clock }
	tick := func(d time.Duration) { clockMu.Lock(); clock = clock.Add(d); clockMu.Unlock() }
	one := func(t views.BaselineTable) []views.BaselineTable { return []views.BaselineTable{t} }
	follow := func(k *tailKeeper) {
		k.followOnce(ctx, time.Minute)
		k.settle()
		k.followOnce(ctx, time.Minute)
		k.settle()
	}
	// listing counts the listings and answers with tables (or err).
	type listing struct {
		mu     sync.Mutex
		calls  int
		tables []views.BaselineTable
		err    error
		during func()
	}
	relistOf := func(l *listing) func(context.Context) ([]views.BaselineTable, error) {
		return func(context.Context) ([]views.BaselineTable, error) {
			l.mu.Lock()
			l.calls++
			during, tables, err := l.during, l.tables, l.err
			l.mu.Unlock()
			if during != nil {
				during()
			}
			return tables, err
		}
	}
	calls := func(l *listing) int { l.mu.Lock(); defer l.mu.Unlock(); return l.calls }
	askedCut := func(k *tailKeeper, key string) string {
		k.pub.mu.Lock()
		defer k.pub.mu.Unlock()
		a, ok := k.pub.asked[key]
		if !ok {
			return ""
		}
		return tailCutOf(a.table)
	}
	// started: one statement over orders at its first cut, events 1 and 2,
	// its tail built and followed; then a refresh publishes a newer cut that
	// holds both events, and no statement reads it.
	started := func(t *testing.T, l *listing) (*fakeIndex, *tailKeeper) {
		f := &fakeIndex{anchors: true, cuts: map[string]uint64{}}
		f.add("orders", "1")
		f.add("orders", "2")
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 3}, time.Minute, time.Hour)
		k.now = now
		t.Cleanup(k.close)
		if l != nil {
			k.setRelist(relistOf(l))
		}
		s.statementTails(ctx, k, one(orders), one(orders))
		k.settle()
		follow(k)
		if e := k.tables[ko]; e == nil || e.frozen || e.tail.Keys() != 2 {
			t.Fatalf("the first tail: %+v", e)
		}
		f.mu.Lock()
		f.cuts[ko] = 2
		f.mu.Unlock()
		return f, k
	}

	t.Run("without the listing the tail grows from the cut the last statement read and stops over its budget", func(t *testing.T) {
		f, k := started(t, nil)
		k.followNewestCuts(ctx) // no listing set: nothing moves
		follow(k)
		f.add("orders", "3")
		f.add("orders", "4")
		follow(k)
		if e := k.tables[ko]; !e.frozen {
			t.Fatalf("four keys over a budget of three, not frozen: %d keys", e.tail.Keys())
		}
	})

	t.Run("with it the tail is pruned to the newer cut and stays under its budget", func(t *testing.T) {
		l := &listing{tables: []views.BaselineTable{newerCut(orders)}}
		f, k := started(t, l)
		tick(tailRelistEvery)
		k.followNewestCuts(ctx)
		if got := askedCut(k, ko); got != tailCutOf(newerCut(orders)) {
			t.Fatalf("the ask was not moved onto the newer cut: %q", got)
		}
		follow(k)
		f.add("orders", "3")
		f.add("orders", "4")
		follow(k)
		e := k.tables[ko]
		if e.frozen || e.cut != tailCutOf(newerCut(orders)) || e.tail.Keys() != 2 {
			t.Fatalf("after the newer cut: frozen %v, cut %q, %d keys (want the 2 changes after it)", e.frozen, e.cut, e.tail.Keys())
		}
		// A statement over the newer cut reads what the follower published,
		// with no read of the index of its own.
		k.pub.mu.Lock()
		gen := k.pub.gen
		k.pub.mu.Unlock()
		out, through, ok := s.statementTails(ctx, k, one(newerCut(orders)), one(newerCut(orders)))
		k.pub.mu.Lock()
		after := k.pub.gen
		k.pub.mu.Unlock()
		if !ok || out[0].Tail == nil || !through.Equal(f.at(4)) || after != gen {
			t.Fatalf("a statement over the newer cut: ok %v, through %v, updates %d → %d", ok, through, gen, after)
		}
	})

	t.Run("a table no statement asked for gets no tail", func(t *testing.T) {
		l := &listing{tables: []views.BaselineTable{newerCut(orders), customers}}
		_, k := started(t, l)
		tick(tailRelistEvery)
		k.followNewestCuts(ctx)
		if got := askedCut(k, kc); got != "" {
			t.Fatalf("the listing asked for a table no statement read: %q", got)
		}
	})

	t.Run("a statement that asks while the listing runs keeps its own cut", func(t *testing.T) {
		l := &listing{tables: []views.BaselineTable{newerCut(orders)}}
		_, k := started(t, l)
		tick(tailRelistEvery)
		l.during = func() { s.statementTails(ctx, k, one(orders), one(orders)) }
		k.followNewestCuts(ctx)
		if got := askedCut(k, ko); got != tailCutOf(orders) {
			t.Fatalf("the statement's ask was overwritten by the listing: %q", got)
		}
		k.settle()
	})

	t.Run("at most one listing per relistEvery, none with nothing asked", func(t *testing.T) {
		l := &listing{tables: []views.BaselineTable{orders}}
		_, k := started(t, l)
		tick(tailRelistEvery)
		k.followNewestCuts(ctx)
		k.followNewestCuts(ctx)
		if n := calls(l); n != 1 {
			t.Fatalf("%d listings inside relistEvery, want 1", n)
		}
		tick(tailRelistEvery - time.Second)
		k.followNewestCuts(ctx)
		if n := calls(l); n != 1 {
			t.Fatalf("%d listings before relistEvery passed, want 1", n)
		}
		tick(time.Second)
		k.followNewestCuts(ctx)
		if n := calls(l); n != 2 {
			t.Fatalf("%d listings once relistEvery passed, want 2", n)
		}

		empty := &listing{}
		k2 := newTailKeeper(&fakeIndex{}, t.TempDir(), tailBudget{Keys: 3}, time.Minute, time.Hour)
		k2.now = now
		t.Cleanup(k2.close)
		k2.setRelist(relistOf(empty))
		k2.followNewestCuts(ctx)
		if n := calls(empty); n != 0 {
			t.Fatalf("%d listings with no table asked for", n)
		}
	})

	t.Run("a listing that fails moves nothing", func(t *testing.T) {
		l := &listing{tables: []views.BaselineTable{newerCut(orders)}, err: errors.New("disk gone")}
		_, k := started(t, l)
		tick(tailRelistEvery)
		k.followNewestCuts(ctx)
		if got := askedCut(k, ko); got != tailCutOf(orders) {
			t.Fatalf("a failed listing moved the ask: %q", got)
		}
	})

	t.Run("the follower's goroutine lists the copy with no statement", func(t *testing.T) {
		l := &listing{tables: []views.BaselineTable{newerCut(orders)}}
		f := &fakeIndex{anchors: true, cuts: map[string]uint64{}}
		f.add("orders", "1")
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 3}, time.Minute, time.Hour)
		k.pub.auto, k.pub.every, k.pub.relistEvery = true, 5*time.Millisecond, 5*time.Millisecond
		k.setRelist(relistOf(l))
		s.statementTails(ctx, k, one(orders), one(orders))
		waitFor(t, "the follower to publish over the newer cut", func() bool {
			k.pub.mu.Lock()
			defer k.pub.mu.Unlock()
			return k.pub.cuts[ko] == tailCutOf(newerCut(orders))
		})
		k.close()
		waitFor(t, "the follower to end with its keeper", func() bool {
			k.pub.mu.Lock()
			defer k.pub.mu.Unlock()
			return !k.pub.running
		})
		k.settle()
	})
}

// The keeper of a server is given a listing of its copy when it is made, and
// again when a newer bundle over the same index keeps it.
func TestTailKeeperForSetsTheListing_3682(t *testing.T) {
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	reg, ids := freshTestRegistry(t, "prod")
	id := ids[0]
	s := &Server{cm: &connManager{reg: reg}}
	db, err := sql.Open("mysql", "u:p@tcp(127.0.0.1:1)/idx") // never dialed
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	b := &bundle{db: db, dbName: "idx"}
	k := s.tailKeeperFor(id, b)
	if k == nil {
		t.Fatal("no keeper for a fresh server")
	}
	t.Cleanup(k.close)
	k.pub.mu.Lock()
	set := k.pub.relist != nil
	k.pub.relist = nil
	k.pub.mu.Unlock()
	if !set {
		t.Fatal("a new keeper has no listing of its copy: its tails follow only the cuts statements read")
	}
	if again := s.tailKeeperFor(id, &bundle{db: b.db, dbName: "idx"}); again != k {
		t.Fatal("a new bundle over the same index replaced the keeper")
	}
	k.pub.mu.Lock()
	set = k.pub.relist != nil
	k.pub.mu.Unlock()
	if !set {
		t.Fatal("a kept keeper was not given the newer bundle's listing")
	}
}
