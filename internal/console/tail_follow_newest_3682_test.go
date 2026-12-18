package console

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3682: a refresh every minute published cuts the follower never saw,
// because it only knew the cut the last statement read. Between two
// statements the tail held every change since that cut and stopped over its
// budget. The follower now lists the copy (followNewestCuts) and moves each
// table statements asked for onto its newest cut.

// snapTable is table name as the snapshot taken minute minutes past 13:00
// holds it: its base linked under that snapshot's directory, one pair beside
// it, as a refresh publishes it.
func snapTable(name string, minute int) views.BaselineTable {
	dir := "/copy/" + snapshotdir.Name(time.Date(2026, 12, 18, 13, minute, 0, 0, time.UTC)) + "/shop/"
	return views.BaselineTable{Schema: "shop", Table: name, Path: dir + name + ".parquet",
		DeltaFiles: []baseline.TableDeltaFile{{Upserts: dir + name + ".000001.upserts"}}}
}

func TestTailFollowerFollowsTheNewestCut(t *testing.T) {
	ctx := context.Background()
	ko, kc := tailKey("shop", "orders"), tailKey("shop", "customers")
	ordersA, ordersB := snapTable("orders", 0), snapTable("orders", 1)
	s := &Server{}
	one := func(t views.BaselineTable) []views.BaselineTable { return []views.BaselineTable{t} }
	follow := func(k *tailKeeper) {
		k.followOnce(ctx, time.Minute)
		k.settle()
		k.followOnce(ctx, time.Minute)
		k.settle()
	}
	// listing counts the listings and answers with tables (or err, or a
	// panic); during runs inside the listing.
	type listing struct {
		mu     sync.Mutex
		calls  int
		tables []views.BaselineTable
		err    error
		panics bool
		during func()
	}
	relistOf := func(l *listing) func(context.Context) ([]views.BaselineTable, error) {
		return func(context.Context) ([]views.BaselineTable, error) {
			l.mu.Lock()
			l.calls++
			during, tables, err, panics := l.during, l.tables, l.err, l.panics
			l.mu.Unlock()
			if during != nil {
				during()
			}
			if panics {
				panic("a listing that panics")
			}
			return tables, err
		}
	}
	calls := func(l *listing) int { l.mu.Lock(); defer l.mu.Unlock(); return l.calls }
	set := func(l *listing, tables []views.BaselineTable, err error) {
		l.mu.Lock()
		l.tables, l.err = tables, err
		l.mu.Unlock()
	}
	askedCut := func(k *tailKeeper, key string) string {
		k.pub.mu.Lock()
		defer k.pub.mu.Unlock()
		a, ok := k.pub.asked[key]
		if !ok {
			return ""
		}
		return tailCutOf(a.table)
	}
	// keeper is one with its own clock (tick moves it) and listing l.
	type clocked struct {
		k    *tailKeeper
		f    *fakeIndex
		tick func(time.Duration)
	}
	keeper := func(t *testing.T, l *listing) clocked {
		var mu sync.Mutex
		clock := time.Date(2026, 12, 18, 13, 0, 30, 0, time.UTC)
		// The fake reads both snapshots' bases as one file: a refresh links
		// the base into each new snapshot, so the tail is pruned, not rebuilt.
		f := &fakeIndex{anchors: true, cuts: map[string]uint64{}, bases: map[string]string{}}
		for _, m := range []int{0, 1} {
			for _, n := range []string{"orders", "customers"} {
				f.bases[snapTable(n, m).Path] = "base of " + n
			}
		}
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 3}, time.Minute, time.Hour)
		k.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return clock }
		t.Cleanup(k.close)
		if l != nil {
			k.setRelist(relistOf(l))
		}
		return clocked{k: k, f: f, tick: func(d time.Duration) { mu.Lock(); clock = clock.Add(d); mu.Unlock() }}
	}
	// started: one statement over orders at the first snapshot, events 1
	// and 2, its tail built and followed; then a refresh publishes the next
	// snapshot, which holds both events, and no statement reads it.
	started := func(t *testing.T, l *listing) clocked {
		c := keeper(t, l)
		c.f.add("orders", "1")
		c.f.add("orders", "2")
		s.statementTails(ctx, c.k, one(ordersA), one(ordersA))
		c.k.settle()
		follow(c.k)
		if e := c.k.tables[ko]; e == nil || e.frozen || e.tail.Keys() != 2 {
			t.Fatalf("the first tail: %+v", e)
		}
		c.f.mu.Lock()
		c.f.cuts[ko] = 2
		c.f.mu.Unlock()
		c.tick(time.Second)
		return c
	}

	t.Run("without the listing the tail grows from the cut the last statement read and stops over its budget", func(t *testing.T) {
		c := started(t, nil)
		c.k.followNewestCuts(ctx) // no listing set: nothing moves
		c.f.add("orders", "3")
		c.f.add("orders", "4")
		follow(c.k)
		if e := c.k.tables[ko]; !e.frozen {
			t.Fatalf("four keys over a budget of three, not frozen: %d keys", e.tail.Keys())
		}
	})

	t.Run("with it the tail is pruned to the newer cut and stays under its budget", func(t *testing.T) {
		l := &listing{tables: one(ordersB)}
		c := started(t, l)
		c.k.followNewestCuts(ctx)
		if got := askedCut(c.k, ko); got != tailCutOf(ordersB) {
			t.Fatalf("the ask was not moved onto the newer cut: %q", got)
		}
		follow(c.k)
		c.f.add("orders", "3")
		c.f.add("orders", "4")
		follow(c.k)
		e := c.k.tables[ko]
		if e.frozen || e.cut != tailCutOf(ordersB) || e.tail.Keys() != 2 {
			t.Fatalf("after the newer cut: frozen %v, cut %q, %d keys (want the 2 changes after it)", e.frozen, e.cut, e.tail.Keys())
		}
		// A statement over the newer cut reads what the follower published,
		// with no read of the index of its own.
		c.k.pub.mu.Lock()
		gen := c.k.pub.gen
		c.k.pub.mu.Unlock()
		out, through, ok := s.statementTails(ctx, c.k, one(ordersB), one(ordersB))
		c.k.pub.mu.Lock()
		after := c.k.pub.gen
		c.k.pub.mu.Unlock()
		if !ok || out[0].Tail == nil || !through.Equal(c.f.at(4)) || after != gen {
			t.Fatalf("a statement over the newer cut: ok %v, through %v, updates %d → %d", ok, through, gen, after)
		}
	})

	t.Run("only the tables whose cut is newer move, and none no statement asked for", func(t *testing.T) {
		customersA := snapTable("customers", 0)
		l := &listing{tables: []views.BaselineTable{ordersB, customersA, snapTable("items", 1)}}
		c := started(t, l)
		s.statementTails(ctx, c.k, one(customersA), one(customersA))
		c.k.settle()
		c.tick(time.Second)
		c.k.followNewestCuts(ctx)
		if got := askedCut(c.k, ko); got != tailCutOf(ordersB) {
			t.Fatalf("orders was not moved onto its newer cut: %q", got)
		}
		if got := askedCut(c.k, kc); got != tailCutOf(customersA) {
			t.Fatalf("customers, listed at the cut it was asked over, was moved: %q", got)
		}
		if got := askedCut(c.k, tailKey("shop", "items")); got != "" {
			t.Fatalf("the listing asked for a table no statement read: %q", got)
		}
	})

	t.Run("never back to an older cut, nor where the snapshot cannot be told", func(t *testing.T) {
		for name, tc := range map[string]struct{ asked, listed views.BaselineTable }{
			"older snapshot listed":         {ordersB, ordersA},
			"cuts with no snapshot in them": {keeperTable("orders"), newerCut(keeperTable("orders"))},
		} {
			t.Run(name, func(t *testing.T) {
				l := &listing{tables: one(tc.listed)}
				c := keeper(t, l)
				c.f.add("orders", "1")
				s.statementTails(ctx, c.k, one(tc.asked), one(tc.asked))
				c.k.settle()
				c.tick(time.Second)
				c.k.followNewestCuts(ctx)
				if got := askedCut(c.k, ko); got != tailCutOf(tc.asked) {
					t.Fatalf("the ask moved to %q", got)
				}
			})
		}
	})

	t.Run("a table the newest snapshot does not list keeps its ask", func(t *testing.T) {
		l := &listing{tables: one(snapTable("customers", 1))}
		c := started(t, l)
		c.k.followNewestCuts(ctx)
		if got := askedCut(c.k, ko); got != tailCutOf(ordersA) {
			t.Fatalf("an ask for a table the listing left out changed: %q", got)
		}
	})

	t.Run("a statement that asks while the listing runs keeps its own cut", func(t *testing.T) {
		l := &listing{tables: one(ordersB)}
		c := started(t, l)
		l.during = func() {
			c.tick(time.Millisecond)
			s.statementTails(ctx, c.k, one(ordersA), one(ordersA))
		}
		c.k.followNewestCuts(ctx)
		if got := askedCut(c.k, ko); got != tailCutOf(ordersA) {
			t.Fatalf("the statement's ask was overwritten by the listing: %q", got)
		}
		c.k.settle()
	})

	t.Run("a moved ask keeps when it was asked: a table no statement reads still leaves after idle", func(t *testing.T) {
		l := &listing{tables: one(ordersB)}
		c := started(t, l)
		c.k.pub.mu.Lock()
		c.k.pub.idle = time.Minute
		c.k.pub.mu.Unlock()
		c.tick(50 * time.Second)
		c.k.followNewestCuts(ctx)
		if got := askedCut(c.k, ko); got != tailCutOf(ordersB) {
			t.Fatalf("not moved: %q", got)
		}
		c.tick(20 * time.Second)
		if c.k.followOnce(ctx, time.Minute) {
			t.Fatal("a table no statement read for longer than idle is still followed: the listing renewed its ask")
		}
	})

	t.Run("at most one listing per relistEvery, none with nothing asked", func(t *testing.T) {
		l := &listing{tables: one(ordersA)}
		c := started(t, l)
		c.k.followNewestCuts(ctx)
		c.k.followNewestCuts(ctx)
		if n := calls(l); n != 1 {
			t.Fatalf("%d listings inside relistEvery, want 1", n)
		}
		c.tick(tailRelistEvery - time.Second)
		c.k.followNewestCuts(ctx)
		if n := calls(l); n != 1 {
			t.Fatalf("%d listings before relistEvery passed, want 1", n)
		}
		c.tick(time.Second)
		c.k.followNewestCuts(ctx)
		if n := calls(l); n != 2 {
			t.Fatalf("%d listings once relistEvery passed, want 2", n)
		}

		empty := &listing{}
		c2 := keeper(t, empty)
		c2.k.followNewestCuts(ctx)
		if n := calls(empty); n != 0 {
			t.Fatalf("%d listings with no table asked for", n)
		}
	})

	t.Run("a listing that fails moves nothing, and is said once until it lists again", func(t *testing.T) {
		logs := captureSlog(t)
		said := func(what string) int { return strings.Count(logs.String(), what) }
		const failed, back = "the copy could not be listed for newer snapshots", "the copy is listed for newer snapshots again"
		l := &listing{tables: one(ordersB), err: errors.New("disk gone")}
		c := started(t, l)
		c.k.followNewestCuts(ctx)
		c.tick(tailRelistEvery)
		c.k.followNewestCuts(ctx)
		if n := said(failed); n != 1 {
			t.Fatalf("the same failure twice was said %d times, want once", n)
		}
		set(l, one(ordersB), errors.New("disk on fire"))
		c.tick(tailRelistEvery)
		c.k.followNewestCuts(ctx)
		if n := said(failed); n != 2 {
			t.Fatalf("another failure was said %d times in all, want 2", n)
		}
		set(l, one(ordersB), errors.New("disk gone"))
		if got := askedCut(c.k, ko); got != tailCutOf(ordersA) {
			t.Fatalf("a failed listing moved the ask: %q", got)
		}
		set(l, one(ordersB), nil)
		c.tick(tailRelistEvery)
		c.k.followNewestCuts(ctx)
		if said(back) != 1 || askedCut(c.k, ko) != tailCutOf(ordersB) {
			t.Fatalf("listing again: said %d times, ask %q", said(back), askedCut(c.k, ko))
		}
		c.tick(tailRelistEvery)
		c.k.followNewestCuts(ctx)
		if said(back) != 1 {
			t.Fatalf("listing that keeps working was said %d times, want once", said(back))
		}
	})

	t.Run("a listing that panics turns the listing off, not the updates", func(t *testing.T) {
		l := &listing{tables: one(ordersB), panics: true}
		c := started(t, l)
		c.k.followNewestCuts(ctx)
		c.k.pub.mu.Lock()
		off := c.k.pub.relist == nil
		c.k.pub.mu.Unlock()
		if !off || askedCut(c.k, ko) != tailCutOf(ordersA) {
			t.Fatalf("after a panic: listing off %v, ask %q", off, askedCut(c.k, ko))
		}
		// Every statement sets the listing (tailKeeperFor): it stays off.
		c.k.setRelist(relistOf(l))
		c.tick(tailRelistEvery)
		c.k.followNewestCuts(ctx)
		if n := calls(l); n != 1 {
			t.Fatalf("%d listings: a statement turned a listing that panicked back on", n)
		}
		c.f.add("orders", "3")
		if !c.k.followOnce(ctx, time.Minute) {
			t.Fatal("the follower stopped after the listing panicked")
		}
		if _, through, ok := s.statementTails(ctx, c.k, one(ordersA), one(ordersA)); !ok || !through.Equal(c.f.at(3)) {
			t.Fatalf("the tails stopped advancing after the listing panicked: %v %v", ok, through)
		}
	})

	t.Run("the follower's goroutine lists the copy with no statement", func(t *testing.T) {
		l := &listing{tables: one(ordersB)}
		f := &fakeIndex{anchors: true, cuts: map[string]uint64{}}
		f.add("orders", "1")
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 3}, time.Minute, time.Hour)
		t.Cleanup(k.close)
		k.pub.auto, k.pub.every, k.pub.relistEvery = true, 5*time.Millisecond, 5*time.Millisecond
		k.setRelist(relistOf(l))
		s.statementTails(ctx, k, one(ordersA), one(ordersA))
		waitFor(t, "the follower to publish over the newer cut", func() bool {
			k.pub.mu.Lock()
			defer k.pub.mu.Unlock()
			return k.pub.cuts[ko] == tailCutOf(ordersB)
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

// The follower lists the copy with the request a statement naming no events
// lists it with: the same tables, spelled the same, so the cut it moves a
// tail to is the cut the next statement asks for, here over real snapshot
// directories.
func TestTailRelisterListsWhatAStatementReads_3682(t *testing.T) {
	ctx := context.Background()
	f := newSQLFixture(t, nil, false)
	b := f.s.cm.boot
	in, _, err := f.s.sqlViewsFor(ctx, b, "SELECT status FROM shop.orders", time.Time{})
	if err != nil || len(in.Baselines) == 0 {
		t.Fatalf("a statement's listing: %v %+v", err, in.Baselines)
	}
	got, err := f.s.tailRelister(b)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, in.Baselines) {
		t.Fatalf("the follower's listing is not a statement's:\n got  %+v\n want %+v", got, in.Baselines)
	}


	// A refresh publishes a newer snapshot (the base linked into it, as a
	// refresh links it) and no statement reads it: the follower moves the
	// ask onto exactly the cut the next statement asks for.
	k := newTailKeeper(&fakeIndex{}, t.TempDir(), tailBudget{Keys: 3}, time.Minute, time.Hour)
	t.Cleanup(k.close)
	read := in.Baselines[:1]
	s := &Server{}
	s.statementTails(ctx, k, read, read)
	k.settle()
	newer := filepath.Join(f.root, snapshotdir.Name(time.Now().UTC().Truncate(time.Second)), "shop")
	if err := os.MkdirAll(newer, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(f.schemaDir, "orders.parquet"), filepath.Join(newer, "orders.parquet")); err != nil {
		t.Fatal(err)
	}
	next, _, err := f.s.sqlViewsFor(ctx, b, "SELECT status FROM shop.orders", time.Time{})
	if err != nil || len(next.Baselines) == 0 || tailCutOf(next.Baselines[0]) == tailCutOf(read[0]) {
		t.Fatalf("the next statement's listing: %v %+v", err, next.Baselines)
	}
	if _, ok := snapshotOfCut(tailCutOf(next.Baselines[0])); !ok {
		t.Fatalf("the snapshot of a real cut cannot be told: %q", tailCutOf(next.Baselines[0]))
	}
	time.Sleep(time.Millisecond) // the ask is before the listing
	k.setRelist(f.s.tailRelister(b))
	k.followNewestCuts(ctx)
	k.pub.mu.Lock()
	a := k.pub.asked[tailKey(read[0].Schema, read[0].Table)]
	k.pub.mu.Unlock()
	if tailCutOf(a.table) != tailCutOf(next.Baselines[0]) {
		t.Fatalf("the follower moved the ask to %q, the next statement asks for %q", tailCutOf(a.table), tailCutOf(next.Baselines[0]))
	}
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
