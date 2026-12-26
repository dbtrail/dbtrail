package console

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/views"
)

// #3645: past idle with no statement the follower goes on at a slower pace,
// so the first statement after a long pause has seconds of changes to read
// and not everything written since the follower stopped.
func TestTailFollowerLongPause_3645(t *testing.T) {
	ctx := context.Background()
	orders := keeperTable("orders")
	ko := tailKey("shop", "orders")
	s := &Server{}
	var clockMu sync.Mutex
	clock := time.Date(2026, 12, 26, 2, 0, 0, 0, time.UTC)
	now := func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return clock }
	tick := func(d time.Duration) { clockMu.Lock(); clock = clock.Add(d); clockMu.Unlock() }
	// A keeper whose follower is stepped by the test, with the long pause on
	// as the MySQL port's keeper has it, and orders followed.
	started := func(t *testing.T) (*tailKeeper, *fakeIndex) {
		t.Helper()
		f := &fakeIndex{}
		f.add("orders", "1")
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 3}, time.Minute, time.Hour)
		k.now = now
		k.pub.slowEvery, k.pub.slowIdle = 10*time.Second, 24*time.Hour
		read := []views.BaselineTable{orders}
		s.statementTails(ctx, k, read, read)
		k.settle()
		k.followOnce(ctx, time.Minute)
		k.settle()
		k.followOnce(ctx, time.Minute)
		if _, through, ok := s.statementTails(ctx, k, read, read); !ok || !through.Equal(f.at(1)) {
			t.Fatalf("orders is not followed: %v %v", ok, through)
		}
		return k, f
	}
	state := func(k *tailKeeper) (gen uint64, slow, running bool, through time.Time) {
		k.pub.mu.Lock()
		defer k.pub.mu.Unlock()
		return k.pub.gen, k.pub.slow, k.pub.running, k.pub.views[ko].Through
	}
	read := []views.BaselineTable{orders}

	t.Run("past idle the follower goes on, and says its next pause is the long one", func(t *testing.T) {
		k, f := started(t)
		if _, slow, _, _ := state(k); slow {
			t.Fatal("the long pause with a statement a moment ago")
		}
		tick(k.pub.idle + time.Second)
		f.add("orders", "2")
		if !k.followOnce(ctx, time.Minute) {
			t.Fatal("the follower stopped at idle: the next statement reads every change since")
		}
		if _, slow, _, through := state(k); !slow || !through.Equal(f.at(2)) {
			t.Fatalf("after idle: long pause %v, published through %v, want it and the newest event %v", slow, through, f.at(2))
		}
		// Hours later, still.
		tick(20 * time.Hour)
		f.add("orders", "3")
		if !k.followOnce(ctx, time.Minute) {
			t.Fatal("the follower stopped before a day had passed")
		}
		if _, slow, _, through := state(k); !slow || !through.Equal(f.at(3)) {
			t.Fatalf("after 20 hours: long pause %v, through %v, want %v", slow, through, f.at(3))
		}
	})

	t.Run("the first statement after reads what the long pause left, once, and wakes the follower", func(t *testing.T) {
		k, f := started(t)
		tick(k.pub.idle + time.Second)
		k.followOnce(ctx, time.Minute)
		// Written during the long pause: no update of the follower's has it.
		f.add("orders", "2")
		before, _, _, _ := state(k)
		_, through, ok := s.statementTails(ctx, k, read, read)
		if !ok || !through.Equal(f.at(2)) {
			t.Fatalf("the first statement: tails %v through %v, want the newest event %v: its answer is the long pause old", ok, through, f.at(2))
		}
		gen, slow, _, _ := state(k)
		if gen != before+1 {
			t.Errorf("%d updates by the first statement, want 1", gen-before)
		}
		if slow {
			t.Error("the long pause still stands: every statement would read the index itself")
		}
		select {
		case <-k.pub.wake:
		default:
			t.Error("the follower was not woken: it sleeps out its long pause while statements arrive")
		}
		// The next statements read what is published, as always.
		f.add("orders", "3")
		if _, _, ok := s.statementTails(ctx, k, read, read); !ok {
			t.Fatal("the second statement read no tails")
		}
		if again, _, _, _ := state(k); again != gen {
			t.Errorf("the second statement read the index itself (%d updates)", again-gen)
		}
		// And the follower is back at its usual pace.
		k.followOnce(ctx, time.Minute)
		if _, slow, _, through := state(k); slow || !through.Equal(f.at(3)) {
			t.Errorf("after a statement: long pause %v, through %v, want the usual pace and %v", slow, through, f.at(3))
		}
	})

	t.Run("a day after the last statement it stops", func(t *testing.T) {
		k, _ := started(t)
		tick(k.pub.slowIdle + time.Second)
		k.pub.mu.Lock()
		k.pub.running = true // as the goroutine would be
		k.pub.mu.Unlock()
		if k.followOnce(ctx, time.Minute) {
			t.Fatal("the follower went on a day after the last statement")
		}
		k.pub.mu.Lock()
		defer k.pub.mu.Unlock()
		if k.pub.running || k.pub.slow || k.pub.views != nil {
			t.Fatalf("stopped but running %v, long pause %v, publishing %v", k.pub.running, k.pub.slow, k.pub.views)
		}
	})

	t.Run("a keeper without it stops at idle, as before", func(t *testing.T) {
		k, _ := started(t)
		k.pub.slowEvery, k.pub.slowIdle = 0, 0
		tick(k.pub.idle + time.Second)
		if k.followOnce(ctx, time.Minute) {
			t.Fatal("the follower went on past idle with no long pause set")
		}
	})

	t.Run("the goroutine: a statement cuts the long pause short", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 3}, time.Minute, time.Hour)
		k.pub.auto, k.pub.every, k.pub.idle = true, 5*time.Millisecond, 50*time.Millisecond
		// A long pause the test would not sit out.
		k.pub.slowEvery, k.pub.slowIdle = time.Hour, 24*time.Hour
		defer k.close()
		s.statementTails(ctx, k, read, read)
		k.settle()
		waitFor(t, "the follower to reach its long pause", func() bool {
			_, slow, running, _ := state(k)
			return slow && running
		})
		// Let it go to sleep, then write.
		time.Sleep(20 * time.Millisecond)
		f.add("orders", "2")
		if _, through, ok := s.statementTails(ctx, k, read, read); !ok || !through.Equal(f.at(2)) {
			t.Fatalf("the statement after the pause: tails %v through %v, want %v", ok, through, f.at(2))
		}
		// With no further statement, the follower itself publishes what is
		// written next: it is awake, an hour before its pause ends.
		f.add("orders", "3")
		waitFor(t, "the woken follower to publish the newest event", func() bool {
			_, _, _, through := state(k)
			return through.Equal(f.at(3))
		})
	})
}

// #3645: the long pause is longer than the usual one and shorter than the
// time the keeper keeps a tail no update touched (tailIdle), or a tail would
// be forgotten between two updates of the long pause and built again at
// each; and it lasts longer than the usual following does.
func TestTailFollowLongPauseValues_3645(t *testing.T) {
	if tailFollowSlowEvery <= tailFollowEvery || tailFollowSlowEvery >= tailIdle {
		t.Errorf("the long pause is %s: want over the usual %s and under the %s the keeper keeps an untouched tail",
			tailFollowSlowEvery, tailFollowEvery, tailIdle)
	}
	if tailFollowSlowIdle <= tailFollowIdle {
		t.Errorf("the follower goes on slowly for %s after the last statement, no longer than the %s it follows at the usual pace",
			tailFollowSlowIdle, tailFollowIdle)
	}
	if p := newTailPublish(); p.slowEvery != 0 || p.slowIdle != 0 {
		t.Errorf("a new keeper has the long pause on (%s, %s): only the MySQL port's sets it", p.slowEvery, p.slowIdle)
	}
}

// #3645: the MySQL port's keeper has the long pause, and with it the room an
// idle tail gives up: a tail followed for a day holds its part of the bytes
// budget for a day otherwise.
func TestMySQLTailKeeperLongPauseAndRoom_3645(t *testing.T) {
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	reg, ids := freshTestRegistry(t, "prod")
	s := &Server{cm: &connManager{reg: reg}}
	db, err := sql.Open("mysql", "u:p@tcp(127.0.0.1:1)/idx") // never dialed
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	k := s.tailKeeperFor(ids[0], &bundle{db: db, dbName: "idx"})
	if k == nil {
		t.Fatal("no keeper")
	}
	t.Cleanup(func() { retireTailKeeper(k) })
	if k.pub.slowEvery != tailFollowSlowEvery || k.pub.slowIdle != tailFollowSlowIdle {
		t.Errorf("long pause %s for %s, want %s for %s", k.pub.slowEvery, k.pub.slowIdle, tailFollowSlowEvery, tailFollowSlowIdle)
	}
	if k.roomIdle != tailFollowIdle || k.roomRetry <= 0 {
		t.Errorf("roomIdle %s, roomRetry %s: want a tail no statement asked for in %s to give up its room, and a refused table to try again",
			k.roomIdle, k.roomRetry, tailFollowIdle)
	}
}

// #3645: a table only the long pause still follows gives its room in the
// bytes budget to a table a statement reads now, and is not followed again
// until a statement asks for it.
func TestTailFollowerLongPauseGivesItsRoom_3645(t *testing.T) {
	ctx := context.Background()
	s := &Server{}
	orders, customers := keeperTable("orders"), keeperTable("customers")
	clock := time.Date(2026, 12, 26, 2, 0, 0, 0, time.UTC)
	f := &fakeIndex{rowBytes: 1000}
	f.add("orders", "1")
	f.add("orders", "2")
	f.add("customers", "1")
	k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 100, Bytes: 2500}, time.Minute, time.Hour)
	k.retryMin, k.retryMax = 0, 0
	k.now = func() time.Time { return clock }
	k.pub.slowEvery, k.pub.slowIdle = 10*time.Second, 24*time.Hour
	k.roomIdle = k.pub.idle
	// With a follower, stepped by the test (running: no goroutine starts).
	k.pub.auto, k.pub.running = true, true
	follow := func() {
		t.Helper()
		k.settle()
		k.followOnce(ctx, time.Minute)
		k.settle()
		k.followOnce(ctx, time.Minute)
	}
	held := func(name string) bool {
		k.mu.Lock()
		defer k.mu.Unlock()
		e := k.tables[tailKey("shop", name)]
		return e != nil && e.tail != nil && e.refused == ""
	}
	one := func(t views.BaselineTable) []views.BaselineTable { return []views.BaselineTable{t} }
	s.statementTails(ctx, k, one(orders), one(orders))
	follow()
	if !held("orders") {
		t.Fatal("orders, 2000 bytes of 2500, has no tail")
	}
	// An hour with no statement: the long pause keeps orders' tail.
	clock = clock.Add(time.Hour)
	follow()
	if !held("orders") {
		t.Fatal("the long pause did not keep orders' tail")
	}
	// A statement reads customers: 1000 bytes more than the budget has.
	s.statementTails(ctx, k, one(customers), one(customers))
	follow()
	if !held("customers") {
		t.Fatal("customers has no tail: orders, which no statement asked for in an hour, kept the budget")
	}
	if held("orders") {
		t.Fatal("orders still holds its tail: 3000 bytes over a budget of 2500")
	}
	// And the follower does not build orders again for no statement.
	follow()
	if held("orders") || !held("customers") {
		t.Fatalf("after another update: orders held %v, customers held %v; want customers alone", held("orders"), held("customers"))
	}
}
