package console

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/views"
)

// TestTailKeeper_roomFromIdleTails (#3344): with roomIdle set (the
// PostgreSQL keeper), a tail that needs room in the bytes budget takes it
// from tails no statement asked for in roomIdle, least recently asked first
// and only as many as it needs, before it is refused or frozen. A tail read
// within roomIdle keeps its room, none is forgotten when all the idle ones
// would not make enough, and with roomIdle 0 (a keeper that does not set it) the budget
// stays with whichever tails took it first.
func TestTailKeeper_roomFromIdleTails(t *testing.T) {
	ctx := context.Background()
	key := func(name string) string { return tailKey("shop", name) }
	type keeper struct {
		k     *tailKeeper
		clock time.Time
	}
	newKeeper := func(f *fakeIndex, bytes int64, roomIdle time.Duration) *keeper {
		f.rowBytes = 1000
		kp := &keeper{clock: time.Date(2026, 11, 28, 23, 0, 0, 0, time.UTC)}
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 100, Bytes: bytes}, time.Minute, time.Hour)
		k.retryMin, k.retryMax = 0, 0
		k.roomIdle = roomIdle
		// Read by the builds too: moved only between settled calls, when
		// none runs.
		k.now = func() time.Time { return kp.clock }
		kp.k = k
		return kp
	}
	state := func(k *tailKeeper, name string) (held, frozen bool, refused string) {
		k.mu.Lock()
		defer k.mu.Unlock()
		e := k.tables[key(name)]
		if e == nil {
			return false, false, ""
		}
		return e.refused == "" && e.tail != nil, e.frozen, e.refused
	}

	t.Run("an idle tail gives its room to a table being read", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("orders", "2")
		f.add("customers", "1")
		kp := newKeeper(f, 2500, 5*time.Minute)
		if got := settled(t, ctx, kp.k, keeperTable("orders")); len(got) != 1 {
			t.Fatalf("orders, 2000 bytes, fits: %+v", got)
		}
		kp.clock = kp.clock.Add(6 * time.Minute)
		got := settled(t, ctx, kp.k, keeperTable("customers"))
		if _, ok := got[key("customers")]; !ok {
			_, _, why := state(kp.k, "customers")
			t.Fatalf("customers has no tail (%q); orders, unread for 6 minutes, should have given its room", why)
		}
		if held, _, _ := state(kp.k, "orders"); held {
			t.Fatal("orders still holds its tail: 3000 bytes over a 2500 budget")
		}
		// Read again, orders builds again; customers was just read and keeps
		// its room, so it is orders that is refused now.
		settled(t, ctx, kp.k, keeperTable("orders"))
		if held, _, _ := state(kp.k, "customers"); !held {
			t.Fatal("customers, read just now, lost its tail to orders")
		}
		if _, _, why := state(kp.k, "orders"); !strings.Contains(why, "memory") {
			t.Fatalf("orders refusal = %q, want the memory reason", why)
		}
	})

	t.Run("a tail read within roomIdle keeps its room", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("orders", "2")
		f.add("customers", "1")
		kp := newKeeper(f, 2500, 5*time.Minute)
		settled(t, ctx, kp.k, keeperTable("orders"))
		kp.clock = kp.clock.Add(time.Minute)
		if got := settled(t, ctx, kp.k, keeperTable("customers")); len(got) != 0 {
			t.Fatalf("customers got a tail by taking the room of one read a minute ago: %+v", got)
		}
		if held, _, _ := state(kp.k, "orders"); !held {
			t.Fatal("orders, read a minute ago, was forgotten")
		}
		if _, _, why := state(kp.k, "customers"); !strings.Contains(why, "memory") {
			t.Fatalf("customers refusal = %q, want the memory reason", why)
		}
	})

	t.Run("roomIdle 0 leaves the budget to the first tails", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("orders", "2")
		f.add("customers", "1")
		kp := newKeeper(f, 2500, 0)
		settled(t, ctx, kp.k, keeperTable("orders"))
		kp.clock = kp.clock.Add(10 * time.Minute)
		if got := settled(t, ctx, kp.k, keeperTable("customers")); len(got) != 0 {
			t.Fatalf("with roomIdle 0, customers took orders' room: %+v", got)
		}
		if held, _, _ := state(kp.k, "orders"); !held {
			t.Fatal("with roomIdle 0, orders was forgotten before idle")
		}
	})

	t.Run("none is forgotten when all the idle ones would not make the room", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		for _, k := range []string{"1", "2", "3"} {
			f.add("customers", k)
		}
		kp := newKeeper(f, 2500, 5*time.Minute)
		settled(t, ctx, kp.k, keeperTable("orders"))
		kp.clock = kp.clock.Add(10 * time.Minute)
		if got := settled(t, ctx, kp.k, keeperTable("customers")); len(got) != 0 {
			t.Fatalf("customers alone, 3000 bytes, is over the budget: %+v", got)
		}
		if held, _, _ := state(kp.k, "orders"); !held {
			t.Fatal("orders was thrown away for a table that could not fit anyway")
		}
	})

	t.Run("least recently read first, and only as many as needed", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("a", "1")
		f.add("b", "1")
		f.add("c", "1")
		f.add("c", "2")
		kp := newKeeper(f, 3500, 5*time.Minute)
		settled(t, ctx, kp.k, keeperTable("a"))
		kp.clock = kp.clock.Add(time.Minute)
		settled(t, ctx, kp.k, keeperTable("b"))
		kp.clock = kp.clock.Add(10 * time.Minute)
		// c needs 2000 beside a's and b's 1000 each: 4000 over 3500, one
		// must go, the older.
		if got := settled(t, ctx, kp.k, keeperTable("c")); len(got) != 1 {
			_, _, why := state(kp.k, "c")
			t.Fatalf("c has no tail: %q", why)
		}
		if held, _, _ := state(kp.k, "a"); held {
			t.Fatal("a, the least recently read, still holds its tail")
		}
		if held, _, _ := state(kp.k, "b"); !held {
			t.Fatal("b was forgotten too, where forgetting a alone made the room")
		}
	})

	t.Run("a tail that grows takes the room of an idle one instead of freezing", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("orders", "2")
		f.add("customers", "1")
		kp := newKeeper(f, 3500, 5*time.Minute)
		settled(t, ctx, kp.k, keeperTable("orders"))
		kp.clock = kp.clock.Add(6 * time.Minute)
		settled(t, ctx, kp.k, keeperTable("customers")) // 3000 fits
		if held, _, _ := state(kp.k, "orders"); !held {
			t.Fatal("orders was forgotten while everything fit")
		}
		// Both advance in the same page: customers to 3000 bytes, orders to
		// 3000, beside each other over 3500. orders is the idle one.
		f.add("customers", "2")
		f.add("customers", "3")
		f.add("orders", "3")
		got := settled(t, ctx, kp.k, keeperTable("customers"))
		held, frozen, why := state(kp.k, "customers")
		if !held || frozen {
			t.Fatalf("customers held %v frozen %v (%q); want it advancing, with orders' room", held, frozen, why)
		}
		if _, ok := got[key("customers")]; !ok {
			t.Fatalf("customers is not served: %+v", got)
		}
		if held, _, _ := state(kp.k, "orders"); held {
			t.Fatal("orders, unread for 6 minutes, still holds its tail")
		}
	})

	t.Run("with a follower, only a statement's ask counts as a read", func(t *testing.T) {
		// The follower refreshes every table a statement asked for in its
		// own idle (15 minutes), and each refresh sets used: what says a
		// table is read is the statement's ask (published), not used.
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("orders", "2")
		f.add("customers", "1")
		kp := newKeeper(f, 2500, 5*time.Minute)
		kp.k.pub.auto = true
		kp.k.pub.running = true // no follower goroutine: the test steps it
		orders, customers := keeperTable("orders"), keeperTable("customers")
		kp.k.published([]views.BaselineTable{orders})
		settled(t, ctx, kp.k, orders)
		kp.clock = kp.clock.Add(6 * time.Minute)
		settled(t, ctx, kp.k, orders) // the follower's update: no statement
		kp.k.published([]views.BaselineTable{customers})
		got := settled(t, ctx, kp.k, orders, customers) // the follower again
		if _, ok := got[key("customers")]; !ok {
			_, _, why := state(kp.k, "customers")
			t.Fatalf("customers has no tail (%q): orders, which no statement asked for in 6 minutes, kept its room", why)
		}
		if held, _, _ := state(kp.k, "orders"); held {
			t.Fatal("orders still holds its tail")
		}
	})

	// A tail forgotten to make room is not built again by the follower until
	// a statement asks for it: its ask still stood (the follower keeps every
	// table asked in its 15 minutes), so the next update built it again and
	// read its window from the index for nothing (found by a TLA+ model of
	// the budget, drafts outside the repo).
	followerKeeper := func(f *fakeIndex, bytes int64) *keeper {
		kp := newKeeper(f, bytes, 5*time.Minute)
		kp.k.pub.auto = true
		kp.k.pub.running = true // no follower goroutine: the test steps it
		return kp
	}
	building := func(k *tailKeeper, name string) bool {
		k.mu.Lock()
		defer k.mu.Unlock()
		_, entry := k.tables[key(name)]
		return k.builds[key(name)] != nil || entry
	}
	asked := func(k *tailKeeper, name string) bool {
		_, ok := k.statementAsks()[key(name)]
		return ok
	}

	t.Run("a tail forgotten to make room is not built again for no statement", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("orders", "2")
		f.add("customers", "1")
		kp := followerKeeper(f, 2500)
		orders, customers := keeperTable("orders"), keeperTable("customers")
		kp.k.published([]views.BaselineTable{orders})
		settled(t, ctx, kp.k, orders)
		kp.clock = kp.clock.Add(6 * time.Minute)
		kp.k.published([]views.BaselineTable{customers})
		// The follower's updates: both tables are on its list.
		settled(t, ctx, kp.k, orders, customers)
		if held, _, _ := state(kp.k, "orders"); held {
			t.Fatal("orders still holds its tail")
		}
		if asked(kp.k, "orders") {
			t.Fatal("orders, forgotten to make room, kept its ask: the follower builds it again")
		}
		if _, err := kp.k.refresh(ctx, []views.BaselineTable{orders, customers}); err != nil {
			t.Fatal(err)
		}
		if building(kp.k, "orders") {
			t.Fatal("the follower's next update built orders again, with no statement asking for it")
		}
		kp.k.settle()
		if held, _, _ := state(kp.k, "customers"); !held {
			t.Fatal("customers lost its tail")
		}
		// A statement asks again: it is built (and, customers being read just
		// now, refused for memory, as before).
		kp.k.published([]views.BaselineTable{orders})
		settled(t, ctx, kp.k, orders, customers)
		if _, _, why := state(kp.k, "orders"); !strings.Contains(why, "memory") {
			t.Fatalf("orders asked again: refusal = %q, want it built and refused for memory", why)
		}
	})

	t.Run("a tail forgotten while the update advances is not built in that update", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("orders", "2")
		f.add("customers", "1")
		kp := followerKeeper(f, 3500)
		orders, customers := keeperTable("orders"), keeperTable("customers")
		kp.k.published([]views.BaselineTable{orders})
		settled(t, ctx, kp.k, orders)
		kp.clock = kp.clock.Add(6 * time.Minute)
		kp.k.published([]views.BaselineTable{customers})
		settled(t, ctx, kp.k, orders, customers) // 3000 fits
		f.add("customers", "2")
		f.add("customers", "3")
		f.add("orders", "3")
		// One update: the advance forgets orders to let customers grow, and
		// the same update must not start orders' build.
		if _, err := kp.k.refresh(ctx, []views.BaselineTable{orders, customers}); err != nil {
			t.Fatal(err)
		}
		forgotten := !building(kp.k, "orders")
		kp.k.settle()
		if !forgotten {
			t.Fatal("orders, forgotten by the advance, was built again in the same update")
		}
		if held, frozen, why := state(kp.k, "customers"); !held || frozen {
			t.Fatalf("customers held %v frozen %v (%q); want it advancing", held, frozen, why)
		}
	})

	t.Run("with roomIdle 0 a followed table with no ask is still read", func(t *testing.T) {
		// A keeper that does not set it: nothing is forgotten to make room,
		// so the asks do not filter what an update reads.
		f := &fakeIndex{}
		f.add("orders", "1")
		kp := newKeeper(f, 100_000, 0)
		kp.k.pub.auto = true
		kp.k.pub.running = true
		if got := settled(t, ctx, kp.k, keeperTable("orders")); len(got) != 1 {
			t.Fatalf("orders has no tail with roomIdle 0: %+v", got)
		}
	})

	t.Run("the room is made where a tail is judged under the lock too", func(t *testing.T) {
		// install and advance judge through overBudgetLocked; a build's own
		// judge made the room in every case above, so this one is direct.
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("orders", "2")
		f.add("customers", "1")
		kp := newKeeper(f, 100_000, 5*time.Minute)
		settled(t, ctx, kp.k, keeperTable("orders"))
		kp.clock = kp.clock.Add(6 * time.Minute)
		settled(t, ctx, kp.k, keeperTable("customers"))
		kp.k.mu.Lock()
		kp.k.budget.Bytes = 2500
		why := kp.k.overBudgetLocked(key("customers"), kp.k.tables[key("customers")].tail)
		_, ordersKept := kp.k.tables[key("orders")]
		kp.k.mu.Unlock()
		if why != "" || ordersKept {
			t.Fatalf("over budget %q, orders kept %v; want room made from idle orders", why, ordersKept)
		}
	})

	t.Run("a fold goes on past a table forgotten earlier in its page", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("customers", "1")
		kp := newKeeper(f, 100_000, 5*time.Minute)
		settled(t, ctx, kp.k, keeperTable("orders"), keeperTable("customers"))
		f.add("orders", "2")
		f.add("customers", "2")
		newest, err := f.Newest(ctx)
		if err != nil {
			t.Fatal(err)
		}
		kp.k.mu.Lock()
		defer kp.k.mu.Unlock()
		entries := map[string]*tailEntry{}
		for k, e := range kp.k.tables {
			entries[k] = e
		}
		// Whichever table is judged first forgets the other, as
		// makeRoomLocked would: the other is then nil in the same page.
		judge := func(key string, _ tailTable) string {
			for other := range entries {
				if other != key {
					delete(entries, other)
				}
			}
			return ""
		}
		if err := kp.k.fold(ctx, kp.k.src, entries, kp.k.mark, newest.ID, judge, nil); err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 {
			t.Fatalf("entries left = %d, want 1", len(entries))
		}
	})
}
