package console

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/views"
)

// TestTailKeeper_roomRetry (#3392): a table refused for want of room in the
// bytes budget, while the other tails were still read too recently to give
// theirs, tries again on a later read over the same cut once roomRetry has
// passed and the idle tails can make the room, instead of reading its copy
// as of its snapshot until the next one. It does not try before roomRetry,
// nor when even every idle tail would not make the room (each try reads the
// table's window from the index), nor after a refusal that is not the bytes
// budget's; and with roomRetry 0 (every keeper but PostgreSQL's) the refusal
// stands until the table's next cut, as before.
func TestTailKeeper_roomRetry(t *testing.T) {
	ctx := context.Background()
	key := func(name string) string { return tailKey("shop", name) }
	start := time.Date(2026, 11, 30, 3, 0, 0, 0, time.UTC)
	type keeper struct {
		k     *tailKeeper
		f     *fakeIndex
		clock time.Time
	}
	newKeeper := func(f *fakeIndex, budget tailBudget, retry time.Duration) *keeper {
		f.rowBytes = 1000
		kp := &keeper{f: f, clock: start}
		k := newTailKeeper(f, t.TempDir(), budget, time.Minute, time.Hour)
		k.retryMin, k.retryMax = 0, 0
		k.roomIdle = 5 * time.Minute
		k.roomRetry = retry
		// Moved only between settled calls, when no build runs.
		k.now = func() time.Time { return kp.clock }
		kp.k = k
		return kp
	}
	refusal := func(k *tailKeeper, name string) string {
		k.mu.Lock()
		defer k.mu.Unlock()
		if e := k.tables[key(name)]; e != nil {
			return e.refused
		}
		return ""
	}
	held := func(k *tailKeeper, name string) bool {
		k.mu.Lock()
		defer k.mu.Unlock()
		e := k.tables[key(name)]
		return e != nil && e.refused == "" && e.tail != nil
	}
	fills := func(f *fakeIndex) int {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.fills
	}
	// orders, 2000 bytes, read at start; customers, 1000 bytes, refused at
	// start+4m58s beside it in a 2500 budget: orders was read too recently
	// to give its room (roomIdle 5 minutes).
	refused := func(t *testing.T, retry time.Duration) *keeper {
		t.Helper()
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("orders", "2")
		f.add("customers", "1")
		kp := newKeeper(f, tailBudget{Keys: 100, Bytes: 2500}, retry)
		if got := settled(t, ctx, kp.k, keeperTable("orders")); len(got) != 1 {
			t.Fatalf("orders, 2000 bytes, fits: %+v", got)
		}
		kp.clock = start.Add(4*time.Minute + 58*time.Second)
		if got := settled(t, ctx, kp.k, keeperTable("customers")); len(got) != 0 {
			t.Fatalf("customers got a tail beside orders, read under 5 minutes ago: %+v", got)
		}
		if why := refusal(kp.k, "customers"); !strings.Contains(why, "memory") {
			t.Fatalf("customers refusal = %q, want the memory reason", why)
		}
		return kp
	}

	t.Run("a refused table gets its tail once the room is idle and roomRetry passed", func(t *testing.T) {
		kp := refused(t, 5*time.Second)
		// orders is idle now (5m01s), but customers was refused 3s ago: no
		// build yet.
		kp.clock = start.Add(5*time.Minute + time.Second)
		before := fills(kp.f)
		if got := settled(t, ctx, kp.k, keeperTable("customers")); len(got) != 0 {
			t.Fatalf("customers built again 3s after its refusal, before roomRetry: %+v", got)
		}
		if n := fills(kp.f) - before; n != 0 {
			t.Fatalf("customers' window was read %d times before roomRetry", n)
		}
		kp.clock = start.Add(5*time.Minute + 4*time.Second)
		got := settled(t, ctx, kp.k, keeperTable("customers"))
		if _, ok := got[key("customers")]; !ok {
			t.Fatalf("customers has no tail 6s after its refusal, with orders idle: %q", refusal(kp.k, "customers"))
		}
		if held(kp.k, "orders") {
			t.Fatal("orders, idle, still holds its tail: 3000 bytes over a 2500 budget")
		}
	})

	t.Run("a statement during the retry does not wait for it", func(t *testing.T) {
		// The retry is a build over the cut the statement reads; were it
		// reported as building, every fresh-mode statement over the table
		// would wait for it (freshTailsWait) where it answered at once.
		kp := refused(t, 5*time.Second)
		kp.clock = start.Add(5*time.Minute + 4*time.Second)
		_, building, _, err := kp.k.refreshWithinBuilding(ctx, time.Minute, []views.BaselineTable{keeperTable("customers")})
		started := func() bool {
			kp.k.mu.Lock()
			defer kp.k.mu.Unlock()
			return kp.k.builds[key("customers")] != nil
		}()
		kp.k.settle()
		if err != nil {
			t.Fatal(err)
		}
		if building[key("customers")] {
			t.Fatal("customers' retry is reported as building: statements over it wait for it")
		}
		got := settled(t, ctx, kp.k, keeperTable("customers"))
		if _, ok := got[key("customers")]; !ok && !started {
			t.Fatalf("no retry was started: %q", refusal(kp.k, "customers"))
		}
		if _, ok := got[key("customers")]; !ok {
			t.Fatalf("the retry did not give customers its tail: %q", refusal(kp.k, "customers"))
		}
	})

	t.Run("a failed retry waits roomRetry again", func(t *testing.T) {
		kp := refused(t, 5*time.Second)
		kp.f.mu.Lock()
		kp.f.fillErr = map[string]error{key("customers"): errors.New("the index did not answer")}
		kp.f.mu.Unlock()
		kp.clock = start.Add(5*time.Minute + 4*time.Second)
		// The retry fails; the next statement, at the same instant, must not
		// start another (the build's own backoff is 0 here).
		settled(t, ctx, kp.k, keeperTable("customers"))
		if held(kp.k, "customers") {
			t.Fatal("customers was built again right after a failed retry, before roomRetry")
		}
		kp.clock = kp.clock.Add(6 * time.Second)
		if got := settled(t, ctx, kp.k, keeperTable("customers")); len(got) != 1 {
			t.Fatalf("customers has no tail roomRetry after the failed retry: %q", refusal(kp.k, "customers"))
		}
	})

	t.Run("a refusal at install is tried again", func(t *testing.T) {
		// A build that fit while it read and was judged over the bytes
		// budget when installed (frozen while catching up, or judged again
		// under the lock against what the others hold then).
		for _, frozen := range []bool{true, false} {
			f := &fakeIndex{}
			f.add("orders", "1")
			f.add("orders", "2")
			f.add("customers", "1")
			kp := newKeeper(f, tailBudget{Keys: 100, Bytes: 2500}, 5*time.Second)
			settled(t, ctx, kp.k, keeperTable("orders"))
			kp.clock = start.Add(time.Minute)
			tbl := keeperTable("customers")
			tail := &fakeTail{rowBytes: 1000}
			if err := tail.Apply([]query.ResultRow{{SchemaName: "shop", TableName: "customers", PKValues: "1"}}); err != nil {
				t.Fatal(err)
			}
			e := &tailEntry{table: tbl, cut: tailCutOf(tbl), tail: tail}
			if frozen {
				e.frozen, e.frozenWhy = true, "the tails would hold more memory than their budget"
			}
			kp.k.mu.Lock()
			kp.k.install(key("customers"), e)
			kp.k.mu.Unlock()
			if !strings.Contains(e.refused, "memory") || e.roomNeed != 1000 {
				t.Fatalf("frozen %v: installed refused %q with roomNeed %d; want the memory reason and 1000", frozen, e.refused, e.roomNeed)
			}
			kp.clock = start.Add(6 * time.Minute)
			if got := settled(t, ctx, kp.k, tbl); len(got) != 1 {
				t.Fatalf("frozen %v: customers has no tail with orders idle: %q", frozen, refusal(kp.k, "customers"))
			}
		}
	})

	t.Run("no try when even the idle tails would not make the room", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		for _, k := range []string{"1", "2", "3"} {
			f.add("customers", k)
		}
		kp := newKeeper(f, tailBudget{Keys: 100, Bytes: 2500}, 5*time.Second)
		settled(t, ctx, kp.k, keeperTable("orders"))
		kp.clock = start.Add(time.Minute)
		settled(t, ctx, kp.k, keeperTable("customers")) // 3000 alone: over
		if why := refusal(kp.k, "customers"); !strings.Contains(why, "memory") {
			t.Fatalf("customers refusal = %q, want the memory reason", why)
		}
		// The first refusal stopped its read at the page that passed the
		// budget (2000 bytes of 3000): what it held is a floor, which fits
		// once orders is idle, so one try reads the whole window and is
		// refused with what the table really needs. After it, none.
		kp.clock = start.Add(10 * time.Minute)
		before := fills(f)
		settled(t, ctx, kp.k, keeperTable("customers"))
		if n := fills(f) - before; n > 1 {
			t.Fatalf("customers' window was read %d times in one retry", n)
		}
		if why := refusal(kp.k, "customers"); !strings.Contains(why, "memory") {
			t.Fatalf("customers refusal after the retry = %q, want the memory reason", why)
		}
		kp.clock = start.Add(20 * time.Minute)
		before = fills(f)
		settled(t, ctx, kp.k, keeperTable("customers"))
		if n := fills(f) - before; n != 0 {
			t.Fatalf("customers' window was read %d times though it cannot fit with every idle tail forgotten", n)
		}
		if !held(kp.k, "orders") {
			t.Fatal("orders was thrown away for a table that could not fit anyway")
		}
	})

	t.Run("a refusal for the keys budget is not tried again", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("customers", "1")
		f.add("customers", "2")
		kp := newKeeper(f, tailBudget{Keys: 1, Bytes: 100_000}, 5*time.Second)
		settled(t, ctx, kp.k, keeperTable("customers"))
		if why := refusal(kp.k, "customers"); !strings.Contains(why, "keys") {
			t.Fatalf("customers refusal = %q, want the keys reason", why)
		}
		kp.clock = start.Add(10 * time.Minute)
		before := fills(f)
		settled(t, ctx, kp.k, keeperTable("customers"))
		if n := fills(f) - before; n != 0 {
			t.Fatalf("a keys refusal was tried again (%d reads of its window): more keys never fit before the next cut", n)
		}
	})

	t.Run("a refusal that is not a budget's is not tried again", func(t *testing.T) {
		// A build whose catch-up could not fold a change is installed
		// refused with the tail it had: its keys and bytes are within the
		// budgets, and still nothing is retried before the next cut.
		f := &fakeIndex{}
		kp := newKeeper(f, tailBudget{Keys: 100, Bytes: 100_000}, 5*time.Second)
		tbl := keeperTable("customers")
		tail := &fakeTail{rowBytes: 1000}
		if err := tail.Apply([]query.ResultRow{{SchemaName: "shop", TableName: "customers", PKValues: "1"}}); err != nil {
			t.Fatal(err)
		}
		e := &tailEntry{table: tbl, cut: tailCutOf(tbl), tail: tail, refused: "its changes could not be folded: boom"}
		kp.k.mu.Lock()
		kp.k.install(key("customers"), e)
		kp.clock = start.Add(10 * time.Minute)
		due := kp.k.roomRetryDue(key("customers"), e)
		kp.k.mu.Unlock()
		if e.roomNeed != 0 || due {
			t.Fatalf("a fold refusal is retried: roomNeed %d, due %v", e.roomNeed, due)
		}
	})

	t.Run("roomRetry 0 keeps the refusal until the next cut", func(t *testing.T) {
		kp := refused(t, 0)
		kp.clock = start.Add(10 * time.Minute)
		before := fills(kp.f)
		if got := settled(t, ctx, kp.k, keeperTable("customers")); len(got) != 0 {
			t.Fatalf("with roomRetry 0, customers was built again over the same cut: %+v", got)
		}
		if n := fills(kp.f) - before; n != 0 {
			t.Fatalf("with roomRetry 0, customers' window was read %d times", n)
		}
		// Its next cut builds it, and orders, idle, gives its room.
		if got := settled(t, ctx, kp.k, newerCut(keeperTable("customers"))); len(got) != 1 {
			t.Fatalf("customers over its next cut has no tail: %q", refusal(kp.k, "customers"))
		}
	})

	t.Run("with a follower, the next statement's ask gets the tail", func(t *testing.T) {
		// The shape that runs (pg_tail_wire.go): reads are statements' asks
		// (published), and the follower's updates refresh every table asked.
		f := &fakeIndex{}
		f.add("orders", "1")
		f.add("orders", "2")
		f.add("customers", "1")
		kp := newKeeper(f, tailBudget{Keys: 100, Bytes: 2500}, 5*time.Second)
		kp.k.pub.auto = true
		kp.k.pub.running = true // no follower goroutine: the test steps it
		orders, customers := keeperTable("orders"), keeperTable("customers")
		kp.k.published([]views.BaselineTable{orders})
		settled(t, ctx, kp.k, orders)
		kp.clock = start.Add(4 * time.Minute)
		kp.k.published([]views.BaselineTable{customers})
		settled(t, ctx, kp.k, orders, customers)
		if why := refusal(kp.k, "customers"); !strings.Contains(why, "memory") {
			t.Fatalf("customers refusal = %q, want the memory reason", why)
		}
		kp.clock = start.Add(5*time.Minute + 10*time.Second)
		kp.k.published([]views.BaselineTable{customers})
		got := settled(t, ctx, kp.k, orders, customers)
		if _, ok := got[key("customers")]; !ok {
			t.Fatalf("customers has no tail after orders went idle: %q", refusal(kp.k, "customers"))
		}
		if held(kp.k, "orders") {
			t.Fatal("orders, asked 5m10s ago, still holds its tail")
		}
	})
}
