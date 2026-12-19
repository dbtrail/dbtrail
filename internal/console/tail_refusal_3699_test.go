package console

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/views"
)

// assertHeldIsCounted: no refused entry keeps its tail, and what the bytes
// budget counts (heldBytesLocked) is what the tails really hold, within the
// budget (#3699).
func assertHeldIsCounted(t *testing.T, k *tailKeeper) {
	t.Helper()
	k.mu.Lock()
	defer k.mu.Unlock()
	var held int64
	for key, e := range k.tables {
		if e.refused != "" && e.tail != nil {
			t.Errorf("%q is refused (%q) and still holds its tail (%d bytes)", key, e.refused, e.tail.Bytes())
		}
		if e.tail != nil {
			held += e.tail.Bytes()
		}
	}
	if counted := k.heldBytesLocked(""); counted != held {
		t.Errorf("the budget counts %d bytes, the tails hold %d", counted, held)
	}
	if k.budget.Bytes > 0 && held > k.budget.Bytes {
		t.Errorf("the tails hold %d bytes, over their budget of %d", held, k.budget.Bytes)
	}
}

// TestTailRefusal_3699: a refused tail lets its memory go, so the budget
// counts what is held; and the refusal stands while statements ask for the
// table, until its next cut, instead of being forgotten after idle and built
// again from the index to be refused again.
func TestTailRefusal_3699(t *testing.T) {
	ctx := context.Background()
	orders, customers := keeperTable("orders"), keeperTable("customers")
	ko, kc := tailKey("shop", "orders"), tailKey("shop", "customers")
	var clock time.Time
	newKeeper := func(f *fakeIndex, b tailBudget) *tailKeeper {
		clock = time.Date(2026, 12, 18, 13, 0, 0, 0, time.UTC)
		f.rowBytes = 1000
		k := newTailKeeper(f, t.TempDir(), b, time.Minute, time.Hour)
		k.now = func() time.Time { return clock }
		k.retryMin, k.retryMax = 0, 0
		return k
	}
	// refuseAtWrite makes key's own tail refuse its next write, as a value
	// with no exact bytes does (#3695), leaving every other table's alone.
	refuseAtWrite := func(k *tailKeeper, key string) {
		var refusal error = &reconstruct.TailRefusal{Reason: "a value with no exact bytes"}
		k.tables[key].tail.(*fakeTail).writeErr = &refusal
	}
	// refusedAtWrite is a keeper whose orders tail was served, then grew and
	// was refused at its next write; before is the view served.
	refusedAtWrite := func(t *testing.T, f *fakeIndex, b tailBudget) (*tailKeeper, map[string]tailView) {
		t.Helper()
		f.add("orders", "1")
		k := newKeeper(f, b)
		before := settled(t, ctx, k, orders)
		if _, ok := before[ko]; !ok {
			t.Fatal("no tail before the refusal")
		}
		refuseAtWrite(k, ko)
		f.add("orders", "2")
		if got := settled(t, ctx, k, orders); len(got) != 0 {
			t.Fatalf("a refused write still served: %+v", got[ko])
		}
		if e := k.tables[ko]; e == nil || !strings.Contains(e.refused, "no exact bytes") {
			t.Fatalf("not refused at its write: %+v", e)
		}
		return k, before
	}

	t.Run("a tail refused at its write lets its memory and files go", func(t *testing.T) {
		f := &fakeIndex{}
		k, before := refusedAtWrite(t, f, tailBudget{Keys: 100, Bytes: 2500})
		assertHeldIsCounted(t, k)
		// Its 2000 bytes are free: another table's 2000 fit, and the tails
		// together stay within 2500.
		f.add("customers", "1")
		f.add("customers", "2")
		if got := settled(t, ctx, k, orders, customers); len(got) != 1 || fileKeys(t, got[kc].Paths) != 2 {
			t.Fatalf("customers not served beside a refused orders: %+v", got)
		}
		assertHeldIsCounted(t, k)
		// Its files are retired, kept as long as a statement may read them.
		clock = clock.Add(2 * time.Minute)
		settled(t, ctx, k, orders, customers)
		if err := statChain(t, before[ko], true); err != nil {
			t.Errorf("a refused tail's file outlived keepOld: %v", err)
		}
	})

	t.Run("a tail refused at its install lets its memory go", func(t *testing.T) {
		for _, frozen := range []bool{false, true} {
			k := newKeeper(&fakeIndex{}, tailBudget{Keys: 100, Bytes: 2500})
			k.roomRetry = time.Minute
			held := &fakeTail{rowBytes: 1000}
			held.Apply([]query.ResultRow{{PKValues: "1"}, {PKValues: "2"}})
			built := &fakeTail{rowBytes: 1000}
			built.Apply([]query.ResultRow{{PKValues: "1"}})
			e := &tailEntry{table: orders, cut: tailCutOf(orders), tail: built}
			if frozen {
				// Over the bytes budget while it caught up: refused at install.
				e.frozen, e.frozenWhy = true, "the tails would hold more memory than their budget"
			}
			k.mu.Lock()
			k.tables[kc] = &tailEntry{table: customers, cut: tailCutOf(customers), tail: held, used: clock}
			k.install(ko, e) // 1000 beside 2000: over 2500
			k.mu.Unlock()
			if !strings.Contains(e.refused, "memory") || e.tail != nil {
				t.Fatalf("frozen %v: refused %q, tail %v; want refused for memory, its tail let go", frozen, e.refused, e.tail)
			}
			if e.roomNeed != 1000 {
				t.Errorf("frozen %v: roomNeed = %d, want 1000 (read before the tail was let go)", frozen, e.roomNeed)
			}
			assertHeldIsCounted(t, k)
		}
	})

	t.Run("a refusal stands while statements ask, past idle, with no new read of the index", func(t *testing.T) {
		f := &fakeIndex{}
		k, _ := refusedAtWrite(t, f, tailBudget{Keys: 100})
		refused, fills := k.tables[ko], f.fills
		for range 6 { // two hours, past the hour of idle
			clock = clock.Add(20 * time.Minute)
			if got := settled(t, ctx, k, orders); len(got) != 0 {
				t.Fatalf("a refused table served again over the same cut: %+v", got[ko])
			}
			if k.tables[ko] != refused || k.builds[ko] != nil {
				t.Fatalf("the refusal was forgotten and the tail built again (entry %p, was %p; build %+v)", k.tables[ko], refused, k.builds[ko])
			}
		}
		if f.fills != fills {
			t.Fatalf("the index was read %d more times for a refused table", f.fills-fills)
		}
	})

	t.Run("a refusal over a changed definition stands while statements ask", func(t *testing.T) {
		f := &fakeIndex{changed: map[string]string{ko: "ALTER TABLE"}}
		f.add("orders", "1")
		k := newKeeper(f, tailBudget{Keys: 100})
		settled(t, ctx, k, orders)
		refused := k.tables[ko]
		if refused == nil || refused.refused != "ALTER TABLE" {
			t.Fatalf("not refused: %+v", refused)
		}
		for range 6 {
			clock = clock.Add(20 * time.Minute)
			settled(t, ctx, k, orders)
			if k.tables[ko] != refused {
				t.Fatal("the refusal was forgotten and made again (and said again)")
			}
		}
	})

	t.Run("a refused table no statement asks for is forgotten", func(t *testing.T) {
		for _, byTidy := range []bool{false, true} {
			f := &fakeIndex{}
			k, _ := refusedAtWrite(t, f, tailBudget{Keys: 100})
			clock = clock.Add(2 * time.Hour)
			if byTidy {
				k.tidy()
			} else {
				f.add("customers", "1")
				settled(t, ctx, k, customers)
			}
			if _, ok := k.tables[ko]; ok {
				t.Fatalf("tidy %v: a refusal no statement asked for is kept", byTidy)
			}
		}
	})

	t.Run("a newer cut ends the refusal", func(t *testing.T) {
		f := &fakeIndex{}
		k, _ := refusedAtWrite(t, f, tailBudget{Keys: 100})
		got := settled(t, ctx, k, newerCut(orders))
		if v, ok := got[ko]; !ok || fileKeys(t, v.Paths) != 2 {
			t.Fatalf("no tail over the newer cut: %+v (present %v)", v, ok)
		}
	})

	t.Run("a tail refused by a later event of the same page folds nothing more", func(t *testing.T) {
		f := &fakeIndex{}
		f.add("orders", "1")
		k := newKeeper(f, tailBudget{Keys: 100})
		settled(t, ctx, k, orders)
		k.src = &foldingIndex{f}
		f.add("orders", "2") // first in the page: kept for the tail
		f.add("Orders", "3") // then another case of its name: refused
		if got := settled(t, ctx, k, orders); len(got) != 0 {
			t.Fatalf("still a tail: %+v", got[ko])
		}
		if e := k.tables[ko]; e == nil || !strings.Contains(e.refused, "another case") {
			t.Fatalf("not refused for the case: %+v", e)
		}
		assertHeldIsCounted(t, k)
	})

	t.Run("statements at once over a refused table", func(t *testing.T) {
		f := &fakeIndex{}
		k, _ := refusedAtWrite(t, f, tailBudget{Keys: 100, Bytes: 2500})
		f.add("customers", "1")
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range 8 {
			wg.Go(func() {
				got, err := k.refresh(ctx, []views.BaselineTable{orders, customers})
				if _, ok := got[ko]; ok {
					err = errors.Join(err, errors.New("a refused table served"))
				}
				errs <- err
			})
		}
		wg.Wait()
		k.settle()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Error(err)
			}
		}
		assertHeldIsCounted(t, k)
	})
}
