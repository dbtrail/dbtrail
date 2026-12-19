package console

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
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
// counts what is held. The refusal itself is still forgotten after idle, as
// before: some refusals pass (a budget others held, a slow read), and that is
// their retry.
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
		// Its files stay while a statement may still read them (keepOld).
		if err := statChain(t, before[ko], false); err != nil {
			t.Errorf("a refused tail's file was removed at once: %v", err)
		}
		// Another table's 2000 bytes are admitted (they were before the fix
		// too, the budget counting none for orders); what the fix changes is
		// that the tails then really hold within 2500: assertHeldIsCounted.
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

	t.Run("a build's catch-up that froze its tail, then met another case of its name, is refused for the case", func(t *testing.T) {
		gate := make(chan struct{})
		f := &fakeIndex{fillGate: map[string]chan struct{}{ko: gate}}
		f.add("orders", "1")
		k := newKeeper(f, tailBudget{Keys: 2})
		k.src = &foldingIndex{f}
		if _, err := k.refresh(ctx, []views.BaselineTable{orders}); err != nil { // the build reads up to event 1
			t.Fatal(err)
		}
		// The catch-up's first page (2, 3: three keys, over 2) freezes the
		// tail; its second (4) is another case of the name.
		f.add("orders", "2")
		f.add("orders", "3")
		f.add("Orders", "4")
		// Another table's statement moves the cursor to 4.
		if _, err := k.refresh(ctx, []views.BaselineTable{customers}); err != nil {
			t.Fatal(err)
		}
		close(gate)
		k.settle()
		k.mu.Lock()
		e, b := k.tables[ko], k.builds[ko]
		k.mu.Unlock()
		if e == nil {
			t.Fatalf("the build was not installed (build %+v)", b)
		}
		if !strings.Contains(e.refused, "another case") || e.frozen || e.tail != nil {
			t.Fatalf("refused %q, frozen %v, tail %v; want refused for the case, not frozen, its tail let go", e.refused, e.frozen, e.tail)
		}
		assertHeldIsCounted(t, k)
	})

	t.Run("install over a frozen entry with no tail does not panic", func(t *testing.T) {
		k := newKeeper(&fakeIndex{}, tailBudget{Keys: 100})
		e := &tailEntry{table: orders, cut: tailCutOf(orders), frozen: true, frozenWhy: "over a budget", refused: "the index names it in another case than its copy"}
		k.mu.Lock()
		defer k.mu.Unlock()
		k.install(ko, e)
		if e.refused == "" || e.tail != nil {
			t.Fatalf("refused %q tail %v", e.refused, e.tail)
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

// keysPanicTail panics at its second Keys: the build's own judge asks once
// for its one page, install asks again.
type keysPanicTail struct {
	tailTable
	n int
}

func (t *keysPanicTail) Keys() int {
	if t.n++; t.n >= 2 {
		panic("Keys at install")
	}
	return t.tailTable.Keys()
}

// keysPanicIndex hands out keysPanicTail tails.
type keysPanicIndex struct{ *fakeIndex }

func (f *keysPanicIndex) Start(ctx context.Context, t views.BaselineTable) (tailTable, string, error) {
	tail, why, err := f.fakeIndex.Start(ctx, t)
	if tail == nil {
		return tail, why, err
	}
	return &keysPanicTail{tailTable: tail}, why, err
}

// lockedBuffer is a log destination a build goroutine writes to.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestTailBuild_panicAfterInstallIsSaid_3699: a panic once install took the
// build out of builds is recovered by the build's goroutine, whose failBuild
// finds it no longer current. It must still be said, at Error, with its
// stack: before, nothing was logged.
func TestTailBuild_panicAfterInstallIsSaid_3699(t *testing.T) {
	logs := &lockedBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelError})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	f := &fakeIndex{}
	f.add("orders", "1")
	k := newTailKeeper(&keysPanicIndex{f}, t.TempDir(), tailBudget{Keys: 100}, time.Minute, time.Hour)
	k.retryMin, k.retryMax = 0, 0
	if _, err := k.refresh(context.Background(), []views.BaselineTable{keeperTable("orders")}); err != nil {
		t.Fatal(err)
	}
	k.settle()
	out := logs.String()
	if !strings.Contains(out, "level=ERROR") || !strings.Contains(out, "after its build was installed") ||
		!strings.Contains(out, "Keys at install") || !strings.Contains(out, "stack=") {
		t.Fatalf("a panic after install was not said at Error with its stack; logs:\n%s", out)
	}
}
