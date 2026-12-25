package console

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// A statement over a copy whose tails are not ready reads the copy before
// it, with the tails published over that one (#3378). Each case steps the
// follower, as TestTailFollower does.
func TestTailPreviousCopy(t *testing.T) {
	ctx := context.Background()
	const first, second = "2026-11-30T01-00-00Z", "2026-11-30T01-05-00Z"
	firstAt := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	secondAt := firstAt.Add(5 * time.Minute)
	one := func(tables ...views.BaselineTable) []views.BaselineTable { return tables }
	in := func(table, dir string) views.BaselineTable { return refreshedCut(keeperTable(table), dir) }
	type rig struct {
		f     *fakeIndex
		k     *tailKeeper
		clock *time.Time
	}
	// started has the tails of tables published over the first copy.
	started := func(t *testing.T, tables ...string) rig {
		t.Helper()
		f := &fakeIndex{anchors: true, cuts: map[string]uint64{}}
		for _, name := range tables {
			f.add(name, "1")
		}
		clock := time.Date(2026, 11, 30, 1, 5, 1, 0, time.UTC)
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 10}, 30*time.Minute, time.Hour)
		k.now = func() time.Time { return clock }
		k.pub.prevOn = true
		var read []views.BaselineTable
		for _, name := range tables {
			read = append(read, in(name, first))
		}
		k.published(read)
		k.followOnce(ctx, time.Minute)
		k.settle()
		k.followOnce(ctx, time.Minute)
		if got, _ := k.published(read); len(got) != len(tables) {
			t.Fatalf("setup: %d of %d tables published", len(got), len(tables))
		}
		select { // a build's own wake
		case <-k.pub.wake:
		default:
		}
		t.Cleanup(func() { k.close(); k.settle() })
		return rig{f, k, &clock}
	}
	// gate holds every later build, so the second copy has no tail.
	gate := func(r rig, tables ...string) {
		r.f.mu.Lock()
		defer r.f.mu.Unlock()
		r.f.fillGate = map[string]chan struct{}{}
		for _, name := range tables {
			r.f.fillGate[tailKey("shop", name)] = make(chan struct{})
		}
	}

	t.Run("no update over the newer copy yet, one running: answered at once, and the newer copy is followed", func(t *testing.T) {
		r := started(t, "orders")
		newer := in("orders", second)
		r.k.mu.Lock() // an update running, for as long as it takes
		pc := r.k.previous(one(newer), secondAt, time.Time{}, 0)
		r.k.mu.Unlock()
		if pc == nil || !pc.at.Equal(firstAt) {
			t.Fatalf("got %+v, want the copy of %v", pc, firstAt)
		}
		out, through, id, ok := pc.lay(r.k, one(in("orders", first)), one(in("orders", first)))
		if !ok || out[0].Tail == nil || len(out[0].Tail.Paths) != 1 || !through.Equal(r.f.at(1)) || id != 1 {
			t.Fatalf("laid %+v through %v id %d ok %v", out, through, id, ok)
		}
		tables, _, _ := r.k.toFollow()
		if len(tables) != 1 || tables[0].Path != newer.Path {
			t.Errorf("the next update follows %+v, want the newer copy", tables)
		}
		select {
		case <-r.k.pub.wake:
		default:
			t.Error("the follower was not woken for the newer copy")
		}
	})

	t.Run("an update over the newer copy whose tail is being built", func(t *testing.T) {
		r := started(t, "orders")
		gate(r, "orders")
		newer := in("orders", second)
		r.k.published(one(newer))
		r.k.followOnce(ctx, time.Minute)
		pc := r.k.previous(one(newer), secondAt, time.Time{}, 0)
		if pc == nil || !pc.at.Equal(firstAt) {
			t.Fatalf("got %+v", pc)
		}
		select {
		case <-r.k.pub.wake:
			t.Error("the follower was woken for a table its last update was asked for")
		default:
		}
	})

	t.Run("a failed update over the newer copy", func(t *testing.T) {
		r := started(t, "orders")
		newer := in("orders", second)
		r.k.published(one(newer))
		r.f.mu.Lock()
		r.f.newestErr = errors.New("index down")
		r.f.mu.Unlock()
		for range 3 {
			r.k.followOnce(ctx, time.Minute)
			if pc := r.k.previous(one(newer), secondAt, time.Time{}, 0); pc == nil || !pc.at.Equal(firstAt) {
				t.Fatalf("got %+v", pc)
			}
		}
	})

	t.Run("ready over the newer copy: nothing to wait for", func(t *testing.T) {
		r := started(t, "orders")
		newer := in("orders", second)
		r.k.published(one(newer))
		r.k.followOnce(ctx, time.Minute)
		r.k.settle()
		r.k.followOnce(ctx, time.Minute)
		if got, _ := r.k.published(one(newer)); len(got) != 1 {
			t.Fatal("setup: no tail over the newer copy")
		}
		if pc := r.k.previous(one(newer), secondAt, time.Time{}, 0); pc != nil {
			t.Fatalf("the earlier copy with the newer one ready: %+v", pc)
		}
	})

	t.Run("no older than its limit, a follower that fails included", func(t *testing.T) {
		r := started(t, "orders")
		newer := in("orders", second)
		*r.clock = r.clock.Add(tailPrevLimit)
		if r.k.previous(one(newer), secondAt, time.Time{}, 0) == nil {
			t.Fatal("refused at the limit")
		}
		*r.clock = r.clock.Add(time.Nanosecond)
		if pc := r.k.previous(one(newer), secondAt, time.Time{}, 0); pc != nil {
			t.Fatal("read past the limit, published over the earlier copy")
		}
		r.k.published(one(newer))
		r.f.mu.Lock()
		r.f.newestErr = errors.New("index down")
		r.f.mu.Unlock()
		r.k.followOnce(ctx, time.Minute) // the failed update is not a newer read
		if pc := r.k.previous(one(newer), secondAt, time.Time{}, 0); pc != nil {
			t.Fatal("read past the limit, kept over a failed update")
		}
	})

	t.Run("never behind what the connection read", func(t *testing.T) {
		r := started(t, "orders")
		newer := one(in("orders", second))
		if r.k.previous(newer, secondAt, time.Time{}, 1) == nil {
			t.Error("refused at the event the connection read")
		}
		if r.k.previous(newer, secondAt, time.Time{}, 2) != nil {
			t.Error("behind the event the connection read")
		}
		if r.k.previous(newer, secondAt, firstAt, 0) == nil {
			t.Error("refused after the same snapshot was read alone")
		}
		if r.k.previous(newer, secondAt, secondAt, 0) != nil {
			t.Error("a copy before one the connection read alone")
		}
	})

	t.Run("a copy that is not before the newest", func(t *testing.T) {
		r := started(t, "orders")
		for _, at := range []time.Time{firstAt, firstAt.Add(-time.Hour)} {
			if pc := r.k.previous(one(in("orders", second)), at, time.Time{}, 0); pc != nil {
				t.Errorf("newest of %v: %+v", at, pc)
			}
		}
	})

	t.Run("every table of one copy at one instant, or none", func(t *testing.T) {
		r := started(t, "orders", "customers")
		both := one(in("orders", second), in("customers", second))
		pc := r.k.previous(both, secondAt, time.Time{}, 0)
		if pc == nil || len(pc.tails) != 2 {
			t.Fatalf("both tables: %+v", pc)
		}
		old := one(in("orders", first), in("customers", first))
		if _, _, _, ok := pc.lay(r.k, old, old); !ok {
			t.Error("both tables of the copy they were published over")
		}
		for name, read := range map[string][]views.BaselineTable{
			"one of each copy":       one(in("orders", first), in("customers", second)),
			"one of them missing":    old[:1],
			"one more":               append(old[:2:2], in("items", first)),
			"another table's name":   one(in("orders", first), in("items", first)),
			"another case of a name": one(in("orders", first), in("Customers", first)),
			"no table":               nil,
		} {
			if _, _, _, ok := pc.lay(r.k, old, read); ok {
				t.Errorf("%s: tails laid", name)
			}
		}
		// A table new in the newer copy, one no statement asked for before,
		// and another case of a name.
		for _, name := range []string{"items", "Customers"} {
			if pc := r.k.previous(append(both[:1:1], in(name, second)), secondAt, time.Time{}, 0); pc != nil {
				t.Errorf("with %s: %+v", name, pc)
			}
		}
		if pc := r.k.previous(nil, secondAt, time.Time{}, 0); pc != nil {
			t.Error("no table")
		}
		// Two instants: one table followed to the newer copy alone first.
		gate(r, "orders", "customers")
		r.k.published(both[:1])
		r.k.followOnce(ctx, time.Minute)
		r.f.add("customers", "2")
		r.k.published(both)
		r.k.followOnce(ctx, time.Minute)
		if r.k.previous(both[:1], secondAt, time.Time{}, 0) == nil {
			t.Error("the table alone")
		}
		r.k.pub.mu.Lock()
		e := r.k.pub.prev[tailKey("shop", "customers")]
		e.view.Through = e.view.Through.Add(time.Second)
		r.k.pub.prev[tailKey("shop", "customers")] = e
		r.k.pub.mu.Unlock()
		if pc := r.k.previous(both, secondAt, time.Time{}, 0); pc != nil {
			t.Errorf("two instants: %+v", pc)
		}
		// Two updates within one second of the source: the same time, another
		// event. One kept as the earlier version, one still published.
		r.k.pub.mu.Lock()
		e.view.Through = e.view.Through.Add(-time.Second)
		e.view.ThroughID++
		r.k.pub.prev[tailKey("shop", "customers")] = e
		r.k.pub.mu.Unlock()
		if pc := r.k.previous(both, secondAt, time.Time{}, 0); pc != nil {
			t.Errorf("one time and two events: %+v", pc)
		}
	})

	t.Run("a table that changed no row since its copy", func(t *testing.T) {
		r := started(t, "orders", "customers")
		quiet := refreshedCut(keeperTable("quiet"), first)
		read := one(in("orders", first), quiet)
		r.k.published(read)
		r.k.followOnce(ctx, time.Minute)
		r.k.settle()
		r.k.followOnce(ctx, time.Minute)
		pc := r.k.previous(one(in("orders", second), refreshedCut(keeperTable("quiet"), second)), secondAt, time.Time{}, 0)
		if pc == nil {
			t.Fatal("no earlier copy")
		}
		out, _, _, ok := pc.lay(r.k, read, read)
		if !ok || out[0].Tail == nil || out[1].Tail != nil {
			t.Fatalf("laid %+v %v", out, ok)
		}
	})

	t.Run("a table whose definition changed", func(t *testing.T) {
		r := started(t, "orders")
		newer := in("orders", second)
		r.k.published(one(newer))
		r.f.mu.Lock()
		r.f.changed = map[string]string{tailKey("shop", "orders"): "shop.orders had a schema change since its snapshot"}
		r.f.mu.Unlock()
		r.k.followOnce(ctx, time.Minute)
		if pc := r.k.previous(one(newer), secondAt, time.Time{}, 0); pc != nil {
			t.Errorf("known not to have a tail now: %+v", pc)
		}
		// Changed before the newer copy, which shows it.
		r = started(t, "orders")
		for name, edit := range map[string]func(*views.BaselineTable){
			"columns":                        func(t *views.BaselineTable) { t.Columns = []string{"id", "added"} },
			"decimals":                       func(t *views.BaselineTable) { t.Decimals = []views.DecimalColumn{{Name: "amount"}} },
			"hidden columns":                 func(t *views.BaselineTable) { t.HiddenColumns = []string{"status"} },
			"text columns compared by bytes": func(t *views.BaselineTable) { t.BinaryText = []string{"status"} },
			"what a star returns":            func(t *views.BaselineTable) { t.StarDiffers = "a generated column" },
			"unsigned":                       func(t *views.BaselineTable) { t.Unsigned = []string{"id"} },
			"binary columns":                 func(t *views.BaselineTable) { t.Binary = []string{"id"} },
			"definition read":                func(t *views.BaselineTable) { t.SchemaKnown = !t.SchemaKnown },
		} {
			edited := in("orders", second)
			edit(&edited)
			pc := r.k.previous(one(edited), secondAt, time.Time{}, 0)
			if pc == nil {
				t.Fatal("setup")
			}
			old := one(in("orders", first))
			if _, _, _, ok := pc.lay(r.k, old, old); ok {
				t.Errorf("an earlier copy with another %s than the newest", name)
			}
		}
	})

	t.Run("tails no longer there when the statement is to run on them", func(t *testing.T) {
		for name, undo := range map[string]func(*testing.T, *rig){
			"another keeper":          func(_ *testing.T, r *rig) { r.k = started(t, "orders").k },
			"every tail started over": func(_ *testing.T, r *rig) { r.k.mu.Lock(); r.k.dropAll(); r.k.mu.Unlock() },
			"a file gone": func(t *testing.T, r *rig) {
				for _, v := range r.k.pub.views {
					if err := os.Remove(v.Paths[0]); err != nil {
						t.Fatal(err)
					}
				}
			},
			"": func(*testing.T, *rig) {},
		} {
			r := started(t, "orders")
			pc := r.k.previous(one(in("orders", second)), secondAt, time.Time{}, 0)
			if pc == nil {
				t.Fatal("setup")
			}
			undo(t, &r)
			old := one(in("orders", first))
			if _, _, _, ok := pc.lay(r.k, old, old); ok != (name == "") {
				t.Errorf("%q: laid %v", name, ok)
			}
		}
	})

	t.Run("every tail started over between an update and its publish", func(t *testing.T) {
		// A statement that finds the directory gone after the update let the
		// keeper's lock go: what the update publishes is of the tails before.
		r := started(t, "orders")
		entered, gate := make(chan struct{}), make(chan struct{})
		r.k.mu.Lock()
		r.k.src = &slowBroken{r.f, func() { close(entered); <-gate }}
		r.k.mu.Unlock()
		done := make(chan struct{})
		go func() { defer close(done); r.k.followOnce(ctx, time.Minute) }()
		<-entered
		r.k.pub.mu.Lock() // the publish waits
		close(gate)
		r.k.mu.Lock() // the update is over
		r.k.dropAll()
		r.k.mu.Unlock()
		r.k.pub.mu.Unlock()
		<-done
		if pc := r.k.previous(one(in("orders", second)), secondAt, time.Time{}, 0); pc != nil {
			t.Errorf("published after: %+v", pc)
		}
	})

	t.Run("every tail started over", func(t *testing.T) {
		for _, published := range []bool{false, true} {
			r := started(t, "orders")
			newer := in("orders", second)
			if published {
				gate(r, "orders")
				r.k.published(one(newer))
				r.k.followOnce(ctx, time.Minute)
			}
			r.k.mu.Lock()
			r.k.dropAll()
			r.k.mu.Unlock()
			if pc := r.k.previous(one(newer), secondAt, time.Time{}, 0); pc != nil {
				t.Errorf("published %v: %+v", published, pc)
			}
			r.k.published(one(newer))
			r.k.followOnce(ctx, time.Minute)
			if pc := r.k.previous(one(newer), secondAt, time.Time{}, 0); pc != nil {
				t.Errorf("published %v, after an update: %+v", published, pc)
			}
			// Built again: the copy after that one has an earlier one.
			for _, gate := range r.f.fillGate {
				close(gate)
			}
			r.k.settle()
			r.k.followOnce(ctx, time.Minute)
			r.k.settle()
			r.k.followOnce(ctx, time.Minute)
			third := in("orders", "2026-11-30T01-10-00Z")
			if pc := r.k.previous(one(third), secondAt.Add(5*time.Minute), time.Time{}, 0); pc == nil || !pc.at.Equal(secondAt) {
				t.Errorf("published %v, built again: %+v", published, pc)
			}
			// And keeps it over an update of the third that brings no tail.
			gate(r, "orders")
			r.k.published(one(third))
			r.k.followOnce(ctx, time.Minute)
			if pc := r.k.previous(one(third), secondAt.Add(5*time.Minute), time.Time{}, 0); pc == nil || !pc.at.Equal(secondAt) {
				t.Errorf("published %v, built again, updated: %+v", published, pc)
			}
		}
	})

	t.Run("a keeper that does not keep them (the PostgreSQL one), and a closed one", func(t *testing.T) {
		if newTailKeeper(&fakeIndex{}, t.TempDir(), tailBudget{}, 0, 0).pub.prevOn {
			t.Fatal("on for every keeper")
		}
		r := started(t, "orders")
		r.k.pub.prevOn = false
		newer := in("orders", second)
		if pc := r.k.previous(one(newer), secondAt, time.Time{}, 0); pc != nil {
			t.Errorf("got %+v", pc)
		}
		if tables, _, _ := r.k.toFollow(); tables[0].Path == newer.Path {
			t.Error("recorded a statement's table")
		}
		gate(r, "orders")
		r.k.published(one(newer))
		r.k.followOnce(ctx, time.Minute)
		if r.k.pub.prev != nil {
			t.Error("kept an earlier version")
		}
		r = started(t, "orders")
		r.k.close()
		if pc := r.k.previous(one(newer), secondAt, time.Time{}, 0); pc != nil {
			t.Error("closed keeper")
		}
	})

	t.Run("which statements", func(t *testing.T) {
		r := started(t, "orders")
		s := &Server{}
		input := views.Input{BaselineSnapshot: secondAt}
		read := one(in("orders", second))
		const stmt = "SELECT * FROM shop.orders"
		if s.statementPreviousCopy(ctx, r.k, stmt, input, read) == nil {
			t.Fatal("a plain statement")
		}
		for name, got := range map[string]*previousCopy{
			"the PostgreSQL port":          s.statementPreviousCopy(WithPGPortStatement(ctx), r.k, stmt, input, read),
			"over the change log":          s.statementPreviousCopy(ctx, r.k, stmt+", events", input, read),
			"already sent to one":          s.statementPreviousCopy(withPreviousCopy(ctx, &previousCopy{}), r.k, stmt, input, read),
			"one could not answer":         s.statementPreviousCopy(withPreviousCopy(ctx, nil), r.k, stmt, input, read),
			"waiting for the source":       (&Server{freshWait: time.Second}).statementPreviousCopy(ctx, r.k, stmt, input, read),
			"read further already":         s.statementPreviousCopy(withSeenFloor(ctx, 99), r.k, stmt, input, read),
			"read the newest alone before": s.statementPreviousCopy(withAloneSince(ctx, secondAt.UnixNano()), r.k, stmt, input, read),
		} {
			if got != nil {
				t.Errorf("%s: %+v", name, got)
			}
		}
		if s.statementPreviousCopy(withAloneSince(ctx, 0), r.k, stmt, input, read) == nil {
			t.Error("nothing read alone yet")
		}
	})
}

func TestSnapshotOfCut(t *testing.T) {
	for cut, want := range map[string]bool{
		"/snap/2026-11-30T01-00-00Z/shop/orders.parquet":                        true,
		"/snap/2026-11-30T01-00-00Z/shop/orders.parquet\x00/x/o.000001.upserts": true,
		"": false, "orders.parquet": false, "/snap/1/shop/orders.parquet": false,
		"/snap/current/shop/orders.parquet": false,
	} {
		at, ok := snapshotOfCut(cut)
		if ok != want || ok && !at.Equal(time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)) {
			t.Errorf("%q: %v %v", cut, at, ok)
		}
	}
}

// Only what is the earlier copy's own is asked of the newest one again: the
// statement's error, its time and its cancel are the statement's.
func TestPreviousCopyCannotAnswer(t *testing.T) {
	ctx := context.Background()
	done, cancel := context.WithCancel(ctx)
	cancel()
	gone := t.TempDir() + "/gone"
	here := t.TempDir()
	there := &previousCopy{}
	lost := &previousCopy{tails: map[string]tailPrev{"": {view: tailView{Paths: []string{gone}}}}}
	for _, c := range []struct {
		name string
		ctx  context.Context
		err  error
		used string
		pc   *previousCopy
		want bool
	}{
		{"not there", ctx, &sqlRefusal{Message: "no snapshot of it"}, "", there, true},
		{"past the server's lag limit", ctx, &sqlBehindRefusal{}, here, there, true},
		{"its tails moved", ctx, &sqlChangedRefusal{"moved"}, here, there, true},
		{"removed while it ran", ctx, &sqlsandbox.QueryError{Message: "no file"}, gone, there, true},
		{"removed while it ran, the worker's error", ctx, &sqlsandbox.WorkerError{Err: errors.New("x")}, gone, there, true},
		{"the statement's error", ctx, &sqlsandbox.QueryError{Message: "no column"}, here, there, false},
		{"a file of its tails removed while it ran", ctx, &sqlsandbox.QueryError{Message: "no file"}, here, lost, true},
		{"its time", ctx, &sqlsandbox.TimeoutError{}, gone, there, false},
		{"busy", ctx, sqlsandbox.ErrBusy, "", there, false},
		{"how the copy computes", ctx, &sqlStarRefusal{"x"}, here, there, false},
		{"the client left", done, &sqlRefusal{Message: "x"}, gone, there, false},
	} {
		if got := previousCopyCannotAnswer(c.ctx, c.err, c.used, c.pc); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// A long update of the tails says where its time went without debug logs; a
// short one is a debug line, with the same times.
func TestTailUpdateSaysWhereItsTimeWent(t *testing.T) {
	for _, slow := range []bool{false, true} {
		var buf bytes.Buffer
		was := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
		f := &slowBroken{fakeIndex: &fakeIndex{}}
		f.add("orders", "1")
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 3}, time.Minute, time.Hour)
		clock := time.Date(2026, 11, 30, 1, 5, 4, 0, time.UTC)
		k.now = func() time.Time { return clock }
		f.broken = func() {
			if slow {
				clock = clock.Add(40 * time.Second)
			}
		}
		_, err := k.refresh(context.Background(), []views.BaselineTable{})
		slog.SetDefault(was)
		if err != nil {
			t.Fatal(err)
		}
		line := buf.String()
		if !slow {
			if strings.Contains(line, "brought up to date") {
				t.Errorf("a short update said at info: %s", line)
			}
			continue
		}
		for _, want := range []string{"level=INFO", "broken_check=40s", "fold=0s", "prune=0s", "write=0s", "collect=0s", "total=40s"} {
			if !strings.Contains(line, want) {
				t.Errorf("no %s in: %s", want, line)
			}
		}
	}
}

type slowBroken struct {
	*fakeIndex
	broken func()
}

func (s *slowBroken) Broken(ctx context.Context, tables []views.BaselineTable) (map[string]string, error) {
	s.broken()
	return s.fakeIndex.Broken(ctx, tables)
}
