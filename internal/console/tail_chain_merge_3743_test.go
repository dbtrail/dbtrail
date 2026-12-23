package console

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3743: a chain at tailMaxSegments files has its newest files merged into
// one, for a MySQL tail as for a PostgreSQL one, instead of the whole tail
// written again.

// mergingTail is a fakeTail that can also write the keys changed after an
// event id, as reconstruct.Tail does.
type mergingTail struct {
	*fakeTail
	last uint64
	// byPos makes it a tail ordered by binary log position.
	byPos bool
	// wholes and merges are the rows of each whole file and of each merge.
	wholes, merges []int
}

func (m *mergingTail) Apply(page []query.ResultRow) error {
	for _, ev := range page {
		m.last = max(m.last, ev.EventID)
	}
	return m.fakeTail.Apply(page)
}
func (m *mergingTail) LastEventID() uint64 { return m.last }
func (m *mergingTail) OrderedByID() bool   { return !m.byPos }
func (m *mergingTail) WriteFile(path string) (int64, error) {
	n, err := m.fakeTail.WriteFile(path)
	if err == nil {
		m.wholes = append(m.wholes, int(n))
	}
	return n, err
}
func (m *mergingTail) WriteSince(path string, afterID uint64) (int64, error) {
	if m.byPos {
		return 0, errors.New("a merge of a tail ordered by position")
	}
	if m.needFull {
		return 0, errors.New("a merge after a prune")
	}
	var keys []string
	for k, ev := range m.keys {
		if m.dirty[k] || ev.EventID > afterID {
			keys = append(keys, k)
		}
	}
	n, err := m.write(path, keys)
	if err == nil {
		m.merges = append(m.merges, int(n))
	}
	return n, err
}

// mergingIndex hands out mergingTails.
type mergingIndex struct {
	*fakeIndex
	byPos bool
}

func (f *mergingIndex) Start(ctx context.Context, t views.BaselineTable) (tailTable, string, error) {
	tail, why, err := f.fakeIndex.Start(ctx, t)
	if err != nil || why != "" {
		return tail, why, err
	}
	return &mergingTail{fakeTail: tail.(*fakeTail), byPos: f.byPos}, "", nil
}

func TestTailKeeper_chainMergesItsNewestFiles_3743(t *testing.T) {
	ctx := context.Background()
	orders := keeperTable("orders")
	ko := tailKey("shop", "orders")
	clock := time.Date(2026, 12, 23, 13, 0, 0, 0, time.UTC)
	newKeeper := func(f tailSource) *tailKeeper {
		k := newTailKeeper(f, t.TempDir(), tailBudget{Keys: 1_000_000}, time.Minute, time.Hour)
		k.now = func() time.Time { return clock }
		k.retryMin, k.retryMax = 0, 0
		return k
	}
	tailOf := func(t *testing.T, k *tailKeeper) *mergingTail {
		t.Helper()
		e := k.tables[ko]
		if e == nil || e.tail == nil {
			t.Fatal("no tail")
		}
		return e.tail.(*mergingTail)
	}
	// whole checks what every version must be: every key of the tail in
	// some file of the chain, and the chain's rows counted file by file.
	whole := func(t *testing.T, k *tailKeeper, v tailView, when string) {
		t.Helper()
		e := k.tables[ko]
		if got, want := fileKeys(t, v.Paths), e.tail.Keys(); got != want {
			t.Fatalf("%s: the chain of %d files holds %d keys, the tail %d", when, len(v.Paths), got, want)
		}
		var sum int64
		for _, p := range e.segs {
			s, ok := e.segInfo[p]
			if !ok {
				t.Fatalf("%s: nothing remembered of file %s", when, p)
			}
			sum += s.rows
		}
		if sum != e.segRows {
			t.Fatalf("%s: the chain's rows are %d by file and %d in all", when, sum, e.segRows)
		}
	}

	t.Run("at eight files the newest are merged and the first file stays", func(t *testing.T) {
		f := &mergingIndex{fakeIndex: &fakeIndex{}}
		for i := range 200 {
			f.add("orders", fmt.Sprint(i))
		}
		k := newKeeper(f)
		first := settled(t, ctx, k, orders)
		for i := range 60 {
			// A new key, and an old one changed again.
			f.add("orders", fmt.Sprint(1000+i))
			f.add("orders", fmt.Sprint(i%7))
			got := settled(t, ctx, k, orders)
			if n := len(got[ko].Paths); n > tailMaxSegments {
				t.Fatalf("write %d: a chain of %d files", i, n)
			}
			if got[ko].Paths[0] != first[ko].Paths[0] {
				t.Fatalf("write %d: the first file was written again", i)
			}
			whole(t, k, got[ko], fmt.Sprint("write ", i))
		}
		m := tailOf(t, k)
		if len(m.wholes) != 1 || m.wholes[0] != 200 {
			t.Errorf("whole files of %v rows, want only the first, of 200", m.wholes)
		}
		if len(m.merges) == 0 {
			t.Fatal("no merge was made")
		}
		for _, n := range m.merges {
			if n >= 200 {
				t.Errorf("a merge wrote %d rows, as many as the whole tail (merges %v)", n, m.merges)
			}
		}
		// The files a merge replaced go once no statement can read them.
		clock = clock.Add(2 * time.Minute)
		f.add("orders", "3")
		got := settled(t, ctx, k, orders)
		if err := statChain(t, got[ko], false); err != nil {
			t.Error(err)
		}
		if names, _ := filepath.Glob(filepath.Join(k.dir, "*.parquet")); len(names) != len(got[ko].Paths) {
			t.Errorf("%d files on disk for a chain of %d: %v", len(names), len(got[ko].Paths), names)
		}
	})

	t.Run("it writes a fraction of what the whole tail every eight writes did", func(t *testing.T) {
		// 400 writes of 50 new keys each over a tail of 5,000.
		run := func(f tailSource, add func(table, key string)) (rows int64) {
			for i := range 5000 {
				add("orders", fmt.Sprint(i))
			}
			k := newKeeper(f)
			settled(t, ctx, k, orders)
			before := k.rowsWritten
			for i := range 400 {
				for j := range 50 {
					add("orders", fmt.Sprint(10_000+i*50+j))
				}
				got := settled(t, ctx, k, orders)
				if fileKeys(t, got[ko].Paths) != k.tables[ko].tail.Keys() {
					t.Fatalf("write %d: the chain does not hold the tail's keys", i)
				}
			}
			return k.rowsWritten - before
		}
		plain := &fakeIndex{}
		wholeEveryEight := run(plain, plain.add)
		merging := &mergingIndex{fakeIndex: &fakeIndex{}}
		merged := run(merging, merging.add)
		t.Logf("rows written over 400 writes of 50 new keys: %d with the whole tail every eight, %d with merges", wholeEveryEight, merged)
		if merged*4 > wholeEveryEight {
			t.Errorf("merges wrote %d rows, the whole tail every eight %d: want a quarter or less", merged, wholeEveryEight)
		}
	})

	t.Run("a chain of mostly overridden rows is still written whole", func(t *testing.T) {
		f := &mergingIndex{fakeIndex: &fakeIndex{}}
		for i := range 3 {
			f.add("orders", fmt.Sprint(i))
		}
		k := newKeeper(f)
		settled(t, ctx, k, orders)
		for range 5 {
			f.add("orders", "0")
			settled(t, ctx, k, orders)
		}
		m := tailOf(t, k)
		if len(m.wholes) != 2 || len(m.merges) != 0 {
			t.Errorf("wholes %v, merges %v: want a second whole file once the chain held more than %d times the tail's 3 keys", m.wholes, m.merges, tailMergeRatio)
		}
	})

	t.Run("a tail ordered by position is written whole at eight files", func(t *testing.T) {
		f := &mergingIndex{fakeIndex: &fakeIndex{}, byPos: true}
		for i := range 100 {
			f.add("orders", fmt.Sprint(i))
		}
		k := newKeeper(f)
		settled(t, ctx, k, orders)
		var got map[string]tailView
		for i := range tailMaxSegments {
			f.add("orders", fmt.Sprint(500+i))
			got = settled(t, ctx, k, orders)
		}
		m := tailOf(t, k)
		if len(got[ko].Paths) != 1 || len(m.wholes) != 2 || len(m.merges) != 0 {
			t.Errorf("a chain of %d files, wholes %v, merges %v: want one whole file of the tail", len(got[ko].Paths), m.wholes, m.merges)
		}
	})

	t.Run("a merge that cannot be written leaves the chain, and the next one holds everything", func(t *testing.T) {
		f := &mergingIndex{fakeIndex: &fakeIndex{}}
		for i := range 100 {
			f.add("orders", fmt.Sprint(i))
		}
		k := newKeeper(f)
		settled(t, ctx, k, orders)
		var before map[string]tailView
		for i := range tailMaxSegments - 1 {
			f.add("orders", fmt.Sprint(500+i))
			before = settled(t, ctx, k, orders)
		}
		if len(before[ko].Paths) != tailMaxSegments {
			t.Fatalf("a chain of %d files before the merge", len(before[ko].Paths))
		}
		f.add("orders", "900")
		f.writeErr = errors.New("disk full")
		failed := settled(t, ctx, k, orders)
		if chain(failed[ko]) != chain(before[ko]) {
			t.Fatalf("a failed merge changed the chain:\n%s\nwas\n%s", chain(failed[ko]), chain(before[ko]))
		}
		if err := statChain(t, failed[ko], false); err != nil {
			t.Fatal(err)
		}
		f.writeErr = nil
		was := chain(before[ko])
		got := settled(t, ctx, k, orders)
		// The version a statement was handed before the merge is still the
		// files it was, and they are still there.
		if chain(before[ko]) != was {
			t.Fatalf("the merge changed a version handed out before it:\n%s\nwas\n%s", chain(before[ko]), was)
		}
		if err := statChain(t, before[ko], false); err != nil {
			t.Fatal(err)
		}
		if len(got[ko].Paths) >= tailMaxSegments {
			t.Fatalf("a chain of %d files after the merge", len(got[ko].Paths))
		}
		whole(t, k, got[ko], "after the failed merge")
		if m := tailOf(t, k); len(m.wholes) != 1 {
			t.Errorf("whole files %v: the retry wrote the whole tail", m.wholes)
		}
	})

	t.Run("after a prune the chain starts again with a whole file", func(t *testing.T) {
		f := &mergingIndex{fakeIndex: &fakeIndex{anchors: true, cuts: map[string]uint64{}}}
		for i := range 100 {
			f.add("orders", fmt.Sprint(i))
		}
		k := newKeeper(f)
		settled(t, ctx, k, orders)
		for i := range tailMaxSegments - 1 {
			f.add("orders", fmt.Sprint(500+i))
			settled(t, ctx, k, orders)
		}
		m := tailOf(t, k)
		// The chain is at eight files, and the table's newer cut holds the
		// first 50 events.
		f.cuts[ko] = 50
		f.add("orders", "901")
		got := settled(t, ctx, k, newerCut(orders))
		if tailOf(t, k) != m || m.prunes != 1 || f.fills != 1 {
			t.Fatalf("%d prunes, %d fills: the tail was not pruned to the newer cut", m.prunes, f.fills)
		}
		if len(m.merges) != 0 {
			t.Errorf("merges %v over a chain written for another cut", m.merges)
		}
		if len(got[ko].Paths) != 1 || len(m.wholes) != 2 || m.wholes[1] != 58 {
			t.Errorf("a chain of %d files, wholes %v: want one whole file of the 58 keys left", len(got[ko].Paths), m.wholes)
		}
		// And it merges again over the newer cut.
		for i := range 2 * tailMaxSegments {
			f.add("orders", fmt.Sprint(700+i))
			got = settled(t, ctx, k, newerCut(orders))
			whole(t, k, got[ko], fmt.Sprint("write ", i, " over the newer cut"))
		}
		if len(m.merges) == 0 || len(m.wholes) != 2 {
			t.Errorf("merges %v, wholes %v over the newer cut", m.merges, m.wholes)
		}
	})
}
