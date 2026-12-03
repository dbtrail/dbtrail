//go:build integration

package reconstruct_test

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// A PostgreSQL snapshot update reads its window in pages of
// PGFetchBatchSize changes (#3445). What it publishes does not depend on the
// page: one change a page, two, seven, and the whole window in one leave the
// same pair, in memory and through disk. The window holds one transaction
// that changes a key five times, so every small page cuts it, and the values
// a page boundary could lose.
func TestReconstructTables_PGFoldPage_3445(t *testing.T) {
	f := newPGFixture(t)
	taken := f.at(10 * time.Minute)
	reconstruct.SetPGTableDeltas(t, true)
	sizes := []int{0, 1, 2, 7, 1000}
	type variant struct {
		page  int
		spill bool
	}
	roots := map[variant]string{}
	for _, p := range sizes {
		for _, sp := range []bool{false, true} {
			root := t.TempDir()
			f.baseline(root, taken, 0x500, taken.Add(-time.Minute).Format(time.RFC3339), pairRows()...)
			roots[variant{p, sp}] = root
		}
	}
	f.other(0x600, 12*time.Minute)
	want := rowsMap(pairRows())
	lsn := uint64(0x700)
	change := func(typ uint8, id string, after *string) {
		t.Helper()
		f.eventKey(lsn, 15*time.Minute, typ, strings.ReplaceAll(strings.ReplaceAll(id, `\`, `\\`), "|", `\|`), id, after)
		if after == nil {
			delete(want, id)
		} else {
			want[id] = *after
		}
	}
	// One key, inserted once, then each value the images may hold, one
	// transaction each.
	for i, v := range []string{"", "café \U0001F980", "9007199254740993", `quote " back \ slash`, strings.Repeat("long ", 2000)} {
		lsn += 0x10
		change(1, fmt.Sprintf("edge%d", i), s(v))
	}
	lsn += 0x10
	change(1, `a|b\c`, s("bar and backslash"))
	// One transaction: a row put and taken away again and again, whole.
	lsn += 0x10
	for range 3 {
		change(1, "hot", s("x"))
		change(3, "hot", nil)
	}
	for i := range 20 {
		lsn += 0x10
		change(1, fmt.Sprintf("n%02d", i), s(fmt.Sprint(i)))
	}
	lsn += 0x10
	change(3, "n07", nil)
	f.checkpoint(lsn)

	at := f.at(30 * time.Minute)
	var pair any
	for _, v := range slices.SortedFunc(maps.Keys(roots), func(a, b variant) int { return a.page - b.page }) {
		root := roots[v]
		var pages []int
		restore := reconstruct.FoldPagesForTest(&pages)
		cfg := reconstruct.FullTableConfig{
			IndexDSN: f.dsn, BaselineSrc: root, Tables: []string{"public.orders"}, At: at, OutputDir: root,
			OutputFormat: reconstruct.OutputFormatParquet, CarryForwardUnchanged: true, Parallelism: 1,
			ChainStartFloor: f.base, PGFetchBatchSize: v.page,
		}
		if v.spill {
			cfg.MaxTouchedRows, cfg.MaxChangeBytes = 4, 1<<20
		}
		reps, err := reconstruct.ReconstructTables(context.Background(), cfg)
		restore()
		if err != nil {
			t.Fatalf("%+v: %v", v, err)
		}
		if !reflect.DeepEqual(pages, []int{v.page}) {
			t.Fatalf("%+v: the fold read pages of %v", v, pages)
		}
		if len(reps) != 1 || reps[0].EventsApplied != 33 {
			t.Fatalf("%+v: events applied %+v, want 33", v, reps[0].EventsApplied)
		}
		if got, _ := f.state(root, at); !sameRows(got, want) {
			t.Fatalf("%+v: the copy holds %v, want %v", v, got, want)
		}
		got := pairContents(t, root, at)
		if pair == nil {
			pair = got
		} else if !reflect.DeepEqual(pair, any(got)) {
			t.Fatalf("%+v: the pair differs:\n%v\nwant %v", v, got, pair)
		}
	}
}

// FetchBatchSize, the caller's own, goes before PGFetchBatchSize.
func TestReconstructTables_PGFoldPage_theCallersOwnGoesFirst_3445(t *testing.T) {
	f := newPGFixture(t)
	taken := f.at(10 * time.Minute)
	root := t.TempDir()
	f.baseline(root, taken, 0x500, "", [2]string{"1", "paid"})
	f.event(0x600, 15*time.Minute, 1, "2", s("new"))
	f.checkpoint(0x600)
	var pages []int
	defer reconstruct.FoldPagesForTest(&pages)()
	if _, err := reconstruct.ReconstructTables(context.Background(), reconstruct.FullTableConfig{
		IndexDSN: f.dsn, BaselineSrc: root, Tables: []string{"public.orders"}, At: f.at(30 * time.Minute), OutputDir: root,
		OutputFormat: reconstruct.OutputFormatParquet, Parallelism: 1, FetchBatchSize: 9, PGFetchBatchSize: 3,
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(pages, []int{9}) {
		t.Fatalf("pages of %v, want 9", pages)
	}
}
