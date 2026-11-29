package reconstruct

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// A fold of pairs whose typed write fails for a reason that is not a value
// writes the table as text, with the same rows, and says why in the note
// its caller puts in the table's report; a fold that writes typed, or that
// writes text because a value has no single spelling, says nothing there.
func TestPGFoldTypedFallbackIsNoted(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	fold := func(fail bool) (string, string, []string) {
		t.Helper()
		if fail {
			FailPGTypedWrites(t)
		}
		dir := t.TempDir()
		base := filepath.Join(dir, "public", "orders.parquet")
		writeFoldBase(t, base, true, foldRows())
		var dead, rows []string
		for seq, c := range foldChanges {
			d, r := writeFoldPair(t, duck, base, seq, c)
			dead, rows = append(dead, d), append(rows, r)
		}
		fctx, note := withPGTypedFallbackNote(ctx)
		folded, _, err := pgFoldPairIntoFile(fctx, duck, base, dead, rows, ordersKey, filepath.Join(dir, "next", "public", "orders.parquet"), foldFooter(t, nil))
		if err != nil {
			t.Fatalf("fail %v: %v", fail, err)
		}
		return folded, note.String(), fileSet(t, duck, folded)
	}
	typed, typedWhy, want := fold(false)
	if typedWhy != "" {
		t.Fatalf("a fold written typed notes %q", typedWhy)
	}
	requireRereadable(t, "typed fold", typed, foldTypedList)
	text, why, got := fold(true)
	if !strings.Contains(why, "folded with every column as text") || !strings.Contains(why, "turned off for this test") {
		t.Fatalf("the note says %q", why)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the text fold reads otherwise:\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	requireRereadable(t, "text fold", text, "")
	// A note no fold runs under reads empty, and one ctx without a note
	// takes the call as nothing.
	notePGTypedFallback(ctx, "nobody reads this")
	if _, n := withPGTypedFallbackNote(ctx); n.String() != "" {
		t.Fatal("a fresh note is not empty")
	}
}

// The same for the merge: its report says the table was written as text
// and why; a merge written typed leaves it empty.
func TestMergeTypedFallbackIsReported(t *testing.T) {
	str := func(s string) any { return s }
	run := func(fail bool) (*TableReport, string) {
		t.Helper()
		if fail {
			FailPGTypedWrites(t)
		}
		src := filepath.Join(t.TempDir(), "public", "orders.parquet")
		writeFoldBase(t, src, true, foldRows())
		srcMeta, err := baseline.ReadParquetMetadata(src)
		if err != nil {
			t.Fatal(err)
		}
		snapDir := t.TempDir()
		at := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
		changes := map[string]*query.ResultRow{
			"1": {EventType: event.EventUpdate, PKValues: "1", RowAfter: map[string]any{"id": str("1"), "b": str("f"), "ts": str("2000-01-01 00:00:00"),
				"tz": str("2000-01-01 00:00:00+00"), "tm": str("11:11:11"), "n": str("2.50"), "d": str("2000-01-01"), "t": str("changed")}},
			"2": {EventType: event.EventDelete, PKValues: "2"},
		}
		in := mergeInput{LocalBaselinePath: src, Schema: "public", Table: "orders", PKCols: pgPK(), Changes: changes,
			SnapshotDir: snapDir, SnapshotAt: at, PG: true, PGCutLSN: 0x1000, PGDeltaSince: at.Add(-time.Hour),
			SourceBaseline: baselineMeta{Path: src, Time: at.Add(-12 * time.Hour), Metadata: srcMeta}}
		rep := &TableReport{Schema: "public", Table: "orders"}
		if err := mergeBaselineIntoParquet(context.Background(), in, rep); err != nil {
			t.Fatalf("fail %v: %v", fail, err)
		}
		return rep, filepath.Join(snapDir, "public", "orders.parquet")
	}
	rep, p := run(false)
	if rep.PGTypedFallback != "" {
		t.Fatalf("a merge written typed reports %q", rep.PGTypedFallback)
	}
	requireRereadable(t, "typed merge", p, foldTypedList)
	rep, p = run(true)
	if !strings.Contains(rep.PGTypedFallback, "written with every column as text") || !strings.Contains(rep.PGTypedFallback, "turned off for this test") {
		t.Fatalf("the report says %q", rep.PGTypedFallback)
	}
	requireRereadable(t, "text merge", p, "")
}

// A table written as text where its typed write failed says so in its
// refresh outcome, beside what else the outcome says of it, and stays a
// table refreshed: nothing in it is wrong.
func TestRefreshOutcomesSayATypedFallback(t *testing.T) {
	const why = "folded with every column as text: the disk is full"
	reports := []*TableReport{
		{Schema: "public", Table: "a", PG: true, PGTypedFallback: why},
		{Schema: "public", Table: "b", PG: true, TableDelta: true, DeltaPairWritten: true, DeltaSeq: 2, DeltaChainFiles: 3, PGTypedFallback: why},
		{Schema: "public", Table: "c", PG: true},
	}
	out := RefreshOutcomes([]string{"public.a", "public.b", "public.c"}, reports, nil)
	for i, o := range out {
		if o.Verdict != RefreshVerdictRefreshed {
			t.Fatalf("%s: %s, want refreshed", o.Table, o.Verdict)
		}
		if has := strings.Contains(o.Detail, why); has != (i < 2) {
			t.Fatalf("%s: the detail %q says the fallback %v", o.Table, o.Detail, has)
		}
	}
	if !strings.Contains(out[1].Detail, "as pair 2") {
		t.Fatalf("the pair's own detail is lost: %q", out[1].Detail)
	}
}
