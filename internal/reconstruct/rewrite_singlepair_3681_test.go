package reconstruct

import (
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
)

// A chain of one numbered pair is read as a resolved pair is (the views'
// one-pair state), so it is held to the resolved pair's line whether or not
// the daemon answers for it. Measured in #3681 step 5: the one pair a staged
// rewrite is adopted with passed the ordinary line at once, and the next
// refresh rewrote the table in line anyway.
func TestUpsertsLineFor_singlePairChain_3681(t *testing.T) {
	one := &baseline.TableDeltaChain{Files: []baseline.TableDeltaFile{{Seq: 1}}}
	two := &baseline.TableDeltaChain{Files: []baseline.TableDeltaFile{{Seq: 0}, {Seq: 1}}}
	legacy := &baseline.TableDeltaChain{Legacy: true}
	legacyOne := &baseline.TableDeltaChain{Legacy: true, Files: []baseline.TableDeltaFile{{Seq: 1}}}
	empty := &baseline.TableDeltaChain{}
	yes := func(string, *baseline.TableDeltaChain) bool { return true }
	no := func(string, *baseline.TableDeltaChain) bool { return false }
	for _, c := range []struct {
		name          string
		prev          *tableDelta
		max, resolved int64
		ask           func(string, *baseline.TableDeltaChain) bool
		want          int64
		wantResolved  bool
	}{
		{"one pair, nobody to ask", &tableDelta{Chain: one}, 24, 192, nil, 192, true},
		{"one pair, the daemon says no", &tableDelta{Chain: one}, 24, 192, no, 192, true},
		{"one pair, the daemon says yes", &tableDelta{Chain: one}, 24, 192, yes, 192, true},
		{"two pairs and no resolved pair", &tableDelta{Chain: two}, 24, 192, no, 24, false},
		{"two pairs, nobody to ask", &tableDelta{Chain: two}, 24, 192, nil, 24, false},
		{"the older one-pair layout", &tableDelta{Chain: legacy}, 24, 192, nil, 24, false},
		{"a legacy chain that lists a file", &tableDelta{Chain: legacyOne}, 24, 192, nil, 24, false},
		{"a chain with no files", &tableDelta{Chain: empty}, 24, 192, nil, 24, false},
		{"no chain on the previous table", &tableDelta{}, 24, 192, nil, 24, false},
		{"no previous table", nil, 24, 192, yes, 24, false},
		{"one pair, no resolved line", &tableDelta{Chain: one}, 24, 0, nil, 24, false},
		{"one pair, a resolved line equal to the ordinary one", &tableDelta{Chain: one}, 24, 24, nil, 24, false},
		{"one pair, a resolved line under the ordinary one", &tableDelta{Chain: one}, 24, 23, nil, 24, false},
		{"one pair, no ordinary line: no rule at all", &tableDelta{Chain: one}, 0, 192, nil, 0, false},
	} {
		got, resolved := upsertsLineFor(c.max, c.resolved, c.ask, "/b/s/t.parquet", c.prev)
		if got != c.want || resolved != c.wantResolved {
			t.Errorf("%s: line = %d resolved = %v, want %d %v", c.name, got, resolved, c.want, c.wantResolved)
		}
	}
}

// The daemon is not asked about a one-pair chain: the answer does not
// change the line, and asking costs a stat per table per refresh.
func TestUpsertsLineFor_singlePairDoesNotAsk_3681(t *testing.T) {
	asked := 0
	one := &baseline.TableDeltaChain{Files: []baseline.TableDeltaFile{{Seq: 1}}}
	upsertsLineFor(24, 192, func(string, *baseline.TableDeltaChain) bool { asked++; return false }, "/b/s/t.parquet", &tableDelta{Chain: one})
	if asked != 0 {
		t.Fatalf("asked %d times about a one-pair chain", asked)
	}
}

// Through real windows, with no resolved pair anywhere: a chain past the
// ordinary line while it is one pair is not ended for it; once it has a
// second pair it is held to the ordinary line again.
func TestTableDelta_singlePairChainGoesPastTheOrdinaryLine_3681(t *testing.T) {
	rows, nulls := zooRows()
	src := writeZooBaseline(t, rows, nulls)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	noCompaction(t)
	noSizeFloor(t)
	root := t.TempDir()
	at1 := t0.Add(5 * time.Minute)
	// One window with a line of 1 byte: the first pair is past it.
	opt := func(p *tableDeltaPublish) {
		p.cfg.MaxChainUpserts, p.cfg.MaxResolvedChainUpserts = 1, 1<<40
	}
	base1, rep, err := deltaWindow(t, root, src, t0, changeMap(upd(1, "v1")), at1, &query.BinlogPos{File: "binlog.000009", Pos: 1000}, opt)
	if err != nil {
		t.Fatal(err)
	}
	if rep.DeltaCompacted != "" {
		t.Fatalf("first window: %q", rep.DeltaCompacted)
	}
	chainLen := func(base string) int {
		bmeta, err := baseline.ReadParquetMetadata(base)
		if err != nil {
			t.Fatal(err)
		}
		d, err := readTableDelta(t.Context(), base, bmeta)
		if err != nil || d == nil {
			t.Fatalf("d=%v err=%v", d, err)
		}
		return len(d.Chain.Files)
	}
	if n := chainLen(base1); n != 1 {
		t.Fatalf("fixture: the first window left %d pairs, want 1", n)
	}
	at2 := t0.Add(10 * time.Minute)
	base2, rep, err := deltaWindow(t, root, base1, at1, changeMap(upd(1, "v2")), at2, &query.BinlogPos{File: "binlog.000009", Pos: 2000}, opt)
	if err != nil {
		t.Fatal(err)
	}
	if rep.DeltaCompacted != "" {
		t.Fatalf("a one-pair chain past the ordinary line was rewritten: %q", rep.DeltaCompacted)
	}
	if n := chainLen(base2); n != 2 {
		t.Fatalf("second window left %d pairs, want 2", n)
	}
	at3 := t0.Add(15 * time.Minute)
	_, rep, err = deltaWindow(t, root, base2, at2, changeMap(upd(1, "v3")), at3, &query.BinlogPos{File: "binlog.000009", Pos: 3000}, opt)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rep.DeltaCompacted, "the most a refresh leaves beside a table for SQL on the copy") {
		t.Fatalf("a two-pair chain with no resolved pair past the ordinary line: %q, want the ordinary line's rewrite", rep.DeltaCompacted)
	}
}

// The path measured in #3681 step 5, end to end: a staged rewrite is adopted
// with a chain of one pair already past the ordinary line. The next refresh
// keeps it (the resolved line applies, though no resolved pair exists), the
// job's plan weighs it against that same line, and once the chain has a
// second pair and no resolved pair the ordinary line ends it again.
func TestAdoptStagedBase_onePairAfterAdoptionKeepsTheResolvedLine_3681(t *testing.T) {
	r, _ := adoptFixture(t)
	const ordinary, resolved = 1, 1 << 40
	r.config = func(c *FullTableConfig) { c.MaxChainUpserts, c.MaxResolvedChainUpserts = ordinary, resolved }
	adopted, rep := r.mustRefresh(r.min(4), 400, true)
	if rep.DeltaStagedAdopted == "" {
		t.Fatal("fixture: the stage was not adopted")
	}
	chainOf := func(base string) *tableDelta {
		bmeta, err := baseline.ReadParquetMetadata(base)
		if err != nil {
			t.Fatal(err)
		}
		d, err := readTableDelta(t.Context(), base, bmeta)
		if err != nil || d == nil {
			t.Fatalf("chain beside %s: d=%v err=%v", base, d, err)
		}
		return d
	}
	d := chainOf(adopted)
	if len(d.Chain.Files) != 1 || d.ChainUpsertsSize <= ordinary {
		t.Fatalf("fixture: the adoption left %d pairs with %d bytes of upserts, want one pair past the ordinary line", len(d.Chain.Files), d.ChainUpsertsSize)
	}

	// The job's plan over the adopted chain: the resolved line, not due.
	prevMin := RewriteMinBase
	t.Cleanup(func() { RewriteMinBase = prevMin })
	RewriteMinBase = 0
	plan, err := PlanRewrite(t.Context(), RewritePlanInput{Schema: "mydb", Table: "orders", BasePath: adopted, PKCols: pkColsIntID(),
		At: r.min(4), MaxChainUpserts: ordinary, MaxResolvedChainUpserts: resolved})
	if err != nil {
		t.Fatalf("plan over the adopted chain: %v", err)
	}
	if plan.UpsertsLine != resolved || !plan.LineResolved || plan.Due != "" {
		t.Fatalf("plan over the adopted chain: line %d resolved %v due %q, want the resolved line and not due", plan.UpsertsLine, plan.LineResolved, plan.Due)
	}

	r.add(450, upd(11, "eleven-v2"))
	nb, rep := r.mustRefresh(r.min(5), 500, true)
	if rep.DeltaCompacted != "" {
		t.Fatalf("the refresh after the adoption rewrote the table: %s", rep.DeltaCompacted)
	}
	if !rep.DeltaPairWritten || len(chainOf(nb).Chain.Files) != 2 {
		t.Fatalf("the refresh after the adoption: pair written %v, want a second pair", rep.DeltaPairWritten)
	}
	r.checkModel(nb, 500, r.min(5), "after the adoption")

	r.add(550, ins(12, "twelve"))
	nb, rep = r.mustRefresh(r.min(6), 600, true)
	if !strings.Contains(rep.DeltaCompacted, "the most a refresh leaves beside a table for SQL on the copy") {
		t.Fatalf("two pairs with no resolved pair past the ordinary line: %q, want the ordinary line's rewrite", rep.DeltaCompacted)
	}
	r.checkModel(nb, 600, r.min(6), "the rewrite in line")
}
