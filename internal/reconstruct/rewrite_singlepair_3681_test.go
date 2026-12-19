package reconstruct

import (
	"errors"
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

// The rewrite job does not stage a chain the next refresh rewrites in line:
// that refresh ends the chain and the stage would be thrown away. Past the
// line at 1 is refused, exactly at it is not (strictly greater), and the
// share rule refuses the same way.
func TestPlanRewrite_refusesAChainTheRefreshRewrites_3681(t *testing.T) {
	noCompaction(t)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, t.TempDir(), t0, nil)
	at := t0.Add(5 * time.Minute)
	probe, err := planOver(t, base, RewritePlanInput{At: at})
	if err != nil {
		t.Fatal(err)
	}
	u := probe.delta.ChainUpsertsSize
	_, err = planOver(t, base, RewritePlanInput{At: at, MaxChainUpserts: u - 1})
	if !errors.Is(err, ErrRewriteRefused) || !strings.Contains(err.Error(), "the next refresh rewrites the table itself") ||
		!strings.Contains(err.Error(), "the most a refresh leaves beside a table") {
		t.Fatalf("one byte past the line: %v, want a refusal naming the refresh's reason", err)
	}
	p, err := planOver(t, base, RewritePlanInput{At: at, MaxChainUpserts: u})
	if err != nil || p.Due == "" {
		t.Fatalf("exactly at the line: plan %v err %v, want a due plan", p, err)
	}
	// The zoo chain is two pairs: the resolved pair's line applies only when
	// the daemon answers for it.
	yes := func(string, *baseline.TableDeltaChain) bool { return true }
	if _, err := planOver(t, base, RewritePlanInput{At: at, MaxChainUpserts: u - 1, MaxResolvedChainUpserts: 1 << 40, ChainResolved: yes}); err != nil {
		t.Fatalf("past the ordinary line, under the resolved one: %v", err)
	}
	noSizeFloor(t)
	prevFrac := tableDeltaMaxFraction
	t.Cleanup(func() { tableDeltaMaxFraction = prevFrac })
	tableDeltaMaxFraction = float64(probe.delta.PairSize) / (1.01 * float64(probe.BaseSize)) // pairs > share
	_, err = planOver(t, base, RewritePlanInput{At: at})
	if !errors.Is(err, ErrRewriteRefused) || !strings.Contains(err.Error(), "of the table") {
		t.Fatalf("past the share: %v, want a refusal naming the share rule", err)
	}
}
