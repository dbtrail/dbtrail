package reconstruct

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

// planUnchecked is the plan PlanRewrite would make for base, without its
// refusals: for a stage PlanRewrite now refuses to plan, whose adoption must
// still be turned down (a stage left by an earlier build).
func planUnchecked(t *testing.T, base string, pk []metadata.ColumnMeta) *RewritePlan {
	t.Helper()
	bmeta, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	d, err := readTableDelta(context.Background(), base, bmeta)
	if err != nil || d == nil {
		t.Fatalf("readTableDelta: %v (chain %v)", err, d != nil)
	}
	fi, err := os.Stat(base)
	if err != nil {
		t.Fatal(err)
	}
	return &RewritePlan{Schema: "mydb", Table: "orders", BasePath: base, BaseMeta: bmeta, BaseSize: fi.Size(), PKCols: pk, delta: d}
}

// The edges of each rule RewriteDue applies, at the refresh's fraction (1)
// and the job's (RewriteTriggerFraction): exactly at a line is not due, one
// byte past it is.
func TestRewriteDue_edges_3681(t *testing.T) {
	noFloor := tableDeltaMinCompactBytes
	const line = 100_000_000 // 0.5 × line is exactly 50,000,000 in float64
	if RewriteTriggerFraction*float64(line) != 50_000_000 {
		t.Fatalf("fixture: %v × %d = %v", RewriteTriggerFraction, line, RewriteTriggerFraction*float64(line))
	}
	huge := int64(1 << 50) // a base the share rule never reaches
	cases := []struct {
		name     string
		s        ChainSize
		fraction float64
		due      bool
		want     string
	}{
		// The upserts line.
		{"line, at 1.0, exactly at", ChainSize{Upserts: line, Pairs: line, Base: huge, UpsertsLine: line}, 1, false, ""},
		{"line, at 1.0, one past", ChainSize{Upserts: line + 1, Pairs: line + 1, Base: huge, UpsertsLine: line}, 1, true, "passed 95 MB, the most a refresh leaves"},
		{"line, at 0.5, one under", ChainSize{Upserts: 49_999_999, Pairs: 49_999_999, Base: huge, UpsertsLine: line}, RewriteTriggerFraction, false, ""},
		{"line, at 0.5, exactly at", ChainSize{Upserts: 50_000_000, Pairs: 50_000_000, Base: huge, UpsertsLine: line}, RewriteTriggerFraction, false, ""},
		{"line, at 0.5, one past", ChainSize{Upserts: 50_000_001, Pairs: 50_000_001, Base: huge, UpsertsLine: line}, RewriteTriggerFraction, true, "passed 50% of 95 MB"},
		{"no line (zero)", ChainSize{Upserts: huge, Pairs: 1, Base: huge, UpsertsLine: 0}, RewriteTriggerFraction, false, ""},
		{"no line (negative)", ChainSize{Upserts: huge, Pairs: 1, Base: huge, UpsertsLine: -1}, 1, false, ""},
		// The share of the base: half at 1.0, 25% at 0.5.
		{"share, at 1.0, exactly half", ChainSize{Pairs: 50_000_000, Base: 100_000_000}, 1, false, ""},
		{"share, at 1.0, one past half", ChainSize{Pairs: 50_000_001, Base: 100_000_000}, 1, true, "passed 50% of the table (100000000 bytes)"},
		{"share, at 0.5, one under", ChainSize{Pairs: 24_999_999, Base: 100_000_000}, RewriteTriggerFraction, false, ""},
		{"share, at 0.5, exactly at", ChainSize{Pairs: 25_000_000, Base: 100_000_000}, RewriteTriggerFraction, false, ""},
		{"share, at 0.5, one past", ChainSize{Pairs: 25_000_001, Base: 100_000_000}, RewriteTriggerFraction, true, "passed 50% of the 50% of the table (100000000 bytes)"},
		// The floor under which the share rule never applies, at both fractions.
		{"share, under the floor", ChainSize{Pairs: noFloor - 1, Base: 1}, RewriteTriggerFraction, false, ""},
		{"share, at the floor", ChainSize{Pairs: noFloor, Base: 1}, RewriteTriggerFraction, true, "of the table"},
		{"empty chain, empty base", ChainSize{}, 1, false, ""},
		// The upserts line is asked first, as the refresh asks it.
		{"both, line named", ChainSize{Upserts: line + 1, Pairs: huge, Base: 1, UpsertsLine: line}, 1, true, "the most a refresh leaves"},
	}
	for _, c := range cases {
		got := RewriteDue(c.s, c.fraction)
		if (got != "") != c.due || !strings.Contains(got, c.want) {
			t.Errorf("%s: RewriteDue = %q, want due=%v naming %q", c.name, got, c.due, c.want)
		}
	}
}

// A fraction outside (0, 1] is taken as 1: never "every chain is due", and
// never later than the refresh.
func TestRewriteDue_fractionOutOfRange_3681(t *testing.T) {
	s := ChainSize{Upserts: 80, Pairs: 80, Base: 1 << 50, UpsertsLine: 100}
	for _, f := range []float64{0, -0.5, math.NaN(), math.Inf(1), 1.5} {
		if got := RewriteDue(s, f); got != "" {
			t.Errorf("fraction %v: %q, want the refresh's line (not due at 80 of 100)", f, got)
		}
		if got, want := RewriteDue(ChainSize{Upserts: 101, Pairs: 101, Base: 1 << 50, UpsertsLine: 100}, f), RewriteDue(ChainSize{Upserts: 101, Pairs: 101, Base: 1 << 50, UpsertsLine: 100}, 1); got != want {
			t.Errorf("fraction %v: %q, want the refresh's own reason %q", f, got, want)
		}
	}
	if RewriteDue(s, 0.7) == "" {
		t.Error("control: 80 of 100 is due at 0.7")
	}
}

// The refresh's size rules are RewriteDue at 1 over the same chain: the
// reason chainCompactReason gives, past its hard reasons, is RewriteDue's,
// word for word, across both rules and their edges.
func TestChainCompactReason_isRewriteDueAtOne_3681(t *testing.T) {
	at := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	for _, ups := range []int64{0, 1 << 20, 100<<20 - 1, 100 << 20, 100<<20 + 1} {
		for _, pairs := range []int64{0, tableDeltaMinCompactBytes - 1, tableDeltaMinCompactBytes, 50 << 20, 50<<20 + 1, 200 << 20} {
			for _, line := range []int64{0, 100 << 20} {
				prev := &tableDelta{Meta: baseline.DumpMetadata{DeltaChainStart: at, DeltaSeq: 1}, ChainUpsertsSize: ups, PairSize: pairs}
				got := chainCompactReason(prev, 100<<20, nil, at, true, "", time.Time{}, time.Time{}, line)
				want := RewriteDue(ChainSize{Upserts: ups, Pairs: pairs, Base: 100 << 20, UpsertsLine: line}, 1)
				if got != want {
					t.Errorf("upserts %d pairs %d line %d: refresh %q, RewriteDue %q", ups, pairs, line, got, want)
				}
			}
		}
	}
	// One past the line, against the text the refresh has always written.
	prev := &tableDelta{Meta: baseline.DumpMetadata{DeltaChainStart: at, DeltaSeq: 1}, ChainUpsertsSize: 100<<20 + 1}
	if got := chainCompactReason(prev, 1<<40, nil, at, true, "", time.Time{}, time.Time{}, 100<<20); got != "the changes beside the table (101 MB) passed 100 MB, the most a refresh leaves beside a table for SQL on the copy" {
		t.Errorf("refresh's line reason changed: %q", got)
	}
}

// planOver plans the zoo chain of stageZooChain (pairs at t0+1m and t0+2m).
func planOver(t *testing.T, base string, in RewritePlanInput) (*RewritePlan, error) {
	t.Helper()
	in.Schema, in.Table, in.BasePath, in.PKCols = "mydb", "orders", base, pkColsIntID()
	return PlanRewrite(context.Background(), in)
}

// The plan says whether the chain is due at RewriteTriggerFraction, with the
// line the refresh would choose: the ordinary line, the resolved pair's line
// (only when it is above the ordinary one and ChainResolved says so), and
// the share rule.
func TestPlanRewrite_due_3681(t *testing.T) {
	noCompaction(t)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, t.TempDir(), t0, nil)
	at := t0.Add(5 * time.Minute)
	probe, err := planOver(t, base, RewritePlanInput{At: at})
	if err != nil {
		t.Fatal(err)
	}
	if probe.Due != "" || probe.UpsertsLine != 0 || probe.LineResolved {
		t.Fatalf("no lines: Due %q line %d resolved %v, want nothing", probe.Due, probe.UpsertsLine, probe.LineResolved)
	}
	u := probe.delta.ChainUpsertsSize
	if u < 10 {
		t.Fatalf("fixture: the chain's upserts are %d bytes", u)
	}
	// The ordinary line: due once the upserts pass RewriteTriggerFraction of it, while the
	// refresh itself (1.0) is not yet past it.
	early := int64(float64(u)/RewriteTriggerFraction) - 1 // fraction × early < u <= early
	late := int64(math.Ceil(float64(u)/RewriteTriggerFraction)) + 1
	p, err := planOver(t, base, RewritePlanInput{At: at, MaxChainUpserts: early})
	if err != nil {
		t.Fatal(err)
	}
	if p.Due == "" || !strings.Contains(p.Due, "50%") || p.UpsertsLine != early || p.LineResolved {
		t.Errorf("past the fraction of the line: Due %q line %d resolved %v", p.Due, p.UpsertsLine, p.LineResolved)
	}
	if r := RewriteDue(ChainSize{Upserts: u, Pairs: p.delta.PairSize, Base: p.BaseSize, UpsertsLine: early}, 1); r != "" {
		t.Errorf("fixture: the refresh would already rewrite: %q", r)
	}
	if p, err := planOver(t, base, RewritePlanInput{At: at, MaxChainUpserts: late}); err != nil || p.Due != "" {
		t.Errorf("under the fraction of the line: Due %q err %v", p.Due, err)
	}

	// The resolved pair's line replaces it when ChainResolved answers for the
	// chain and the line is above the ordinary one.
	var asked []string
	resolvedYes := func(bp string, c *baseline.TableDeltaChain) bool {
		asked = append(asked, bp)
		return c != nil && len(c.Files) == 2
	}
	p, err = planOver(t, base, RewritePlanInput{At: at, MaxChainUpserts: early, MaxResolvedChainUpserts: late, ChainResolved: resolvedYes})
	if err != nil {
		t.Fatal(err)
	}
	if p.Due != "" || p.UpsertsLine != late || !p.LineResolved || len(asked) != 1 || asked[0] != base {
		t.Errorf("resolved line: Due %q line %d resolved %v asked %v", p.Due, p.UpsertsLine, p.LineResolved, asked)
	}
	// Past the fraction of the resolved line too.
	p, err = planOver(t, base, RewritePlanInput{At: at, MaxChainUpserts: early / 2, MaxResolvedChainUpserts: early, ChainResolved: resolvedYes})
	if err != nil || p.Due == "" || p.UpsertsLine != early || !p.LineResolved {
		t.Errorf("past the fraction of the resolved line: Due %q line %d resolved %v err %v", p.Due, p.UpsertsLine, p.LineResolved, err)
	}
	for name, in := range map[string]RewritePlanInput{
		"ChainResolved says no": {MaxChainUpserts: early, MaxResolvedChainUpserts: late, ChainResolved: func(string, *baseline.TableDeltaChain) bool { return false }},
		"no ChainResolved":      {MaxChainUpserts: early, MaxResolvedChainUpserts: late},
		"resolved line not above": {MaxChainUpserts: early, MaxResolvedChainUpserts: early,
			ChainResolved: func(string, *baseline.TableDeltaChain) bool { return true }},
	} {
		in.At = at
		p, err := planOver(t, base, in)
		if err != nil || p.Due == "" || p.UpsertsLine != early || p.LineResolved {
			t.Errorf("%s: the ordinary line applies: Due %q line %d resolved %v err %v", name, p.Due, p.UpsertsLine, p.LineResolved, err)
		}
	}

	// The share rule, with no upserts line: due once the chain passes the fraction of
	// the share, while the refresh's share is not yet passed.
	noSizeFloor(t)
	pairs, bsize := float64(probe.delta.PairSize), float64(probe.BaseSize)
	prevFrac := tableDeltaMaxFraction
	t.Cleanup(func() { tableDeltaMaxFraction = prevFrac })
	tableDeltaMaxFraction = pairs / (0.85 * bsize) // fraction × share < pairs < share
	if p, err := planOver(t, base, RewritePlanInput{At: at}); err != nil || !strings.Contains(p.Due, "of the table") {
		t.Errorf("past the fraction of the share: Due %q err %v", p.Due, err)
	} else if r := RewriteDue(ChainSize{Pairs: p.delta.PairSize, Base: p.BaseSize}, 1); r != "" {
		t.Errorf("fixture: the refresh would already rewrite: %q", r)
	}
	tableDeltaMaxFraction = pairs / (0.4 * bsize) // pairs < fraction × share
	if p, err := planOver(t, base, RewritePlanInput{At: at}); err != nil || p.Due != "" {
		t.Errorf("under the fraction of the share: Due %q err %v", p.Due, err)
	}
}

// The base floor: a base of exactly RewriteMinBase is planned, one byte
// under it is refused.
func TestPlanRewrite_baseFloor_3681(t *testing.T) {
	noCompaction(t)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, t.TempDir(), t0, nil)
	fi, err := os.Stat(base)
	if err != nil {
		t.Fatal(err)
	}
	prev := RewriteMinBase
	t.Cleanup(func() { RewriteMinBase = prev })
	if shippedRewriteMinBase != 512<<20 {
		t.Errorf("RewriteMinBase ships as %d, want 512 MiB", shippedRewriteMinBase)
	}
	at := t0.Add(5 * time.Minute)
	RewriteMinBase = fi.Size()
	if _, err := planOver(t, base, RewritePlanInput{At: at}); err != nil {
		t.Errorf("a base exactly at the floor: %v", err)
	}
	RewriteMinBase = fi.Size() + 1
	_, err = planOver(t, base, RewritePlanInput{At: at})
	if !errors.Is(err, ErrRewriteRefused) || !strings.Contains(err.Error(), "under the") {
		t.Errorf("a base one byte under the floor: %v, want a refusal", err)
	}
	t.Logf("floor refusal: %v", err)
}

// A newest pair older than the lag bound at At is refused: the stage would
// be too old to adopt before it is made. Exactly at the bound is planned;
// a pair after At is not refused here (the adoption refuses that). MaxLag
// zero is the default bound.
func TestPlanRewrite_lag_3681(t *testing.T) {
	noCompaction(t)
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := stageZooChain(t, t.TempDir(), t0, nil)
	pairN := t0.Add(2 * time.Minute)
	refused := func(name string, err error) {
		t.Helper()
		if !errors.Is(err, ErrRewriteRefused) || !strings.Contains(err.Error(), "adopted only within") {
			t.Errorf("%s: %v, want a lag refusal", name, err)
		}
		t.Logf("%s: %v", name, err)
	}
	planned := func(name string, err error) {
		t.Helper()
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	_, err := planOver(t, base, RewritePlanInput{At: pairN.Add(DefaultRewriteMaxLag)})
	planned("default bound, exactly at", err)
	_, err = planOver(t, base, RewritePlanInput{At: pairN.Add(DefaultRewriteMaxLag + time.Second)})
	refused("default bound, a second past", err)
	_, err = planOver(t, base, RewritePlanInput{At: pairN.Add(time.Minute), MaxLag: time.Minute})
	planned("MaxLag 1m, exactly at", err)
	_, err = planOver(t, base, RewritePlanInput{At: pairN.Add(time.Minute + time.Second), MaxLag: time.Minute})
	refused("MaxLag 1m, a second past", err)
	_, err = planOver(t, base, RewritePlanInput{At: pairN.Add(time.Hour), MaxLag: 2 * time.Hour})
	planned("MaxLag 2h, an hour after", err)
	_, err = planOver(t, base, RewritePlanInput{At: pairN.Add(-time.Minute)})
	planned("At before the pair", err)
	// Zero takes the default from the one var the adoption reads too.
	prevLag := rewriteMaxLag
	t.Cleanup(func() { rewriteMaxLag = prevLag })
	rewriteMaxLag = time.Minute
	_, err = planOver(t, base, RewritePlanInput{At: pairN.Add(2 * time.Minute)})
	refused("MaxLag zero follows the default", err)
}

// FullTableConfig.RewriteMaxLag is the bound the adoption applies; zero is
// the default.
func TestCheckStage_rewriteMaxLagConfig_3681(t *testing.T) {
	r, stage := adoptFixture(t) // the stage's pair is at min 2
	base := filepath.Join(r.root, SnapshotDirName(r.min(3)), "mydb", "orders.parquet")
	bmeta, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	prev, err := readTableDelta(context.Background(), base, bmeta)
	if err != nil || prev == nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(base)
	if err != nil {
		t.Fatal(err)
	}
	start, seq, ok := parseStageDirName(filepath.Base(stage))
	if !ok {
		t.Fatal("fixture: the stage's name does not parse")
	}
	st := stageEntry{dir: stage, start: start, seq: seq}
	check := func(cfg FullTableConfig) (bool, string) {
		a, why, _ := checkStage(context.Background(), cfg, "mydb", "orders", st, bmeta, fi, prev)
		return a != nil, why
	}
	at := r.min(4) // two minutes after the stage's pair
	if ok, why := check(FullTableConfig{At: at, RewriteMaxLag: 2 * time.Minute}); !ok {
		t.Errorf("bound 2m, exactly at: refused: %s", why)
	}
	if ok, why := check(FullTableConfig{At: at, RewriteMaxLag: 2*time.Minute - time.Second}); ok || !strings.Contains(why, "at most 1m59s") {
		t.Errorf("bound 1m59s: adopted=%v why=%q", ok, why)
	}
	if ok, why := check(FullTableConfig{At: at}); !ok {
		t.Errorf("zero is the default 15m: refused: %s", why)
	}
	prevLag := rewriteMaxLag
	t.Cleanup(func() { rewriteMaxLag = prevLag })
	rewriteMaxLag = time.Minute
	if ok, why := check(FullTableConfig{At: at}); ok || !strings.Contains(why, "at most 1m0s") {
		t.Errorf("zero follows the default var: adopted=%v why=%q", ok, why)
	}
	if ok, why := check(FullTableConfig{At: at, RewriteMaxLag: time.Hour}); !ok {
		t.Errorf("the config wins over the default: refused: %s", why)
	}
}

// The predicate both the plan and the adoption ask about the full read, on
// its edges: a dump's base and a pair with no cut id at the read's own
// binlog position and mark.
func TestPairAtFullRead_edges_3681(t *testing.T) {
	base := baseline.DumpMetadata{Producer: baseline.ProducerDump, BinlogFile: "binlog.000007", BinlogPos: 4, EventMark: "m"}
	pair := baseline.DumpMetadata{BinlogFile: "binlog.000007", BinlogPos: 4, EventMark: "m", DeltaSeq: 3, SnapshotTimestamp: time.Now()}
	if !pairAtFullRead(base, pair) {
		t.Fatal("a pair at the read's own place")
	}
	for name, mut := range map[string]func(b, p *baseline.DumpMetadata){
		"not a dump":       func(b, _ *baseline.DumpMetadata) { b.Producer = "" },
		"a cut id":         func(_, p *baseline.DumpMetadata) { p.CutEventID = 1 },
		"another file":     func(_, p *baseline.DumpMetadata) { p.BinlogFile = "binlog.000008" },
		"another position": func(_, p *baseline.DumpMetadata) { p.BinlogPos = 5 },
		"another mark":     func(_, p *baseline.DumpMetadata) { p.EventMark = "n" },
	} {
		b, p := base, pair
		mut(&b, &p)
		if pairAtFullRead(b, p) {
			t.Errorf("%s: still at the read", name)
		}
	}
}

// The texts RewriteDue writes, on sizes of a real table, for the log and
// the job's report: printed with -v.
func TestRewriteDue_texts_3681(t *testing.T) {
	for _, c := range []struct {
		s ChainSize
		f float64
	}{
		{ChainSize{Upserts: 800 << 20, Pairs: 900 << 20, Base: 40 << 30, UpsertsLine: 1 << 30}, RewriteTriggerFraction},
		{ChainSize{Upserts: 800 << 20, Pairs: 900 << 20, Base: 40 << 30, UpsertsLine: 1 << 30}, 1},
		{ChainSize{Upserts: 1100 << 20, Pairs: 1200 << 20, Base: 40 << 30, UpsertsLine: 1 << 30}, 1},
		{ChainSize{Upserts: 1 << 30, Pairs: 3 << 30, Base: 8 << 30, UpsertsLine: 0}, RewriteTriggerFraction},
		{ChainSize{Upserts: 1 << 30, Pairs: 3 << 30, Base: 8 << 30, UpsertsLine: 0}, 1},
	} {
		t.Logf("fraction %.1f, %+v: %q", c.f, c.s, RewriteDue(c.s, c.f))
	}
}
