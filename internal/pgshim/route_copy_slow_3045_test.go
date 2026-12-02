package pgshim

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"
)

// A shape the copy was chosen for within the band is kept on the source once
// the copy took longer than costCopySlow for it (#3045); a plan past the
// band's top stays the copy's, slow or not.
func TestSettleCostSide_3045_copySlow(t *testing.T) {
	const q = "SELECT n FROM near WHERE k = 1"
	answered := routeDecision{RouteCopy, ReasonAnswersTheSame}
	slow, fast := 20*time.Second, 2*time.Second
	for _, tc := range []struct {
		name   string
		pl     pgPlan
		d      routeDecision
		took   time.Duration
		failed bool
		// want is the side the shape is remembered on afterwards.
		want string
	}{
		{"near and slow", pgPlan{cost: 52000}, answered, slow, false, RouteSource},
		{"just over the threshold, slow", pgPlan{cost: 50000}, answered, slow, false, RouteSource},
		{"just under the band's top, slow", pgPlan{cost: 54999}, answered, slow, false, RouteSource},
		{"near and in time", pgPlan{cost: 52000}, answered, fast, false, RouteCopy},
		{"near, exactly at the slow mark", pgPlan{cost: 52000}, answered, 10 * time.Second, false, RouteCopy},
		{"near, just past the slow mark", pgPlan{cost: 52000}, answered, 10*time.Second + time.Millisecond, false, RouteSource},
		{"near, the slowest where the copy was the better side", pgPlan{cost: 52000}, answered, 7300 * time.Millisecond, false, RouteCopy},
		{"at the band's top, slow", pgPlan{cost: 55000}, answered, slow, false, RouteCopy},
		{"a report, slow", pgPlan{cost: 98367}, answered, slow, false, RouteCopy},
		{"near and slow, but failed", pgPlan{cost: 52000}, answered, slow, true, ""},
		{"near and slow, answered by the source instead", pgPlan{cost: 52000}, routeDecision{RouteSource, "copy_too_old"}, slow, false, ""},
		{"near and slow, the copy for another reason", pgPlan{cost: 52000}, routeDecision{RouteCopy, ReasonSourceUnreachable}, slow, false, ""},
		{"a scan near its rows, slow", pgPlan{cost: 10, maxSeqScanRows: 1050000}, answered, slow, false, RouteSource},
		{"a scan past the band, slow", pgPlan{cost: 10, maxSeqScanRows: 1100000}, answered, slow, false, RouteCopy},
		{"near by cost, a scan past the band, slow", pgPlan{cost: 52000, maxSeqScanRows: 2e6}, answered, slow, false, RouteCopy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sides := &CostSides{}
			s := &session{bound: &Binding{Forward: &Forward{Sides: sides}}, logger: slog.New(slog.DiscardHandler)}
			pol := DefaultCostPolicy()
			if got, why := s.bandedToCopy(pol, tc.pl, q, false); !got {
				t.Fatalf("a new shape at %+v went to the source: %s", tc.pl, why)
			}
			s.settleCostSide(q, tc.d, tc.took, tc.failed)
			if got := sides.last(s.costVerdictKey(q)); got != tc.want {
				t.Errorf("remembered on %q, want %q", got, tc.want)
			}
			if s.pendingSide != nil {
				t.Error("the pending side was not cleared")
			}
		})
	}
}

// Once kept on the source for the copy's time, the shape stays there while
// its plan moves within the band, and goes back to the copy only past the
// band's top. A prepared statement's plan without values, and another
// shape, are not moved by it.
func TestSettleCostSide_3045_keptUntilPastTheBand(t *testing.T) {
	sides := &CostSides{}
	s := &session{bound: &Binding{Forward: &Forward{Sides: sides}}, logger: slog.New(slog.DiscardHandler)}
	pol := DefaultCostPolicy()
	const q = "SELECT n FROM near WHERE k = 1"
	answered := routeDecision{RouteCopy, ReasonAnswersTheSame}
	s.bandedToCopy(pol, pgPlan{cost: 52000}, q, false)
	s.settleCostSide(q, answered, 20*time.Second, false)
	for i, c := range []float64{52000, 54999, 48000, 46000, 50500} {
		if got, why := s.bandedToCopy(pol, pgPlan{cost: c}, q, false); got {
			t.Errorf("statement %d at %.0f went back to the copy: %s", i, c, why)
		}
	}
	if got, _ := s.bandedToCopy(pol, pgPlan{cost: 52000}, q, true); !got {
		t.Error("the prepared statement's own side was moved by the simple query's time")
	}
	s.pendingSide = nil
	if got, _ := s.bandedToCopy(pol, pgPlan{cost: 52000}, "SELECT m FROM other WHERE k = 1", false); !got {
		t.Error("another shape was moved")
	}
	s.pendingSide = nil
	if got, _ := s.bandedToCopy(pol, pgPlan{cost: 55000}, q, false); !got {
		t.Error("a plan at the band's top was held on the source")
	}
}

// Through the port: a copy slower than costCopySlow for a shape near the
// threshold sends that shape's next statements to the source, on any
// connection of the server; a copy in time keeps them.
func TestRouteByCost_3045_slowCopy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	was := costCopySlow
	costCopySlow = 50 * time.Millisecond
	t.Cleanup(func() { costCopySlow = was })
	plans := maps.Clone(costPlans)
	for _, c := range []int{48000, 52000, 54000, 56000} {
		plans[fmt.Sprintf("k = %d", c)] = plan(fmt.Sprintf(`{"Node Type": "Index Scan", "Total Cost": %d, "Plan Rows": 10}`, c))
	}
	at := func(c int) string { return fmt.Sprintf("SELECT n FROM near WHERE k = %d", c) }
	src := startFakeSource(t, plans)
	for _, tc := range []struct {
		name  string
		delay time.Duration
		costs []int
		want  []string
	}{
		{"slow", 150 * time.Millisecond, []int{52000, 52000, 54000, 48000, 52000, 56000},
			[]string{RouteCopy, RouteSource, RouteSource, RouteSource, RouteSource, RouteCopy}},
		{"in time", 0, []int{52000, 52000, 54000, 48000},
			[]string{RouteCopy, RouteCopy, RouteCopy, RouteCopy}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := &costLogin{src: src, sides: &CostSides{}, copyErr: func(st string) error {
				if strings.Contains(st, "near") {
					time.Sleep(tc.delay)
				}
				return nil
			}}
			for i, c := range tc.costs {
				conn := costPortConn(t, ctx, l)
				got := costSimple(ctx, conn, l, at(c))
				if got.code != "" || got.side != tc.want[i] {
					t.Errorf("statement %d (cost %d): %+v, want the %s", i, c, got, tc.want[i])
				}
				conn.Close(ctx)
			}
		})
	}
}

// Many connections settling one shape at once, some slow and some in time:
// the server's sides are written under their lock (run with -race), and
// once every slow one is settled last the shape is the source's.
func TestRouteByCost_3045_slowCopyConcurrent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	was := costCopySlow
	costCopySlow = 50 * time.Millisecond
	t.Cleanup(func() { costCopySlow = was })
	plans := maps.Clone(costPlans)
	plans["k = "] = plan(`{"Node Type": "Index Scan", "Total Cost": 52000, "Plan Rows": 10}`)
	src := startFakeSource(t, plans)
	l := &costLogin{src: src, sides: &CostSides{}, copyErr: func(st string) error {
		// Even keys are in time, odd ones slow: the slow ones finish last.
		if strings.Contains(st, "near") && !strings.HasSuffix(strings.TrimSpace(st), "0") {
			time.Sleep(150 * time.Millisecond)
		}
		return nil
	}}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn := costPortConn(t, ctx, l)
			defer conn.Close(ctx)
			if _, err := conn.Exec(ctx, fmt.Sprintf("SELECT n FROM near WHERE k = %d", 10+i*5)).ReadAll(); err != nil {
				t.Errorf("statement %d: %v", i, err)
			}
		}()
	}
	wg.Wait()
	conn := costPortConn(t, ctx, l)
	defer conn.Close(ctx)
	if got := costSimple(ctx, conn, l, "SELECT n FROM near WHERE k = 1"); got.side != RouteSource {
		t.Errorf("after slow answers of the copy: %+v, want the source", got)
	}
}

// Statements of one shape decided for the copy together: the slow one is
// settled first, then the ones in time that were already running there.
// The shape stays on the source, and that is said once, however many slow
// answers come back.
func TestSettleCostSide_3045_slowThenInTime(t *testing.T) {
	sides := &CostSides{}
	var logs strings.Builder
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	pol := DefaultCostPolicy()
	const q = "SELECT n FROM near WHERE k = 1"
	answered := routeDecision{RouteCopy, ReasonAnswersTheSame}
	conns := make([]*session, 6)
	for i := range conns {
		conns[i] = &session{bound: &Binding{Forward: &Forward{Sides: sides}}, logger: logger}
		if got, why := conns[i].bandedToCopy(pol, pgPlan{cost: 52000}, q, false); !got {
			t.Fatalf("connection %d went to the source: %s", i, why)
		}
	}
	conns[0].settleCostSide(q, answered, 20*time.Second, false)
	conns[1].settleCostSide(q, answered, 30*time.Second, false)
	for _, s := range conns[2:] {
		s.settleCostSide(q, answered, time.Second, false)
	}
	if got := sides.last(conns[0].costVerdictKey(q)); got != RouteSource {
		t.Errorf("after a slow answer and %d in time: remembered on %q, want the source", len(conns)-2, got)
	}
	if n := strings.Count(logs.String(), "slow on the copy"); n != 1 {
		t.Errorf("said %d times that the shape was slow on the copy, want once:\n%s", n, logs.String())
	}
	// An answer in time still notes the copy when nothing moved the side.
	s := &session{bound: &Binding{Forward: &Forward{Sides: sides}}, logger: logger}
	const other = "SELECT m FROM other WHERE k = 1"
	s.bandedToCopy(pol, pgPlan{cost: 52000}, other, false)
	s.settleCostSide(other, answered, time.Second, false)
	if got := sides.last(s.costVerdictKey(other)); got != RouteCopy {
		t.Errorf("an answer in time was not noted: %q", got)
	}
}

func TestCostSides_noteIf(t *testing.T) {
	var c CostSides
	if !c.noteIf("k", "", RouteCopy) || c.last("k") != RouteCopy {
		t.Fatal("a new key was not noted")
	}
	if c.noteIf("k", "", RouteSource) || c.last("k") != RouteCopy {
		t.Error("noted over a side that had moved")
	}
	if was := c.note("k", RouteSource); was != RouteCopy {
		t.Errorf("note replaced %q, want the copy", was)
	}
	var nilSides *CostSides
	if nilSides.noteIf("k", "", RouteCopy) {
		t.Error("nil noted")
	}
}
