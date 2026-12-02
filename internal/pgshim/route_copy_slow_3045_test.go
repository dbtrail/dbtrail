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

// copySlowSession is a connection of a server whose sides are sides.
func copySlowSession(sides *CostSides, logger *slog.Logger) *session {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &session{bound: &Binding{Forward: &Forward{Sides: sides}}, logger: logger}
}

// answerOnCopy decides q at pl on s and, when it goes to the copy, settles it
// as answered there in took. It reports whether it went to the copy.
func answerOnCopy(t *testing.T, s *session, pl pgPlan, q string, d routeDecision, took time.Duration, failed bool) bool {
	t.Helper()
	toCopy, _, _ := s.bandedToCopy(DefaultCostPolicy(), pl, q, false)
	if toCopy {
		s.settleCostSide(q, d, took, failed)
	}
	return toCopy
}

// A shape the copy was chosen for within the band goes to the source once
// costCopySlowRun of the copy's answers in a row took longer than
// costCopySlow (#3045); fewer, a run broken by an answer in time, a plan
// past the band's top, or answers that were not the copy's own, do not.
func TestSettleCostSide_3045_copySlow(t *testing.T) {
	const q = "SELECT n FROM near WHERE k = 1"
	answered := routeDecision{RouteCopy, ReasonAnswersTheSame}
	slow, fast := 20*time.Second, 2*time.Second
	run := func(n int, took time.Duration) []time.Duration {
		out := make([]time.Duration, n)
		for i := range out {
			out[i] = took
		}
		return out
	}
	for _, tc := range []struct {
		name   string
		pl     pgPlan
		d      routeDecision
		times  []time.Duration
		failed bool
		// toSource: the next statement of the shape goes to the source.
		toSource bool
	}{
		{"near, a run of slow answers", pgPlan{cost: 52000}, answered, run(costCopySlowRun, slow), false, true},
		{"just over the threshold", pgPlan{cost: 50000}, answered, run(costCopySlowRun, slow), false, true},
		{"just under the band's top", pgPlan{cost: 54999}, answered, run(costCopySlowRun, slow), false, true},
		{"near, one short of a run", pgPlan{cost: 52000}, answered, run(costCopySlowRun-1, slow), false, false},
		{"near, a single slow answer", pgPlan{cost: 52000}, answered, run(1, slow), false, false},
		{"near, a run broken by an answer in time", pgPlan{cost: 52000}, answered,
			append(append(run(costCopySlowRun-1, slow), fast), run(costCopySlowRun-1, slow)...), false, false},
		{"near, answers in time", pgPlan{cost: 52000}, answered, run(20, fast), false, false},
		{"near, exactly at the slow mark", pgPlan{cost: 52000}, answered, run(costCopySlowRun, 10*time.Second), false, false},
		{"near, just past the slow mark", pgPlan{cost: 52000}, answered, run(costCopySlowRun, 10*time.Second+time.Millisecond), false, true},
		{"near, the slowest answers where the copy was the better side", pgPlan{cost: 52000}, answered,
			[]time.Duration{17 * time.Second, 10170 * time.Millisecond, fast, 16 * time.Second, 11 * time.Second, fast, 12 * time.Second}, false, false},
		{"at the band's top", pgPlan{cost: 55000}, answered, run(costCopySlowRun, slow), false, false},
		{"a report", pgPlan{cost: 98367}, answered, run(costCopySlowRun, slow), false, false},
		{"near, slow but failed", pgPlan{cost: 52000}, answered, run(costCopySlowRun, slow), true, false},
		{"near, slow, answered by the source instead", pgPlan{cost: 52000}, routeDecision{RouteSource, ReasonCopyTooOld}, run(costCopySlowRun, slow), false, false},
		{"near, slow, the copy for another reason", pgPlan{cost: 52000}, routeDecision{RouteCopy, ReasonSourceUnreachable}, run(costCopySlowRun, slow), false, false},
		{"a scan near its rows", pgPlan{cost: 10, maxSeqScanRows: 1050000}, answered, run(costCopySlowRun, slow), false, true},
		{"a scan past the band", pgPlan{cost: 10, maxSeqScanRows: 1100000}, answered, run(costCopySlowRun, slow), false, false},
		{"near by cost, a scan past the band", pgPlan{cost: 52000, maxSeqScanRows: 2e6}, answered, run(costCopySlowRun, slow), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := copySlowSession(&CostSides{}, nil)
			for i, took := range tc.times {
				if !answerOnCopy(t, s, tc.pl, q, tc.d, took, tc.failed) {
					t.Fatalf("statement %d went to the source before the answers were in", i)
				}
				if s.pendingSide != nil {
					t.Fatal("the pending side was not cleared")
				}
			}
			toCopy, slow, why := s.bandedToCopy(DefaultCostPolicy(), tc.pl, q, false)
			if toCopy == tc.toSource || slow != tc.toSource {
				t.Errorf("next statement: to the copy %v, slow %v (%s); want to the source: %v", toCopy, slow, why, tc.toSource)
			}
			if tc.toSource && !strings.Contains(why, "in a row of the copy") {
				t.Errorf("why does not say the copy was slow: %s", why)
			}
		})
	}
}

// Found slow, a shape goes to the source while its plan stays within the
// band, for costCopySlowFor; then the copy is tried again, the side the band
// holds it on being the copy's still. A plan past the band's top is the
// copy's meanwhile. A prepared statement's plan without values, and another
// shape, are not moved.
func TestSettleCostSide_3045_lapses(t *testing.T) {
	was := costCopySlowFor
	costCopySlowFor = 200 * time.Millisecond
	t.Cleanup(func() { costCopySlowFor = was })
	s := copySlowSession(&CostSides{}, nil)
	pol := DefaultCostPolicy()
	const q = "SELECT n FROM near WHERE k = 1"
	answered := routeDecision{RouteCopy, ReasonAnswersTheSame}
	for range costCopySlowRun {
		answerOnCopy(t, s, pgPlan{cost: 52000}, q, answered, 20*time.Second, false)
	}
	for i, c := range []float64{52000, 54999, 48000, 45000} {
		if toCopy, slow, why := s.bandedToCopy(pol, pgPlan{cost: c}, q, false); toCopy || !slow {
			t.Errorf("statement %d at %.0f: to the copy %v, slow %v (%s)", i, c, toCopy, slow, why)
		}
	}
	if toCopy, _, _ := s.bandedToCopy(pol, pgPlan{cost: 55000}, q, false); !toCopy {
		t.Error("a plan at the band's top was sent to the source")
	}
	s.pendingSide = nil
	if toCopy, _, _ := s.bandedToCopy(pol, pgPlan{cost: 52000}, q, true); !toCopy {
		t.Error("the prepared statement's own shape was moved by the simple query's answers")
	}
	s.pendingSide = nil
	if toCopy, _, _ := s.bandedToCopy(pol, pgPlan{cost: 52000}, "SELECT m FROM other WHERE k = 1", false); !toCopy {
		t.Error("another shape was moved")
	}
	s.pendingSide = nil
	time.Sleep(costCopySlowFor + 50*time.Millisecond)
	for i, c := range []float64{52000, 48000} {
		toCopy, slow, why := s.bandedToCopy(pol, pgPlan{cost: c}, q, false)
		if !toCopy || slow {
			t.Errorf("after the mark lapsed, statement %d at %.0f: to the copy %v, slow %v (%s)", i, c, toCopy, slow, why)
		}
		s.pendingSide = nil
	}
	// Tried again: one slow answer does not send it back at once.
	answerOnCopy(t, s, pgPlan{cost: 52000}, q, answered, 20*time.Second, false)
	if toCopy, _, _ := s.bandedToCopy(pol, pgPlan{cost: 52000}, q, false); !toCopy {
		t.Error("a single slow answer after the mark lapsed sent the shape back to the source")
	}
}

// Statements of one shape decided for the copy together: a run of slow
// answers is settled first, then the ones in time that were already running
// there. The shape stays on the source, and that is said once, however many
// slow answers come back.
func TestSettleCostSide_3045_slowThenInTime(t *testing.T) {
	sides := &CostSides{}
	var logs strings.Builder
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	pol := DefaultCostPolicy()
	const q = "SELECT n FROM near WHERE k = 1"
	answered := routeDecision{RouteCopy, ReasonAnswersTheSame}
	conns := make([]*session, 3*costCopySlowRun)
	for i := range conns {
		conns[i] = copySlowSession(sides, logger)
		if toCopy, _, why := conns[i].bandedToCopy(pol, pgPlan{cost: 52000}, q, false); !toCopy {
			t.Fatalf("connection %d went to the source: %s", i, why)
		}
	}
	for _, s := range conns[:2*costCopySlowRun] {
		s.settleCostSide(q, answered, 20*time.Second, false)
	}
	for _, s := range conns[2*costCopySlowRun:] {
		s.settleCostSide(q, answered, time.Second, false)
	}
	if toCopy, slow, why := conns[0].bandedToCopy(pol, pgPlan{cost: 52000}, q, false); toCopy || !slow {
		t.Errorf("after a run of slow answers and %d in time: to the copy %v, slow %v (%s)", costCopySlowRun, toCopy, slow, why)
	}
	if n := strings.Count(logs.String(), "slow on the copy"); n != 1 {
		t.Errorf("said %d times that the shape was slow on the copy, want once:\n%s", n, logs.String())
	}
	if got := sides.last(conns[0].costVerdictKey(q)); got != RouteCopy {
		t.Errorf("the side the band holds the shape on is %q, want the copy's", got)
	}
}

// Through the port: a copy slower than costCopySlow for a shape near the
// threshold sends that shape's statements to the source once a run of them
// was slow, on any connection of the server, counted as copy_slow; a copy
// in time keeps them.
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
	copied := costOutcome{"7", "", RouteCopy, ReasonAnswersTheSame}
	sourced := costOutcome{"42", "", RouteSource, ReasonCopySlow}
	var costs []int
	var onCopy []costOutcome
	for range costCopySlowRun {
		costs = append(costs, 52000)
		onCopy = append(onCopy, copied)
	}
	for _, tc := range []struct {
		name  string
		delay time.Duration
		costs []int
		want  []costOutcome
	}{
		{"slow", 150 * time.Millisecond, append(append([]int{}, costs...), 52000, 54000, 48000, 56000),
			append(append([]costOutcome{}, onCopy...), sourced, sourced, sourced, copied)},
		{"in time", 0, append(append([]int{}, costs...), 52000, 54000, 48000),
			append(append([]costOutcome{}, onCopy...), copied, copied, copied)},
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
				if got := costSimple(ctx, conn, l, at(c)); got != tc.want[i] {
					t.Errorf("statement %d (cost %d): %+v, want %+v", i, c, got, tc.want[i])
				}
				conn.Close(ctx)
			}
		})
	}
}

// Many connections answered on the copy at once, in time and slow
// interleaved: the server's sides are written under their lock (run with
// -race), and the run the slow ones make sends the shape to the source.
// (The other order, a run first and answers in time after it, is
// TestSettleCostSide_3045_slowThenInTime.)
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
		// Keys ending in 0 are slow; the rest answer at once.
		if strings.Contains(st, "near") && strings.HasSuffix(strings.TrimSpace(st), "0") {
			time.Sleep(150 * time.Millisecond)
		}
		return nil
	}}
	var wg sync.WaitGroup
	for i := range 4 * costCopySlowRun {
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
	if got := costSimple(ctx, conn, l, "SELECT n FROM near WHERE k = 1"); got.side != RouteSource || got.reason != ReasonCopySlow {
		t.Errorf("after a run of slow answers of the copy: %+v, want the source for copy_slow", got)
	}
}

func TestCostSides_copyAnswered(t *testing.T) {
	var c CostSides
	now := time.Now()
	for i := range costCopySlowRun - 1 {
		if c.copyAnswered("k", true, now) {
			t.Fatalf("marked after %d slow answers", i+1)
		}
	}
	if !c.copyAnswered("k", true, now) || !c.slowSince("k").Equal(now) {
		t.Fatal("a run of slow answers did not mark the shape")
	}
	for range costCopySlowRun {
		if c.copyAnswered("k", true, now.Add(time.Second)) {
			t.Error("a run while the mark holds was said again")
		}
	}
	c.copyAnswered("k", false, now)
	if c.slowSince("k").IsZero() || c.last("k") != RouteCopy {
		t.Error("an answer in time undid the mark, or the side is not the copy's")
	}
	var nilSides *CostSides
	if nilSides.copyAnswered("k", true, now) || !nilSides.slowSince("k").IsZero() {
		t.Error("nil remembered")
	}
}
