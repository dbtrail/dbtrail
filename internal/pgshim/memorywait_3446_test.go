package pgshim

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

func TestNoMemory_isNotABusyCopy_3446(t *testing.T) {
	err := error(&NoMemoryError{Waited: 5 * time.Second})
	perr := freeError(err, discardLogger())
	t.Logf("%s %s", perr.code, perr.msg)
	if perr.code != "53200" || !strings.Contains(perr.msg, "no memory available") || !strings.Contains(perr.msg, "5s") {
		t.Errorf("%+v", perr)
	}
	if busyReason(err) != "" || errors.Is(err, sqlsandbox.ErrBusy) {
		t.Error("read as a busy copy, which is refused and never sent to the source")
	}
	if copyRan(err) {
		t.Error("counted as run on the copy")
	}
	if !transientFallback(ReasonCopyNoMemory) {
		t.Error("it would keep a prepared statement on the source for good")
	}
	s := routeSession(true)
	if got := s.copyFailed(err, perr); got != perr || s.fallback != ReasonCopyNoMemory || s.busyRefused != "" {
		t.Errorf("to the source %q, refused %q, %+v", s.fallback, s.busyRefused, got)
	}
	// A block on the source, and no forwarding account: nowhere to go.
	for name, s := range map[string]*session{"no forwarding account": routeSession(false), "in a block": func() *session {
		s := routeSession(true)
		s.up = &upstream{inTx: true}
		return s
	}()} {
		if got := s.copyFailed(err, perr); got != perr || s.fallback != "" {
			t.Errorf("%s: to the source %q, %+v", name, s.fallback, got)
		}
	}
}

func TestMemoryWaitFor_3446(t *testing.T) {
	inBlock := routeSession(true)
	inBlock.up = &upstream{inTx: true}
	for _, tc := range []struct {
		name, text, reason string
		s                  *session
		wait, toSource     bool
	}{
		{"a report", "SELECT sum(n) FROM big", ReasonAnswersTheSame, nil, true, true},
		{"one sent for its cost alone", "select a from big order by a", ReasonHeavyOnCopy, nil, true, true},
		{"spaces, a comment and several lines", "  -- x\n  WITH q AS (SELECT n FROM big)\nSELECT * FROM q", ReasonAnswersTheSame, nil, true, true},
		{"parentheses", "(SELECT n FROM big) UNION (SELECT n FROM t)", ReasonAnswersTheSame, nil, true, true},
		{"no table", "SELECT 1", ReasonAnswersTheSame, nil, false, false},
		{"empty", "", ReasonAnswersTheSame, nil, false, false},
		{"a command of the copy's", "SHOW TABLES", ReasonCopyCommand, nil, false, false},
		{"not a query", "SUMMARIZE big", ReasonCopyCommand, nil, false, false},
		{"its source unreachable", "SELECT sum(n) FROM big", ReasonSourceUnreachable, nil, true, false},
		{"the capture account's gate", "SELECT sum(n) FROM big", ReasonCaptureGate, nil, true, false},
		{"a server that hides tables", "SELECT sum(n) FROM big", ReasonHiddenRules, nil, true, false},
		{"no forwarding account", "SELECT sum(n) FROM big", ReasonNoForwardAccount, routeSession(false), true, false},
		{"in a block", "SELECT sum(n) FROM big", ReasonAnswersTheSame, inBlock, true, false},
		{"no decision", "SELECT sum(n) FROM big", "", nil, true, false},
	} {
		s := tc.s
		if s == nil {
			s = routeSession(true)
		}
		s.copyReason = tc.reason
		if wait, to := s.memoryWaitFor(tc.text); wait != tc.wait || to != tc.toSource {
			t.Errorf("%s: wait %v, to the source %v; want %v, %v", tc.name, wait, to, tc.wait, tc.toSource)
		}
	}
}

// The port as clients reach it, over both protocols: the source answers
// (42) under copy_no_memory, and the statement is the copy's again (7) once
// there is memory, a prepared one included.
func TestNoMemory_theSourceAnswersForTheMoment_3446(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	src := startFakeSource(t, costPlans)
	sw := &busySwitch{}
	l := &costLogin{src: src, copyErr: sw.copyErr}
	c := costPortConn(t, ctx, l)
	none := &NoMemoryError{Waited: time.Second}
	report, reportArg := "SELECT sum(n) FROM big", "SELECT sum(n) FROM big WHERE n = $1"
	onSource := busyOutcome{"42", "", RouteSource, ReasonCopyNoMemory}
	if _, err := c.Prepare(ctx, "rep", reportArg, nil); err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	for _, m := range l.memoryWait {
		if m[0] {
			t.Error("a Describe may be made to wait for memory")
		}
	}
	l.memoryWait = nil
	l.mu.Unlock()
	sw.set(none)
	for name, run := range map[string]func() (busyOutcome, string){
		"simple":   func() (busyOutcome, string) { return busySimple(ctx, c, l, report) },
		"extended": func() (busyOutcome, string) { return busyExtended(ctx, c, l, reportArg, []byte("1")) },
		"prepared": func() (busyOutcome, string) { return busyPrepared(ctx, c, l, "rep", []byte("1")) },
	} {
		if got, msg := run(); got != onSource {
			t.Errorf("%s: %+v (%s), want %+v", name, got, msg, onSource)
		}
	}
	l.mu.Lock()
	asked := 0
	for _, m := range l.memoryWait {
		if m == [2]bool{true, true} {
			asked++
		}
	}
	l.mu.Unlock()
	if asked == 0 {
		t.Error("no report was run with MemoryWait and MemoryToSource")
	}
	sw.set(nil)
	for name, run := range map[string]func() (busyOutcome, string){
		"prepared":     func() (busyOutcome, string) { return busyPrepared(ctx, c, l, "rep", []byte("1")) },
		"not prepared": func() (busyOutcome, string) { return busySimple(ctx, c, l, report) },
	} {
		// Held back after the source answered the connection is another rule
		// (copy_too_old, #2985): what may not be is copy_no_memory.
		if got, msg := run(); got.reason == ReasonCopyNoMemory || got.code != "" {
			t.Errorf("%s, memory again: %+v (%s)", name, got, msg)
		}
	}
}

// Place comes before the run and outside the half of the client's time a run
// in the order written gets: one that waits out the client's time, or finds
// no memory, taught nothing, and the second run of a statement takes no other
// place.
func TestPlace_teachesNothing_3446(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	src := startFakeSource(t, joinPlans)
	l := &costLogin{src: src, cost: &CostPolicy{}, orders: &WrittenOrders{}, retried: true}
	var mu sync.Mutex
	places, left := 0, 0
	var placeErr error
	l.place = func(ctx context.Context, opts RunOptions) (context.Context, func(), error) {
		mu.Lock()
		defer mu.Unlock()
		places++
		if opts.Placed || opts.KeepJoinOrder {
			t.Error("placed twice, or inside a run")
		}
		if _, ok := ctx.Deadline(); ok {
			t.Error("the wait is bounded by a share of the client's time")
		}
		if placeErr != nil {
			return nil, nil, placeErr
		}
		return ctx, func() { mu.Lock(); left++; mu.Unlock() }, nil
	}
	c := costPortConn(t, ctx, l)
	if _, err := c.Exec(ctx, "SET statement_timeout = '8s'").ReadAll(); err != nil {
		t.Fatal(err)
	}
	const join = bigJoin
	// Taught by its retry, then remembered.
	costSimple(ctx, c, l, join)
	costSimple(ctx, c, l, join)
	if n := l.last(); n.WrittenOrder != WrittenOrderRemembered {
		t.Fatalf("not remembered: %+v", n)
	}
	l.mu.Lock()
	if !l.placed {
		t.Error("the run was not told it has its place")
	}
	l.mu.Unlock()
	mu.Lock()
	if places != 2 || left != 2 {
		t.Errorf("%d places, %d given back, want 2", places, left)
	}
	placeErr = &NoMemoryError{Waited: time.Second}
	mu.Unlock()
	runs := l.runs.Load()
	if got := costSimple(ctx, c, l, join); got != (costOutcome{"42", "", RouteSource, ReasonCopyNoMemory}) {
		t.Errorf("no memory: %+v", got)
	}
	if n := l.last(); n.WrittenOrder != "" || l.runs.Load() != runs {
		t.Errorf("no memory: %+v, %d runs more", n, l.runs.Load()-runs)
	}
}

// A run that fails in the order written runs again in the copy's own order
// in the same place.
func TestPlace_keptOverTheSecondRun_3446(t *testing.T) {
	clock := &lockedClock{at: time.Now()}
	s, c := slowSession(true, clock)
	run := func(q string) {
		opts := s.runOptions()
		opts.Placed = true
		_, release, _ := s.runRemembering(context.Background(), q, q, opts, "")
		release()
	}
	run(slowStmt("t", "own=31 wr=oom", 1))
	c.took()
	run(slowStmt("t", "own=31 wr=oom", 2))
	n, last, _ := c.took()
	if n != 2 || !last.Placed {
		t.Errorf("%d runs, the last placed %v; want 2 in the same place", n, last.Placed)
	}
	// A trial that found no memory is none: it stays, and no order is kept.
	run(slowStmt("u", "own=31 wr=6", 1))
	if _, ok := s.bound.WrittenOrders.trial(s.writtenOrderKey(slowStmt("u", "", 0))); !ok {
		t.Error("no trial")
	}
}

func TestNoMemory_isSaidOnceAMinute_3446(t *testing.T) {
	var buf bytes.Buffer
	loggedAt.mu.Lock()
	delete(loggedAt.at, ReasonCopyNoMemory)
	loggedAt.mu.Unlock()
	s := routeSession(true)
	s.logger = slog.New(slog.NewTextHandler(&buf, nil))
	s.ctx = context.Background()
	s.copyReason = ReasonAnswersTheSame
	s.bound.Run = func(context.Context, string, RunOptions) (sqlsandbox.Result, error) {
		return sqlsandbox.Result{}, &NoMemoryError{Waited: time.Second}
	}
	for range 3 {
		if _, _, _, _, perr := s.runFree("SELECT sum(amount) FROM pgcmp_orders"); perr == nil || s.fallback != ReasonCopyNoMemory || s.takeCopyFailure() != nil {
			t.Fatalf("%+v, to the source %q", perr, s.fallback)
		}
	}
	if n := strings.Count(buf.String(), "no memory available"); n != 1 {
		t.Errorf("said %d times: %s", n, buf.String())
	}
}
