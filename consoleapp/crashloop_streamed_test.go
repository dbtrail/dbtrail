package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/streamrun"
)

// Edge cases for the healthy-run clock, written before the change:
//
//	never streamed : a run that spends two hours waiting in the resume cleanup
//	                 and fails, over and over (real constants)
//	streamed short : waited 59 minutes, streamed one, failed
//	streamed long  : waited, then streamed past monitorHealthyReset, failed
//	                 (the slow flapper: restarts forever, on purpose)
//	main source    : the clock comes from the hooks, the caller's hooks still
//	                 fire, a nil Hooks works, and it starts again every run
//	supervised     : the clock comes from the job's move to running, and a new
//	                 run forgets the old one

// A start that waits up to an hour in the resume cleanup and never streams is
// not a healthy run. Counting it as one reset the breaker on every attempt.
// Real constants, fake clock.
func TestCrashLoopPolicy_runThatNeverStreamedDoesNotReset(t *testing.T) {
	var p crashLoopPolicy
	now := time.Now()
	for i := range 100 {
		now = now.Add(2 * time.Hour) // the start waited, then failed
		delay, looping, giveUp := p.failed(0, now)
		if giveUp {
			if looping < monitorGiveUpAfter {
				t.Fatalf("gave up after %s, before the %s threshold", looping, monitorGiveUpAfter)
			}
			if i > 4 {
				t.Fatalf("took %d failures of two hours each to give up", i+1)
			}
			return
		}
		now = now.Add(delay)
	}
	t.Fatal("a source that never streams never tripped the breaker: each long wait reset it")
}

func TestCrashLoopPolicy_shortStreamAfterALongWaitDoesNotReset(t *testing.T) {
	var p crashLoopPolicy
	now := time.Now()
	p.failed(0, now) // a first failure starts the loop
	now = now.Add(time.Hour)
	_, looping, _ := p.failed(time.Minute, now) // waited 59 minutes, streamed one
	if looping != time.Hour {
		t.Errorf("looping = %s, want 1h: one minute of streaming must not reset the breaker", looping)
	}
}

func TestCrashLoopPolicy_longStreamStillResets(t *testing.T) {
	var p crashLoopPolicy
	now := time.Now()
	p.failed(0, now)
	now = now.Add(5 * time.Hour)
	delay, looping, giveUp := p.failed(monitorHealthyReset+time.Second, now)
	if giveUp || looping != 0 || delay != monitorBackoffBase {
		t.Errorf("delay %s, looping %s, giveUp %v; a run that streamed past %s must reset the loop",
			delay, looping, giveUp, monitorHealthyReset)
	}
}

// Main source: a run that never reaches the stream loop is not healthy, however
// long it took. Scaled: every run outlives monitorHealthyReset and the loop
// outlives monitorGiveUpAfter, so with the launch time as the clock it would
// restart forever (this is what the test catches).
//
// Must not t.Parallel(): mutates the policy globals and mainStreamFn.
func TestRunMainStream_runThatNeverStreamedTripsTheBreaker(t *testing.T) {
	shrinkMonitorBackoff(t)
	monitorHealthyReset = 5 * time.Millisecond
	monitorGiveUpAfter = 60 * time.Millisecond
	prev := mainStreamFn
	t.Cleanup(func() { mainStreamFn = prev })

	deadlineErr := realWriteDeadlineError(t)
	var runs atomic.Int32
	mainStreamFn = func(ctx context.Context, cfg streamrun.Config) error {
		runs.Add(1)
		time.Sleep(10 * time.Millisecond) // > monitorHealthyReset, all of it before streaming
		return deadlineErr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := runMainStreamWithWriteDeadlineRetry(ctx, streamrun.Config{})
	if ctx.Err() != nil {
		t.Fatalf("still restarting after %d runs: the wait before streaming is being counted as healthy uptime", runs.Load())
	}
	if !errors.Is(err, deadlineErr) {
		t.Fatalf("gave up with %v, want the original error", err)
	}
}

// The twin: the same timing with a checkpoint at the start of every run is a
// slow flapper with real streaming, and restarts indefinitely on purpose.
func TestRunMainStream_runThatStreamedResetsTheBreaker(t *testing.T) {
	shrinkMonitorBackoff(t)
	monitorHealthyReset = 5 * time.Millisecond
	monitorGiveUpAfter = 60 * time.Millisecond
	prev := mainStreamFn
	t.Cleanup(func() { mainStreamFn = prev })

	deadlineErr := realWriteDeadlineError(t)
	var callerCheckpoints, callerIndexed atomic.Int32
	var runs atomic.Int32
	mainStreamFn = func(ctx context.Context, cfg streamrun.Config) error {
		if runs.Add(1) > 20 {
			return nil
		}
		cfg.Hooks.OnCheckpoint()
		cfg.Hooks.OnIndexed(3)
		time.Sleep(10 * time.Millisecond)
		return deadlineErr
	}
	hooks := &streamrun.Hooks{
		OnCheckpoint: func() { callerCheckpoints.Add(1) },
		OnIndexed:    func(int64) { callerIndexed.Add(1) },
	}
	if err := runMainStreamWithWriteDeadlineRetry(context.Background(), streamrun.Config{Hooks: hooks}); err != nil {
		t.Fatalf("a flapper that streams every run gave up: %v", err)
	}
	if callerCheckpoints.Load() != 20 || callerIndexed.Load() != 20 {
		t.Errorf("the caller's hooks fired %d/%d times, want 20/20", callerCheckpoints.Load(), callerIndexed.Load())
	}
}

func TestWithStreamClock(t *testing.T) {
	var c streamClock
	h := withStreamClock(nil, &c)
	if c.streamedFor(time.Now()) != 0 {
		t.Fatal("a new clock reads as streamed")
	}
	h.OnIndexed(1)
	time.Sleep(5 * time.Millisecond)
	h.OnCheckpoint() // a later mark of the same pass does not move its start
	if d := c.streamedFor(time.Now()); d < 5*time.Millisecond {
		t.Fatalf("streamed for %s, want at least the 5ms since the first mark", d)
	}
	c.reset()
	if c.streamedFor(time.Now()) != 0 {
		t.Error("reset kept the old run")
	}

	orig := &streamrun.Hooks{OnFlavorResolved: func(string) {}}
	h = withStreamClock(orig, &c)
	if orig.OnCheckpoint != nil || orig.OnIndexed != nil || orig.OnRunStart != nil {
		t.Error("the caller's hooks were modified")
	}
	if h.OnFlavorResolved == nil {
		t.Error("the caller's other hooks were dropped")
	}
}

// The clock's pass arithmetic at real durations, fake clock.
func TestStreamClock_longestPassCounts(t *testing.T) {
	var c streamClock
	base := time.Now()
	c.cur = base
	c.endPass(base.Add(3 * time.Hour)) // a pass streamed three hours, then was cut
	c.cur = base.Add(3*time.Hour + time.Minute)
	if d := c.streamedFor(base.Add(3*time.Hour + 5*time.Minute)); d != 3*time.Hour {
		t.Errorf("long pass then a short one: %s, want the 3h of the long pass", d)
	}
	c.reset()
	c.cur = base
	c.endPass(base.Add(time.Minute)) // streamed one minute
	c.endPass(base.Add(time.Hour))   // the next pass waited and never streamed
	if d := c.streamedFor(base.Add(time.Hour)); d != time.Minute {
		t.Errorf("short pass then a pass that never streamed: %s, want 1m", d)
	}
	c.reset()
	c.cur = base
	if d := c.streamedFor(base.Add(20 * time.Minute)); d != 20*time.Minute {
		t.Errorf("one pass still streaming: %s, want 20m", d)
	}
	// The longest closed pass, not the last one: a long pass, then a short
	// one that is also closed before the failure.
	c.reset()
	c.cur = base
	c.endPass(base.Add(3 * time.Hour))
	c.cur = base.Add(3*time.Hour + time.Minute)
	c.endPass(base.Add(3*time.Hour + 2*time.Minute))
	if d := c.streamedFor(base.Add(3*time.Hour + 5*time.Minute)); d != 3*time.Hour {
		t.Errorf("long pass then a short closed one: %s, want the 3h of the long pass", d)
	}
}

// Supervised sources: the clock is the job's progress in THIS run.
func TestMonitorJob_streamedFor(t *testing.T) {
	job := &monitorJob{}
	job.beginRun()
	if job.streamedFor(time.Now()) != 0 {
		t.Fatal("a pending run reads as streamed")
	}
	job.setPhase(streamrun.PhaseResumeCleanupWaiting)
	if job.streamedFor(time.Now()) != 0 {
		t.Fatal("waiting in the cleanup counts as streaming")
	}
	job.progress()
	time.Sleep(2 * time.Millisecond)
	job.progress()
	if d := job.streamedFor(time.Now()); d < 2*time.Millisecond {
		t.Fatalf("streamed for %s; a later checkpoint moved the start of the pass", d)
	}
	job.beginRun()
	if job.streamedFor(time.Now()) != 0 {
		t.Error("a new run kept the old run")
	}
}

// Supervised twin of TestMonitorRun_healthyRunResetsBreaker: runs that outlive
// monitorHealthyReset WITHOUT ever streaming must trip the breaker.
func TestMonitorRun_runsThatNeverStreamTripTheBreaker(t *testing.T) {
	oldGiveUp, oldBase, oldCap, oldHealthy := monitorGiveUpAfter, monitorBackoffBase, monitorBackoffCap, monitorHealthyReset
	monitorGiveUpAfter = 60 * time.Millisecond
	monitorBackoffBase = time.Millisecond
	monitorBackoffCap = 2 * time.Millisecond
	monitorHealthyReset = 5 * time.Millisecond
	defer func() {
		monitorGiveUpAfter, monitorBackoffBase, monitorBackoffCap, monitorHealthyReset = oldGiveUp, oldBase, oldCap, oldHealthy
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &monitorSupervisor{baseCtx: ctx, jobs: map[string]*monitorJob{}}
	job := &monitorJob{cancel: cancel, done: make(chan struct{})}
	job.set("pending", "")
	m.wg.Add(1)
	go m.run(ctx, job, console.ServerEntry{ID: "e4", Name: "waiting"}, console.FlavorMySQL, func(c context.Context) error {
		select {
		case <-time.After(10 * time.Millisecond): // > monitorHealthyReset, never streamed
			return fmt.Errorf("failed to dedup events since checkpoint: %w", errors.New("flap"))
		case <-c.Done():
			return c.Err()
		}
	})
	select {
	case <-job.done:
	case <-time.After(5 * time.Second):
		cancel()
		<-job.done
		t.Fatal("still restarting: the time before streaming is being counted as healthy uptime")
	}
	if st := job.snapshot(); st.State != "failed" || st.Retrying || !strings.Contains(st.LastError, "gave up") {
		t.Fatalf("%+v, want failed and given up", st)
	}
}

// The second half of the outage: the resume cleanup's lock wait timeout,
// classified by streamrun, restarts the main source. A lock wait timeout of a
// batch INSERT still does not (TestRunMainStream_classedErrorsStillDoNotRestart).
func TestRunMainStream_cleanupLockWaitRestarts(t *testing.T) {
	shrinkMonitorBackoff(t)
	prev := mainStreamFn
	t.Cleanup(func() { mainStreamFn = prev })
	raw := realIndexRefusal(t, 1205)
	calls := 0
	mainStreamFn = func(ctx context.Context, cfg streamrun.Config) error {
		calls++
		if calls == 1 {
			return fmt.Errorf("failed to dedup events since checkpoint: %w: %w", streamrun.ErrResumeCleanupLockWait, raw)
		}
		return nil
	}
	if err := runMainStreamWithWriteDeadlineRetry(context.Background(), streamrun.Config{}); err != nil || calls != 2 {
		t.Fatalf("err=%v runs=%d, want the stream restarted once and then fine", err, calls)
	}
}

// An idle main source never indexes a batch: its ticker checkpoint is its only
// liveness, and it alone must mark the clock.
func TestWithStreamClock_checkpointAloneMarks(t *testing.T) {
	var c streamClock
	h := withStreamClock(nil, &c)
	h.OnCheckpoint()
	if c.streamedFor(time.Now().Add(time.Millisecond)) == 0 {
		t.Fatal("a checkpoint with no batch did not mark the run as streaming")
	}
}

// One's own restarts (a cut transaction) end a pass: the pass is kept, a new
// one starts unmarked, and the caller's OnRunStart still fires.
func TestWithStreamClock_runStartEndsThePass(t *testing.T) {
	var c streamClock
	var callers atomic.Int32
	h := withStreamClock(&streamrun.Hooks{OnRunStart: func() { callers.Add(1) }}, &c)
	h.OnCheckpoint()
	time.Sleep(5 * time.Millisecond)
	h.OnRunStart()
	c.mu.Lock()
	cur, best := c.cur, c.best
	c.mu.Unlock()
	if !cur.IsZero() || best < 5*time.Millisecond {
		t.Errorf("after a new pass: current %v, longest %s; want the old pass kept and the new one unmarked", cur, best)
	}
	if callers.Load() != 1 {
		t.Errorf("the caller's OnRunStart fired %d times, want 1", callers.Load())
	}
}

// The case QA found: inside ONE call of One, a first pass streams, then a pass
// One starts by itself waits past monitorHealthyReset in the look and fails
// with the tagged lock wait. That must not count as a healthy run. Scaled
// constants; with the clock not reset per pass this restarts forever.
//
// Must not t.Parallel(): mutates the policy globals and mainStreamFn.
func TestRunMainStream_innerPassThatNeverStreamedDoesNotReset(t *testing.T) {
	shrinkMonitorBackoff(t)
	monitorHealthyReset = 5 * time.Millisecond
	monitorGiveUpAfter = 60 * time.Millisecond
	prev := mainStreamFn
	t.Cleanup(func() { mainStreamFn = prev })
	tagged := fmt.Errorf("failed to dedup events since checkpoint: %w: %w", streamrun.ErrResumeCleanupLockWait, realIndexRefusal(t, 1205))
	var calls atomic.Int32
	mainStreamFn = func(ctx context.Context, cfg streamrun.Config) error {
		calls.Add(1)
		cfg.Hooks.OnRunStart() // first pass
		cfg.Hooks.OnCheckpoint()
		cfg.Hooks.OnRunStart()            // One restarts itself after a cut transaction
		time.Sleep(10 * time.Millisecond) // the new pass waits in the look
		return tagged
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := runMainStreamWithWriteDeadlineRetry(ctx, streamrun.Config{})
	if ctx.Err() != nil {
		t.Fatalf("still restarting after %d calls: a pass that never streamed counted the pass before it", calls.Load())
	}
	if !errors.Is(err, streamrun.ErrResumeCleanupLockWait) {
		t.Fatalf("gave up with %v", err)
	}
}

// Supervised twin: a pass One starts by itself ends the pass before it, and
// the next checkpoint marks the new pass although the job never left running.
func TestMonitorJob_newPassEndsThePass(t *testing.T) {
	job := &monitorJob{}
	job.beginRun()
	hooks := job.streamHooks()
	hooks.OnCheckpoint()
	time.Sleep(5 * time.Millisecond)
	hooks.OnRunStart()
	job.streamed.mu.Lock()
	cur, best := job.streamed.cur, job.streamed.best
	job.streamed.mu.Unlock()
	if !cur.IsZero() || best < 5*time.Millisecond {
		t.Fatalf("after a new pass: current %v, longest %s", cur, best)
	}
	if st := job.snapshot(); st.State != "running" {
		t.Fatalf("state %q; the job stays running across One's own restart", st.State)
	}
	hooks.OnCheckpoint()
	job.streamed.mu.Lock()
	cur = job.streamed.cur
	job.streamed.mu.Unlock()
	if cur.IsZero() {
		t.Error("a checkpoint of the new pass did not mark it, because the job was already running")
	}
}

// QA's regression, main source: a pass that streamed past monitorHealthyReset,
// then a cut transaction, then a short pass that fails. The run is healthy and
// the slow flap restarts forever. Scaled constants. With a clock that only
// counts the last pass this gives up.
//
// Must not t.Parallel(): mutates the policy globals and mainStreamFn.
func TestRunMainStream_longPassThenShortPassIsHealthy(t *testing.T) {
	shrinkMonitorBackoff(t)
	monitorHealthyReset = 20 * time.Millisecond
	monitorGiveUpAfter = 60 * time.Millisecond
	prev := mainStreamFn
	t.Cleanup(func() { mainStreamFn = prev })
	deadlineErr := realWriteDeadlineError(t)
	var calls atomic.Int32
	mainStreamFn = func(ctx context.Context, cfg streamrun.Config) error {
		if calls.Add(1) > 12 {
			return nil
		}
		cfg.Hooks.OnRunStart()
		cfg.Hooks.OnCheckpoint()
		time.Sleep(25 * time.Millisecond) // a long healthy pass
		cfg.Hooks.OnRunStart()            // cut transaction: One restarts itself
		cfg.Hooks.OnCheckpoint()
		time.Sleep(2 * time.Millisecond) // a short pass
		return deadlineErr
	}
	if err := runMainStreamWithWriteDeadlineRetry(context.Background(), streamrun.Config{}); err != nil {
		t.Fatalf("gave up after %d runs whose first pass streamed past the healthy threshold: %v", calls.Load(), err)
	}
}

// QA's regression, supervised source.
func TestMonitorRun_longPassThenShortPassIsHealthy(t *testing.T) {
	oldGiveUp, oldBase, oldCap, oldHealthy := monitorGiveUpAfter, monitorBackoffBase, monitorBackoffCap, monitorHealthyReset
	monitorGiveUpAfter = 60 * time.Millisecond
	monitorBackoffBase = time.Millisecond
	monitorBackoffCap = 2 * time.Millisecond
	monitorHealthyReset = 20 * time.Millisecond
	defer func() {
		monitorGiveUpAfter, monitorBackoffBase, monitorBackoffCap, monitorHealthyReset = oldGiveUp, oldBase, oldCap, oldHealthy
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &monitorSupervisor{baseCtx: ctx, jobs: map[string]*monitorJob{}}
	job := &monitorJob{cancel: cancel, done: make(chan struct{})}
	job.set("pending", "")
	hooks := job.streamHooks()
	m.wg.Add(1)
	go m.run(ctx, job, console.ServerEntry{ID: "e5", Name: "cut"}, console.FlavorMySQL, func(c context.Context) error {
		hooks.OnRunStart()
		hooks.OnCheckpoint()
		time.Sleep(25 * time.Millisecond)
		hooks.OnRunStart()
		hooks.OnCheckpoint()
		time.Sleep(2 * time.Millisecond)
		return errors.New("flap")
	})
	time.Sleep(400 * time.Millisecond)
	if st := job.snapshot(); strings.Contains(st.LastError, "gave up") {
		t.Fatalf("breaker tripped although every run had a long healthy pass: %+v", st)
	}
	cancel()
	<-job.done
}

// The case fixed before, supervised: a pass streams briefly, the next pass One
// starts by itself waits past monitorHealthyReset and fails. Not healthy.
func TestMonitorRun_innerPassThatNeverStreamedDoesNotReset(t *testing.T) {
	oldGiveUp, oldBase, oldCap, oldHealthy := monitorGiveUpAfter, monitorBackoffBase, monitorBackoffCap, monitorHealthyReset
	monitorGiveUpAfter = 60 * time.Millisecond
	monitorBackoffBase = time.Millisecond
	monitorBackoffCap = 2 * time.Millisecond
	monitorHealthyReset = 5 * time.Millisecond
	defer func() {
		monitorGiveUpAfter, monitorBackoffBase, monitorBackoffCap, monitorHealthyReset = oldGiveUp, oldBase, oldCap, oldHealthy
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &monitorSupervisor{baseCtx: ctx, jobs: map[string]*monitorJob{}}
	job := &monitorJob{cancel: cancel, done: make(chan struct{})}
	job.set("pending", "")
	hooks := job.streamHooks()
	m.wg.Add(1)
	go m.run(ctx, job, console.ServerEntry{ID: "e6", Name: "waits"}, console.FlavorMySQL, func(c context.Context) error {
		hooks.OnRunStart()
		hooks.OnCheckpoint()
		hooks.OnRunStart()
		time.Sleep(10 * time.Millisecond) // > monitorHealthyReset, never streamed
		return errors.New("lock wait")
	})
	select {
	case <-job.done:
	case <-time.After(5 * time.Second):
		cancel()
		<-job.done
		t.Fatal("still restarting: a pass that never streamed borrowed the streaming of the pass before it")
	}
	if st := job.snapshot(); !strings.Contains(st.LastError, "gave up") {
		t.Fatalf("%+v, want given up", st)
	}
}
