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
		delay, looping, giveUp := p.failed(time.Time{}, now)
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
	p.failed(time.Time{}, now) // a first failure starts the loop
	now = now.Add(time.Hour)
	streamed := now.Add(-time.Minute) // waited 59 minutes, streamed one
	_, looping, _ := p.failed(streamed, now)
	if looping != time.Hour {
		t.Errorf("looping = %s, want 1h: one minute of streaming must not reset the breaker", looping)
	}
}

func TestCrashLoopPolicy_longStreamStillResets(t *testing.T) {
	var p crashLoopPolicy
	now := time.Now()
	p.failed(time.Time{}, now)
	now = now.Add(5 * time.Hour)
	delay, looping, giveUp := p.failed(now.Add(-monitorHealthyReset-time.Second), now)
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
	if !c.since().IsZero() {
		t.Fatal("a new clock reads as streamed")
	}
	before := time.Now()
	h.OnIndexed(1)
	first := c.since()
	if first.Before(before) || first.After(time.Now()) {
		t.Fatalf("marked at %s", first)
	}
	time.Sleep(2 * time.Millisecond)
	h.OnCheckpoint()
	if !c.since().Equal(first) {
		t.Error("a later checkpoint moved the start of streaming")
	}
	c.reset()
	if !c.since().IsZero() {
		t.Error("reset kept the old run's start")
	}

	orig := &streamrun.Hooks{OnFlavorResolved: func(string) {}}
	h = withStreamClock(orig, &c)
	if orig.OnCheckpoint != nil || orig.OnIndexed != nil {
		t.Error("the caller's hooks were modified")
	}
	if h.OnFlavorResolved == nil {
		t.Error("the caller's other hooks were dropped")
	}
}

// Supervised sources: the clock is the job's move to running in THIS run.
func TestMonitorJob_streamedSince(t *testing.T) {
	job := &monitorJob{}
	job.beginRun()
	if !job.streamedSince().IsZero() {
		t.Fatal("a pending run reads as streamed")
	}
	job.setPhase(streamrun.PhaseResumeCleanupWaiting)
	if !job.streamedSince().IsZero() {
		t.Fatal("waiting in the cleanup counts as streaming")
	}
	job.progress()
	first := job.streamedSince()
	if first.IsZero() {
		t.Fatal("the first checkpoint did not mark the run as streaming")
	}
	job.progress()
	if !job.streamedSince().Equal(first) {
		t.Error("a later checkpoint moved the start of streaming")
	}
	job.beginRun()
	if !job.streamedSince().IsZero() {
		t.Error("a new run kept the old run's start")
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
	if c.since().IsZero() {
		t.Fatal("a checkpoint with no batch did not mark the run as streaming")
	}
}

// One's own restarts (a cut transaction) start a new pass: OnRunStart resets
// the clock, and the caller's OnRunStart still fires.
func TestWithStreamClock_runStartResets(t *testing.T) {
	var c streamClock
	var callers atomic.Int32
	h := withStreamClock(&streamrun.Hooks{OnRunStart: func() { callers.Add(1) }}, &c)
	h.OnCheckpoint()
	h.OnRunStart()
	if !c.since().IsZero() {
		t.Error("a new pass kept the streaming of the pass before it")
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

// Supervised twin: a pass One starts by itself clears the job's clock, and the
// next checkpoint sets it again although the job never left running.
func TestMonitorJob_newPassResetsTheClock(t *testing.T) {
	job := &monitorJob{}
	job.beginRun()
	hooks := job.streamHooks()
	hooks.OnCheckpoint()
	if job.streamedSince().IsZero() {
		t.Fatal("the first checkpoint did not mark the run")
	}
	hooks.OnRunStart()
	if !job.streamedSince().IsZero() {
		t.Fatal("a new pass kept the streaming of the pass before it")
	}
	if st := job.snapshot(); st.State != "running" {
		t.Fatalf("state %q; the job stays running across One's own restart", st.State)
	}
	hooks.OnCheckpoint()
	if job.streamedSince().IsZero() {
		t.Error("a checkpoint of the new pass did not mark it, because the job was already running")
	}
}
