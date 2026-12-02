package consoleapp

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/streamrun"
)

// A MySQL stream that another run took over (#3393) while its lock still
// reads as held: whoever took it does not share this lock. The job ends and
// releases the lock at once, says so truthfully (not "lost its capture
// lock"), and does not start again before ownerTakenBackoff, so the two do
// not steal the capture back and forth.
func TestMonitorTakenOverStreamIsALostLock_3393(t *testing.T) {
	shortCaptureLockTimings(t)
	base := lockLostBackoffBase
	lockLostBackoffBase = time.Hour
	t.Cleanup(func() { lockLostBackoffBase = base })
	backoff := ownerTakenBackoff
	ownerTakenBackoff = time.Hour
	t.Cleanup(func() { ownerTakenBackoff = backoff })
	ctx, cancel := context.WithCancel(context.Background())
	m := newMonitorSupervisor(ctx, "", nil, nil)
	e := console.ServerEntry{ID: "s3393", Name: "shop", SourceDSN: "u@tcp(127.0.0.1:1)/db", DSN: "::not a dsn::"}
	jobCtx, jobCancel := context.WithCancel(ctx)
	job := &monitorJob{cancel: jobCancel, done: make(chan struct{}),
		lock: heartbeatOnly(t, func(context.Context) error { return nil })}
	m.jobs[e.ID] = job
	var runs atomic.Int32
	m.wg.Add(1)
	go m.run(jobCtx, job, e, "mysql", func(context.Context) error {
		runs.Add(1)
		return streamrun.ErrCaptureOwnerChanged
	})
	t.Cleanup(func() {
		cancel()
		m.wg.Wait()
	})
	select {
	case <-job.done:
	case <-time.After(5 * time.Second):
		t.Fatalf("the job did not end after another run took over the capture (runs: %d); it is waiting to restart while holding the lock", runs.Load())
	}
	if n := runs.Load(); n != 1 {
		t.Errorf("the stream ran %d times, want 1", n)
	}
	job.mu.Lock()
	msg := job.lastErr
	job.mu.Unlock()
	t.Log(msg)
	if !strings.Contains(msg, "does not share this lock") || strings.Contains(msg, "lost its capture lock") {
		t.Errorf("the job says %q, want that another process not sharing the lock writes to this index", msg)
	}
	time.Sleep(time.Second)
	if n := runs.Load(); n != 1 {
		t.Errorf("the stream ran %d times within a second, want 1: it took the capture back before ownerTakenBackoff", n)
	}
}
