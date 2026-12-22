package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/streamrun"
)

// RestartCapture (monitor.go) is what a change of the source login restarts a
// capture with. These cases need no database: the index of every entry here
// answers nothing. The rest is in restart_capture_integration_test.go.

func restartRig(t *testing.T, desired bool) (*monitorSupervisor, *console.Registry, string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	base := lockLostBackoffBase
	lockLostBackoffBase = 20 * time.Millisecond
	reg := testRegistryWithEntries(t, console.ServerEntry{Name: "a", DSN: "u:p@tcp(127.0.0.1:1)/idx",
		SourceDSN: "old:pw@tcp(127.0.0.1:1)/", MonitorDesired: desired})
	m := &monitorSupervisor{baseCtx: ctx, jobs: map[string]*monitorJob{}, registry: reg}
	t.Cleanup(func() { cancel(); m.wg.Wait(); lockLostBackoffBase = base })
	return m, reg, reg.List()[0].ID
}

func setDesired(t *testing.T, reg *console.Registry, id string, on bool) {
	t.Helper()
	if err := reg.UpdateWith(id, func(e console.ServerEntry) (console.ServerEntry, bool) { e.MonitorDesired = on; return e, true }); err != nil {
		t.Error(err)
	}
}

// A server stopped or removed while its stream ends is not started again, and
// neither is one whose capture is not wanted.
func TestRestartCaptureLeavesAnUnwantedServerStopped(t *testing.T) {
	for name, meanwhile := range map[string]func(*console.Registry, string){
		"stopped": func(reg *console.Registry, id string) { setDesired(t, reg, id, false) },
		"removed": func(reg *console.Registry, id string) {
			if err := reg.Delete(id); err != nil {
				t.Error(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			m, reg, id := restartRig(t, true)
			job := &monitorJob{done: make(chan struct{})}
			job.cancel = func() { meanwhile(reg, id); job.set("stopped", ""); close(job.done) }
			job.set("running", "")
			m.jobs[id] = job
			if err := m.RestartCapture(context.Background(), id); err != nil {
				t.Fatal(err)
			}
			if m.jobs[id] != job || job.storedState() != "stopped" {
				t.Errorf("the server was started again: %+v", m.Status(id))
			}
		})
	}
	m, _, id := restartRig(t, false)
	if err := m.RestartCapture(context.Background(), id); err != nil || len(m.jobs) != 0 {
		t.Errorf("a stopped server: %v, %d jobs", err, len(m.jobs))
	}
}

// A start that fails is reported, and tried again on its own until somebody
// stops the server.
func TestRestartCaptureKeepsTrying(t *testing.T) {
	m, reg, id := restartRig(t, true)
	if err := m.RestartCapture(context.Background(), id); err == nil {
		t.Fatal("an index that does not answer is no error")
	}
	m.mu.Lock()
	first := m.jobs[id]
	m.mu.Unlock()
	if st := m.Status(id); st.State != "failed" || !st.Retrying {
		t.Errorf("status = %+v, want failed and retrying", st)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		m.mu.Lock()
		again := m.jobs[id] != first
		m.mu.Unlock()
		if again {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no second try")
		}
		time.Sleep(10 * time.Millisecond)
	}
	setDesired(t, reg, id, false)
	done := make(chan struct{})
	go func() { m.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("it keeps trying after the server was stopped")
	}
}

// waitJob waits, with a deadline, for entry id's job to be another than was.
func waitJob(t *testing.T, m *monitorSupervisor, id string, was *monitorJob, what string) *monitorJob {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		m.mu.Lock()
		now := m.jobs[id]
		m.mu.Unlock()
		if now != was {
			return now
		}
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A stream that does not end in time: said, and the start waits for it in the
// background instead of beside it, with one loop of retries however many
// times it was asked. Its log lines name the server.
func TestRestartCaptureStreamDoesNotEnd(t *testing.T) {
	prev := monitorReloadDrainTimeout
	monitorReloadDrainTimeout = 20 * time.Millisecond
	t.Cleanup(func() { monitorReloadDrainTimeout = prev })
	m, _, id := restartRig(t, true)
	// Long, so each loop logs its first failed start and then waits: two loops
	// would log two lines at once.
	lockLostBackoffBase = time.Hour
	buf := captureLog(t, slog.LevelWarn)
	var cancels atomic.Int32
	job := &monitorJob{done: make(chan struct{}), cancel: func() { cancels.Add(1) }}
	job.set("running", "")
	m.jobs[id] = job
	for range 2 {
		if err := m.RestartCapture(context.Background(), id); !errors.Is(err, console.ErrCaptureStillStopping) {
			t.Fatalf("err = %v, want ErrCaptureStillStopping", err)
		}
		// Synchronous: the job is marked before RestartCapture returns.
		if st := m.Status(id); m.jobs[id] != job || st.State != "failed" || !st.Retrying || cancels.Load() == 0 {
			t.Fatalf("beside a stream still ending: %+v", st)
		}
	}
	close(job.done)
	waitJob(t, m, id, job, "the stream ended and capture was not started again")
	const line = "could not start capture again"
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(buf.String(), line) {
		if time.Now().After(deadline) {
			t.Fatalf("no failed start logged: %s", buf)
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Both loops woke on the same close; the second ends at its first start
	// (errNotCurrent) without a line. Give a broken one the time to log.
	time.Sleep(300 * time.Millisecond)
	if n := strings.Count(buf.String(), line); n != 1 || !strings.Contains(buf.String(), "server=a ") {
		t.Errorf("%d failed starts logged, want 1 naming the server: %s", n, buf)
	}
}

// A capture waiting for its lock streams nothing here: it is not cancelled,
// and nothing is started beside it.
func TestRestartCaptureLeavesALockWaiterAlone(t *testing.T) {
	prev := monitorReloadDrainTimeout
	monitorReloadDrainTimeout = 20 * time.Millisecond
	t.Cleanup(func() { monitorReloadDrainTimeout = prev })
	m, _, id := restartRig(t, true)
	var cancelled atomic.Bool
	job := &monitorJob{done: make(chan struct{}), cancel: func() { cancelled.Store(true) }}
	job.set("pending", "")
	job.waitingLock.Store(true)
	m.jobs[id] = job
	// Before the rig's own cleanup, which waits for every loop: one a broken
	// guard starts would wait for this job forever.
	t.Cleanup(func() { close(job.done) })
	if err := m.RestartCapture(context.Background(), id); !errors.Is(err, console.ErrCaptureLockWaiting) {
		t.Fatalf("err = %v, want ErrCaptureLockWaiting", err)
	}
	if cancelled.Load() || m.jobs[id] != job {
		t.Error("the waiter was cancelled or replaced")
	}
}

// Somebody starts the server while its stream ends (an operator's Start): the
// restart goes on over that job, cancels it too, and starts with what is
// saved; the failed start is retried by one loop.
func TestRestartCaptureStartedMeanwhile(t *testing.T) {
	m, _, id := restartRig(t, true)
	var otherCancelled atomic.Bool
	other := &monitorJob{done: make(chan struct{})}
	other.cancel = func() {
		if otherCancelled.CompareAndSwap(false, true) {
			other.set("stopped", "")
			close(other.done)
		}
	}
	other.set("running", "")
	job := &monitorJob{done: make(chan struct{})}
	job.cancel = func() {
		job.set("stopped", "")
		close(job.done)
		m.mu.Lock()
		m.jobs[id] = other
		m.mu.Unlock()
	}
	job.set("running", "")
	m.jobs[id] = job
	if err := m.RestartCapture(context.Background(), id); err == nil {
		t.Fatal("an index that does not answer is no error")
	}
	m.mu.Lock()
	now := m.jobs[id]
	m.mu.Unlock()
	if !otherCancelled.Load() || now == job || now == other {
		t.Errorf("the job started meanwhile was not restarted: cancelled %v", otherCancelled.Load())
	}
}

// ReloadSchema does not bring back a server stopped or removed while its
// stream ended.
func TestReloadSchemaLeavesAnUnwantedServerStopped(t *testing.T) {
	for name, meanwhile := range map[string]func(*console.Registry, string){
		"stopped": func(reg *console.Registry, id string) { setDesired(t, reg, id, false) },
		"removed": func(reg *console.Registry, id string) {
			if err := reg.Delete(id); err != nil {
				t.Error(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			m, reg, id := restartRig(t, true)
			e, _ := reg.Get(id)
			job := &monitorJob{done: make(chan struct{})}
			job.cancel = func() { meanwhile(reg, id); job.set("stopped", ""); close(job.done) }
			job.set("running", "")
			m.jobs[id] = job
			reloaded, err := m.ReloadSchema(context.Background(), e)
			if reloaded || err != nil || len(m.jobs) != 0 {
				t.Errorf("= %v, %v, %d jobs; want nothing started", reloaded, err, len(m.jobs))
			}
		})
	}
}

func TestRestartCaptureEndsWithItsContext(t *testing.T) {
	m, _, id := restartRig(t, true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := m.RestartCapture(ctx, id); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v", err)
	}
}

// Only a refusal of the source's login or permissions sends a change of the
// login back (console.MonitorErrSourceLogin): on the replication connection
// for MySQL and MariaDB (the SQL driver's errors can be the index's), and any
// PostgreSQL error, the index being a MySQL. Wrapped as the stream wraps.
func TestMonitorErrorCodeSourceLogin(t *testing.T) {
	wrap := func(err error) error { return fmt.Errorf("stream: start: %w", err) }
	for _, c := range []struct {
		name string
		err  error
		want string
	}{
		{"1045", wrap(&gomysql.MyError{Code: 1045, Message: "Access denied"}), console.MonitorErrSourceLogin},
		{"1044", wrap(&gomysql.MyError{Code: 1044}), console.MonitorErrSourceLogin},
		{"1227", wrap(&gomysql.MyError{Code: 1227, Message: "need REPLICATION SLAVE"}), console.MonitorErrSourceLogin},
		{"1236 position", wrap(&gomysql.MyError{Code: 1236}), ""},
		{"4052 same id", wrap(&gomysql.MyError{Code: 4052}), console.MonitorErrSameReplicationID},
		{"index 1045", wrap(&mysql.MySQLError{Number: 1045}), ""},
		{"source helper 1045", wrap(&streamrun.SourceConnectError{Err: fmt.Errorf("connect source MySQL: %w", &mysql.MySQLError{Number: 1045})}), console.MonitorErrSourceLogin},
		{"source helper 1044", wrap(&streamrun.SourceConnectError{Err: &mysql.MySQLError{Number: 1044}}), console.MonitorErrSourceLogin},
		{"source helper 1227", wrap(&streamrun.SourceConnectError{Err: &mysql.MySQLError{Number: 1227}}), console.MonitorErrSourceLogin},
		{"source helper unreachable", wrap(&streamrun.SourceConnectError{Err: errors.New("dial tcp: connection refused")}), ""},
		{"source helper other number", wrap(&streamrun.SourceConnectError{Err: &mysql.MySQLError{Number: 1040}}), ""},
		{"pg password", wrap(&pgconn.PgError{Code: "28P01"}), console.MonitorErrSourceLogin},
		{"pg hba", wrap(&pgconn.PgError{Code: "28000"}), console.MonitorErrSourceLogin},
		{"pg no REPLICATION", wrap(&pgconn.PgError{Code: "42501", Message: "permission denied to start WAL sender"}), console.MonitorErrSourceLogin},
		{"pg other", wrap(&pgconn.PgError{Code: "42P01"}), ""},
		{"plain text", errors.New("Access denied for user"), ""},
	} {
		if got := monitorErrorCode(c.err); got != c.want {
			t.Errorf("%s = %q, want %q", c.name, got, c.want)
		}
	}
}

// A MySQL-family stream reached its source with the helper connection before
// the one it captures with opens, and that one can still be refused; a
// PostgreSQL stream reports the two at once. A new run forgets both.
func TestMonitorJobCaptureConnected(t *testing.T) {
	j := &monitorJob{}
	j.set("pending", "")
	h := j.streamHooks()
	h.OnSourceConnected()
	if st := j.snapshot(); !st.SourceConnected || st.CaptureConnected {
		t.Fatalf("after the helper connection: %+v, want source connected and not capturing", st)
	}
	h.OnReplicationStarted()
	if st := j.snapshot(); !st.CaptureConnected {
		t.Fatalf("after the replication connection: %+v", st)
	}
	j.set("pending", "")
	if st := j.snapshot(); st.SourceConnected || st.CaptureConnected {
		t.Fatalf("a new run: %+v, want both forgotten", st)
	}
	pg := &monitorJob{}
	pg.set("pending", "")
	pg.pgStreamHooks().OnSourceConnected()
	if st := pg.snapshot(); !st.SourceConnected || !st.CaptureConnected {
		t.Fatalf("PostgreSQL after replication started: %+v", st)
	}
}

// A capture somebody started between the end of the old stream and this
// call's start is idempotent there (no slot reserved, no error), and it may
// run with the login from before: it is restarted too.
func TestRestartCaptureStartedJustBeforeItsStart(t *testing.T) {
	m, _, id := restartRig(t, true)
	var cancelled atomic.Bool
	other := &monitorJob{done: make(chan struct{})}
	other.cancel = func() {
		if cancelled.CompareAndSwap(false, true) {
			other.set("stopped", "")
			close(other.done)
		}
	}
	other.set("running", "")
	var once atomic.Bool
	restartCaptureBeforeStart = func(id string) {
		if once.CompareAndSwap(false, true) {
			m.mu.Lock()
			m.jobs[id] = other
			m.mu.Unlock()
		}
	}
	t.Cleanup(func() { restartCaptureBeforeStart = nil })
	_ = m.RestartCapture(context.Background(), id) // the index does not answer: an error, retried in the background
	m.mu.Lock()
	now := m.jobs[id]
	m.mu.Unlock()
	if !cancelled.Load() || now == other {
		t.Errorf("the capture started just before was left running: cancelled %v", cancelled.Load())
	}
}
