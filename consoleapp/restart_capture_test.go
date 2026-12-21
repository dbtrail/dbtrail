package consoleapp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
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

// A stream that does not end in time: said, and the start waits for it in the
// background instead of beside it.
func TestRestartCaptureStreamDoesNotEnd(t *testing.T) {
	prev := monitorReloadDrainTimeout
	monitorReloadDrainTimeout = 20 * time.Millisecond
	t.Cleanup(func() { monitorReloadDrainTimeout = prev })
	m, _, id := restartRig(t, true)
	canceled := make(chan struct{})
	job := &monitorJob{done: make(chan struct{}), cancel: func() { close(canceled) }}
	job.set("running", "")
	m.jobs[id] = job
	if err := m.RestartCapture(context.Background(), id); !errors.Is(err, console.ErrCaptureStillStopping) {
		t.Fatalf("err = %v, want ErrCaptureStillStopping", err)
	}
	<-canceled
	job.cancel = func() {}
	time.Sleep(50 * time.Millisecond)
	if st := m.Status(id); m.jobs[id] != job || st.State != "failed" || !st.Retrying {
		t.Fatalf("beside a stream still ending: %+v", st)
	}
	close(job.done)
	deadline := time.Now().Add(10 * time.Second)
	for {
		m.mu.Lock()
		again := m.jobs[id] != job
		m.mu.Unlock()
		if again {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the stream ended and capture was not started again")
		}
		time.Sleep(10 * time.Millisecond)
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
