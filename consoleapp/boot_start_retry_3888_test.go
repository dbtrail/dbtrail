package consoleapp

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

// A capture that could not start when the daemon booted is started again,
// and stops being tried when the operator stops the server (#3888).
func TestBootStartIsTriedAgain_3888(t *testing.T) {
	oldBase, oldCap := monitorBackoffBase, monitorBackoffCap
	monitorBackoffBase, monitorBackoffCap = 5*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { monitorBackoffBase, monitorBackoffCap = oldBase, oldCap })

	// An address where nothing listens: every start fails at its first
	// connection to the history store.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := newMonitorSupervisor(ctx, "root:pw@tcp("+addr+")/boot", nil, nil)
	e := console.ServerEntry{
		ID: "s1", Name: "shop", MonitorDesired: true,
		SourceDSN: "root:pw@tcp(" + addr + ")/",
		DSN:       "root:pw@tcp(" + addr + ")/bintrail_idx_s1?timeout=1s",
	}
	var job *monitorJob
	startErr := m.start(ctx, e, nil, &job)
	if startErr == nil || job == nil {
		t.Fatalf("start = %v, job %v: the history store does not answer, so it must fail and leave its job", startErr, job)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.retryBootStart(func(string) (console.ServerEntry, bool) { return e, true }, e.ID, job, startErr)
	}()

	// It is tried again: the server's job is replaced by a newer failed one,
	// failed like the first.
	deadline := time.Now().Add(20 * time.Second)
	for {
		m.mu.Lock()
		cur := m.jobs[e.ID]
		m.mu.Unlock()
		if cur != nil && cur != job && cur.snapshot().State == "failed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the failed start was not tried again in 20 s")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// The operator stops the server: the retries end and nothing brings a
	// job back.
	if err := m.Stop(ctx, e.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the retries went on 20 s after the server was stopped")
	}
	m.mu.Lock()
	_, still := m.jobs[e.ID]
	m.mu.Unlock()
	if still {
		t.Fatal("a retry put the server's job back after the operator stopped it")
	}
}

// start refuses to replace a job that is not the one the caller saw.
func TestBootStartRetryYieldsToANewerJob_3888(t *testing.T) {
	m := newMonitorSupervisor(context.Background(), "root:pw@tcp(127.0.0.1:1)/boot", nil, nil)
	e := console.ServerEntry{ID: "s1", SourceDSN: "root:pw@tcp(127.0.0.1:1)/", DSN: "root:pw@tcp(127.0.0.1:1)/bintrail_idx_s1"}
	if err := m.start(context.Background(), e, &monitorJob{}, nil); !errors.Is(err, errNotCurrent) {
		t.Fatalf("start with a job that is not the server's = %v, want errNotCurrent", err)
	}
}
