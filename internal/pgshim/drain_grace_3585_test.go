package pgshim

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// drainPortWith is drainPort with the port's own grace and cut-now channel
// (#3585: the PostgreSQL router's --drain-timeout and second signal).
func drainPortWith(t *testing.T, p *portLogin, grace func() (time.Duration, bool), now <-chan struct{}) (addr string, logs *syncBuf, stop func() time.Duration) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	logs = &syncBuf{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = Serve(ctx, ln, Config{Login: p.login, Logger: slog.New(slog.NewTextHandler(logs, nil)), DrainGrace: grace, DrainNow: now})
	}()
	var once sync.Once
	stop = func() time.Duration {
		var took time.Duration
		once.Do(func() {
			began := time.Now()
			cancel()
			// Serve does not close its listener; its callers do.
			_ = ln.Close()
			select {
			case <-done:
			case <-time.After(20 * time.Second):
				t.Fatal("Serve did not return after the shutdown")
			}
			took = time.Since(began)
		})
		return took
	}
	t.Cleanup(func() { stop() })
	return ln.Addr().String(), logs, stop
}

// slowRun answers after d, or ends with ctx.
func slowRun(d time.Duration, started chan struct{}) func(context.Context, string, RunOptions) (sqlsandbox.Result, error) {
	return func(ctx context.Context, _ string, _ RunOptions) (sqlsandbox.Result, error) {
		close(started)
		select {
		case <-time.After(d):
			return sqlsandbox.Result{Columns: oneColumn, Rows: [][]any{{json.Number("7")}}}, nil
		case <-ctx.Done():
			return sqlsandbox.Result{}, ctx.Err()
		}
	}
}

// runAndStop runs a statement, shuts the port down while it runs, and
// returns what its client read and how long the shutdown took.
func runAndStop(t *testing.T, addr string, started chan struct{}, stop func() time.Duration) (error, time.Duration) {
	t.Helper()
	conn := dialAt(t, addr)
	got := make(chan error, 1)
	go func() {
		_, err := conn.Exec(context.Background(), "SELECT 7")
		got <- err
	}()
	<-started
	took := stop()
	return <-got, took
}

// The port's own grace, longer than the package's (300ms in these tests),
// lets a statement of 1s finish.
func TestDrainGrace_thePortsOwnGraceLetsTheStatementFinish_3585(t *testing.T) {
	started := make(chan struct{})
	p := &portLogin{run: slowRun(time.Second, started)}
	addr, logs, stop := drainPortWith(t, p, func() (time.Duration, bool) { return 5 * time.Second, true }, nil)
	err, took := runAndStop(t, addr, started, stop)
	if err != nil {
		t.Fatalf("a 1s statement under a 5s grace read %v, want its answer", err)
	}
	if took > 4*time.Second {
		t.Errorf("the shutdown took %v", took)
	}
	if l := logs.String(); !strings.Contains(l, "grace=5s") || !strings.Contains(l, "statements_finished=1") {
		t.Errorf("the shutdown's line should name the grace given and count the statement:\n%s", l)
	}
}

// Unset (a close that is not the router's stop, such as a withdrawn
// password) keeps the package's grace: the same 1s statement is stopped.
func TestDrainGrace_unsetKeepsTheDefault_3585(t *testing.T) {
	started := make(chan struct{})
	p := &portLogin{run: slowRun(time.Second, started)}
	addr, _, stop := drainPortWith(t, p, func() (time.Duration, bool) { return time.Hour, false }, nil)
	err, _ := runAndStop(t, addr, started, stop)
	if pgCode(err) != "57P01" {
		t.Fatalf("with the grace unset the 1s statement read %v, want 57P01 at the default grace", err)
	}
}

// A grace of 0 stops a running statement at once, still with 57P01.
func TestDrainGrace_zeroStopsAtOnce_3585(t *testing.T) {
	started := make(chan struct{})
	p := &portLogin{run: slowRun(time.Hour, started)}
	addr, _, stop := drainPortWith(t, p, func() (time.Duration, bool) { return 0, true }, nil)
	err, took := runAndStop(t, addr, started, stop)
	if pgCode(err) != "57P01" || took > 2*time.Second {
		t.Fatalf("grace 0: %v after %v, want 57P01 at once", err, took)
	}
}

// DrainNow closed (a second SIGTERM) ends a long grace at once.
func TestDrainGrace_drainNowEndsTheGrace_3585(t *testing.T) {
	started := make(chan struct{})
	p := &portLogin{run: slowRun(time.Hour, started)}
	now := make(chan struct{})
	addr, _, stop := drainPortWith(t, p, func() (time.Duration, bool) { return time.Hour, true }, now)
	go func() { time.Sleep(300 * time.Millisecond); close(now) }()
	err, took := runAndStop(t, addr, started, stop)
	if pgCode(err) != "57P01" || took > 3*time.Second {
		t.Fatalf("after DrainNow: %v after %v, want 57P01 right away", err, took)
	}
}
