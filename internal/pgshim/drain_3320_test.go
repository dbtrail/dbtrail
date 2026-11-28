package pgshim

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// The port's other tests leave connections open at their cleanup; with the
// shutdown's grace at its production value each running statement would hold
// the cleanup five seconds. The tests here set the grace they need.
func init() { drainGrace = 300 * time.Millisecond }

// syncBuf is a log sink a test reads while the port writes to it.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// drainPort serves a port whose shutdown the test controls: stop cancels its
// context and waits for Serve to return, and says how long that took.
func drainPort(t *testing.T, p *portLogin) (addr string, logs *syncBuf, stop func() time.Duration) {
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
		_ = Serve(ctx, ln, Config{Login: p.login, Logger: slog.New(slog.NewTextHandler(logs, nil))})
	}()
	var once sync.Once
	stop = func() time.Duration {
		var took time.Duration
		once.Do(func() {
			began := time.Now()
			cancel()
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

func dialAt(t *testing.T, addr string) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig(fmt.Sprintf("postgres://app:%s@%s/orders", portPassword, addr))
	if err != nil {
		t.Fatal(err)
	}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cc, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = conn.Close(cc)
	})
	return conn
}

func pgCode(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

var oneColumn = []sqlsandbox.Column{{Name: "n", Type: "INTEGER"}}

// A connection waiting for its next statement is told 57P01, as PostgreSQL
// tells it, not cut with EOF.
func TestDrain_anIdleConnectionIsToldTheServerStopped(t *testing.T) {
	p := &portLogin{run: answer(oneColumn, []any{json.Number("1")})}
	addr, logs, stop := drainPort(t, p)
	conn := dialAt(t, addr)
	textRows(t, conn, "SELECT 1")
	stop()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := conn.Exec(ctx, "SELECT 1")
	if code := pgCode(err); code != "57P01" {
		t.Fatalf("after the shutdown the client read %v (code %q), want SQLSTATE 57P01", err, code)
	}
	if l := logs.String(); !strings.Contains(l, "told=1") || !strings.Contains(l, "statements_finished=0") || !strings.Contains(l, "statements_stopped=0") {
		t.Errorf("the shutdown's line does not count one connection told and no statement:\n%s", l)
	}
}

// A statement already running when the port shuts down finishes and is
// answered; the connection is told 57P01 after it.
func TestDrain_aRunningStatementFinishesWithinTheGrace(t *testing.T) {
	defer func(g time.Duration) { drainGrace = g }(drainGrace)
	drainGrace = 3 * time.Second
	started := make(chan struct{})
	release := make(chan struct{})
	p := &portLogin{run: func(ctx context.Context, _ string, _ RunOptions) (sqlsandbox.Result, error) {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return sqlsandbox.Result{}, ctx.Err()
		}
		return sqlsandbox.Result{Columns: oneColumn, Rows: [][]any{{json.Number("7")}}}, nil
	}}
	addr, logs, stop := drainPort(t, p)
	conn := dialAt(t, addr)
	type res struct {
		n   int
		err error
	}
	got := make(chan res, 1)
	go func() {
		var n int
		err := conn.QueryRow(context.Background(), "SELECT 7").Scan(&n)
		got <- res{n, err}
	}()
	<-started
	stopped := make(chan time.Duration, 1)
	go func() { stopped <- stop() }()
	time.Sleep(200 * time.Millisecond)
	close(release)
	r := <-got
	if r.err != nil || r.n != 7 {
		t.Fatalf("the statement running at the shutdown got %d, %v; want 7 and no error", r.n, r.err)
	}
	if took := <-stopped; took > 2500*time.Millisecond {
		t.Errorf("the shutdown took %v; it waits only for the statement, not the whole grace", took)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := conn.Exec(ctx, "SELECT 1"); pgCode(err) != "57P01" {
		t.Errorf("after the statement the client read %v, want SQLSTATE 57P01", err)
	}
	if l := logs.String(); !strings.Contains(l, "statements_finished=1") {
		t.Errorf("the shutdown's line does not count the statement that finished:\n%s", l)
	}
}

// A statement still running past the grace is stopped, and its client reads
// 57P01 for it, not a broken connection.
func TestDrain_aStatementPastTheGraceIsStoppedWith57P01(t *testing.T) {
	defer func(g time.Duration) { drainGrace = g }(drainGrace)
	drainGrace = 300 * time.Millisecond
	started := make(chan struct{})
	p := &portLogin{run: func(ctx context.Context, _ string, _ RunOptions) (sqlsandbox.Result, error) {
		close(started)
		<-ctx.Done()
		return sqlsandbox.Result{}, ctx.Err()
	}}
	addr, logs, stop := drainPort(t, p)
	conn := dialAt(t, addr)
	got := make(chan error, 1)
	go func() {
		_, err := conn.Exec(context.Background(), "SELECT 1")
		got <- err
	}()
	<-started
	took := stop()
	err := <-got
	if code := pgCode(err); code != "57P01" {
		t.Fatalf("the stopped statement's client read %v (code %q), want SQLSTATE 57P01", err, code)
	}
	if took > drainGrace+drainHardStop+time.Second {
		t.Errorf("the shutdown took %v, past the grace and the hard stop", took)
	}
	if l := logs.String(); !strings.Contains(l, "statements_stopped=1") {
		t.Errorf("the shutdown's line does not count the stopped statement:\n%s", l)
	}
}

// A connection that has not logged in is closed at once, as before: there is
// no session to tell, and the shutdown does not wait for it.
func TestDrain_aConnectionBeforeLoginIsClosedAtOnce(t *testing.T) {
	p := &portLogin{run: answer(oneColumn)}
	addr, logs, stop := drainPort(t, p)
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	time.Sleep(50 * time.Millisecond)
	if took := stop(); took > time.Second {
		t.Errorf("the shutdown waited %v for a connection that never logged in", took)
	}
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Error("the connection that never logged in is still open after the shutdown")
	}
	if strings.Contains(logs.String(), "told so") {
		t.Errorf("a connection that never logged in was counted as told:\n%s", logs.String())
	}
}
