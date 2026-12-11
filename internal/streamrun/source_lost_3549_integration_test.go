//go:build integration

package streamrun

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// tcpGate forwards a local address to the test MySQL and can be shut, as a
// source host that goes down (connections cut, new ones refused), and opened
// again on the same address.
type tcpGate struct {
	t      *testing.T
	addr   string
	target string
	mu     sync.Mutex
	ln     net.Listener
	conns  []net.Conn
}

func newTCPGate(t *testing.T, target string) *tcpGate {
	g := &tcpGate{t: t, target: target}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g.addr = ln.Addr().String()
	g.serve(ln)
	t.Cleanup(g.shut)
	return g
}

func (g *tcpGate) serve(ln net.Listener) {
	g.mu.Lock()
	g.ln = ln
	g.mu.Unlock()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", g.target)
			if err != nil {
				c.Close()
				continue
			}
			g.mu.Lock()
			g.conns = append(g.conns, c, up)
			g.mu.Unlock()
			go func() { io.Copy(up, c); up.Close() }()
			go func() { io.Copy(c, up); c.Close() }()
		}
	}()
}

// shut closes the listener and every connection through it.
func (g *tcpGate) shut() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ln != nil {
		g.ln.Close()
		g.ln = nil
	}
	for _, c := range g.conns {
		c.Close()
	}
	g.conns = nil
}

// open listens on the same address again.
func (g *tcpGate) open() {
	var ln net.Listener
	var err error
	for range 50 {
		if ln, err = net.Listen("tcp", g.addr); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		g.t.Fatalf("listen again on %s: %v", g.addr, err)
	}
	g.serve(ln)
}

// #3549, through the real replication client: the source goes away while
// capture runs. The client reconnects by itself and One keeps running; the
// checkpoints of that time must report a lost source, with the client's
// error, and no progress; once the source is back and sends again, progress.
func TestIntegrationSourceLostIsNotProgress_3549(t *testing.T) {
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	sourceDB, sourceName := testutil.CreateTestDB(t)
	var logBin string
	if err := sourceDB.QueryRow("SELECT @@log_bin").Scan(&logBin); err != nil || logBin != "1" {
		t.Skip("skipping: binary logging not enabled on test MySQL")
	}
	testutil.MustExec(t, sourceDB, "CREATE TABLE beats (id INT AUTO_INCREMENT PRIMARY KEY, at DATETIME(6) NOT NULL)")

	old := sourceSilentAfter
	sourceSilentAfter = 3 * time.Second
	t.Cleanup(func() { sourceSilentAfter = old })

	srcCfg, err := drivermysql.ParseDSN(testutil.IntegrationDSN(sourceName))
	if err != nil {
		t.Fatal(err)
	}
	gate := newTCPGate(t, srcCfg.Addr)
	srcCfg.Addr = gate.addr

	// The source writes all along, straight to MySQL, so a connected stream
	// never waits as long as sourceSilentAfter (the heartbeat is 30s).
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for ctx.Err() == nil {
			sourceDB.Exec("INSERT INTO beats (at) VALUES (NOW(6))")
			time.Sleep(200 * time.Millisecond)
		}
	}()

	var checkpoints atomic.Int64
	var label atomic.Value // OnMetricsSource
	var mu sync.Mutex
	var lost []string
	var lostSince []time.Time
	cfg := Config{
		IndexDSN:   testutil.IntegrationDSN(indexName),
		SourceDSN:  srcCfg.FormatDSN(),
		Flavor:     gomysql.MySQLFlavor,
		ServerID:   99549,
		BatchSize:  1,
		Schemas:    sourceName,
		Checkpoint: 1,
		GapTimeout: 30,
		Format:     "text",
		SSLMode:    "preferred",
		Deps:       testStreamDeps(),
		Hooks: &Hooks{
			OnCheckpoint:    func() { checkpoints.Add(1) },
			OnMetricsSource: func(l string) { label.Store(l) },
			OnSourceLost: func(since time.Time, reason string) {
				mu.Lock()
				lost = append(lost, reason)
				lostSince = append(lostSince, since)
				mu.Unlock()
			},
		},
	}
	errCh := make(chan error, 1)
	go func() { errCh <- One(ctx, cfg) }()
	waitFor := func(what string, limit time.Duration, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(limit)
		for !cond() {
			select {
			case err := <-errCh:
				t.Fatalf("the stream ended while waiting for %s: %v", what, err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	lostCount := func() int { mu.Lock(); defer mu.Unlock(); return len(lost) }

	waitFor("the first checkpoint", 60*time.Second, func() bool { return checkpoints.Load() > 0 })
	// The label the main source's status line keys on: this run's metrics
	// label, its server identity when no MetricsSource is set.
	if l, _ := label.Load().(string); l == "" {
		t.Error("OnMetricsSource did not fire with the stream's metrics label")
	}
	if n := lostCount(); n != 0 {
		t.Fatalf("a connected stream reported a lost source %d times: %v", n, lost)
	}

	// The source host goes down.
	downAt := time.Now()
	gate.shut()
	waitFor("a checkpoint to report the lost source", 30*time.Second, func() bool { return lostCount() >= 2 })
	atLost := checkpoints.Load()
	time.Sleep(2500 * time.Millisecond)
	if got := checkpoints.Load(); got != atLost {
		t.Fatalf("%d checkpoints counted as progress while the source was down", got-atLost)
	}
	mu.Lock()
	reason, since := lost[len(lost)-1], lostSince[len(lostSince)-1]
	mu.Unlock()
	if !strings.Contains(reason, "reconnecting fails") || !strings.Contains(reason, "connection refused") {
		t.Errorf("reason = %q, want the client's error (connection refused)", reason)
	}
	if strings.Contains(reason, "\n") {
		t.Errorf("reason carries the client's stack trace: %q", reason)
	}
	if since.After(downAt.Add(time.Second)) || since.Before(downAt.Add(-5*time.Second)) {
		t.Errorf("since = %v, want about when the source went down (%v)", since, downAt)
	}
	select {
	case err := <-errCh:
		t.Fatalf("One returned while the source was down (the client should reconnect by itself): %v", err)
	default:
	}

	// The source comes back.
	gate.open()
	before := checkpoints.Load()
	waitFor("progress after the source is back", 60*time.Second, func() bool { return checkpoints.Load() > before })
	nLost := lostCount()
	time.Sleep(2500 * time.Millisecond)
	mu.Lock()
	late := append([]string(nil), lost[nLost:]...)
	mu.Unlock()
	if len(late) != 0 {
		t.Errorf("the source is back, yet a checkpoint still reported it lost: %v", late)
	}

	cancel()
	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("One: %v", err)
	}
}
