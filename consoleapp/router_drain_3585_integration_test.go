//go:build integration

package consoleapp

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3585, against a real MySQL: the router's stop. The source answers
// SLEEP(n); the copy answers a DuckDB statement that never ends on its own.

// drainRouter3585 is a router with a drain of timeout, over a server whose
// source is a real MySQL and whose copy is on disk.
type drainRouter3585 struct {
	addr    string
	id      string
	srcDB   *sql.DB
	drain   *portDrain
	cancel  context.CancelFunc
	// ended is closed when the router returned.
	ended   chan struct{}
	stopped time.Time
	port    *routerPort
	files   routerFiles
}

func startDrainRouter3585(t *testing.T, timeout time.Duration) *drainRouter3585 {
	t.Helper()
	testutil.SkipIfNoMySQL(t)
	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)
	srcDB, srcName := testutil.CreateTestDB(t)
	for _, q := range []string{
		"CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, status VARCHAR(32))",
		"INSERT INTO orders VALUES (1,'live'),(2,'live'),(3,'live')",
	} {
		if _, err := srcDB.Exec(q); err != nil {
			t.Fatalf("%.80s: %v", q, err)
		}
	}
	sourceDSN := testutil.IntegrationDSN(srcName)
	baseDir := t.TempDir()
	writeRoutingBaseline(t, baseDir, srcName, time.Hour, 2)
	f := newRouterFiles(t)
	ent, err := f.owner.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	st := f.settings("tok")
	f.savePortFile(t, true, "made-in-the-web")
	st.Policy = readrouter.Policy{ScanRows: 1000}
	st.DrainTimeout = timeout
	st.drain = newPortDrain(timeout)
	srv, runner, err := newRouterConsole(st, console.SQLPool{Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	ctx, cancel := context.WithCancel(context.Background())
	srv.RefreshFollowedFiles()
	r := &drainRouter3585{addr: freeAddr(t), id: ent.ID, srcDB: srcDB, drain: st.drain, cancel: cancel, ended: make(chan struct{}), files: f}
	port := &routerPort{srv: srv, addr: r.addr, cfg: routerFlashbackConfig(st), poll: 50 * time.Millisecond, out: &bytes.Buffer{}}
	r.port = port
	go func() {
		// As runRouter serves it: the files followed through the stop.
		if err := port.serveFollowing(ctx, 50*time.Millisecond); err != nil {
			t.Errorf("the router ended with %v", err)
		}
		close(r.ended)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-r.ended:
		case <-time.After(60 * time.Second):
			t.Error("the router did not return")
		}
	})
	waitUntil(t, "the port to open", func() bool { return port.listening() != "" })
	return r
}

// sigterm is the first signal: the drain begins, then the port's context
// ends, in that order, as drainOnSignals does.
func (r *drainRouter3585) sigterm() {
	r.stopped = time.Now()
	r.drain.begin()
	r.cancel()
}

// served waits for the router to return and says how long after the stop.
func (r *drainRouter3585) served(t *testing.T, within time.Duration) time.Duration {
	t.Helper()
	select {
	case <-r.ended:
		return time.Since(r.stopped)
	case <-time.After(within):
		t.Fatalf("the router did not return within %v of the stop", within)
		return 0
	}
}

// pinned is one connection of the port, as a client holds it.
func pinned(t *testing.T, addr, user string) *sql.Conn {
	t.Helper()
	db := openFlashback(t, addr, user, "tok", "")
	t.Cleanup(func() { db.Close() })
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.PingContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	return c
}

func mysqlNumber(err error) uint16 {
	var me *drivermysql.MySQLError
	if errors.As(err, &me) {
		return me.Number
	}
	return 0
}

// run runs q on c in the background.
func run(c *sql.Conn, q string) <-chan error {
	out := make(chan error, 1)
	go func() {
		var v sql.NullString
		out <- c.QueryRowContext(context.Background(), q).Scan(&v)
	}()
	return out
}

const endlessCopyStatement = "SELECT sum(i * i) FROM range(100000000000) t(i)"

// A statement forwarded to the source that ends inside the drain timeout is
// answered with its result, not cut.
func TestIntegrationRouterDrain_aStatementThatEndsInTimeIsAnswered_3585(t *testing.T) {
	r := startDrainRouter3585(t, 15*time.Second)
	c := pinned(t, r.addr, r.id)
	got := run(c, "SELECT SLEEP(3)")
	time.Sleep(500 * time.Millisecond)
	r.sigterm()
	if err := <-got; err != nil {
		t.Fatalf("SLEEP(3), running when the router was stopped with 15s to drain, read %v; want its answer", err)
	}
	took := r.served(t, 20*time.Second)
	if took > 10*time.Second {
		t.Errorf("the router took %v to stop for a statement of 3s", took)
	}
	t.Logf("SLEEP(3) answered; the router returned %v after SIGTERM", took.Round(time.Millisecond))
}

// A statement on the copy that does not end is stopped at the timeout and
// answered with 1053.
func TestIntegrationRouterDrain_aCopyStatementPastTheTimeoutGets1053_3585(t *testing.T) {
	r := startDrainRouter3585(t, 2*time.Second)
	c := pinned(t, r.addr, r.id+console.CopyOnlySuffix)
	got := run(c, endlessCopyStatement)
	time.Sleep(time.Second)
	r.sigterm()
	err := <-got
	after := time.Since(r.stopped)
	if mysqlNumber(err) != 1053 {
		t.Fatalf("the copy statement read %v after %v; want error 1053", err, after)
	}
	if after < 2*time.Second || after > 8*time.Second {
		t.Errorf("1053 came %v after the stop, want right after the 2s timeout", after)
	}
	r.served(t, 10*time.Second)
	t.Logf("copy statement: %v, %v after SIGTERM", err, after.Round(time.Millisecond))
}

// A statement forwarded to the source that does not end is answered with
// 1053 at the timeout too.
func TestIntegrationRouterDrain_aForwardedStatementPastTheTimeoutGets1053_3585(t *testing.T) {
	r := startDrainRouter3585(t, 2*time.Second)
	c := pinned(t, r.addr, r.id)
	var thread int64
	if err := c.QueryRowContext(context.Background(), "SELECT CONNECTION_ID()").Scan(&thread); err != nil {
		t.Fatal(err)
	}
	got := run(c, "SELECT SLEEP(60)")
	time.Sleep(500 * time.Millisecond)
	r.sigterm()
	err := <-got
	after := time.Since(r.stopped)
	if mysqlNumber(err) != 1053 {
		t.Fatalf("SLEEP(60) read %v after %v; want error 1053", err, after)
	}
	if after > 8*time.Second {
		t.Errorf("1053 came %v after the stop", after)
	}
	r.served(t, 10*time.Second)
	t.Logf("forwarded statement: %v, %v after SIGTERM", err, after.Round(time.Millisecond))
	// The statement is not left running on the source for nobody: the
	// router ends it there too (KILL with the forwarding account).
	waitUntil(t, "the stopped statement's thread to leave the source", func() bool {
		var n int
		_ = r.srcDB.QueryRow("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ?", thread).Scan(&n)
		return n == 0
	})
}

// An idle connection inside a transaction it opened on the source is closed
// at once: the drain waits for statements, not for transactions. Its
// connection to the source goes with it, which ends the transaction there.
func TestIntegrationRouterDrain_anIdleOpenTransactionIsClosedAtOnce_3585(t *testing.T) {
	r := startDrainRouter3585(t, time.Hour)
	c := pinned(t, r.addr, r.id)
	if _, err := c.ExecContext(context.Background(), "BEGIN"); err != nil {
		t.Fatal(err)
	}
	var thread int64
	if err := c.QueryRowContext(context.Background(), "SELECT CONNECTION_ID()").Scan(&thread); err != nil {
		t.Fatal(err)
	}
	r.sigterm()
	took := r.served(t, 10*time.Second)
	if took > 5*time.Second {
		t.Errorf("an idle connection held the stop %v (the timeout is an hour)", took)
	}
	waitUntil(t, "the source's connection of that client to end", func() bool {
		var n int
		_ = r.srcDB.QueryRow("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ?", thread).Scan(&n)
		return n == 0
	})
	if err := c.PingContext(context.Background()); err == nil {
		t.Fatal("the idle connection is still open after the stop")
	}
}

// A second SIGTERM stops a running statement at once, long before the
// timeout.
func TestIntegrationRouterDrain_aSecondSignalStopsAtOnce_3585(t *testing.T) {
	r := startDrainRouter3585(t, time.Hour)
	c := pinned(t, r.addr, r.id+console.CopyOnlySuffix)
	got := run(c, endlessCopyStatement)
	time.Sleep(time.Second)
	r.sigterm()
	time.Sleep(500 * time.Millisecond)
	r.drain.cutNow()
	err := <-got
	if after := time.Since(r.stopped); mysqlNumber(err) != 1053 || after > 6*time.Second {
		t.Fatalf("after a second signal: %v, %v after the first; want 1053 right away", err, after)
	}
	r.served(t, 10*time.Second)
}

// Without the stop begun (the password withdrawn, the port turned off) a
// running statement's connection is closed at once, as before: the drain
// is not a way to keep serving someone who was put out.
func TestIntegrationRouterDrain_aWithdrawalDoesNotWait_3585(t *testing.T) {
	r := startDrainRouter3585(t, time.Hour)
	c := pinned(t, r.addr, r.id+console.CopyOnlySuffix)
	got := run(c, endlessCopyStatement)
	time.Sleep(time.Second)
	r.stopped = time.Now()
	r.cancel()
	select {
	case err := <-got:
		if mysqlNumber(err) == 1053 {
			t.Errorf("a withdrawal answered 1053, as a stop does")
		}
		if err == nil {
			t.Fatal("the endless statement answered")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a withdrawal waited on the drain: the statement is still running 5s later")
	}
	r.served(t, 10*time.Second)
}

// The copies a router checks for /readyz: a server whose copy's folder is not
// there yet (its first copy not taken) is not counted as unreadable, one whose
// folder cannot be listed is, and one with a snapshot is read.
func TestIntegrationRouterCopyStates_3585(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)
	_, srcName := testutil.CreateTestDB(t)
	good := t.TempDir()
	writeRoutingBaseline(t, good, srcName, time.Hour, 2)
	broken := t.TempDir() + "/not-a-folder"
	if err := os.WriteFile(broken, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	f := newRouterFiles(t)
	add := func(name, dir string) string {
		e, err := f.owner.Add(console.ServerEntry{Name: name, DSN: indexDSN, SourceDSN: testutil.IntegrationDSN(srcName), BaselineDir: dir})
		if err != nil {
			t.Fatal(err)
		}
		return e.ID
	}
	okID := add("withcopy", good)
	notYetID := add("nocopyyet", t.TempDir()+"/made-at-first-copy")
	brokenID := add("broken", broken)
	noneID := add("nocopyatall", "")
	// The copy is fine and the index is away: not this copy failing.
	idxDown, err := f.owner.Add(console.ServerEntry{Name: "indexdown", DSN: "u:p@tcp(127.0.0.1:1)/idx", SourceDSN: testutil.IntegrationDSN(srcName), BaselineDir: good})
	if err != nil {
		t.Fatal(err)
	}
	st := f.settings("tok")
	srv, runner, err := newRouterConsole(st, console.SQLPool{Workers: 1, Threads: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	srv.RefreshFollowedFiles()
	at, bad := srv.CopyStates(context.Background())
	if at[okID].IsZero() {
		t.Errorf("the server with a snapshot has no snapshot time: %v", at)
	}
	if _, ok := bad[notYetID]; ok {
		t.Errorf("a server whose first copy was not taken counts as unreadable: %v", bad[notYetID])
	}
	if _, ok := bad[idxDown.ID]; ok {
		t.Errorf("a server whose index is away and whose copy is fine counts as unreadable: %v", bad[idxDown.ID])
	}
	if _, ok := bad[noneID]; ok {
		t.Errorf("a server with no snapshot and no archive counts as unreadable: %v", bad[noneID])
	}
	if _, ok := bad[brokenID]; !ok {
		t.Errorf("a copy folder that cannot be listed is not counted as unreadable: %v", bad)
	}
	if _, ok := bad[okID]; ok {
		t.Errorf("the readable copy counts as unreadable: %v", bad[okID])
	}
}

// The port turned off in the web interface while statements drain: the
// router still follows its files during the stop, and stops the running
// statement now rather than at the end of the hour.
func TestIntegrationRouterDrain_turnedOffDuringTheStopCutsNow_3585(t *testing.T) {
	r := startDrainRouter3585(t, time.Hour)
	c := pinned(t, r.addr, r.id+console.CopyOnlySuffix)
	got := run(c, endlessCopyStatement)
	time.Sleep(time.Second)
	r.sigterm()
	time.Sleep(300 * time.Millisecond)
	r.files.savePortFile(t, false, "made-in-the-web")
	select {
	case err := <-got:
		if mysqlNumber(err) != 1053 {
			t.Fatalf("after the port was turned off during the stop: %v, want 1053", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the port was turned off during the stop and the statement still runs 10s later: the files are not followed during the stop")
	}
	r.served(t, 10*time.Second)
}

// A withdrawal that lands just before the stop (the port's context ends
// with the withdrawal as its cause, then the drain begins before the port
// looks) closes the connections at once, as a withdrawal does: the drain is
// not a way to keep serving someone who was put out.
func TestIntegrationRouterDrain_aWithdrawalJustBeforeTheStopDoesNotWait_3585(t *testing.T) {
	r := startDrainRouter3585(t, time.Hour)
	c := pinned(t, r.addr, r.id+console.CopyOnlySuffix)
	got := run(c, endlessCopyStatement)
	time.Sleep(time.Second)
	// The order of the window, made certain: the drain has begun when the
	// port reads why its context ended, and that reason is the withdrawal.
	r.drain.begin()
	r.port.mu.Lock()
	stop := r.port.stop
	r.port.mu.Unlock()
	stop()
	select {
	case err := <-got:
		if err == nil {
			t.Fatal("the endless statement answered")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a withdrawal that came before the stop waited on the drain")
	}
}
