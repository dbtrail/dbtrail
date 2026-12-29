//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
)

func shortSilentHolderLimit(t *testing.T, d time.Duration) {
	t.Helper()
	old := captureLockSilentHolderLimit
	captureLockSilentHolderLimit = d
	t.Cleanup(func() { captureLockSilentHolderLimit = old })
}

// bareHolder takes name on a session that never asks anything again: what
// the index sees of a holder whose machine is gone.
func bareHolder(t *testing.T, probe *sql.DB, name string) *sql.Conn {
	t.Helper()
	c, err := probe.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	var got sql.NullInt64
	if err := c.QueryRowContext(context.Background(), "SELECT GET_LOCK(?, 0)", name).Scan(&got); err != nil || got.Int64 != 1 {
		t.Fatalf("holder: got=%v err=%v", got, err)
	}
	return c
}

// A holder that stopped asking is ended, and the waiter takes the lock.
// Before: it waited for TCP keepalive, hours (#3888).
func TestIntegrationCaptureLockSilentHolderIsEnded_3888(t *testing.T) {
	shortCaptureLockTimings(t)
	shortSilentHolderLimit(t, 2*time.Second)
	dsn, name, probe := captureLockTestSetup(t)
	holder := bareHolder(t, probe, name)
	was := holderOf(t, probe, name)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start := time.Now()
	l, err := waitCaptureLock(ctx, dsn, name, nil, nil)
	if err != nil || l == nil {
		t.Fatalf("the waiter never took the lock of a silent holder: lock=%v err=%v", l, err)
	}
	defer l.Release()
	if took := time.Since(start); took < time.Second {
		t.Errorf("took the lock after %s, before the holder had been silent for the limit", took)
	}
	if now := holderOf(t, probe, name); now == 0 || now == was {
		t.Errorf("holder is %d (was %d), want the waiter's session", now, was)
	}
	// The old holder's session is gone: it learns of it at its next question.
	var one int
	if err := holder.QueryRowContext(context.Background(), "SELECT 1").Scan(&one); err == nil {
		t.Error("the silent holder's session still answers")
	}
}

// A holder that keeps asking is left alone, however long the other waits.
func TestIntegrationCaptureLockLiveHolderIsNotEnded_3888(t *testing.T) {
	shortCaptureLockTimings(t)
	shortSilentHolderLimit(t, 2*time.Second)
	dsn, name, _ := captureLockTestSetup(t)
	first, err := tryCaptureLock(context.Background(), dsn, name)
	if err != nil || first == nil {
		t.Fatalf("first: lock=%v err=%v", first, err)
	}
	defer first.Release()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if l, _ := waitCaptureLock(ctx, dsn, name, nil, nil); l != nil {
		l.Release()
		t.Fatal("the waiter took the lock of a holder that was asking")
	}
	if chanClosed(first.Lost()) {
		t.Fatal("the live holder lost its lock")
	}
}

// A holder whose statement is running (a slow index answering its question)
// is not idle, and is left alone.
func TestIntegrationCaptureLockBusyHolderIsNotEnded_3888(t *testing.T) {
	shortCaptureLockTimings(t)
	shortSilentHolderLimit(t, time.Second)
	dsn, name, probe := captureLockTestSetup(t)
	holder := bareHolder(t, probe, name)
	done := make(chan error, 1)
	go func() {
		var n int
		done <- holder.QueryRowContext(context.Background(), "SELECT SLEEP(5)").Scan(&n)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if l, _ := waitCaptureLock(ctx, dsn, name, nil, nil); l != nil {
		l.Release()
		t.Fatal("the waiter took the lock of a holder whose statement was running")
	}
	if err := <-done; err != nil {
		t.Fatalf("the holder's statement was cut: %v", err)
	}
}

// The holder is not dead, only cut off from the index, and comes back. Two
// captures writing at once is what taking a lock must never cause, so:
// the holder has given the lock up, by itself, BEFORE the waiter takes it;
// and when its network is back it does not get the lock again, nor end the
// new holder's session, which keeps asking.
func TestIntegrationCaptureLockCutOffHolderComesBack_3888(t *testing.T) {
	// Heartbeat 100 ms, the holder gives up after 1.5 s without an answer,
	// the waiter ends a session idle for 4 s: the order production has
	// (10 s and 15 s). The index counts idle time in whole seconds, so the
	// session can be ended a second early: 3 s at the least, still after.
	setCaptureLockTimings(t, 100*time.Millisecond, 100*time.Millisecond, 1500*time.Millisecond)
	shortSilentHolderLimit(t, 4*time.Second)
	direct, name, probe := captureLockTestSetup(t)
	dsn, proxy := throughProxy(t, direct)

	holder, err := tryCaptureLock(context.Background(), dsn, name)
	if err != nil || holder == nil {
		t.Fatalf("holder: lock=%v err=%v", holder, err)
	}
	defer holder.Release()
	// Cut off, nothing closed: the index keeps the holder's session.
	proxy.Freeze()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	next, err := waitCaptureLock(ctx, direct, name, nil, nil)
	if err != nil || next == nil {
		t.Fatalf("the waiter never took the lock: lock=%v err=%v", next, err)
	}
	defer next.Release()
	if !chanClosed(holder.Lost()) {
		t.Fatal("the waiter took the lock while the first holder still counted it as its own: both would write")
	}

	// The network is back.
	proxy.Thaw()
	if again, err := tryCaptureLock(context.Background(), dsn, name); again != nil {
		again.Release()
		t.Fatal("the holder that came back took the lock from the one that replaced it")
	} else if err != nil {
		t.Fatalf("the holder that came back could not ask: %v", err)
	}
	// It waits, as any second daemon, and the new holder keeps the lock.
	waitCtx, stop := context.WithTimeout(context.Background(), 6*time.Second)
	defer stop()
	if again, _ := waitCaptureLock(waitCtx, dsn, name, nil, nil); again != nil {
		again.Release()
		t.Fatal("the holder that came back took the lock while the new holder was asking")
	}
	if chanClosed(next.Lost()) {
		t.Fatal("the new holder lost the lock when the first one came back")
	}
	if id := holderOf(t, probe, name); id == 0 {
		t.Fatal("nobody holds the lock")
	}
}

// otherProcess opens a pool whose sessions carry another process's id, as
// the sessions of a second DBTrail do.
func otherProcess(t *testing.T, dsn, id string) *sql.DB {
	t.Helper()
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnectionAttributes = config.ProcessAttr + ":" + id
	db, err := config.Connect(cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// The silent holder's OTHER sessions are ended with its lock session: a
// batch it had on its way must not commit beside the rows of the capture
// that took over. Here the batch is a transaction left open.
func TestIntegrationCaptureLockSilentHolderLosesItsOtherSessions_3888(t *testing.T) {
	shortCaptureLockTimings(t)
	shortSilentHolderLimit(t, 2*time.Second)
	dsn, name, probe := captureLockTestSetup(t)
	var on string
	if err := probe.QueryRow("SELECT @@performance_schema").Scan(&on); err != nil || on != "1" {
		t.Skipf("performance_schema is off on the test index (%q, %v)", on, err)
	}
	if _, err := probe.Exec("CREATE TABLE late_batch (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	gone := otherProcess(t, dsn, "a-process-that-is-gone")
	holder := bareHolder(t, gone, name)
	_ = holder
	ctx := context.Background()
	batch, err := gone.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer batch.Close()
	if _, err := batch.ExecContext(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := batch.ExecContext(ctx, "INSERT INTO late_batch VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	// A session of this process, which must stay.
	mine, err := probe.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer mine.Close()

	wctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	l, err := waitCaptureLock(wctx, dsn, name, nil, nil)
	if err != nil || l == nil {
		t.Fatalf("the waiter never took the lock: lock=%v err=%v", l, err)
	}
	defer l.Release()

	if _, err := batch.ExecContext(ctx, "COMMIT"); err == nil {
		t.Error("the gone process's open batch committed after the takeover")
	}
	var n int
	if err := probe.QueryRow("SELECT COUNT(*) FROM late_batch").Scan(&n); err != nil || n != 0 {
		t.Errorf("late_batch holds %d rows (%v), want none: the batch was not rolled back", n, err)
	}
	var one int
	if err := mine.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
		t.Errorf("a session of another process was ended too: %v", err)
	}
}

// A silent holder of this very process (a lock session the index has not
// finished closing) is ended alone: the process's other sessions stay.
func TestIntegrationCaptureLockOwnSilentSessionKeepsTheOthers_3888(t *testing.T) {
	shortCaptureLockTimings(t)
	shortSilentHolderLimit(t, 2*time.Second)
	dsn, name, _ := captureLockTestSetup(t)
	own, err := config.Connect(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer own.Close()
	bareHolder(t, own, name)
	ctx := context.Background()
	other, err := own.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()

	wctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	l, err := waitCaptureLock(wctx, dsn, name, nil, nil)
	if err != nil || l == nil {
		t.Fatalf("the waiter never took the lock: lock=%v err=%v", l, err)
	}
	defer l.Release()
	var one int
	if err := other.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
		t.Errorf("this process ended its own session: %v", err)
	}
}
