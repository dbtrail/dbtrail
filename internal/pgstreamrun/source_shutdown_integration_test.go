//go:build integration

package pgstreamrun_test

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/pgstreamrun"
)

// stoppableSource is the PostgreSQL a test may stop and start, or a skip.
func stoppableSource(t *testing.T) (dsn, stopCmd, startCmd string) {
	t.Helper()
	dsn = os.Getenv("BINTRAIL_TEST_PG_STOPPABLE_DSN")
	stopCmd, startCmd = os.Getenv("BINTRAIL_TEST_PG_STOP_CMD"), os.Getenv("BINTRAIL_TEST_PG_START_CMD")
	if dsn == "" || stopCmd == "" || startCmd == "" {
		t.Skip("skipping: BINTRAIL_TEST_PG_STOPPABLE_DSN, BINTRAIL_TEST_PG_STOP_CMD and BINTRAIL_TEST_PG_START_CMD not set (a PostgreSQL this test may stop)")
	}
	return dsn, stopCmd, startCmd
}

// stopSource stops the source in fast mode, requiring it down within 15s.
func stopSource(t *testing.T, stopCmd string) {
	t.Helper()
	const limit = 15 * time.Second
	took := runShell(t, stopCmd, 2*limit)
	if took > limit {
		t.Fatalf("PostgreSQL took %s to stop with a capture connected, want under %s", took.Round(time.Millisecond), limit)
	}
	t.Logf("PostgreSQL stopped in %s with a capture connected", took.Round(time.Millisecond))
}

// waitEndedWithError waits for a capture whose source went away to end, with
// an error (its supervisor starts it again).
func waitEndedWithError(t *testing.T, ended <-chan error) {
	t.Helper()
	select {
	case err := <-ended:
		if err == nil {
			t.Fatal("the capture returned nil after its source shut down; want an error so its supervisor starts it again")
		}
		t.Logf("capture ended: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("the capture did not end after its source shut down")
	}
}

// restartSource starts the source again and points the rig at it.
func (r *resumeRig) restartSource(dsn, startCmd string) {
	r.t.Helper()
	runShell(r.t, startCmd, time.Minute)
	var pg *pgx.Conn
	waitFor(r.t, 60*time.Second, func() bool {
		c, err := pgx.Connect(r.ctx, dsn)
		if err != nil {
			return false
		}
		pg = c
		return true
	}, "PostgreSQL back up")
	r.pg = pg
	r.t.Cleanup(func() {
		bg := context.Background()
		_, _ = pg.Exec(bg, "DROP PUBLICATION IF EXISTS "+r.cfg.Publication)
		_, _ = pg.Exec(bg, "DROP TABLE IF EXISTS "+r.tbl)
		_, _ = pg.Exec(bg, "SELECT pg_drop_replication_slot($1) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", r.slot)
		pg.Close(bg)
	})
}

// TestIntegrationPGSourceFastShutdownNotHeld stops the source in fast mode
// (what `systemctl stop` asks for with the RHEL and Debian units) while a
// capture is connected and idle, then starts it again: the server must be
// down within seconds, the capture must end with an error (its supervisor
// starts it again), and a new capture must go on with every row in the index
// once.
//
// It needs a PostgreSQL the test may stop and start:
// BINTRAIL_TEST_PG_STOPPABLE_DSN, BINTRAIL_TEST_PG_STOP_CMD (asks for a fast
// shutdown and returns once the server is down) and BINTRAIL_TEST_PG_START_CMD.
func TestIntegrationPGSourceFastShutdownNotHeld(t *testing.T) {
	dsn, stopCmd, startCmd := stoppableSource(t)
	r := newResumeRigOn(t, dsn, "srcstop", 1000)

	_, ended := r.startRun()
	r.insert(1)
	r.waitSavedAt(1)
	time.Sleep(time.Second) // idle, everything saved

	stopSource(t, stopCmd)
	waitEndedWithError(t, ended)
	r.restartSource(dsn, startCmd)

	stop := r.start()
	r.insert(2)
	r.waitSavedAt(2)
	stop()
	if got := r.copies(); got != "1:1 2:1" {
		t.Errorf("after the source restarted the index holds %q, want each row once (1:1 2:1)", got)
	}
}

// TestIntegrationPGSourceFastShutdownWithUnsavedRow: the source is stopped
// while the capture holds a transaction it received and has not saved. The
// server still stops within seconds, the slot is not confirmed past what the
// index saved, and the capture after the restart gets that transaction again:
// every row in the index once.
func TestIntegrationPGSourceFastShutdownWithUnsavedRow(t *testing.T) {
	dsn, stopCmd, startCmd := stoppableSource(t)
	r := newResumeRigOn(t, dsn, "srcunsaved", 1000)

	stop := r.start()
	r.insert(1)
	r.waitSavedAt(1)
	stop()

	// Nothing but the end of the run would save in this one.
	t.Setenv(indexer.CommitWithinEnv, "1h")
	second := r.cfg
	second.Checkpoint = time.Hour
	var commits atomic.Int64
	restore := pgstreamrun.SetBeforeWriteForTest(func(step string) {
		if step == "received" {
			commits.Add(1)
		}
	})
	ended := make(chan error, 1)
	go func() { ended <- pgstreamrun.One(r.ctx, second) }()
	waitFor(t, 20*time.Second, r.slotActive, "replication slot active")
	r.insert(2)
	// The first commit is the saved transaction, which PostgreSQL sends again.
	waitFor(t, 20*time.Second, func() bool { return commits.Load() >= 2 }, "the second transaction received")
	if got := r.copies(); got != "1:1" {
		t.Fatalf("before the stop the index holds %q, want 1:1 (row 2 received, not saved)", got)
	}
	time.Sleep(time.Second)

	stopSource(t, stopCmd)
	waitEndedWithError(t, ended)
	restore()
	t.Setenv(indexer.CommitWithinEnv, "")
	saved := r.saved()
	r.restartSource(dsn, startCmd)
	var confirmed string
	if err := r.pg.QueryRow(r.ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1", r.slot).Scan(&confirmed); err != nil {
		t.Fatalf("read confirmed_flush_lsn: %v", err)
	}
	if lsn, err := pglogrepl.ParseLSN(confirmed); err != nil || uint64(lsn) > saved {
		t.Fatalf("the slot was confirmed through %s, past the position the index saved %s (%v)", confirmed, pglogrepl.LSN(saved), err)
	}

	stop = r.start()
	r.insert(3)
	r.waitSavedAt(3)
	stop()
	if got := r.copies(); got != "1:1 2:1 3:1" {
		t.Errorf("after the source restarted the index holds %q, want each row once (1:1 2:1 3:1)", got)
	}
}

// runShell runs cmd under sh, failing the test if it fails or outlasts
// limit, and returns how long it took.
func runShell(t *testing.T, cmd string, limit time.Duration) time.Duration {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	c := exec.CommandContext(ctx, "sh", "-c", cmd)
	c.WaitDelay = 5 * time.Second // a child left holding the output must not hold the test
	start := time.Now()
	out, err := c.CombinedOutput()
	took := time.Since(start)
	if err != nil {
		t.Fatalf("%q failed after %s: %v: %s", cmd, took.Round(time.Millisecond), err, strings.TrimSpace(string(out)))
	}
	return took
}
