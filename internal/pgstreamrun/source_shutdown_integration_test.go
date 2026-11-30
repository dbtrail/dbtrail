//go:build integration

package pgstreamrun_test

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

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
	dsn := os.Getenv("BINTRAIL_TEST_PG_STOPPABLE_DSN")
	stopCmd, startCmd := os.Getenv("BINTRAIL_TEST_PG_STOP_CMD"), os.Getenv("BINTRAIL_TEST_PG_START_CMD")
	if dsn == "" || stopCmd == "" || startCmd == "" {
		t.Skip("skipping: BINTRAIL_TEST_PG_STOPPABLE_DSN, BINTRAIL_TEST_PG_STOP_CMD and BINTRAIL_TEST_PG_START_CMD not set (a PostgreSQL this test may stop)")
	}
	r := newResumeRigOn(t, dsn, "srcstop", 1000)

	_, ended := r.startRun()
	r.insert(1)
	r.waitSavedAt(1)
	time.Sleep(time.Second) // idle, everything saved

	const limit = 15 * time.Second
	took := runShell(t, stopCmd, 2*limit)
	if took > limit {
		t.Fatalf("PostgreSQL took %s to stop with a capture connected, want under %s", took.Round(time.Millisecond), limit)
	}
	t.Logf("PostgreSQL stopped in %s with a capture connected", took.Round(time.Millisecond))
	select {
	case err := <-ended:
		if err == nil {
			t.Fatal("the capture returned nil after its source shut down; want an error so its supervisor starts it again")
		}
		t.Logf("capture ended: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("the capture did not end after its source shut down")
	}

	runShell(t, startCmd, time.Minute)
	var pg *pgx.Conn
	waitFor(t, 60*time.Second, func() bool {
		c, err := pgx.Connect(r.ctx, dsn)
		if err != nil {
			return false
		}
		pg = c
		return true
	}, "PostgreSQL back up")
	r.pg = pg
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pg.Exec(bg, "DROP PUBLICATION IF EXISTS "+r.cfg.Publication)
		_, _ = pg.Exec(bg, "DROP TABLE IF EXISTS "+r.tbl)
		_, _ = pg.Exec(bg, "SELECT pg_drop_replication_slot($1) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", r.slot)
		pg.Close(bg)
	})

	stop := r.start()
	r.insert(2)
	r.waitSavedAt(2)
	stop()
	if got := r.copies(); got != "1:1 2:1" {
		t.Errorf("after the source restarted the index holds %q, want each row once (1:1 2:1)", got)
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
