//go:build integration

package pgcapture_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// stopRig is a capture of one table with a consumer that acknowledges every
// commit as soon as it arrives, as pgstreamrun does after saving it.
type stopRig struct {
	t     *testing.T
	ctx   context.Context
	setup *pgx.Conn
	slot  string
	tbl   string
	cap   *pgcapture.Capturer
	ack   bool // acknowledge commits; false holds every acknowledgement back

	mu      sync.Mutex
	commits []uint64
	rows    int

	runErr chan error
	cancel context.CancelFunc
}

func newStopRig(t *testing.T, baseDSN, name string, ack bool) *stopRig {
	t.Helper()
	ctx := context.Background()
	setup, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatalf("connect setup conn: %v", err)
	}
	r := &stopRig{t: t, ctx: ctx, setup: setup, slot: "bintrail_pgstop_" + name, tbl: "pgstop_" + name, ack: ack}
	pub := r.slot + "_pub"
	drop := func() {
		bg := context.Background()
		_, _ = setup.Exec(bg, "DROP PUBLICATION IF EXISTS "+pub)
		_, _ = setup.Exec(bg, "DROP TABLE IF EXISTS "+r.tbl)
		_, _ = setup.Exec(bg, "SELECT pg_drop_replication_slot($1) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", r.slot)
	}
	drop()
	t.Cleanup(func() {
		// The server may be gone (the shutdown test stops it).
		if !setup.IsClosed() {
			drop()
			setup.Close(context.Background())
		}
	})
	for _, q := range []string{
		fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", r.tbl),
		fmt.Sprintf("ALTER TABLE %s REPLICA IDENTITY FULL", r.tbl),
		fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, r.tbl),
	} {
		if _, err := setup.Exec(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}

	runCtx, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	t.Cleanup(cancel)
	r.cap = pgcapture.New(pgcapture.Config{
		ReplDSN:         replDSN(baseDSN),
		QueryDSN:        baseDSN,
		SlotName:        r.slot,
		Publication:     pub,
		Filters:         event.Filters{Tables: map[string]bool{"public." + r.tbl: true}},
		StandbyInterval: 200 * time.Millisecond,
	})
	events := make(chan event.Event, 64)
	r.runErr = make(chan error, 1)
	go func() { r.runErr <- r.cap.Run(runCtx, events) }()
	go func() {
		for {
			select {
			case ev := <-events:
				r.mu.Lock()
				switch ev.EventType {
				case event.EventCommit:
					r.commits = append(r.commits, ev.EndPos)
					if r.ack {
						r.cap.AckCommitted(ev.EndPos)
					}
				case event.EventInsert, event.EventUpdate, event.EventDelete:
					r.rows++
				}
				r.mu.Unlock()
			case <-runCtx.Done():
				return
			}
		}
	}()
	waitFor(t, 15*time.Second, func() bool {
		var active, hasFlush bool
		if err := setup.QueryRow(ctx, "SELECT active, confirmed_flush_lsn IS NOT NULL FROM pg_replication_slots WHERE slot_name=$1", r.slot).Scan(&active, &hasFlush); err != nil {
			return false
		}
		return active && hasFlush
	}, "replication slot active with a confirmed_flush_lsn")
	return r
}

func (r *stopRig) insert(id int) {
	r.t.Helper()
	if _, err := r.setup.Exec(r.ctx, fmt.Sprintf("INSERT INTO %s VALUES ($1, 'x')", r.tbl), id); err != nil {
		r.t.Fatalf("insert %d: %v", id, err)
	}
}

func (r *stopRig) waitCommits(n int) uint64 {
	r.t.Helper()
	var last uint64
	waitFor(r.t, 15*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		if len(r.commits) >= n {
			last = r.commits[n-1]
			return true
		}
		return false
	}, fmt.Sprintf("%d commit(s) received", n))
	return last
}

// walsender is what the slot's walsender has sent and what this client has
// reported flushed: PostgreSQL lets a walsender end at shutdown only once the
// two are equal (WalSndDone).
func (r *stopRig) walsender() (sent, flushed pglogrepl.LSN, ok bool) {
	var s, f string
	err := r.setup.QueryRow(r.ctx, `SELECT r.sent_lsn::text, COALESCE(r.flush_lsn, '0/0'::pg_lsn)::text
		FROM pg_stat_replication r JOIN pg_replication_slots s ON s.active_pid = r.pid
		WHERE s.slot_name = $1`, r.slot).Scan(&s, &f)
	if err != nil {
		return 0, 0, false
	}
	sent, err1 := pglogrepl.ParseLSN(s)
	flushed, err2 := pglogrepl.ParseLSN(f)
	return sent, flushed, err1 == nil && err2 == nil
}

// TestCapturer_CaughtUpReportsSentPosition: once every commit received is
// acknowledged and the source is quiet, the capture reports flushed the
// position the walsender has sent. That equality is what PostgreSQL waits for
// before a walsender may end at shutdown; a capture that only ever reports its
// last commit holds `pg_ctl stop -m fast` (and systemctl stop) open for as
// long as it stays connected.
func TestCapturer_CaughtUpReportsSentPosition(t *testing.T) {
	baseDSN := testutil.SkipIfNoPostgres(t)
	r := newStopRig(t, baseDSN, "caughtup", true)
	r.insert(1)
	commit := r.waitCommits(1)
	var sent, flushed pglogrepl.LSN
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		var ok bool
		if sent, flushed, ok = r.walsender(); ok && sent > pglogrepl.LSN(commit) && flushed == sent {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("the capture never reported flushed what the walsender sent (sent %s, flushed %s, last commit %s): PostgreSQL's shutdown waits on that",
		sent, flushed, pglogrepl.LSN(commit))
}

// TestCapturer_UnacknowledgedCommitHoldsPosition: a commit the consumer has
// not acknowledged (not yet in the index) keeps the reported position below
// it, however long the source stays quiet after it.
func TestCapturer_UnacknowledgedCommitHoldsPosition(t *testing.T) {
	baseDSN := testutil.SkipIfNoPostgres(t)
	r := newStopRig(t, baseDSN, "noack", false)
	r.insert(1)
	commit := r.waitCommits(1)
	time.Sleep(1500 * time.Millisecond) // several standby updates and keepalives
	if got := confirmedFlush(t, r.setup, r.slot); uint64(got) >= commit {
		t.Fatalf("the slot was confirmed through %s, at or past the unacknowledged commit %s", got, pglogrepl.LSN(commit))
	}
	if _, flushed, ok := r.walsender(); ok && uint64(flushed) >= commit {
		t.Fatalf("the capture reported flushed %s, at or past the unacknowledged commit %s", flushed, pglogrepl.LSN(commit))
	}
	// Acknowledged, it may move on.
	r.cap.AckCommitted(commit)
	waitFor(t, 10*time.Second, func() bool { return uint64(confirmedFlush(t, r.setup, r.slot)) >= commit }, "the slot to reach the acknowledged commit")
}

// TestCapturer_SourceFastShutdownIsNotHeld stops a real PostgreSQL in fast
// mode (what systemd sends on `systemctl stop` with the distribution units)
// while a capture is connected, and requires it to be down within seconds.
// It needs a server the test may stop: BINTRAIL_TEST_PG_STOPPABLE_DSN, and
// BINTRAIL_TEST_PG_STOP_CMD, a shell command that asks it to stop in fast
// mode and returns once it is down (for a container:
// `docker kill -s INT c && docker wait c`).
func TestCapturer_SourceFastShutdownIsNotHeld(t *testing.T) {
	dsn, stopCmd := os.Getenv("BINTRAIL_TEST_PG_STOPPABLE_DSN"), os.Getenv("BINTRAIL_TEST_PG_STOP_CMD")
	if dsn == "" || stopCmd == "" {
		t.Skip("skipping: BINTRAIL_TEST_PG_STOPPABLE_DSN and BINTRAIL_TEST_PG_STOP_CMD not set (a PostgreSQL this test may stop)")
	}
	r := newStopRig(t, dsn, "shutdown", true)
	r.insert(1)
	r.insert(2)
	r.waitCommits(2)
	time.Sleep(time.Second) // quiet, everything acknowledged
	if !r.setup.IsClosed() {
		_ = r.setup.Close(context.Background())
	}

	const limit = 15 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 2*limit)
	defer cancel()
	start := time.Now()
	out, err := exec.CommandContext(ctx, "sh", "-c", stopCmd).CombinedOutput()
	took := time.Since(start)
	if err != nil {
		t.Fatalf("stop command failed after %s: %v: %s", took.Round(time.Millisecond), err, strings.TrimSpace(string(out)))
	}
	if took > limit {
		t.Fatalf("PostgreSQL took %s to stop with a capture connected, want under %s", took.Round(time.Millisecond), limit)
	}
	t.Logf("PostgreSQL stopped in %s with a capture connected", took.Round(time.Millisecond))

	// The capture ends with an error (the supervisor starts it again); it
	// does not hang and does not report a graceful stop.
	select {
	case err := <-r.runErr:
		if err == nil {
			t.Fatal("Run returned nil after the source shut down; want an error so the supervisor reconnects")
		}
		t.Logf("capture ended: %v (source unreachable: %v)", err, pgcapture.IsSourceUnreachable(err))
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the source shut down")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rows != 2 {
		t.Errorf("captured %d rows, want 2", r.rows)
	}
}
