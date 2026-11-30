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

// newStopRig starts the capture. replExtra is added to its replication DSN
// (wal_sender_timeout=2s makes the walsender ask for a reply after a second
// without a client message); standby 0 derives the interval from the server.
func newStopRig(t *testing.T, baseDSN, name string, ack bool, replExtra string, standby time.Duration) *stopRig {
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
		ReplDSN:         replDSN(baseDSN) + replExtra,
		QueryDSN:        baseDSN,
		SlotName:        r.slot,
		Publication:     pub,
		Filters:         event.Filters{Tables: map[string]bool{"public." + r.tbl: true}},
		StandbyInterval: standby,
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

// walsender is what the slot's walsender has sent and what this client last
// reported written: at shutdown, a walsender given no flush position ends once
// the two are equal (WalSndDone).
func (r *stopRig) walsender() (sent, written pglogrepl.LSN, ok bool) {
	var s, w string
	err := r.setup.QueryRow(r.ctx, `SELECT r.sent_lsn::text, COALESCE(r.write_lsn, '0/0'::pg_lsn)::text
		FROM pg_stat_replication r JOIN pg_replication_slots s ON s.active_pid = r.pid
		WHERE s.slot_name = $1`, r.slot).Scan(&s, &w)
	if err != nil {
		return 0, 0, false
	}
	sent, err1 := pglogrepl.ParseLSN(s)
	written, err2 := pglogrepl.ParseLSN(w)
	return sent, written, err1 == nil && err2 == nil
}

// askReplies makes the walsender ask this capture for a reply about every
// second, and keeps the capture's own updates out of the way, so the
// replies the tests see are the answers to those asks.
const (
	askReplies   = "&wal_sender_timeout=2s"
	noOwnUpdates = time.Hour
)

// TestCapturer_KeepaliveReplyReportsSentPosition: the answer to a keepalive
// that asks for a reply reports written what the walsender has sent, past the
// last commit, while the slot stays at the acknowledged commit. A stopping
// PostgreSQL waits on that written position; a capture that only ever
// reported its last commit held `systemctl stop` open for as long as it
// stayed connected.
func TestCapturer_KeepaliveReplyReportsSentPosition(t *testing.T) {
	baseDSN := testutil.SkipIfNoPostgres(t)
	r := newStopRig(t, baseDSN, "caughtup", true, askReplies, noOwnUpdates)
	r.insert(1)
	commit := pglogrepl.LSN(r.waitCommits(1))
	// What the walsender had sent once quiet: past the commit (it has sent
	// the commit record at least). Other tests may write to the server; the
	// position only has to be reached.
	var target pglogrepl.LSN
	waitFor(t, 15*time.Second, func() bool {
		sent, _, ok := r.walsender()
		target = sent
		return ok && sent > commit
	}, "the walsender to send past the commit")
	var written pglogrepl.LSN
	waitFor(t, 15*time.Second, func() bool {
		var ok bool
		_, written, ok = r.walsender()
		return ok && written >= target
	}, fmt.Sprintf("the capture to report written through %s (the walsender's sent position; last commit %s)", target, commit))
	if got := confirmedFlush(t, r.setup, r.slot); got != commit {
		t.Errorf("the slot is confirmed through %s, want the acknowledged commit %s: the reply must not move it", got, commit)
	}
}

// TestCapturer_UnacknowledgedCommitHoldsPosition: a commit the consumer has
// not acknowledged (not yet in the index) keeps the slot below it, while the
// capture answers the walsender's asks with what it has received.
func TestCapturer_UnacknowledgedCommitHoldsPosition(t *testing.T) {
	baseDSN := testutil.SkipIfNoPostgres(t)
	r := newStopRig(t, baseDSN, "noack", false, askReplies, noOwnUpdates)
	r.insert(1)
	commit := pglogrepl.LSN(r.waitCommits(1))
	// Proof the walsender asked and was answered since the commit.
	waitFor(t, 15*time.Second, func() bool {
		_, written, ok := r.walsender()
		return ok && written > commit
	}, "the capture to answer a keepalive with a position past the commit")
	time.Sleep(2500 * time.Millisecond) // more asks, more answers
	if got := confirmedFlush(t, r.setup, r.slot); got >= commit {
		t.Fatalf("the slot was confirmed through %s, at or past the unacknowledged commit %s", got, commit)
	}
	// Acknowledged, it moves to it.
	r.cap.AckCommitted(uint64(commit))
	waitFor(t, 10*time.Second, func() bool { return confirmedFlush(t, r.setup, r.slot) >= commit }, "the slot to reach the acknowledged commit")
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
	r := newStopRig(t, dsn, "shutdown", true, "", 0) // the server's own wal_sender_timeout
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
	cmd := exec.CommandContext(ctx, "sh", "-c", stopCmd)
	cmd.WaitDelay = 5 * time.Second // a child left holding the output must not hold the test
	out, err := cmd.CombinedOutput()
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
