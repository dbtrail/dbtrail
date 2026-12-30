//go:build integration

package console

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3915: a PostgreSQL database nobody wrote to since capture began. The
// index holds no change, so no version of the recent changes is ever
// published, and the PostgreSQL port's wait for the source's position used to
// find nothing to wait on: every statement that had to be as new as an answer
// of the source ran on the copy and then went to the source. Capture's saved
// position is now the proof: once it reaches the source's position with the
// index still empty, the copy answers, and says how far that answer reaches.

// pgQuietFirstRun writes what a capture that has captured nothing saves
// (pgstreamrun.saveFirstRunPG): no position, the walsender's sent position
// trusted, where capture started, and a caught-up stamp ago old.
func (r *pgTailRig) pgQuietFirstRun(from, sent uint64, ago time.Duration) {
	r.t.Helper()
	testutil.MustExec(r.t, r.db, "DELETE FROM stream_state")
	testutil.MustExec(r.t, r.db, `INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint,
			pg_sent_through_lsn, pg_sent_through_at, caught_up_at, pg_capture_from_lsn, pg_slot_from_lsn)
		VALUES (1, 'gtid', 'postgres', 1, UTC_TIMESTAMP(), ?, UTC_TIMESTAMP(),
			UTC_TIMESTAMP(6) - INTERVAL ? MICROSECOND, ?, ?)`, sent, ago.Microseconds(), from, from)
	r.forgetSample()
	pgCopyWaits.mu.Lock()
	pgCopyWaits.by = nil
	pgCopyWaits.mu.Unlock()
}

func TestIntegrationPGQuietDatabaseWaitsOnThePosition_3915(t *testing.T) {
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	EnablePostgresTails(true)
	t.Cleanup(func() { EnablePostgresTails(false) })
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r := newPGTailRig(t)
	r.b.pgSource = true
	r.s.sqlRunner = sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
	r.s.sqlLimits = resolveSQLLimits(sqlsandbox.Limits{})
	r.b.baselineConfigured = true
	r.s.tailCapturesHook = func(string) (func(string, string) bool, bool) { return nil, true }
	tbl := r.table(nil, [2]string{"1", "new"})
	stmt := "SELECT id || '=' || status FROM public." + tbl.Table + " ORDER BY id"
	sess := sqlsandbox.Session{PostgresRules: true, PostgresNames: true}
	q := &SQLOnCopy{s: r.s, b: r.b, user: "u", id: bootServerID}
	// marked is the port's statement after an answer of the source: refused
	// when the copy cannot show its tables' newest changes.
	marked := func() (string, error) {
		t.Helper()
		res, err := q.Run(WithPGNeedTails(WithPGPortStatement(context.Background())), stmt, "", sess)
		if err != nil {
			return "", err
		}
		var rows []string
		for _, row := range res.Rows {
			rows = append(rows, row[0].(string))
		}
		return strings.Join(rows, ","), nil
	}
	wait := func(want uint64, limit time.Duration) (PGCopyWaitOutcome, string) {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		return q.WaitPGTailsPast(ctx, want)
	}

	// No capture state at all: the copy does not answer, and its first run
	// is what makes the server's keeper.
	if out, why := wait(0x580, time.Second); out != PGCopyNoWait {
		t.Fatalf("before the copy's first run: %v (%s), want nothing to wait on", out, why)
	}
	if rows, err := marked(); err == nil || !strings.Contains(err.Error(), pgNothingCapturedReason) {
		t.Fatalf("no capture state: rows %q, err %v; want the nothing-captured refusal", rows, err)
	}
	if at := q.LastRunUnchangedThrough(); !at.IsZero() {
		t.Fatalf("a refused run says its snapshots hold the source at %s", at)
	}

	// Capture that has captured nothing, caught up 5 s ago, has read the
	// source through 0x600, past the snapshot.
	r.pgQuietFirstRun(0x100, 0x600, 5*time.Second)
	if out, why := wait(0x580, 5*time.Second); out != PGCopyReached {
		t.Fatalf("capture past the source's position, nothing captured: %v (%s), want reached", out, why)
	}
	before := time.Now()
	rows, err := marked()
	if err != nil || rows != "1=new" {
		t.Fatalf("capture past the source's position: rows %q, err %v; want the copy's 1=new", rows, err)
	}
	age := q.LastRunAge()
	at := q.LastRunUnchangedThrough()
	t.Logf("answered by the copy: age %+v, snapshots hold the source at %s (%s before the run)", age, at.Format(time.RFC3339Nano), before.Sub(at).Round(time.Millisecond))
	if !age.Snapshot || age.Tailed {
		t.Errorf("the run's age is %+v, want a snapshot read with no recent changes over it", age)
	}
	if d := before.Sub(at); at.IsZero() || d < 3*time.Second || d > 30*time.Second {
		t.Errorf("the snapshots hold the source at %s, %s before the run; want the caught-up stamp, about 5 s before", at, d)
	}

	// The source is past what capture has read: capture is behind, and the
	// source answers. Its saved position does not move, so the wait gives
	// up well inside its limit.
	start := time.Now()
	out, why := wait(0x700, 20*time.Second)
	t.Logf("capture behind the source's position: %v (%s) after %s", out, why, time.Since(start).Round(time.Millisecond))
	if out != PGCopyNotReached {
		t.Fatalf("capture behind the source's position: %v (%s), want not reached", out, why)
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the wait for a capture that does not move took %s", took)
	}

	// Capture started after the snapshot was taken: what was committed
	// between the two was never captured, and the empty index does not show
	// it. The position is reached; the run refuses.
	r.pgQuietFirstRun(0x5F0, 0x600, 5*time.Second)
	if out, why := wait(0x580, 5*time.Second); out != PGCopyReached {
		t.Fatalf("capture started after the snapshot: %v (%s), want reached (the run decides)", out, why)
	}
	if rows, err := marked(); err == nil || !strings.Contains(err.Error(), pgNothingCapturedReason) {
		t.Fatalf("capture started after the snapshot: rows %q, err %v; want the nothing-captured refusal", rows, err)
	}
	if at := q.LastRunUnchangedThrough(); !at.IsZero() {
		t.Fatalf("a refused run says its snapshots hold the source at %s", at)
	}

	// A stamp older than the readers' window (capture cut): refused.
	r.pgQuietFirstRun(0x100, 0x600, 3*caughtUpWindow)
	if rows, err := marked(); err == nil || !strings.Contains(err.Error(), pgNothingCapturedReason) {
		t.Fatalf("capture not known to be caught up: rows %q, err %v; want the nothing-captured refusal", rows, err)
	}
}
