//go:build integration

package pgstreamrun

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/streamrun"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// Run A claims the capture and stalls before its start cleanup. Run B takes
// over: it claims, indexes past A's position, saves that position (and so
// acknowledges it to the slot). A's cleanup then lands. It must remove
// nothing, since PostgreSQL never sends B's rows again, and end A as a
// refused save does.
func TestIntegrationPGStaleStartCleanupRemovesNothing(t *testing.T) {
	ctx := context.Background()
	for name, dropOwner := range map[string]bool{"another run claimed since": false, "the owner row is gone": true} {
		t.Run(name, func(t *testing.T) {
			db := lockIndex(t)
			leftAt(t, db, 0x100, 1)
			a := mustClaim(t, db)
			if err := saveCheckpointPG(db, &pgStreamState{serverID: 91, owner: a, eventsIndexed: 1}, 0x100); err != nil {
				t.Fatal(err)
			}
			// A stalls here, between its claim and its cleanup. B takes over.
			b := mustClaim(t, db)
			leftAt(t, db, 0x200, 2)
			leftAt(t, db, 0x300, 3)
			if err := saveCheckpointPG(db, &pgStreamState{serverID: 91, owner: b, eventsIndexed: 3}, 0x300); err != nil {
				t.Fatalf("B's save: %v", err)
			}
			if dropOwner {
				testutil.MustExec(t, db, `DELETE FROM capture_owner`)
			}

			n, floor, err := deleteEventsPastCheckpointPG(ctx, db, a, 0x100)
			if err != errCaptureOwnerChanged {
				t.Errorf("A's late cleanup returned %v, want errCaptureOwnerChanged as is", err)
			}
			if n != 0 || floor != 0 {
				t.Errorf("A's late cleanup reported %d row(s) removed, event %d; want 0 and 0", n, floor)
			}
			if got := pgCount(t, db); got != 3 {
				t.Errorf("the index holds %d row(s) after A's late cleanup, want B's 3", got)
			}
			var pos uint64
			if err := db.QueryRow(`SELECT binlog_position FROM stream_state WHERE id = 1`).Scan(&pos); err != nil {
				t.Fatal(err)
			}
			if pos != 0x300 {
				t.Errorf("the saved position is %X after A's late cleanup, want B's 300", pos)
			}
		})
	}
}

// The cleanup holds the owner row until its DELETE commits: a run that claims
// while the DELETE is still running waits for it, and then finds the rows
// past the position gone, not removed after it started indexing.
func TestIntegrationPGStartCleanupHoldsTheOwnerUntilItCommits(t *testing.T) {
	db := lockIndex(t)
	ctx := context.Background()
	leftAt(t, db, 0x100, 1)
	leftAt(t, db, 0x200, 2) // past the position: the cleanup removes it
	a := mustClaim(t, db)
	if err := saveCheckpointPG(db, &pgStreamState{serverID: 91, owner: a, eventsIndexed: 1}, 0x100); err != nil {
		t.Fatal(err)
	}

	// Another transaction holds the rows, so the DELETE waits on it after
	// the owner check.
	blocker, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = blocker.Rollback() })
	if _, err := blocker.Exec(`SELECT event_id FROM binlog_events FOR UPDATE`); err != nil {
		t.Fatal(err)
	}

	prev := beforeWrite
	t.Cleanup(func() { beforeWrite = prev })
	checked := make(chan struct{})
	var once sync.Once
	beforeWrite = func(step string) {
		if step == "cleanup" {
			once.Do(func() { close(checked) })
		}
	}
	type result struct {
		n   int64
		err error
	}
	cleaned := make(chan result, 1)
	go func() {
		n, _, err := deleteEventsPastCheckpointPG(ctx, db, a, 0x100)
		cleaned <- result{n, err}
	}()
	select {
	case <-checked:
	case r := <-cleaned:
		t.Fatalf("the cleanup returned %d, %v before its DELETE", r.n, r.err)
	case <-time.After(10 * time.Second):
		t.Fatal("the cleanup never reached its DELETE")
	}
	time.Sleep(200 * time.Millisecond) // the DELETE is now waiting on blocker

	claimed := make(chan error, 1)
	go func() {
		_, err := claimCaptureOwner(ctx, db)
		claimed <- err
	}()
	select {
	case err := <-claimed:
		t.Fatalf("run B's claim went through (%v) while run A's cleanup was still deleting", err)
	case <-time.After(500 * time.Millisecond):
	}
	beforeWrite = prev
	if err := blocker.Rollback(); err != nil {
		t.Fatal(err)
	}
	r := <-cleaned
	if r.err != nil || r.n != 1 {
		t.Fatalf("the cleanup removed %d row(s), %v; want the 1 past 100", r.n, r.err)
	}
	if err := <-claimed; err != nil {
		t.Fatal(err)
	}
	if got := pgCount(t, db); got != 1 {
		t.Errorf("after B's claim the index holds %d row(s), want the 1 at the position", got)
	}
	if _, _, err := deleteEventsPastCheckpointPG(ctx, db, a, 0x100); err != errCaptureOwnerChanged {
		t.Errorf("A's cleanup after B's claim returned %v, want errCaptureOwnerChanged", err)
	}
}

// Run A is stopping: it keeps an index transaction open with rows not yet
// committed (the part of a source transaction still arriving) while it saves
// its position. Run B has claimed the capture and its start cleanup holds the
// owner row, its DELETE waiting on A's rows. A's save waits on the owner row
// for ownerLockWaitSeconds only and gives up as a save refused, so A releases
// its rows and B's cleanup ends. With the server's default wait the two
// waited on each other for 50 s, and B failed to start.
func TestIntegrationPGEarlierRunsSaveDoesNotHoldANewCleanup(t *testing.T) {
	db := lockIndex(t)
	ctx := context.Background()
	leftAt(t, db, 0x100, 1)
	a := mustClaim(t, db)
	if err := saveCheckpointPG(db, &pgStreamState{serverID: 91, owner: a, eventsIndexed: 1}, 0x100); err != nil {
		t.Fatal(err)
	}
	// A's open index transaction.
	txA, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = txA.Rollback() })
	if _, err := txA.Exec(`INSERT INTO binlog_events (binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values, row_after)
		VALUES ('0/200', 512, 512, '2026-02-19 14:00:00', 'public', 'orders', 1, '2', '{"id":"2"}')`); err != nil {
		t.Fatal(err)
	}

	b := mustClaim(t, db)
	prev := beforeWrite
	t.Cleanup(func() { beforeWrite = prev })
	checked := make(chan struct{})
	var once sync.Once
	beforeWrite = func(step string) {
		if step == "cleanup" {
			once.Do(func() { close(checked) })
		}
	}
	type result struct {
		n   int64
		err error
	}
	cleaned := make(chan result, 1)
	go func() {
		n, _, err := deleteEventsPastCheckpointPG(ctx, db, b, 0x100)
		cleaned <- result{n, err}
	}()
	select {
	case <-checked:
	case r := <-cleaned:
		t.Fatalf("B's cleanup returned %d, %v before its DELETE", r.n, r.err)
	case <-time.After(10 * time.Second):
		t.Fatal("B's cleanup never reached its DELETE")
	}
	beforeWrite = prev
	time.Sleep(300 * time.Millisecond) // B's DELETE now waits on A's row

	start := time.Now()
	err = saveCheckpointPG(db, &pgStreamState{serverID: 91, owner: a, eventsIndexed: 2}, 0x200)
	waited := time.Since(start)
	if !errors.Is(err, errCaptureOwnerChanged) || !isLockWaitTimeout(err) {
		t.Errorf("A's save returned %v, want errCaptureOwnerChanged carrying the lock wait timeout", err)
	}
	if limit := (ownerLockWaitSeconds + 10) * time.Second; waited > limit {
		t.Errorf("A's save waited %s on the owner row, want at most about %ds", waited.Round(time.Second), ownerLockWaitSeconds)
	}
	// A stops: its rows are discarded.
	if err := txA.Rollback(); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-cleaned:
		if r.err != nil || r.n != 0 {
			t.Errorf("B's cleanup removed %d row(s), %v; want 0 (A's row was never committed) and no error", r.n, r.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("B's cleanup did not end once A released its rows")
	}
	var pos uint64
	if err := db.QueryRow(`SELECT binlog_position FROM stream_state WHERE id = 1`).Scan(&pos); err != nil {
		t.Fatal(err)
	}
	if pos != 0x100 {
		t.Errorf("the saved position is %X, want 100: A's save must not apply", pos)
	}
}

// A claim made while another run's start cleanup holds the owner row past one
// try's wait waits on, says it waits, and claims once the row is free, rather
// than failing with the lock wait error. A run stopped meanwhile stops waiting
// with the reason it was stopped.
func TestIntegrationPGClaimWaitsForALongStartCleanup(t *testing.T) {
	hold := func(t *testing.T, db *sql.DB) *sql.Tx {
		t.Helper()
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback() })
		var owner string
		if err := tx.QueryRow(`SELECT owner FROM capture_owner WHERE id = 1 FOR UPDATE`).Scan(&owner); err != nil {
			t.Fatal(err)
		}
		return tx
	}
	t.Run("claims once the cleanup ends", func(t *testing.T) {
		db := lockIndex(t)
		first := mustClaim(t, db)
		tx := hold(t, db)
		var mu sync.Mutex
		var calls []bool
		type result struct {
			token string
			err   error
		}
		claimed := make(chan result, 1)
		go func() {
			token, err := claimCaptureOwnerWaiting(context.Background(), db, func(on bool) {
				mu.Lock()
				calls = append(calls, on)
				mu.Unlock()
			})
			claimed <- result{token, err}
		}()
		select {
		case r := <-claimed:
			t.Fatalf("the claim returned %q, %v while the owner row was held", r.token, r.err)
		case <-time.After(time.Duration(ownerLockWaitSeconds+2) * time.Second): // past one try
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		var r result
		select {
		case r = <-claimed:
		case <-time.After(time.Duration(ownerLockWaitSeconds+10) * time.Second):
			t.Fatal("the claim did not end once the owner row was free")
		}
		if r.err != nil || r.token == "" || r.token == first {
			t.Fatalf("the claim returned %q, %v; want a new token", r.token, r.err)
		}
		var owner string
		if err := db.QueryRow(`SELECT owner FROM capture_owner WHERE id = 1`).Scan(&owner); err != nil || owner != r.token {
			t.Errorf("the owner is %q, %v; want the claimed token", owner, err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(calls) != 2 || !calls[0] || calls[1] {
			t.Errorf("waiting was called with %v, want [true false]", calls)
		}
	})
	t.Run("a stopped run stops waiting", func(t *testing.T) {
		db := lockIndex(t)
		mustClaim(t, db)
		hold(t, db)
		ctx, cancel := context.WithCancelCause(context.Background())
		time.AfterFunc(time.Second, func() { cancel(streamrun.ErrStopWithoutFlush) })
		start := time.Now()
		_, err := claimCaptureOwnerWaiting(ctx, db, nil)
		if !errors.Is(err, streamrun.ErrStopWithoutFlush) {
			t.Errorf("the claim returned %v, want the run's stop reason", err)
		}
		if waited := time.Since(start); waited > time.Duration(ownerLockWaitSeconds+10)*time.Second {
			t.Errorf("the claim took %s to stop", waited.Round(time.Second))
		}
	})
}

// Through One's start: another run claims the capture between this run's
// claim and its cleanup. The run stops there with errCaptureOwnerChanged,
// before it reaches the source, and the rows past its position stay.
func TestIntegrationPGOneStopsWhenTheCaptureIsTakenBeforeItsCleanup(t *testing.T) {
	db, name := testutil.CreateTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := indexer.CreateIndexTables(ctx, db, 4, false, nil); err != nil {
		t.Fatal(err)
	}
	leftAt(t, db, 0x100, 1)
	leftAt(t, db, 0x200, 2) // the other run's, past this run's position
	testutil.MustExec(t, db, `INSERT INTO stream_state (id, mode, binlog_file, binlog_position, flavor, events_indexed, last_checkpoint, server_id)
		VALUES (1, 'gtid', '0/100', 256, 'postgres', 1, UTC_TIMESTAMP(), 91)`)
	prev := beforeWrite
	t.Cleanup(func() { beforeWrite = prev })
	var stole sync.Once
	var mu sync.Mutex
	var steps []string
	beforeWrite = func(step string) {
		mu.Lock()
		steps = append(steps, step)
		mu.Unlock()
		if step == "claimed" {
			stole.Do(func() {
				if _, err := claimCaptureOwner(context.Background(), db); err != nil {
					t.Error(err)
				}
			})
		}
	}
	err := One(ctx, Config{
		IndexDSN:    testutil.BaseDSN() + "/" + name,
		ReplDSN:     "postgres://bintrail@127.0.0.1:1/none?replication=database&connect_timeout=1",
		QueryDSN:    "postgres://bintrail@127.0.0.1:1/none?connect_timeout=1",
		SlotName:    "bintrail_owner_taken",
		Publication: "bintrail_owner_taken_pub",
		ServerID:    91,
		Partitions:  4,
		Logger:      slog.New(slog.DiscardHandler),
	})
	if !errors.Is(err, errCaptureOwnerChanged) {
		t.Errorf("One returned %v, want errCaptureOwnerChanged from its cleanup", err)
	}
	// The stop is the cleanup's: a run that went on would reach the stream
	// loop, whose last save ("commit", "save") is refused with the same error.
	mu.Lock()
	defer mu.Unlock()
	if len(steps) != 1 || steps[0] != "claimed" {
		t.Errorf("One went through the steps %v, want only [claimed]: it must stop at its cleanup", steps)
	}
	if got := pgCount(t, db); got != 2 {
		t.Errorf("the index holds %d row(s), want both", got)
	}
}

// A claim's try lowers its session's lock wait; that connection is discarded,
// so no later statement of the pool runs with the short wait.
func TestIntegrationPGClaimLeavesNoShortLockWaitInThePool(t *testing.T) {
	db := lockIndex(t)
	db.SetMaxOpenConns(1) // the next statement gets the claim's connection if it went back
	var before int
	if err := db.QueryRow(`SELECT @@SESSION.innodb_lock_wait_timeout`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if before == ownerLockWaitSeconds {
		t.Fatalf("the index's lock wait is already %d; the test needs another", before)
	}
	mustClaim(t, db)
	var after int
	if err := db.QueryRow(`SELECT @@SESSION.innodb_lock_wait_timeout`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if after != before {
		t.Errorf("after a claim the pool's connection waits %d s for locks, want %d", after, before)
	}
}

// A save and a start cleanup lower the lock wait only for the owner row: the
// DELETE runs with the wait the connection had (here the DSN's), and the
// connection goes back to the pool with its own values, not the server's.
func TestIntegrationPGOwnerTransactionKeepsTheSessionsOwnWaits(t *testing.T) {
	main, name := testutil.CreateTestDB(t)
	ctx := context.Background()
	if err := indexer.CreateIndexTables(ctx, main, 4, false, nil); err != nil {
		t.Fatal(err)
	}
	db, err := config.Connect(testutil.BaseDSN() + "/" + name + "?innodb_lock_wait_timeout=120&wait_timeout=600")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	session := func(t *testing.T, when string) {
		t.Helper()
		var lockWait, idle int
		if err := db.QueryRow(`SELECT @@SESSION.innodb_lock_wait_timeout, @@SESSION.wait_timeout`).Scan(&lockWait, &idle); err != nil {
			t.Fatal(err)
		}
		if lockWait != 120 || idle != 600 {
			t.Errorf("%s: the connection waits %d s for locks and %d s idle, want the DSN's 120 and 600", when, lockWait, idle)
		}
	}
	session(t, "before")
	a := mustClaim(t, db)
	leftAt(t, main, 0x100, 1)
	leftAt(t, main, 0x200, 2)
	if err := saveCheckpointPG(db, &pgStreamState{serverID: 91, owner: a, eventsIndexed: 1}, 0x100); err != nil {
		t.Fatal(err)
	}
	session(t, "after a save")

	// The wait the cleanup's connection has when its DELETE runs, read from
	// another connection (the one connection of db is inside the cleanup).
	prev := beforeWrite
	t.Cleanup(func() { beforeWrite = prev })
	var during []string
	beforeWrite = func(step string) {
		if step != "cleanup" {
			return
		}
		rs, err := main.Query(`SELECT v.VARIABLE_VALUE FROM performance_schema.variables_by_thread v
			JOIN performance_schema.user_variables_by_thread u ON u.THREAD_ID = v.THREAD_ID AND u.VARIABLE_NAME = 'bt_owner_lock_wait'
			JOIN performance_schema.threads th ON th.THREAD_ID = v.THREAD_ID
			WHERE v.VARIABLE_NAME = 'innodb_lock_wait_timeout' AND th.PROCESSLIST_DB = ?`, name)
		if err != nil {
			t.Error(err)
			return
		}
		defer rs.Close()
		for rs.Next() {
			var v string
			if err := rs.Scan(&v); err != nil {
				t.Error(err)
				return
			}
			during = append(during, v)
		}
	}
	n, _, err := deleteEventsPastCheckpointPG(ctx, db, a, 0x100)
	beforeWrite = prev
	if err != nil || n != 1 {
		t.Fatalf("the cleanup removed %d row(s), %v; want the 1 past 100", n, err)
	}
	if len(during) != 1 || during[0] != "120" {
		t.Errorf("the cleanup's DELETE ran with a lock wait of %v, want [120], the connection's own", during)
	}
	session(t, "after a cleanup")
}
