//go:build integration

package streamrun

// An earlier run's write that the client gave up on keeps executing inside
// MySQL: the driver closes the socket and sends no KILL, and a server thread
// that waits on a lock does not notice the socket is gone. These tests build
// those orphans with the real write paths and a real lock, then run what the
// next start runs (the look, the checkpoint read, the cleanup, the replay) and
// check the index afterwards.
//
//	(c) duplicates : the orphan batch INSERT waits on a GAP lock, which does not
//	                 block the cleanup DELETE; without the look the replay and
//	                 the orphan both land. Autocommit and spilled-transaction
//	                 paths.
//	(d) lost rows  : the orphan checkpoint write waits on a row lock or a
//	                 metadata lock; without the look the start reads the OLDER
//	                 checkpoint, cleans up past it, and the orphan then moves
//	                 the checkpoint past rows that are gone.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/parser"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

const orphanFile = "binlog.000007" // floorEvent's file

func orphanSetup(t *testing.T) (*sql.DB, string) {
	t.Helper()
	db, name := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.InsertSnapshot(t, db, 1, "2026-01-01 00:00:00", "testdb", "orders", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, "2026-01-01 00:00:00", "testdb", "orders", "amount", 2, "", "decimal", "YES")
	prev := indexer.WriteTimeout
	t.Cleanup(func() { indexer.WriteTimeout = prev })
	return db, testutil.IntegrationDSN(name)
}

// earlierRunDB is the earlier run's own pool: one connection, pinged first so
// the short deadline cuts the statement and not a dial. Returns its thread id.
func earlierRunDB(t *testing.T, dsn string) (*sql.DB, uint64) {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { db.Close() })
	var id uint64
	if err := db.QueryRow(`SELECT CONNECTION_ID()`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return db, id
}

func orphanEvents(ns ...int) []parser.Event {
	out := make([]parser.Event, 0, len(ns))
	for _, n := range ns {
		out = append(out, floorEvent(n, ""))
	}
	return out
}

// withShortWriteDeadline runs fn with indexer.WriteTimeout at one second.
func withShortWriteDeadline(fn func() error) error {
	prev := indexer.WriteTimeout
	indexer.WriteTimeout = time.Second
	defer func() { indexer.WriteTimeout = prev }()
	return fn()
}

// holdGapLock opens a transaction on its own connection that locks the gap
// after the current last event_id, where every new AUTO_INCREMENT row goes.
func holdGapLock(t *testing.T, db *sql.DB) (release func()) {
	t.Helper()
	ctx := context.Background()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(ctx, `START TRANSACTION`); err != nil {
		t.Fatal(err)
	}
	var mx sql.NullInt64
	if err := c.QueryRowContext(ctx, `SELECT MAX(event_id) FROM binlog_events`).Scan(&mx); err != nil {
		t.Fatal(err)
	}
	r, err := c.QueryContext(ctx, `SELECT event_id FROM binlog_events WHERE event_id > ? FOR UPDATE`, mx.Int64)
	if err != nil {
		t.Fatal(err)
	}
	r.Close()
	done := false
	release = func() {
		if !done {
			done = true
			_, _ = c.ExecContext(ctx, `COMMIT`)
			c.Close()
		}
	}
	t.Cleanup(release)
	return release
}

// waitOrphan blocks until thread id is executing a statement that starts with
// prefix. Deliberately NOT through the look's recognizer: a test that set up
// its orphan with the code under test would fail in setup, never on the
// assertion it exists for, when the recognizer breaks.
func waitOrphan(t *testing.T, db *sql.DB, id uint64, prefix string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var info sql.NullString
		err := db.QueryRow(`SELECT INFO FROM information_schema.PROCESSLIST WHERE ID = ?`, id).Scan(&info)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
		if info.Valid && len(info.String) >= len(prefix) && info.String[:len(prefix)] == prefix {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("thread %d is not running %q (info %q)", id, prefix, info.String)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitThreadGone blocks until the server thread is gone.
func waitThreadGone(t *testing.T, db *sql.DB, id uint64) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ?`, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("thread %d is still on the server", id)
}

// copiesByPosition counts the indexed rows per start_pos.
func copiesByPosition(t *testing.T, db *sql.DB) map[int]int {
	t.Helper()
	rows, err := db.Query(`SELECT start_pos, COUNT(*) FROM binlog_events GROUP BY start_pos`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[int]int{}
	for rows.Next() {
		var p, c int
		if err := rows.Scan(&p, &c); err != nil {
			t.Fatal(err)
		}
		out[p] = c
	}
	return out
}

func assertEachOnce(t *testing.T, got map[int]int, ns ...int) {
	t.Helper()
	want := map[int]int{}
	for _, n := range ns {
		want[n*100] = 1
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("rows per start_pos = %v, want each of %v exactly once", got, ns)
	}
}

// lookInBackground runs the look as a start does and reports when it returns.
func lookInBackground(db *sql.DB) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- waitForEarlierCleanup(context.Background(), processListProbe(db), nil, time.Minute, 50*time.Millisecond)
	}()
	return done
}

// assertStillWaiting checks the look has not returned while the orphan runs.
func assertStillWaiting(t *testing.T, look <-chan error, what string) {
	t.Helper()
	select {
	case err := <-look:
		t.Fatalf("the start did not wait for %s (the look returned %v)", what, err)
	case <-time.After(time.Second):
	}
}

func awaitLook(t *testing.T, look <-chan error) {
	t.Helper()
	select {
	case err := <-look:
		if err != nil {
			t.Fatalf("the look failed after the orphan finished: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the orphan finished and the start is still waiting")
	}
}

// (c) The earlier run's autocommit batch INSERT waits on a gap lock and passes
// its write deadline. The next start must wait for it: its cleanup DELETE is
// not blocked by a gap lock, so without the wait the replay and the orphan
// both land and rows 4 and 5 are indexed twice.
func TestIntegrationOrphanBatchInsert_gapLockDoesNotDuplicate(t *testing.T) {
	db, dsn := orphanSetup(t)
	idx := indexer.New(db, 10)
	if _, err := idx.InsertBatch(orphanEvents(1, 2, 3)); err != nil { // the earlier run's committed rows
		t.Fatal(err)
	}
	earlier, id := earlierRunDB(t, dsn)
	w := indexer.NewTxnBatcher(indexer.New(earlier, 10), indexer.DefaultMaxTxnRows, indexer.DefaultMaxTxnOpen, indexer.TxnBatcherHooks{})
	for _, n := range []int{4, 5} {
		if err := w.Add(floorEvent(n, "")); err != nil {
			t.Fatal(err)
		}
		if err := w.End(); err != nil {
			t.Fatal(err)
		}
	}
	release := holdGapLock(t, db)
	// Real path: at most BatchSize rows, so one autocommit INSERT.
	if err := withShortWriteDeadline(w.CommitComplete); !errors.Is(err, indexer.ErrWriteDeadline) {
		t.Fatalf("setup: the earlier run's write did not pass its deadline: %v", err)
	}
	waitOrphan(t, db, id, "INSERT INTO binlog_events")

	// The next start, checkpoint at 200: look, clean up, replay 2..5.
	look := lookInBackground(db)
	replayed := make(chan error, 1)
	go func() {
		if err := <-look; err != nil {
			replayed <- err
			return
		}
		if _, err := deleteEventsSinceCheckpoint(db, orphanFile, 200, 0); err != nil {
			replayed <- err
			return
		}
		_, err := idx.InsertBatch(orphanEvents(2, 3, 4, 5))
		replayed <- err
	}()
	select {
	case err := <-replayed:
		t.Fatalf("the start went ahead while the orphan INSERT was still running (%v)", err)
	case <-time.After(time.Second):
	}
	release()
	select {
	case err := <-replayed:
		if err != nil {
			t.Fatalf("the next start: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the next start never finished")
	}
	waitThreadGone(t, db, id)
	assertEachOnce(t, copiesByPosition(t, db), 1, 2, 3, 4, 5)
}

// (c) The spilled-transaction path: a source transaction larger than the batch
// size goes into an index transaction, whose INSERT waits on the gap lock.
// When the server notices the session is gone it rolls the transaction back,
// but only after the INSERT stops waiting; the start must not run beside it.
func TestIntegrationOrphanBatchInsert_spilledTransactionIsWaitedFor(t *testing.T) {
	db, dsn := orphanSetup(t)
	idx := indexer.New(db, 10)
	if _, err := idx.InsertBatch(orphanEvents(1, 2, 3)); err != nil {
		t.Fatal(err)
	}
	earlier, id := earlierRunDB(t, dsn)
	w := indexer.NewTxnBatcher(indexer.New(earlier, 2), indexer.DefaultMaxTxnRows, indexer.DefaultMaxTxnOpen, indexer.TxnBatcherHooks{})
	release := holdGapLock(t, db)
	err := withShortWriteDeadline(func() error {
		if err := w.Add(floorEvent(4, "")); err != nil {
			return err
		}
		return w.Add(floorEvent(5, "")) // fills a batch: Begin + INSERT in the transaction
	})
	if !errors.Is(err, indexer.ErrWriteDeadline) {
		t.Fatalf("setup: the spilled write did not pass its deadline: %v", err)
	}
	w.Close()
	waitOrphan(t, db, id, "INSERT INTO binlog_events")

	look := lookInBackground(db)
	assertStillWaiting(t, look, "an orphan INSERT inside an index transaction")
	release()
	awaitLook(t, look)
	waitThreadGone(t, db, id)
	if _, err := deleteEventsSinceCheckpoint(db, orphanFile, 200, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.InsertBatch(orphanEvents(2, 3, 4, 5)); err != nil {
		t.Fatal(err)
	}
	assertEachOnce(t, copiesByPosition(t, db), 1, 2, 3, 4, 5)
}

func checkpointAt(pos uint64) *streamState {
	return &streamState{mode: "position", binlogFile: orphanFile, binlogPos: pos, flavor: gomysql.MySQLFlavor, serverID: 1}
}

// (d) The earlier run's checkpoint write (C1 = 600) waits on a lock and passes
// its deadline; checkpointAt only warns, so that run goes on and later dies.
// The next start must wait for the write before it reads the checkpoint:
// without the wait it reads C0 = 200, cleans up past it (the rows 2..5 that
// the earlier run indexed), dies before saving; the orphan then lands C1, and
// the start after that resumes from 600 with rows 2..5 gone for good.
func TestIntegrationOrphanCheckpointWrite_noLostRows(t *testing.T) {
	for _, lock := range []string{"row lock", "metadata lock"} {
		t.Run(lock, func(t *testing.T) {
			db, dsn := orphanSetup(t)
			if err := saveCheckpoint(db, checkpointAt(200)); err != nil { // C0
				t.Fatal(err)
			}
			if _, err := indexer.New(db, 10).InsertBatch(orphanEvents(1, 2, 3, 4, 5)); err != nil { // indexed up to C1
				t.Fatal(err)
			}
			earlier, id := earlierRunDB(t, dsn)
			ctx := context.Background()
			holder, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var release func()
			if lock == "metadata lock" {
				if _, err := holder.ExecContext(ctx, `LOCK TABLES stream_state READ`); err != nil {
					t.Fatal(err)
				}
				release = func() { _, _ = holder.ExecContext(ctx, `UNLOCK TABLES`); holder.Close() }
			} else {
				if _, err := holder.ExecContext(ctx, `START TRANSACTION`); err != nil {
					t.Fatal(err)
				}
				r, err := holder.QueryContext(ctx, `SELECT id FROM stream_state WHERE id = 1 FOR UPDATE`)
				if err != nil {
					t.Fatal(err)
				}
				r.Close()
				release = func() { _, _ = holder.ExecContext(ctx, `COMMIT`); holder.Close() }
			}
			released := false
			releaseOnce := func() {
				if !released {
					released = true
					release()
				}
			}
			t.Cleanup(releaseOnce)

			if err := withShortWriteDeadline(func() error { return saveCheckpoint(earlier, checkpointAt(600)) }); err == nil {
				t.Fatal("setup: the earlier run's checkpoint write went through")
			}
			waitOrphan(t, db, id, "\n\t\tINSERT INTO stream_state")

			// The next start: look, read the checkpoint, clean up past it, die.
			type result struct {
				pos uint64
				err error
			}
			next := make(chan result, 1)
			go func() {
				if err := waitForEarlierCleanup(ctx, processListProbe(db), nil, time.Minute, 50*time.Millisecond); err != nil {
					next <- result{err: err}
					return
				}
				st, err := loadStreamState(db)
				if err != nil {
					next <- result{err: err}
					return
				}
				_, err = deleteEventsSinceCheckpoint(db, st.binlogFile, st.binlogPos, 0)
				next <- result{pos: st.binlogPos, err: err}
			}()
			select {
			case r := <-next:
				t.Fatalf("the start read the checkpoint (%d) while the earlier write was still running (%v)", r.pos, r.err)
			case <-time.After(time.Second):
			}
			releaseOnce()
			var r result
			select {
			case r = <-next:
			case <-time.After(30 * time.Second):
				t.Fatal("the next start never finished")
			}
			if r.err != nil {
				t.Fatalf("the next start: %v", r.err)
			}
			if r.pos != 600 {
				t.Errorf("the next start resumed from %d, want 600: the checkpoint that wins", r.pos)
			}
			waitThreadGone(t, db, id)

			// The start after that.
			st, err := loadStreamState(db)
			if err != nil {
				t.Fatal(err)
			}
			var kept int
			if err := db.QueryRow(`SELECT COUNT(*) FROM binlog_events WHERE start_pos >= 200 AND start_pos < ?`, st.binlogPos).Scan(&kept); err != nil {
				t.Fatal(err)
			}
			if st.binlogPos != 600 || kept != 4 {
				t.Errorf("resumes from %d with %d of the 4 rows in [200, %d) left; want 600 and all 4 (the rest are lost for good)",
					st.binlogPos, kept, st.binlogPos)
			}
		})
	}
}
