//go:build integration

package rotation

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// Edge cases of the cross-process rotation lock, written before the code:
//   - two rotators of one index: the second changes nothing while the first
//     holds the lock (drop-only and archiving alike, no staging file);
//   - the built-in loop skips the cycle and counts one step left undone;
//   - a one-shot command waits a bounded time, then names the holder;
//   - the lock connection dies mid-cycle: no DROP and no drop record after;
//   - the holder dies: MySQL frees the lock with its connection, and the next
//     rotator gets it;
//   - two indexes on one server do not wait for each other;
//   - two sources (bintrail_ids) archiving into one index share the lock on
//     purpose: the partitions they drop are the same table's.

// holdRotationLock takes dbName's rotation lock on a pool of its own, as
// another process would, and returns that session's id and a func that
// closes the pool, which ends the session and so frees the lock. Its own
// pool, not db's: closing a *sql.Conn only returns it to its pool, and a
// cycle that then draws the same session from db would find the lock its
// own (GET_LOCK is re-entrant within a session).
func holdRotationLock(t *testing.T, _ *sql.DB, dbName string) (int64, func()) {
	t.Helper()
	pool, err := sql.Open("mysql", testutil.IntegrationDSN(dbName))
	if err != nil {
		t.Fatal(err)
	}
	conn, err := pool.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var got, id int64
	if err := conn.QueryRowContext(context.Background(), "SELECT GET_LOCK(?, 0), CONNECTION_ID()", LockName(dbName)).Scan(&got, &id); err != nil {
		t.Fatal(err)
	}
	if got != 1 {
		t.Fatalf("GET_LOCK = %d, want the lock free at the start", got)
	}
	closed := false
	end := func() {
		if !closed {
			closed = true
			_ = conn.Close()
			_ = pool.Close()
		}
	}
	t.Cleanup(end)
	return id, end
}

func dropOnlyOptions() Options {
	return Options{RetainDur: 24 * time.Hour, RetainRaw: "24h", NoReplace: true, Format: "json"}
}

// pauseFirstCycle makes the first Perform that takes the lock stop right
// after it, until the returned release func runs. holderID receives that
// cycle's lock connection id.
func pauseFirstCycle(t *testing.T) (holderID <-chan int64, release func()) {
	t.Helper()
	ids := make(chan int64, 1)
	gate := make(chan struct{})
	var calls atomic.Int32
	afterLock = func(ctx context.Context, l *Lock) {
		if calls.Add(1) != 1 {
			return
		}
		var id int64
		if err := l.conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
			t.Errorf("CONNECTION_ID on the lock connection: %v", err)
		}
		ids <- id
		<-gate
	}
	released := false
	release = func() {
		if !released {
			released = true
			close(gate)
		}
	}
	t.Cleanup(func() { release(); afterLock = nil })
	return ids, release
}

func filesUnder(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			out = append(out, p)
		}
		return nil
	})
	return out
}

// While one cycle holds the lock, a second cycle of the same index drops
// nothing, archives nothing and writes no staging file: at once with no wait
// (the loop's way), and after its bounded wait naming the holder (the
// command's). Once the first one ends, the second one runs.
func TestIntegrationRotationLock_secondCycleChangesNothing(t *testing.T) {
	db, dbName, old := rotationTable(t)
	oldName := indexer.PartitionName(old)
	ids, release := pauseFirstCycle(t)

	first := make(chan error, 1)
	var firstRes Result
	go func() {
		var err error
		firstRes, err = Perform(context.Background(), db, dbName, dropOnlyOptions())
		first <- err
	}()
	var holder int64
	select {
	case holder = <-ids:
	case err := <-first:
		t.Fatalf("the first cycle ended before taking the lock: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the first cycle did not take the lock within 10 s")
	}
	before := partitionList(t, db, dbName)

	// The loop's way: one attempt.
	_, err := Perform(context.Background(), db, dbName, dropOnlyOptions())
	if !errors.Is(err, ErrBusy) {
		t.Fatalf("second drop-only cycle: err = %v, want ErrBusy", err)
	}

	// The command's way, archiving: a bounded wait, then the holder named.
	archiveDir := t.TempDir()
	opts := dropOnlyOptions()
	opts.ArchiveDir, opts.BintrailID, opts.ArchiveCompression = archiveDir, "11111111-2222-3333-4444-555555555555", "zstd"
	opts.LockWait = 1500 * time.Millisecond
	start := time.Now()
	_, err = Perform(context.Background(), db, dbName, opts)
	took := time.Since(start)
	var busy *BusyError
	if !errors.As(err, &busy) {
		t.Fatalf("second archiving cycle: err = %v, want a *BusyError", err)
	}
	t.Logf("refusal: %v", err)
	if took < opts.LockWait {
		t.Errorf("gave up after %s, before its wait of %s", took, opts.LockWait)
	}
	if busy.HolderID != holder {
		t.Errorf("named holder %d, want the first cycle's lock connection %d", busy.HolderID, holder)
	}
	if !strings.Contains(err.Error(), "connection ") || busy.Waited < opts.LockWait {
		t.Errorf("refusal %q does not name the holder or the wait", err)
	}
	if after := partitionList(t, db, dbName); after != before {
		t.Errorf("partitions changed while another cycle held the lock: %s -> %s", before, after)
	}
	if f := filesUnder(t, archiveDir); len(f) != 0 {
		t.Errorf("the refused cycle wrote %v", f)
	}
	var rows int
	if err := db.QueryRow("SELECT COUNT(*) FROM archive_state").Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Errorf("archive_state has %d row(s) after a refused cycle", rows)
	}

	release()
	if err := <-first; err != nil {
		t.Fatalf("first cycle: %v", err)
	}
	if firstRes.Dropped != 1 || strings.Contains(partitionList(t, db, dbName), oldName) {
		t.Errorf("first cycle dropped %d, partitions %s; want %s dropped", firstRes.Dropped, partitionList(t, db, dbName), oldName)
	}
	// Freed at the end of the cycle: the next one takes it at once.
	if _, err := Perform(context.Background(), db, dbName, dropOnlyOptions()); err != nil {
		t.Errorf("a cycle after the first one ended: %v", err)
	}
}

// A lock held by a connection that dies is freed with it.
func TestIntegrationRotationLock_holderDiesFreesIt(t *testing.T) {
	db, dbName, old := rotationTable(t)
	_, end := holdRotationLock(t, db, dbName)
	if _, err := Perform(context.Background(), db, dbName, dropOnlyOptions()); !errors.Is(err, ErrBusy) {
		t.Fatalf("err = %v, want ErrBusy while another connection holds it", err)
	}
	end()
	opts := dropOnlyOptions()
	opts.LockWait = 5 * time.Second // the server tears the dead session down a moment later
	res, err := Perform(context.Background(), db, dbName, opts)
	if err != nil || res.Dropped != 1 {
		t.Fatalf("after the holder's connection closed: dropped %d, err %v; want %s dropped", res.Dropped, err, indexer.PartitionName(old))
	}
}

// Another index on the same server has its own lock.
func TestIntegrationRotationLock_otherIndexIsNotBlocked(t *testing.T) {
	db, dbName, _ := rotationTable(t)
	db2, dbName2, _ := rotationTable(t)
	holdRotationLock(t, db, dbName)
	res, err := Perform(context.Background(), db2, dbName2, dropOnlyOptions())
	if err != nil || res.Dropped != 1 {
		t.Fatalf("index %s while %s's lock is held: dropped %d, err %v", dbName2, dbName, res.Dropped, err)
	}
}

// killLockConn kills l's connection from db and waits until the server has
// torn the session down and freed the lock: what a network cut or a KILL by
// a DBA does to a rotation mid-cycle.
func killLockConn(t *testing.T, db *sql.DB, l *Lock) {
	t.Helper()
	var id int64
	if err := l.conn.QueryRowContext(context.Background(), "SELECT CONNECTION_ID()").Scan(&id); err != nil {
		t.Errorf("CONNECTION_ID: %v", err)
		return
	}
	if _, err := db.Exec(fmt.Sprintf("KILL %d", id)); err != nil {
		t.Errorf("KILL %d: %v", id, err)
		return
	}
	for range 100 {
		var holder sql.NullInt64
		if err := db.QueryRow("SELECT IS_USED_LOCK(?)", l.name).Scan(&holder); err == nil && !holder.Valid {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Error("the killed lock connection still holds the lock after 5 s")
}

// The lock connection is killed mid-cycle: the cycle stops before its DROP
// and before the drop record, in each branch, and before its S3 upload.
func TestIntegrationRotationLock_lostLockStopsBeforeTheDrop(t *testing.T) {
	for _, mode := range []string{"drop-only", "archiving", "uploading"} {
		t.Run(mode, func(t *testing.T) {
			db, dbName, old := rotationTable(t)
			oldName := indexer.PartitionName(old)
			// One event in the old hour, so the archiving branches have a
			// file to write and reach their upload and drop.
			testutil.InsertEvent(t, db, "binlog.000001", 100, 200, old.Add(time.Minute).Format("2006-01-02 15:04:05"), nil,
				"testdb", "orders", 1, "42", nil, nil, []byte(`{"id":42}`))
			afterLock = func(_ context.Context, l *Lock) { killLockConn(t, db, l) }
			t.Cleanup(func() { afterLock = nil })

			opts := dropOnlyOptions()
			var s3 *fakeS3
			switch mode {
			case "archiving":
				opts.ArchiveDir, opts.BintrailID, opts.ArchiveCompression = t.TempDir(), "11111111-2222-3333-4444-555555555555", "zstd"
			case "uploading":
				s3 = installFakeS3(t)
				opts.ArchiveDir, opts.BintrailID, opts.ArchiveCompression = t.TempDir(), "11111111-2222-3333-4444-555555555555", "zstd"
				opts.ArchiveS3, opts.ArchiveS3Region = "s3://fake-bucket/prefix/", "us-east-1"
				opts.Retry, opts.PruneLocalAfterUpload = true, true
			}
			res, err := Perform(context.Background(), db, dbName, opts)
			if !errors.Is(err, ErrLockLost) {
				t.Fatalf("err = %v (dropped %d), want ErrLockLost", err, res.Dropped)
			}
			t.Logf("stopped with: %v", err)
			if mode != "drop-only" {
				// The lock is checked before the archive is renamed into
				// place and before its archive_state row is written.
				out, err := HiveArchivePath(opts.ArchiveDir, opts.BintrailID, oldName)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(out); err == nil {
					t.Errorf("the archive %s was put in place after the cycle lost its lock", out)
				}
				if _, err := os.Stat(out + ".tmp"); err == nil {
					t.Errorf("the temp file %s.tmp was left behind", out)
				}
				var rows int
				if err := db.QueryRow("SELECT COUNT(*) FROM archive_state").Scan(&rows); err != nil {
					t.Fatal(err)
				}
				if rows != 0 {
					t.Errorf("archive_state has %d row(s) written after the cycle lost its lock", rows)
				}
			}
			if s3 != nil && s3.uploads != 0 {
				t.Errorf("%d upload(s) to S3 after the cycle lost its lock", s3.uploads)
			}
			if !strings.Contains(partitionList(t, db, dbName), oldName) {
				t.Errorf("%s was dropped after the cycle lost its lock", oldName)
			}
			h, err := indexer.ReadPartitionHistory(context.Background(), db, dbName)
			if err != nil {
				t.Fatal(err)
			}
			if !h.DroppedBelow.IsZero() {
				t.Errorf("a drop was recorded (dropped below %v) after the cycle lost its lock", h.DroppedBelow)
			}
		})
	}
}

// Discarding a stale archive deletes a row and a file that, once the lock is
// lost, may be another rotator's: it confirms the lock first and leaves both.
func TestIntegrationRotationLock_lostLockKeepsTheArchiveOnDiscard(t *testing.T) {
	db, dbName, old := rotationTable(t)
	name := indexer.PartitionName(old)
	const id = "11111111-2222-3333-4444-555555555555"
	if err := indexer.EnsureArchiveStateSchema(db); err != nil {
		t.Fatal(err)
	}
	testutil.MustExec(t, db, "INSERT INTO archive_state (partition_name, bintrail_id, local_path, row_count) VALUES (?, ?, 'x', 1)", name, id)
	outPath := filepath.Join(t.TempDir(), "events.parquet")
	if err := os.WriteFile(outPath, []byte("another rotator's archive"), 0o644); err != nil {
		t.Fatal(err)
	}
	lock, err := AcquireLock(context.Background(), db, dbName, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()
	killLockConn(t, db, lock)

	if err := discardStaleArchive(context.Background(), db, lock, name, id, outPath); !errors.Is(err, ErrLockLost) {
		t.Fatalf("discard with a lost lock: err = %v, want ErrLockLost", err)
	}
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM archive_state WHERE partition_name = ?", name).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Error("the archive_state row was deleted by a cycle that had lost its lock")
	}
	if _, err := os.Stat(outPath); err != nil {
		t.Errorf("the archive file was removed by a cycle that had lost its lock: %v", err)
	}
}

// The built-in loop finds the lock taken: it skips the cycle without a
// failure, counts one step left undone, and rotates on the next one.
func TestIntegrationRotationLock_loopSkipsTheCycle(t *testing.T) {
	db, dbName, old := rotationTable(t)
	oldName := indexer.PartitionName(old)
	_, end := holdRotationLock(t, db, dbName)
	s := Settings{Enabled: true, Retain: 24 * time.Hour, RetainRaw: "24h", Interval: time.Hour, AddFuture: 1, Explicit: true}
	target := RotateTarget{DSN: testutil.IntegrationDSN(dbName)}

	before := partitionList(t, db, dbName)
	deferred, err := rotateOneIndex(context.Background(), target, s)
	if !errors.Is(err, ErrBusy) || deferred != 1 {
		t.Fatalf("loop cycle while the lock is held: deferred %d, err %v; want 1 deferred and ErrBusy (the new-index probe retries on it)", deferred, err)
	}
	// The full cycle counts it as a step left undone, not as a failure.
	if d, failed := runCycle(context.Background(), s, func() []RotateTarget { return []RotateTarget{target} }); failed || d != 1 {
		t.Errorf("runCycle while the lock is held: deferred %d, failed %v; want 1 deferred, not failed", d, failed)
	}
	if after := partitionList(t, db, dbName); after != before {
		t.Errorf("the skipped loop cycle changed partitions: %s -> %s", before, after)
	}

	end()
	var dropped bool
	for range 50 { // the server frees the lock a moment after the close
		deferred, err = rotateOneIndex(context.Background(), target, s)
		if err != nil && !errors.Is(err, ErrBusy) {
			t.Fatalf("loop cycle after the holder left: %v", err)
		}
		if !strings.Contains(partitionList(t, db, dbName), oldName) {
			dropped = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !dropped {
		t.Errorf("the loop never dropped %s once the lock was free", oldName)
	}
}

// The lock is lost after the archive file was put in place: the
// archive_state row, which every rotator trusts, is not written.
func TestIntegrationRotationLock_lostLockWritesNoArchiveRow(t *testing.T) {
	db, dbName, old := rotationTable(t)
	testutil.InsertEvent(t, db, "binlog.000001", 100, 200, old.Add(time.Minute).Format("2006-01-02 15:04:05"), nil,
		"testdb", "orders", 1, "42", nil, nil, []byte(`{"id":42}`))
	var held *Lock
	afterLock = func(_ context.Context, l *Lock) { held = l }
	beforeArchiveRecord = func() { killLockConn(t, db, held) }
	t.Cleanup(func() { afterLock, beforeArchiveRecord = nil, nil })

	opts := dropOnlyOptions()
	opts.ArchiveDir, opts.BintrailID, opts.ArchiveCompression = t.TempDir(), "11111111-2222-3333-4444-555555555555", "zstd"
	_, err := Perform(context.Background(), db, dbName, opts)
	if !errors.Is(err, ErrLockLost) {
		t.Fatalf("err = %v, want ErrLockLost", err)
	}
	var rows int
	if err := db.QueryRow("SELECT COUNT(*) FROM archive_state").Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Errorf("archive_state has %d row(s) written after the cycle lost its lock", rows)
	}
	if !strings.Contains(partitionList(t, db, dbName), indexer.PartitionName(old)) {
		t.Error("the partition was dropped after the cycle lost its lock")
	}
}

// The lock is lost while a drop waits for the table: the retry after the
// pause confirms the lock first and does not drop.
func TestIntegrationRotationLock_lostLockStopsTheDropRetry(t *testing.T) {
	db, dbName, old := rotationTable(t)
	name := indexer.PartitionName(old)
	shortDDLLock(t, 3)
	ddlLockPause = 3 * time.Second // the lock is lost during this pause
	end := holdRead(t, db, dbName)
	lock, err := AcquireLock(context.Background(), db, dbName, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()
	// The first attempt gives up after its 1 s wait for the table (1205);
	// during the pause the lock connection dies and the table frees up, so
	// a retry that did not ask would drop.
	time.AfterFunc(1500*time.Millisecond, func() {
		killLockConn(t, db, lock)
		end()
	})
	err = dropPartitions(context.Background(), db, dbName, []string{name}, lock.Check, nil)
	if !errors.Is(err, ErrLockLost) {
		t.Fatalf("dropPartitions: err = %v, want ErrLockLost from the retry", err)
	}
	if !strings.Contains(partitionList(t, db, dbName), name) {
		t.Errorf("%s was dropped by a retry after the lock was lost", name)
	}
}

// The lock is released under the cycle (a proxy that changed backends would
// do it) and another session takes it: Check reports it lost even though the
// lock is held, by someone else.
func TestIntegrationRotationLock_checkSeesAnotherHolder(t *testing.T) {
	db, dbName, _ := rotationTable(t)
	l, err := AcquireLock(context.Background(), db, dbName, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Release()
	if err := l.Check(context.Background()); err != nil {
		t.Fatalf("Check while holding it: %v", err)
	}
	if _, err := l.conn.ExecContext(context.Background(), "DO RELEASE_LOCK(?)", l.name); err != nil {
		t.Fatal(err)
	}
	holdRotationLock(t, db, dbName)
	err = l.Check(context.Background())
	t.Logf("Check with another holder: %v", err)
	if !errors.Is(err, ErrLockLost) {
		t.Fatalf("Check = %v, want ErrLockLost", err)
	}
}

// A server or account whose sessions have a short wait_timeout (here 2 s,
// set on this pool's sessions only, through the DSN) must not end the lock
// session while a cycle archives and uploads.
func TestIntegrationRotationLock_survivesAShortWaitTimeout(t *testing.T) {
	_, dbName, _ := rotationTable(t)
	short, err := sql.Open("mysql", testutil.IntegrationDSN(dbName)+"&wait_timeout=2")
	if err != nil {
		t.Fatal(err)
	}
	defer short.Close()
	var pooled int
	if err := short.QueryRow("SELECT @@SESSION.wait_timeout").Scan(&pooled); err != nil || pooled != 2 {
		t.Fatalf("the test pool's wait_timeout = %d (%v), want 2", pooled, err)
	}
	l, err := AcquireLock(context.Background(), short, dbName, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Release()
	time.Sleep(4 * time.Second)
	if err := l.Check(context.Background()); err != nil {
		t.Fatalf("after 4 s idle with a 2 s wait_timeout: %v", err)
	}
}
