//go:build integration

package cli

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/rotation"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// holdIndexRotationLock takes dbName's rotation lock the way another
// rotator's process would, and returns that session's id.
func holdIndexRotationLock(t *testing.T, dbName string) int64 {
	t.Helper()
	db, err := config.Connect(testutil.IntegrationDSN(dbName))
	if err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(); _ = db.Close() })
	var got, id int64
	if err := conn.QueryRowContext(context.Background(), "SELECT GET_LOCK(?, 0), CONNECTION_ID()", rotation.LockName(dbName)).Scan(&got, &id); err != nil {
		t.Fatal(err)
	}
	if got != 1 {
		t.Fatalf("GET_LOCK = %d, want it free at the start", got)
	}
	return id
}

// `rotate` waits a bounded time for another rotation of the same index, then
// exits non-zero naming the holder, having dropped nothing.
func TestIntegrationRotate_waitsThenRefusesWhileAnotherRotationRuns(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	old := time.Now().UTC().Truncate(time.Hour).Add(-72 * time.Hour)
	testutil.SetupPartitionedTable(t, db, dbName, []time.Time{old, time.Now().UTC().Truncate(time.Hour)})
	holder := holdIndexRotationLock(t, dbName)

	saved := []any{rotRetain, rotAddFuture, rotIndexDSN, rotArchiveDir, rotArchiveS3, rotNoReplace, rotFormat, rotDaemon, rotateLockWait}
	t.Cleanup(func() {
		rotRetain, rotAddFuture, rotIndexDSN = saved[0].(string), saved[1].(int), saved[2].(string)
		rotArchiveDir, rotArchiveS3, rotNoReplace = saved[3].(string), saved[4].(string), saved[5].(bool)
		rotFormat, rotDaemon, rotateLockWait = saved[6].(string), saved[7].(bool), saved[8].(time.Duration)
	})
	rotRetain, rotAddFuture, rotIndexDSN = "24h", 0, testutil.IntegrationDSN(dbName)
	rotArchiveDir, rotArchiveS3, rotNoReplace, rotFormat, rotDaemon = "", "", true, "text", false
	rotateLockWait = 1500 * time.Millisecond
	setCmdContext(t, rotateCmd)

	start := time.Now()
	err := runRotate(rotateCmd, nil)
	took := time.Since(start)
	if !errors.Is(err, rotation.ErrBusy) {
		t.Fatalf("rotate while another rotation holds the lock: err = %v, want ErrBusy", err)
	}
	t.Logf("rotate refused with: %v", err)
	if took < rotateLockWait {
		t.Errorf("gave up after %s, before its %s wait", took, rotateLockWait)
	}
	var busy *rotation.BusyError
	if !errors.As(err, &busy) || busy.HolderID != holder {
		t.Errorf("refusal names holder %v, want connection %d", busy, holder)
	}
	if !strings.Contains(err.Error(), "nothing was changed") {
		t.Errorf("refusal %q does not say nothing was changed", err)
	}
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.PARTITIONS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'binlog_events' AND PARTITION_NAME = ?`, dbName, indexer.PartitionName(old)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("rotate dropped %s although another rotation held the lock", indexer.PartitionName(old))
	}
}

// reconcileFixture is an index with one archived hour whose archive_state
// row is missing, and reconcile's globals set for a --repair over it: what a
// repair would register.
func reconcileFixture(t *testing.T) (*sql.DB, string, func() int) {
	t.Helper()
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatal(err)
	}
	h1 := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Hour)
	testutil.SetupPartitionedTable(t, db, dbName, []time.Time{h1})
	testutil.InsertEvent(t, db, "binlog.000001", 100, 200, h1.Add(30*time.Minute).Format("2006-01-02 15:04:05"), nil,
		"testdb", "orders", 1, "42", nil, nil, []byte(`{"id":42}`))
	archiveDir := t.TempDir()
	outPath, err := rotation.HiveArchivePath(archiveDir, "deadbeef-dead-beef-dead-beefdeadbeef", indexer.PartitionName(h1))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.ArchivePartition(context.Background(), db, dbName, indexer.PartitionName(h1), outPath, "zstd"); err != nil {
		t.Fatal(err)
	}

	saved := []any{arcIndexDSN, arcDir, arcS3, arcRepair, arcPrune, arcDeep, arcFormat, reconcileLockWait}
	t.Cleanup(func() {
		arcIndexDSN, arcDir, arcS3 = saved[0].(string), saved[1].(string), saved[2].(string)
		arcRepair, arcPrune, arcDeep = saved[3].(bool), saved[4].(bool), saved[5].(bool)
		arcFormat, reconcileLockWait = saved[6].(string), saved[7].(time.Duration)
	})
	arcIndexDSN, arcDir, arcS3 = testutil.IntegrationDSN(dbName), archiveDir, ""
	arcRepair, arcPrune, arcDeep, arcFormat = true, false, false, "json"
	reconcileLockWait = 0
	setCmdContext(t, archiveReconcileCmd)

	rows := func() int {
		t.Helper()
		var n int
		if err := db.QueryRow("SELECT COUNT(*) FROM archive_state").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	return db, dbName, rows
}

// setCmdContext gives cmd a context for a direct RunE call and puts the
// previous one back after the test: the command is a package global.
func setCmdContext(t *testing.T, cmd *cobra.Command) {
	t.Helper()
	prev := cmd.Context()
	cmd.SetContext(context.Background())
	t.Cleanup(func() { cmd.SetContext(prev) })
}

// `archive reconcile --repair` takes the same lock: while a rotation holds
// it, the repair writes nothing. Once the lock is free the same repair
// registers the file, so the refusal is what kept archive_state unchanged.
func TestIntegrationArchiveReconcileRepair_waitsForRotation(t *testing.T) {
	_, dbName, rows := reconcileFixture(t)

	lockDB, err := config.Connect(testutil.IntegrationDSN(dbName))
	if err != nil {
		t.Fatal(err)
	}
	defer lockDB.Close()
	held, err := rotation.AcquireLock(context.Background(), lockDB, dbName, 0)
	if err != nil {
		t.Fatalf("take the rotation lock as a rotation would: %v", err)
	}

	err = runArchiveReconcile(archiveReconcileCmd, nil)
	if !errors.Is(err, rotation.ErrBusy) {
		t.Fatalf("reconcile --repair while a rotation holds the lock: err = %v, want ErrBusy", err)
	}
	t.Logf("reconcile refused with: %v", err)
	if n := rows(); n != 0 {
		t.Fatalf("archive_state has %d row(s) after a refused repair", n)
	}

	held.Release()
	if err := runArchiveReconcile(archiveReconcileCmd, nil); err != nil {
		t.Fatalf("reconcile --repair with the lock free: %v", err)
	}
	if n := rows(); n != 1 {
		t.Errorf("archive_state has %d row(s) after the repair, want the file registered", n)
	}
}

// The repair's lock connection is killed after it took the lock (during
// the scan, for all it knows): it writes nothing and exits non-zero.
func TestIntegrationArchiveReconcileRepair_lostLockWritesNothing(t *testing.T) {
	db, dbName, rows := reconcileFixture(t)
	reconcileAfterLock = func() {
		var id sql.NullInt64
		if err := db.QueryRow("SELECT IS_USED_LOCK(?)", rotation.LockName(dbName)).Scan(&id); err != nil || !id.Valid {
			t.Errorf("IS_USED_LOCK: %v %v", id, err)
			return
		}
		if _, err := db.Exec(fmt.Sprintf("KILL %d", id.Int64)); err != nil {
			t.Errorf("KILL %d: %v", id.Int64, err)
			return
		}
		for range 100 {
			var h sql.NullInt64
			if err := db.QueryRow("SELECT IS_USED_LOCK(?)", rotation.LockName(dbName)).Scan(&h); err == nil && !h.Valid {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Error("the killed lock connection still holds the lock after 5 s")
	}
	t.Cleanup(func() { reconcileAfterLock = nil })

	err := runArchiveReconcile(archiveReconcileCmd, nil)
	if !errors.Is(err, rotation.ErrLockLost) {
		t.Fatalf("reconcile --repair after its lock was lost: err = %v, want ErrLockLost", err)
	}
	t.Logf("reconcile stopped with: %v", err)
	if n := rows(); n != 0 {
		t.Errorf("archive_state has %d row(s): the repair wrote after losing its lock", n)
	}
}
