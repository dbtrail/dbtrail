//go:build integration

package rotation

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The drop of an archived partition checks the partition against its
// archive, then drops it. Rows that commit into the partition between the
// two are in no archive, so the check and the DROP run as one step: the
// table is locked for writing, checked, and dropped on one connection.

// archivedRotationTable is an index with one partition two days old holding
// one row, and the options of a cycle that archives it and then drops it.
func archivedRotationTable(t *testing.T) (db *sql.DB, dbName, name, at string, opts Options) {
	t.Helper()
	db, dbName = testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	old := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Hour)
	testutil.SetupPartitionedTable(t, db, dbName, []time.Time{old})
	at = old.Add(30 * time.Minute).Format("2006-01-02 15:04:05")
	testutil.InsertEvent(t, db, "binlog.000001", 100, 200, at, nil, "testdb", "users", 1, "1", nil, nil, []byte(`{"id":1}`))
	opts = Options{RetainDur: 24 * time.Hour, ArchiveDir: t.TempDir(), BintrailID: "test-uuid-gap",
		ArchiveCompression: "zstd", Format: "json", NoReplace: true}
	return db, dbName, old.Format("p_2006010215"), at, opts
}

func insertLateRow(db *sql.DB, dbName, at, pk string) error {
	_, err := db.Exec("INSERT INTO `"+dbName+"`.binlog_events (binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values) VALUES ('binlog.000001', 300, 400, ?, 'testdb', 'users', 1, ?)", at, pk)
	return err
}

// assertKeptAndDiscarded checks the outcome of a cycle that found the
// partition changed right before its drop: nothing dropped, one deferred,
// the partition and all its rows still in the index, and its archive_state
// row gone so the next cycle archives it again.
func assertKeptAndDiscarded(t *testing.T, db *sql.DB, dbName, name string, res Result, wantRows int) {
	t.Helper()
	if res.Dropped != 0 || res.Deferred != 1 {
		t.Errorf("cycle = %+v, want nothing dropped and 1 deferred", res)
	}
	if got := partitionList(t, db, dbName); !strings.Contains(got, name) {
		t.Fatalf("partitions = %s, want %s still there", got, name)
	}
	var rows int
	if err := db.QueryRow("SELECT COUNT(*) FROM `" + dbName + "`.binlog_events").Scan(&rows); err != nil || rows != wantRows {
		t.Fatalf("rows in the index = %d (%v), want %d: the late one is in no archive", rows, err, wantRows)
	}
	var states int
	if err := db.QueryRow("SELECT COUNT(*) FROM archive_state WHERE partition_name = ?", name).Scan(&states); err != nil || states != 0 {
		t.Errorf("archive_state rows for %s = %d (%v), want none: its archive lacks the late row", name, states, err)
	}
}

// The case only a check made with the table locked can see: a transaction
// opened before the cycle writes a row into the partition and has not
// committed when the partition is counted, so no count sees the row. It
// commits while the drop waits for the table. A DROP that waited instead of
// the lock would run right after that commit and erase the row.
func TestPerform_transactionCommittingWhileTheDropWaitsIsNotDropped(t *testing.T) {
	db, dbName, name, at, opts := archivedRotationTable(t)
	shortDDLLock(t, 5)

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if _, err := tx.Exec("INSERT INTO `"+dbName+"`.binlog_events (binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values) VALUES ('binlog.000001', 300, 400, ?, 'testdb', 'users', 1, '2')", at); err != nil {
		t.Fatal(err)
	}
	committed := make(chan error, 1)
	go func() {
		waitForALTERWaiting(t, db, dbName)
		committed <- tx.Commit()
	}()

	res, err := Perform(context.Background(), db, dbName, opts)
	if err != nil {
		t.Fatalf("Perform: %v, want no error", err)
	}
	select {
	case err := <-committed:
		if err != nil {
			t.Fatalf("the open transaction did not commit: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the open transaction never committed")
	}
	assertKeptAndDiscarded(t, db, dbName, name, res, 2)

	// The next cycle archives the partition with the row and drops it.
	res, err = Perform(context.Background(), db, dbName, opts)
	if err != nil || res.Dropped != 1 {
		t.Fatalf("next cycle = %+v, %v, want the partition dropped", res, err)
	}
	var archived sql.NullInt64
	if err := db.QueryRow("SELECT row_count FROM archive_state WHERE partition_name = ?", name).Scan(&archived); err != nil || archived.Int64 != 2 {
		t.Errorf("archived row_count = %v (%v), want 2", archived, err)
	}
}

// A row committed after the last count made without the lock and before
// the lock is taken.
func TestPerform_rowWrittenBetweenTheCountAndTheDropIsNotDropped(t *testing.T) {
	db, dbName, name, at, opts := archivedRotationTable(t)
	opts.Format = "text"
	var hookErr error
	beforeTableLock = func() { hookErr = insertLateRow(db, dbName, at, "2") }
	t.Cleanup(func() { beforeTableLock = nil })

	res, err := Perform(context.Background(), db, dbName, opts)
	if err != nil {
		t.Fatalf("Perform: %v, want no error", err)
	}
	if hookErr != nil {
		t.Fatalf("the late row was not written: %v", hookErr)
	}
	assertKeptAndDiscarded(t, db, dbName, name, res, 2)
}

// A capture that restarts deletes what it indexed past its saved position
// and indexes it again with new event_ids. When one row goes and another
// comes, the count is what was archived and the rows are not: the archived
// row is gone and the new one is in no archive.
func TestPerform_rowReplacedWithTheSameCountIsNotDropped(t *testing.T) {
	db, dbName, name, at, opts := archivedRotationTable(t)
	var hookErr error
	beforeTableLock = func() {
		if _, err := db.Exec("DELETE FROM `" + dbName + "`.binlog_events WHERE pk_values = '1'"); err != nil {
			hookErr = err
			return
		}
		hookErr = insertLateRow(db, dbName, at, "1")
	}
	t.Cleanup(func() { beforeTableLock = nil })

	res, err := Perform(context.Background(), db, dbName, opts)
	if err != nil {
		t.Fatalf("Perform: %v, want no error", err)
	}
	if hookErr != nil {
		t.Fatalf("the row was not replaced: %v", hookErr)
	}
	assertKeptAndDiscarded(t, db, dbName, name, res, 1)
}

// Nothing writes to the partition: it is dropped, through the lock, once.
func TestPerform_unchangedArchivedPartitionIsDroppedUnderTheLock(t *testing.T) {
	db, dbName, name, _, opts := archivedRotationTable(t)
	locks := 0
	beforeTableLock = func() { locks++ }
	t.Cleanup(func() { beforeTableLock = nil })

	res, err := Perform(context.Background(), db, dbName, opts)
	if err != nil {
		t.Fatalf("Perform: %v", err)
	}
	if res.Dropped != 1 || res.Deferred != 0 || locks != 1 {
		t.Errorf("cycle = %+v after %d lock request(s), want the partition dropped through one", res, locks)
	}
	if got := partitionList(t, db, dbName); strings.Contains(got, name) {
		t.Errorf("partitions = %s, want %s dropped", got, name)
	}
}

// An index account without LOCK TABLES still rotates, as it did before the
// lock: refusing would let the index grow until its disk fills. It is told
// what that leaves open.
func TestPerform_accountWithoutLockTablesStillDropsAndIsWarned(t *testing.T) {
	root, dbName, name, _, opts := archivedRotationTable(t)
	user := fmt.Sprintf("rot_nolock_%d", time.Now().UnixNano()%1_000_000)
	testutil.MustExec(t, root, "CREATE USER '"+user+"'@'%' IDENTIFIED BY 'nolock-pw'")
	t.Cleanup(func() { _, _ = root.Exec("DROP USER '" + user + "'@'%'") })
	testutil.MustExec(t, root, "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX ON `"+dbName+"`.* TO '"+user+"'@'%'")

	cfg, err := mysql.ParseDSN(testutil.IntegrationDSN(dbName))
	if err != nil {
		t.Fatal(err)
	}
	cfg.User, cfg.Passwd = user, "nolock-pw"
	// A new account's first login with caching_sha2_password needs TLS or
	// the server's key: the server's own certificate, when it has one.
	cfg.TLSConfig = "preferred"
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var me *mysql.MySQLError
	if _, err := db.Exec("LOCK TABLES `" + dbName + "`.`binlog_events` WRITE"); !errors.As(err, &me) || me.Number != 1044 {
		t.Fatalf("LOCK TABLES as the restricted account: %v, want access denied (1044)", err)
	}

	logs := captureSlog(t)
	res, err := Perform(context.Background(), db, dbName, opts)
	if err != nil {
		t.Fatalf("Perform as an account without LOCK TABLES: %v, want no error", err)
	}
	if res.Dropped != 1 || res.Deferred != 0 {
		t.Errorf("cycle = %+v, want the partition dropped", res)
	}
	if got := partitionList(t, root, dbName); strings.Contains(got, name) {
		t.Errorf("partitions = %s, want %s dropped", got, name)
	}
	const advice = "grant it with GRANT LOCK TABLES ON <index database>.* TO <index account>"
	if logs.count(slog.LevelWarn, advice) != 1 {
		t.Errorf("want one warning telling the operator what to grant")
	}
	logs.mu.Lock()
	for _, r := range logs.records {
		if strings.Contains(r.Message, advice) {
			t.Logf("level=%s msg=%q", r.Level, r.Message)
			if strings.Contains(r.Message, "MySQL") {
				t.Errorf("the warning names MySQL, which a PostgreSQL user must not see: %s", r.Message)
			}
		}
	}
	logs.mu.Unlock()
}

// The check made with the table locked holds up every write to it, so the
// server stops it at its bound. Only that partition waits for the next
// cycle, with its archive kept (it was not found stale); the partitions
// after it are dropped and future partitions are added, as in any cycle.
func TestPerform_slowLockedCountDefersOnlyThatPartition(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	big := time.Now().UTC().Add(-72 * time.Hour).Truncate(time.Hour)
	small := big.Add(time.Hour)
	// The current hour too: the add after the drops starts after the newest
	// partition, and with the small one the newest it would add it again.
	testutil.SetupPartitionedTable(t, db, dbName, []time.Time{big, small, time.Now().UTC().Truncate(time.Hour)})
	testutil.InsertEvent(t, db, "binlog.000001", 100, 200, big.Add(30*time.Minute).Format("2006-01-02 15:04:05"), nil, "testdb", "users", 1, "1", nil, nil, []byte(`{"id":1}`))
	// Enough rows that counting them takes more than a millisecond.
	for range 17 {
		testutil.MustExec(t, db, "INSERT INTO `"+dbName+"`.binlog_events (binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values) SELECT binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values FROM `"+dbName+"`.binlog_events")
	}
	testutil.InsertEvent(t, db, "binlog.000001", 300, 400, small.Add(30*time.Minute).Format("2006-01-02 15:04:05"), nil, "testdb", "users", 1, "2", nil, nil, []byte(`{"id":2}`))
	// A 1 ms bound for the big partition's locked count only (the oldest is
	// dropped first): the small one's must not be stopped by chance.
	floor, ceiling := lockedCheckFloor, lockedCheckCeiling
	locks := 0
	beforeTableLock = func() {
		locks++
		if locks == 1 {
			lockedCheckFloor, lockedCheckCeiling = time.Millisecond, time.Millisecond
		} else {
			lockedCheckFloor, lockedCheckCeiling = floor, ceiling
		}
	}
	t.Cleanup(func() { beforeTableLock, lockedCheckFloor, lockedCheckCeiling = nil, floor, ceiling })

	bigName, smallName := big.Format("p_2006010215"), small.Format("p_2006010215")
	opts := Options{RetainDur: 24 * time.Hour, ArchiveDir: t.TempDir(), BintrailID: "test-uuid-slow",
		ArchiveCompression: "zstd", Format: "text", AddFuture: 3, NoReplace: true}
	res, err := Perform(context.Background(), db, dbName, opts)
	if err != nil {
		t.Fatalf("Perform: %v, want no error", err)
	}
	if locks != 2 {
		t.Errorf("the table was locked %d time(s), want once per partition", locks)
	}
	if res.Dropped != 1 || res.Deferred != 1 || res.AddSkipped != 0 || res.Added == 0 {
		t.Errorf("cycle = %+v, want the small partition dropped, the big one deferred, and future partitions added", res)
	}
	got := partitionList(t, db, dbName)
	if !strings.Contains(got, bigName) || strings.Contains(got, smallName) {
		t.Fatalf("partitions = %s, want %s kept and %s dropped", got, bigName, smallName)
	}
	var rows sql.NullInt64
	if err := db.QueryRow("SELECT row_count FROM archive_state WHERE partition_name = ?", bigName).Scan(&rows); err != nil || rows.Int64 != 1<<17 {
		t.Errorf("archive of %s: row_count = %v (%v), want it kept with %d rows", bigName, rows, err, 1<<17)
	}
}

// An archive_state row that does not record its file's newest event (written
// before max_event_id existed, or registered without reading the file) is
// not trusted for a drop: the count alone cannot tell a replaced row. The
// archive is discarded and the next cycle writes and records it again.
func TestPerform_archiveWithoutItsNewestEventIsArchivedAgain(t *testing.T) {
	db, dbName, name, _, opts := archivedRotationTable(t)
	opts.Retry = true
	outPath, err := HiveArchivePath(opts.ArchiveDir, opts.BintrailID, name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.ArchivePartition(context.Background(), db, dbName, name, outPath, opts.ArchiveCompression); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(outPath)
	if err != nil {
		t.Fatal(err)
	}
	testutil.MustExec(t, db, `INSERT INTO archive_state (partition_name, bintrail_id, local_path, file_size_bytes, row_count)
		VALUES (?, ?, ?, ?, 1)`, name, opts.BintrailID, outPath, fi.Size())

	res, err := Perform(context.Background(), db, dbName, opts)
	if err != nil {
		t.Fatalf("Perform: %v", err)
	}
	assertKeptAndDiscarded(t, db, dbName, name, res, 1)

	res, err = Perform(context.Background(), db, dbName, opts)
	if err != nil || res.Dropped != 1 {
		t.Fatalf("next cycle = %+v, %v, want the partition archived again and dropped", res, err)
	}
	var newest sql.NullInt64
	if err := db.QueryRow("SELECT max_event_id FROM archive_state WHERE partition_name = ?", name).Scan(&newest); err != nil || !newest.Valid || newest.Int64 == 0 {
		t.Errorf("max_event_id = %v (%v), want the file's newest event recorded", newest, err)
	}
}
