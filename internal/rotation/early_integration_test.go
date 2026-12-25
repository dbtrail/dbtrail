//go:build integration

package rotation

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/serverid"
	"github.com/dbtrail/dbtrail/internal/storage"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// installFakeDelete makes the fake bucket forget an object on delete.
func installFakeDelete(t *testing.T, f *fakeS3) {
	t.Helper()
	prev := deleteObjectFunc
	deleteObjectFunc = func(ctx context.Context, client *s3.Client, bucket, key string) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		delete(f.rows, bucket+"/"+key)
		delete(f.sizes, bucket+"/"+key)
		return nil
	}
	t.Cleanup(func() { deleteObjectFunc = prev })
}

// rowsAt is the row count of the object at key, and whether there is one.
func (f *fakeS3) rowsAt(key string) (int64, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.rows[key]
	return n, ok
}

type earlyFixture struct {
	db     *sql.DB
	dbName string
	h1, h2 time.Time
	s3     *fakeS3
	opts   Options
}

const earlyTestID = "ea71e000-dead-beef-dead-beefdeadbeef"

// newEarlyFixture is an index with two closed hours inside the retention,
// one row each, and a capture that has passed the first by the margin and
// not the second.
func newEarlyFixture(t *testing.T) *earlyFixture {
	t.Helper()
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	// The index-meta sidecar dumps bintrail_servers, which the test helper
	// set does not create.
	testutil.MustExec(t, db, serverid.DDLBintrailServers)
	fx := &earlyFixture{db: db, dbName: dbName}
	fx.h1 = time.Now().UTC().Add(-3 * time.Hour).Truncate(time.Hour)
	fx.h2 = fx.h1.Add(time.Hour)
	testutil.SetupPartitionedTable(t, db, dbName, []time.Time{fx.h1, fx.h2})
	testutil.InsertEvent(t, db, "binlog.000001", 100, 200, fx.h1.Add(10*time.Minute).Format("2006-01-02 15:04:05"), nil,
		"shop", "orders", 1, "1", nil, nil, []byte(`{"id":1}`))
	testutil.InsertEvent(t, db, "binlog.000001", 300, 400, fx.h2.Add(10*time.Minute).Format("2006-01-02 15:04:05"), nil,
		"shop", "orders", 1, "2", nil, nil, []byte(`{"id":2}`))
	testutil.MustExec(t, db, `INSERT INTO stream_state (id, mode, last_event_time, last_checkpoint, server_id)
		VALUES (1, 'position', '`+fx.h2.Add(30*time.Minute).Format("2006-01-02 15:04:05")+`', UTC_TIMESTAMP(), 1)`)

	fx.s3 = installFakeS3(t)
	installFakeDelete(t, fx.s3)
	fx.opts = Options{
		RetainDur: 24 * time.Hour, ArchiveDir: t.TempDir(),
		ArchiveS3: "s3://fake-bucket/prefix/", ArchiveS3Region: "us-east-1",
		BintrailID: earlyTestID, ArchiveCompression: "zstd", Format: "json", NoReplace: true,
		Retry: true, PruneLocalAfterUpload: true, EarlyArchive: true,
	}
	return fx
}

func (fx *earlyFixture) earlyKey(t *testing.T, hour time.Time) string {
	t.Helper()
	p, err := archive.EarlyPath(fx.opts.ArchiveDir, earlyTestID, indexer.PartitionName(hour))
	if err != nil {
		t.Fatal(err)
	}
	key, err := storage.BuildS3Key(fx.opts.ArchiveDir, p, "prefix/")
	if err != nil {
		t.Fatal(err)
	}
	return "fake-bucket/" + key
}

func (fx *earlyFixture) perform(t *testing.T) Result {
	t.Helper()
	res, err := Perform(context.Background(), fx.db, fx.dbName, fx.opts)
	if err != nil {
		t.Fatalf("Perform: %v", err)
	}
	return res
}

func (fx *earlyFixture) count(t *testing.T, q string) int {
	t.Helper()
	var n int
	if err := fx.db.QueryRow(q).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

// An hour capture has passed is copied to S3 and stays in the index; the
// hour capture has not passed is left alone; nothing is registered as an
// archive; and a cycle over an unchanged hour writes nothing.
func TestPerform_EarlyCopy_writtenOnceAndKept(t *testing.T) {
	fx := newEarlyFixture(t)

	res := fx.perform(t)
	if res.EarlyWritten != 1 || res.EarlyFailed != 0 || res.Dropped != 0 {
		t.Fatalf("first cycle: %+v, want one early copy and no drop", res)
	}
	if n, ok := fx.s3.rowsAt(fx.earlyKey(t, fx.h1)); !ok || n != 1 {
		t.Fatalf("early copy of the passed hour: rows=%d found=%v, want 1 row", n, ok)
	}
	if _, ok := fx.s3.rowsAt(fx.earlyKey(t, fx.h2)); ok {
		t.Fatal("an hour capture has not passed by the margin was copied")
	}
	if !partitionExists(t, fx.db, fx.dbName, indexer.PartitionName(fx.h1)) {
		t.Fatal("the copied hour left the index")
	}
	if n := fx.count(t, "SELECT COUNT(*) FROM archive_state"); n != 0 {
		t.Fatalf("an early copy was registered as an archive: %d archive_state row(s)", n)
	}
	staged, _ := archive.EarlyPath(fx.opts.ArchiveDir, earlyTestID, indexer.PartitionName(fx.h1))
	if _, err := os.Stat(staged); !os.IsNotExist(err) {
		t.Fatalf("the staged early copy was left on disk (%v)", err)
	}
	if _, err := os.Stat(filepath.Join(fx.opts.ArchiveDir, "bintrail_id="+earlyTestID, archive.MetaSidecarName)); err != nil {
		t.Fatalf("no index-meta sidecar beside the first early copy: %v", err)
	}

	uploads := fx.s3.uploads
	if res := fx.perform(t); res.EarlyWritten != 0 {
		t.Fatalf("a cycle over an unchanged hour wrote %d early copies", res.EarlyWritten)
	}
	if fx.s3.uploads != uploads {
		t.Fatalf("a cycle over an unchanged hour uploaded: %d uploads, was %d", fx.s3.uploads, uploads)
	}
}

// A row that reaches a copied hour late makes the next cycle write the copy
// again, and a capture with nothing to read (caught_up_at) lets the hour of
// its last change be copied.
func TestPerform_EarlyCopy_rewrittenWhenTheHourChanges(t *testing.T) {
	fx := newEarlyFixture(t)
	fx.perform(t)

	testutil.InsertEvent(t, fx.db, "binlog.000001", 1500, 1600, fx.h1.Add(40*time.Minute).Format("2006-01-02 15:04:05"), nil,
		"shop", "orders", 2, "1", nil, nil, []byte(`{"id":1,"v":2}`))
	if res := fx.perform(t); res.EarlyWritten != 1 {
		t.Fatalf("after a late row: %+v, want the copy written again", res)
	}
	if n, _ := fx.s3.rowsAt(fx.earlyKey(t, fx.h1)); n != 2 {
		t.Fatalf("the early copy holds %d rows after a late row, want 2", n)
	}

	testutil.MustExec(t, fx.db, `UPDATE stream_state SET caught_up_at = UTC_TIMESTAMP(6) WHERE id = 1`)
	if res := fx.perform(t); res.EarlyWritten != 1 {
		t.Fatalf("with capture caught up: %+v, want the second hour copied", res)
	}
	if n, ok := fx.s3.rowsAt(fx.earlyKey(t, fx.h2)); !ok || n != 1 {
		t.Fatalf("early copy of the second hour: rows=%d found=%v, want 1 row", n, ok)
	}
}

// A failed upload leaves no record, so the next cycle writes the copy; it
// neither fails the cycle nor counts as a deferred drop.
func TestPerform_EarlyCopy_failedUploadIsTriedAgain(t *testing.T) {
	fx := newEarlyFixture(t)
	fx.s3.fail = true
	res := fx.perform(t)
	if res.EarlyFailed != 1 || res.EarlyWritten != 0 || res.Deferred != 0 {
		t.Fatalf("with the upload failing: %+v, want one failed copy and nothing deferred", res)
	}
	if n := fx.count(t, "SELECT COUNT(*) FROM early_archive_state"); n != 0 {
		t.Fatalf("a failed upload left %d record(s): later cycles would read the hour as protected", n)
	}
	fx.s3.fail = false
	if res := fx.perform(t); res.EarlyWritten != 1 {
		t.Fatalf("after the upload works again: %+v, want the copy written", res)
	}
}

// At the retention the hour is archived and dropped as without early
// copies, and its copy is removed. Off, no copy is written at all.
func TestPerform_EarlyCopy_removedWhenTheHourIsArchived(t *testing.T) {
	fx := newEarlyFixture(t)
	testutil.MustExec(t, fx.db, `UPDATE stream_state SET caught_up_at = UTC_TIMESTAMP(6) WHERE id = 1`)
	if res := fx.perform(t); res.EarlyWritten != 2 {
		t.Fatalf("fixture: %+v, want both hours copied", res)
	}

	fx.opts.RetainDur = 30 * time.Minute
	fx.opts.RetainRaw = "30m"
	res := fx.perform(t)
	if res.Dropped != 2 {
		t.Fatalf("past the retention: %+v, want both hours dropped", res)
	}
	for _, h := range []time.Time{fx.h1, fx.h2} {
		if _, ok := fx.s3.rowsAt(fx.earlyKey(t, h)); ok {
			t.Errorf("the early copy of %s outlived its archive", indexer.PartitionName(h))
		}
	}
	if n := fx.count(t, "SELECT COUNT(*) FROM early_archive_state"); n != 0 {
		t.Fatalf("%d early copy record(s) left after the drop", n)
	}
	if n := fx.count(t, "SELECT COUNT(*) FROM archive_state WHERE s3_uploaded_at IS NOT NULL"); n != 2 {
		t.Fatalf("%d uploaded archive(s) after the drop, want 2", n)
	}
}

func TestPerform_EarlyCopy_offWritesNothing(t *testing.T) {
	fx := newEarlyFixture(t)
	fx.opts.EarlyArchive = false
	if res := fx.perform(t); res.EarlyWritten != 0 || fx.s3.uploads != 0 {
		t.Fatalf("with early copies off: %+v, %d upload(s)", res, fx.s3.uploads)
	}
}
