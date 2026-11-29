//go:build integration

package rotation

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// fakeS3 stands in for the bucket: it keeps the row count of the last file
// uploaded to each key, read from the file's own footer at upload time.
type fakeS3 struct {
	mu      sync.Mutex
	rows    map[string]int64
	uploads int
	fail    bool
}

func installFakeS3(t *testing.T) *fakeS3 {
	t.Helper()
	f := &fakeS3{rows: map[string]int64{}}
	prev := uploadFileFunc
	uploadFileFunc = func(ctx context.Context, client *s3.Client, path, bucket, key string) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.fail {
			return fmt.Errorf("simulated S3 upload failure")
		}
		n, err := archive.ValidateArchiveFile(path)
		if err != nil {
			return fmt.Errorf("fake S3: unreadable upload %s: %w", path, err)
		}
		f.rows[bucket+"/"+key] = n
		f.uploads++
		return nil
	}
	t.Cleanup(func() { uploadFileFunc = prev })
	return f
}

// objectRows is the row count of the one object the fake holds.
func (f *fakeS3) objectRows(t *testing.T) int64 {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.rows) != 1 {
		t.Fatalf("fake S3 holds %d objects, want 1: %v", len(f.rows), f.rows)
	}
	for _, n := range f.rows {
		return n
	}
	return 0
}

type stampFixture struct {
	db       *sql.DB
	dbName   string
	hour     time.Time
	part     string
	outPath  string
	s3       *fakeS3
	loopOpts Options
}

// newUploadedButKept builds the state every route starts from: an hour with
// one row, archived, uploaded and stamped by the built-in loop's options
// (Retry, ArchiveS3, prune after upload), and still in the index because
// its drop found the table in use. Then a late row is indexed into it.
func newUploadedButKept(t *testing.T) *stampFixture {
	t.Helper()
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	h1 := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Hour)
	testutil.SetupPartitionedTable(t, db, dbName, []time.Time{h1})
	testutil.InsertEvent(t, db, "binlog.000001", 100, 200, h1.Add(10*time.Minute).Format("2006-01-02 15:04:05"), nil,
		"shop", "orders", 1, "1", nil, nil, []byte(`{"id":1}`))

	fx := &stampFixture{db: db, dbName: dbName, hour: h1, part: indexer.PartitionName(h1), s3: installFakeS3(t)}
	const bintrailID = "57a3b000-dead-beef-dead-beefdeadbeef"
	fx.loopOpts = Options{
		RetainDur: 24 * time.Hour, ArchiveDir: t.TempDir(),
		ArchiveS3: "s3://fake-bucket/prefix/", ArchiveS3Region: "us-east-1",
		BintrailID: bintrailID, ArchiveCompression: "zstd", Format: "json", NoReplace: true,
		Retry: true, PruneLocalAfterUpload: true,
	}
	var err error
	fx.outPath, err = HiveArchivePath(fx.loopOpts.ArchiveDir, bintrailID, fx.part)
	if err != nil {
		t.Fatal(err)
	}

	shortDDLLock(t, 1)
	end := holdRead(t, db, dbName)
	res, err := Perform(context.Background(), db, dbName, fx.loopOpts)
	if err != nil {
		t.Fatalf("first cycle: %v", err)
	}
	if res.Dropped != 0 {
		t.Fatalf("fixture: the first cycle dropped %d partitions while the table was held", res.Dropped)
	}
	if !fx.stamped(t) || fx.s3.objectRows(t) != 1 {
		t.Fatalf("fixture: the first cycle must upload and stamp the 1-row archive (stamped=%v)", fx.stamped(t))
	}
	// The normal path: a --retry cycle over a verified, stamped archive
	// writes nothing and uploads nothing.
	if _, err := Perform(context.Background(), db, dbName, fx.loopOpts); err != nil {
		t.Fatalf("second held cycle: %v", err)
	}
	if fx.s3.uploads != 1 {
		t.Fatalf("a --retry cycle over a verified, uploaded archive uploaded again: %d uploads, want 1", fx.s3.uploads)
	}
	end()

	// A late row indexed into the hour: the next archive of it is a new,
	// bigger file than the one in S3.
	testutil.InsertEvent(t, db, "binlog.000001", 1500, 1600, h1.Add(40*time.Minute).Format("2006-01-02 15:04:05"), nil,
		"shop", "orders", 2, "1", nil, nil, []byte(`{"id":1,"v":2}`))
	return fx
}

func (fx *stampFixture) stamped(t *testing.T) bool {
	t.Helper()
	var at sql.NullTime
	if err := fx.db.QueryRow(`SELECT s3_uploaded_at FROM archive_state WHERE partition_name = ? AND bintrail_id = ?`,
		fx.part, fx.loopOpts.BintrailID).Scan(&at); err != nil {
		t.Fatalf("read s3_uploaded_at: %v", err)
	}
	return at.Valid
}

// assertNoLoss is the property: once the hour is gone from the index, S3
// holds every row it had (2), whatever else happened.
func (fx *stampFixture) assertNoLoss(t *testing.T, when string) {
	t.Helper()
	if partitionExists(t, fx.db, fx.dbName, fx.part) {
		return
	}
	if got := fx.s3.objectRows(t); got != 2 {
		t.Fatalf("%s: partition %s was dropped while S3 holds a %d-row archive; the hour had 2 rows", when, fx.part, got)
	}
}

// Route 1: an operator's `bintrail rotate` (no --retry) archives the hour
// again and its upload fails. The stamp of the earlier upload must not
// survive, or the loop's next --retry cycle skips the upload, drops the
// hour against the 1-row object and prunes the 2-row file.
func TestPerform_reArchiveClearsUploadStamp_failedUploadThenRetry(t *testing.T) {
	fx := newUploadedButKept(t)
	ctx := context.Background()

	cli := fx.loopOpts
	cli.Retry, cli.PruneLocalAfterUpload = false, false
	fx.s3.fail = true
	if _, err := Perform(ctx, fx.db, fx.dbName, cli); err != nil {
		t.Fatalf("rotate without --retry: %v", err)
	}
	fx.assertNoLoss(t, "after the failed re-upload")
	if fx.stamped(t) {
		t.Errorf("s3_uploaded_at still set after a re-archive whose upload failed: it names the earlier, 1-row file")
	}

	fx.s3.fail = false
	res, err := Perform(ctx, fx.db, fx.dbName, fx.loopOpts)
	if err != nil {
		t.Fatalf("loop cycle: %v", err)
	}
	fx.assertNoLoss(t, "after the loop's --retry cycle")
	if res.Dropped != 1 {
		t.Errorf("the loop cycle dropped %d partitions, want 1 once the 2-row file is uploaded", res.Dropped)
	}
}

// Route 2: the loop's local staging file is lost, so its --retry cycle
// archives the hour again. That cycle must upload the new file before it
// drops.
func TestPerform_reArchiveClearsUploadStamp_lostStagingFile(t *testing.T) {
	fx := newUploadedButKept(t)
	if err := os.Remove(fx.outPath); err != nil {
		t.Fatalf("remove staging file: %v", err)
	}
	res, err := Perform(context.Background(), fx.db, fx.dbName, fx.loopOpts)
	if err != nil {
		t.Fatalf("loop cycle: %v", err)
	}
	fx.assertNoLoss(t, "after the re-archive")
	if res.Dropped != 1 {
		t.Errorf("dropped %d partitions, want 1 (archived again, uploaded, dropped)", res.Dropped)
	}
	if fx.s3.uploads != 2 {
		t.Errorf("uploads = %d, want 2: the new file must be uploaded", fx.s3.uploads)
	}
}

// Route 3: `bintrail rotate` with no --archive-s3 archives the hour again.
// It cannot upload, so the drop must wait for an upload of the new file
// (the row keeps its S3 location) instead of going ahead on the earlier
// file's stamp; the loop's next cycle uploads it and drops.
func TestPerform_reArchiveClearsUploadStamp_runWithoutS3(t *testing.T) {
	fx := newUploadedButKept(t)
	ctx := context.Background()

	localOnly := fx.loopOpts
	localOnly.ArchiveS3, localOnly.Retry, localOnly.PruneLocalAfterUpload = "", false, false
	res, err := Perform(ctx, fx.db, fx.dbName, localOnly)
	if err != nil {
		t.Fatalf("rotate without --archive-s3: %v", err)
	}
	if res.Dropped != 0 || !partitionExists(t, fx.db, fx.dbName, fx.part) {
		t.Fatalf("a run that cannot upload dropped the hour on an earlier file's stamp (dropped %d); S3 holds %d rows of 2",
			res.Dropped, fx.s3.objectRows(t))
	}

	res, err = Perform(ctx, fx.db, fx.dbName, fx.loopOpts)
	if err != nil {
		t.Fatalf("loop cycle: %v", err)
	}
	fx.assertNoLoss(t, "after the loop cycle")
	if res.Dropped != 1 {
		t.Errorf("the loop cycle dropped %d partitions, want 1: the hour must not stay blocked", res.Dropped)
	}
}
