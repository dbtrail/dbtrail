//go:build integration

package rotation

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/storage"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// fakeS3 stands in for the bucket: it keeps the row count of the last file
// uploaded to each key, read from the file's own footer at upload time.
type fakeS3 struct {
	mu      sync.Mutex
	rows    map[string]int64
	sizes   map[string]int64
	uploads int
	heads   int
	fail    bool
	// during runs inside each upload, after the file is recorded: what
	// another process does to the index while the upload is in flight.
	during func()
}

func installFakeS3(t *testing.T) *fakeS3 {
	t.Helper()
	f := &fakeS3{rows: map[string]int64{}, sizes: map[string]int64{}}
	prev, prevHead := uploadFileFunc, headObjectSizeFunc
	uploadFileFunc = func(ctx context.Context, client *s3.Client, path, bucket, key string) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.fail {
			return fmt.Errorf("simulated S3 upload failure")
		}
		if err := f.put(bucket+"/"+key, path); err != nil {
			return err
		}
		f.uploads++
		if f.during != nil {
			f.during()
		}
		return nil
	}
	headObjectSizeFunc = func(ctx context.Context, client *s3.Client, bucket, key string) (int64, bool, bool, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.heads++
		size, ok := f.sizes[bucket+"/"+key]
		return size, ok, ok, nil
	}
	t.Cleanup(func() { uploadFileFunc, headObjectSizeFunc = prev, prevHead })
	return f
}

// put records the file at path as the object at key. Called with f.mu held.
func (f *fakeS3) put(key, path string) error {
	n, err := archive.ValidateArchiveFile(path)
	if err != nil {
		return fmt.Errorf("fake S3: unreadable upload %s: %w", path, err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	f.rows[key], f.sizes[key] = n, fi.Size()
	return nil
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
	if fx.s3.heads == 0 {
		t.Fatal("the --retry cycle trusted the stamp without checking the S3 object")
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

// captureStdout runs fn with os.Stdout redirected and returns what it wrote.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	prev := os.Stdout
	os.Stdout = w
	done := make(chan string)
	go func() {
		var b []byte
		buf := make([]byte, 4096)
		for {
			n, err := r.Read(buf)
			b = append(b, buf[:n]...)
			if err != nil {
				break
			}
		}
		done <- string(b)
	}()
	defer func() { os.Stdout = prev }()
	fn()
	w.Close()
	os.Stdout = prev
	return <-done
}

// The documented flow without S3 in rotate: `bintrail rotate --archive-dir`
// (no --retry) archives and drops, and a separate `bintrail upload
// --index-dsn` uploads and stamps. An hour whose drop was put off has to drop
// on a later run: a re-archive of the same rows keeps the stamp. Only the
// first re-archive, which wrote the late row, clears it. The advice printed
// for the waiting hour names the upload this flow uses.
func TestPerform_rotateWithoutS3PlusSeparateUploadDrops(t *testing.T) {
	fx := newUploadedButKept(t)
	ctx := context.Background()
	localOnly := fx.loopOpts
	localOnly.ArchiveS3, localOnly.Retry, localOnly.PruneLocalAfterUpload = "", false, false
	localOnly.Format = "text"
	key, err := storage.BuildS3Key(fx.loopOpts.ArchiveDir, fx.outPath, "prefix/")
	if err != nil {
		t.Fatal(err)
	}
	upload := func() {
		fx.s3.mu.Lock()
		err := fx.s3.put("fake-bucket/"+key, fx.outPath)
		fx.s3.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		testutil.MustExec(t, fx.db, `UPDATE archive_state SET s3_bucket = ?, s3_key = ?, s3_uploaded_at = UTC_TIMESTAMP() WHERE partition_name = ? AND bintrail_id = ?`,
			"fake-bucket", key, fx.part, fx.loopOpts.BintrailID)
	}

	for round := 1; round <= 3; round++ {
		var res Result
		out := captureStdout(t, func() {
			var err error
			res, err = Perform(ctx, fx.db, fx.dbName, localOnly)
			if err != nil {
				t.Errorf("round %d rotate: %v", round, err)
			}
		})
		fx.assertNoLoss(t, fmt.Sprintf("round %d", round))
		if !partitionExists(t, fx.db, fx.dbName, fx.part) {
			if round != 2 {
				t.Errorf("dropped in round %d, want round 2 (round 1 archives the late row and must wait for its upload)", round)
			}
			return
		}
		if round == 1 {
			t.Logf("round 1 output:\n%s", out)
			if !strings.Contains(out, "bintrail upload") || !strings.Contains(out, "--index-dsn") {
				t.Errorf("the pending-upload advice does not name the separate upload this flow uses:\n%s", out)
			}
		}
		if round >= 2 {
			t.Fatalf("round %d: a re-archive of the same rows cleared the stamp of their upload (deferred=%d, stamped=%v)", round, res.Deferred, fx.stamped(t))
		}
		upload()
	}
}

// A stamp that names an older object (left by a build before this check,
// or by a run that raced a re-archive) must not be trusted by --retry: the
// HEAD shows the object is not the local file, and the file is uploaded
// before the drop.
func TestPerform_retryChecksTheStampedObjectIsTheLocalFile(t *testing.T) {
	fx := newUploadedButKept(t)
	ctx := context.Background()
	localOnly := fx.loopOpts
	localOnly.ArchiveS3, localOnly.Retry, localOnly.PruneLocalAfterUpload = "", false, false
	if _, err := Perform(ctx, fx.db, fx.dbName, localOnly); err != nil {
		t.Fatal(err)
	}
	// The stale stamp: S3 still holds the 1-row object.
	testutil.MustExec(t, fx.db, `UPDATE archive_state SET s3_uploaded_at = UTC_TIMESTAMP() WHERE partition_name = ? AND bintrail_id = ?`, fx.part, fx.loopOpts.BintrailID)

	before := fx.s3.uploads
	res, err := Perform(ctx, fx.db, fx.dbName, fx.loopOpts)
	if err != nil {
		t.Fatal(err)
	}
	fx.assertNoLoss(t, "loop cycle over a stale stamp")
	if fx.s3.uploads != before+1 {
		t.Errorf("uploads %d → %d: the file must be uploaded again when the stamped object is not it", before, fx.s3.uploads)
	}
	if res.Dropped != 1 {
		t.Errorf("dropped %d, want 1 after the upload", res.Dropped)
	}
}

// Two rotations of one index at once (the daemon and a manual run): while A
// uploads its 1-row archive, B archives the hour again with a late row. A's
// stamp must not land on B's row, or A's count check reads B's row_count,
// matches the live partition and drops against the 1-row object A sent.
func TestPerform_uploadStampRefusedWhenTheRowChangedDuringTheUpload(t *testing.T) {
	ctx := context.Background()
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
	const bintrailID = "57a3b001-dead-beef-dead-beefdeadbeef"
	fx.loopOpts = Options{
		RetainDur: 24 * time.Hour, ArchiveDir: t.TempDir(),
		ArchiveS3: "s3://fake-bucket/prefix/", ArchiveS3Region: "us-east-1",
		BintrailID: bintrailID, ArchiveCompression: "zstd", Format: "json", NoReplace: true,
		Retry: true, PruneLocalAfterUpload: true,
	}
	fx.s3.during = func() {
		fx.s3.during = nil
		// B: a late row, archived again into a 2-row file of another size.
		testutil.InsertEvent(t, db, "binlog.000001", 1500, 1600, h1.Add(40*time.Minute).Format("2006-01-02 15:04:05"), nil,
			"shop", "orders", 2, "1", nil, nil, []byte(`{"id":1,"v":2}`))
		testutil.MustExec(t, db, `UPDATE archive_state SET row_count = 2, file_size_bytes = file_size_bytes + 77, s3_uploaded_at = NULL
			WHERE partition_name = ? AND bintrail_id = ?`, fx.part, bintrailID)
	}
	res, err := Perform(ctx, db, dbName, fx.loopOpts)
	if err != nil {
		t.Fatalf("Perform: %v", err)
	}
	fx.assertNoLoss(t, "A's cycle")
	if res.Dropped != 0 || !partitionExists(t, db, dbName, fx.part) {
		t.Fatalf("A dropped the hour after B archived it again (dropped %d)", res.Dropped)
	}
	if fx.stamped(t) {
		t.Error("A stamped B's row with its own upload")
	}
	if res.Deferred == 0 {
		t.Error("the refused stamp must count as deferred")
	}
}

// The local file holds the rows the row records but is another file than
// the one it records (what a run with another compression that died before
// its INSERT, or two crossing rotations, leave). --retry must not trust it:
// its upload's stamp is refused on the size, and trusting it again each
// cycle put the hour off forever, uploading every time. Re-archived, the row
// describes the file and the hour drops.
func TestPerform_retryReArchivesAFileOfAnotherSize(t *testing.T) {
	ctx := context.Background()
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatal(err)
	}
	h1 := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Hour)
	testutil.SetupPartitionedTable(t, db, dbName, []time.Time{h1})
	testutil.InsertEvent(t, db, "binlog.000001", 100, 200, h1.Add(10*time.Minute).Format("2006-01-02 15:04:05"), nil,
		"shop", "orders", 1, "1", nil, nil, []byte(`{"id":1}`))
	fx := &stampFixture{db: db, dbName: dbName, hour: h1, part: indexer.PartitionName(h1), s3: installFakeS3(t)}
	const id = "57a3b0cc-dead-beef-dead-beefdeadbeef"
	fx.loopOpts = Options{RetainDur: 24 * time.Hour, ArchiveDir: t.TempDir(),
		ArchiveS3: "s3://fake-bucket/prefix/", ArchiveS3Region: "us-east-1",
		BintrailID: id, ArchiveCompression: "zstd", Format: "json", NoReplace: true,
		Retry: true, PruneLocalAfterUpload: true}
	fx.s3.during = func() {
		fx.s3.during = nil
		// Another run recorded the same rows in a file of another size.
		testutil.MustExec(t, db, `UPDATE archive_state SET file_size_bytes = file_size_bytes + 7 WHERE partition_name = ? AND bintrail_id = ?`, fx.part, id)
	}
	for cycle := 1; cycle <= 3; cycle++ {
		res, err := Perform(ctx, db, dbName, fx.loopOpts)
		if err != nil {
			t.Fatalf("cycle %d: %v", cycle, err)
		}
		t.Logf("cycle %d: dropped=%d deferred=%d uploads=%d", cycle, res.Dropped, res.Deferred, fx.s3.uploads)
		// This hour holds one row: once dropped, S3 must hold it.
		if !partitionExists(t, db, dbName, fx.part) {
			if got := fx.s3.objectRows(t); got != 1 {
				t.Fatalf("cycle %d: dropped while S3 holds %d rows, want 1", cycle, got)
			}
		}
		if res.Dropped == 1 {
			if cycle != 2 {
				t.Errorf("dropped in cycle %d, want 2 (cycle 1's stamp is refused, cycle 2 archives again)", cycle)
			}
			return
		}
	}
	t.Fatalf("the hour is still put off after 3 cycles and %d uploads", fx.s3.uploads)
}
