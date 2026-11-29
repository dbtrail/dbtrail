//go:build integration

package cliapp

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// `bintrail upload --index-dsn` stamps a row only while it still records the
// size the uploaded file had when its upload began. A partition archived
// again meanwhile records a new size, and the stamp would name the older
// bytes as the upload of the new file.
func TestStampUploadsOnlyTheFileItSent(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	ctx := context.Background()
	insert := func(part string, size any) {
		testutil.MustExec(t, db, `INSERT INTO archive_state (partition_name, bintrail_id, local_path, file_size_bytes, row_count, s3_bucket, s3_key)
			VALUES (?, 'abc', '/a/x.parquet', ?, 2, 'bkt', 'k')`, part, size)
	}
	stamped := func(part string) bool {
		var at sql.NullTime
		if err := db.QueryRow(`SELECT s3_uploaded_at FROM archive_state WHERE partition_name = ? AND bintrail_id = 'abc'`, part).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at.Valid
	}
	insert("p_2026060510", 200) // the file sent
	insert("p_2026060511", 300) // archived again during the upload
	insert("p_2026060512", nil) // no size recorded
	insert("p_2026060513", 0)   // no size recorded (stat failed at archive time)

	files := []uploadedFile{
		{s3Key: "k10", bintrailID: "abc", partName: "p_2026060510", size: 200},
		{s3Key: "k11", bintrailID: "abc", partName: "p_2026060511", size: 200},
		{s3Key: "k12", bintrailID: "abc", partName: "p_2026060512", size: 200},
		{s3Key: "k13", bintrailID: "abc", partName: "p_2026060513", size: 200},
		{s3Key: "k14", bintrailID: "abc", partName: "p_2026060514", size: 200}, // no row
	}
	n, _, err := stampUploads(ctx, db, "bkt", files)
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Errorf("stamped %d rows, want 3", n)
	}
	for part, want := range map[string]bool{"p_2026060510": true, "p_2026060511": false, "p_2026060512": true, "p_2026060513": true} {
		if got := stamped(part); got != want {
			t.Errorf("%s stamped = %v, want %v", part, got, want)
		}
	}
	// A second stamp of the same file within the same second changes
	// nothing in the row and still counts as stamped.
	n, _, err = stampUploads(ctx, db, "bkt", files[:1])
	if err != nil || n != 1 {
		t.Errorf("re-stamp: n=%d err=%v, want 1 nil", n, err)
	}
}

// `bintrail upload --retry --index-dsn` end to end, with a fake bucket: an
// object of another size is an older upload and is replaced; an object of the
// file's size is skipped, and its row stamped like an upload's so a row whose
// stamp an earlier run refused does not stay unstamped forever.
func TestRunUploadRetryComparesSizeAndStampsSkipped(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	ctx := context.Background()

	src := t.TempDir()
	write := func(hour string, body string) {
		p := filepath.Join(src, "bintrail_id=abc", "event_date=2026-06-05", "event_hour="+hour, "events.parquet")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("10", "0123456789") // S3 holds it already
	write("11", "0123456789") // S3 holds an older, smaller object
	for _, part := range []string{"p_2026060510", "p_2026060511"} {
		testutil.MustExec(t, db, `INSERT INTO archive_state (partition_name, bintrail_id, local_path, file_size_bytes, row_count, s3_bucket, s3_key)
			VALUES (?, 'abc', '/a/x.parquet', 10, 2, 'bkt', 'k')`, part)
	}

	objects := map[string]int64{
		"pre/bintrail_id=abc/event_date=2026-06-05/event_hour=10/events.parquet": 10,
		"pre/bintrail_id=abc/event_date=2026-06-05/event_hour=11/events.parquet": 4,
	}
	var put []string
	prevSize, prevPut := uploadObjectSizeFunc, uploadFileFn
	uploadObjectSizeFunc = func(_ context.Context, _ *s3.Client, _, key string) (int64, bool, bool, error) {
		size, ok := objects[key]
		return size, ok, ok, nil
	}
	uploadFileFn = func(_ context.Context, _ *s3.Client, path, _, key string) error {
		put = append(put, key)
		return nil
	}
	prev := [...]any{uplSource, uplDestination, uplRegion, uplIndexDSN, uplFormat, uplRetry}
	t.Cleanup(func() {
		uploadObjectSizeFunc, uploadFileFn = prevSize, prevPut
		uplSource, uplDestination, uplRegion = prev[0].(string), prev[1].(string), prev[2].(string)
		uplIndexDSN, uplFormat, uplRetry = prev[3].(string), prev[4].(string), prev[5].(bool)
	})
	uplSource, uplDestination, uplRegion = src, "s3://bkt/pre/", "us-east-1"
	uplIndexDSN, uplFormat, uplRetry = testutil.IntegrationDSN(dbName), "json", true

	cmd := &cobra.Command{}
	cmd.SetContext(ctx)
	if err := runUpload(cmd, nil); err != nil {
		t.Fatalf("runUpload: %v", err)
	}
	if len(put) != 1 || put[0] != "pre/bintrail_id=abc/event_date=2026-06-05/event_hour=11/events.parquet" {
		t.Errorf("uploaded %v, want only hour 11 (its object is another size)", put)
	}
	for _, part := range []string{"p_2026060510", "p_2026060511"} {
		var at sql.NullTime
		if err := db.QueryRow(`SELECT s3_uploaded_at FROM archive_state WHERE partition_name = ? AND bintrail_id = 'abc'`, part).Scan(&at); err != nil {
			t.Fatal(err)
		}
		if !at.Valid {
			t.Errorf("%s not stamped (hour 10 was skipped as already uploaded, hour 11 uploaded)", part)
		}
	}
}

// An older copy of an archive in the upload folder: the index records a
// 20-byte file, stamped, and S3 holds it. `upload --retry --index-dsn` from a
// folder with a 10-byte copy must leave the object alone; a plain upload
// (no --retry) replaces it as it always has, and the row's stamp, which named
// the object now gone, is cleared so the drop waits for the recorded file.
//
// A row with no size recorded (NULL or 0) cannot tell the copies apart, so
// --retry leaves the object alone there too: replacing it would be stamped
// without a word, since a row with no size accepts any stamp.
func TestRunUploadOlderCopyNeverHidesBehindTheStamp(t *testing.T) {
	const key = "pre/bintrail_id=abc/event_date=2026-06-05/event_hour=10/events.parquet"
	for _, tc := range []struct {
		name    string
		retry   bool
		rowSize any
	}{
		{"retry, row records 20", true, 20},
		{"retry, row records no size", true, nil},
		{"retry, row records 0", true, 0},
		{"plain, row records 20", false, 20},
	} {
		retry := tc.retry
		db, dbName := testutil.CreateTestDB(t)
		testutil.InitIndexTables(t, db)
		src := t.TempDir()
		p := filepath.Join(src, "bintrail_id=abc", "event_date=2026-06-05", "event_hour=10", "events.parquet")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("0123456789"), 0o644); err != nil { // the older 10-byte copy
			t.Fatal(err)
		}
		testutil.MustExec(t, db, `INSERT INTO archive_state (partition_name, bintrail_id, local_path, file_size_bytes, row_count, s3_bucket, s3_key, s3_uploaded_at)
			VALUES ('p_2026060510', 'abc', '/elsewhere/x.parquet', ?, 4, 'bkt', ?, '2026-06-05 12:00:00')`, tc.rowSize, key)
		objects := map[string]int64{key: 20}
		var put []string
		prevSize, prevPut := uploadObjectSizeFunc, uploadFileFn
		uploadObjectSizeFunc = func(_ context.Context, _ *s3.Client, _, k string) (int64, bool, bool, error) {
			size, ok := objects[k]
			return size, ok, ok, nil
		}
		uploadFileFn = func(_ context.Context, _ *s3.Client, path, _, k string) error {
			put = append(put, k)
			fi, err := os.Stat(path)
			if err != nil {
				return err
			}
			objects[k] = fi.Size()
			return nil
		}
		prev := [...]any{uplSource, uplDestination, uplRegion, uplIndexDSN, uplFormat, uplRetry}
		uplSource, uplDestination, uplRegion = src, "s3://bkt/pre/", "us-east-1"
		uplIndexDSN, uplFormat, uplRetry = testutil.IntegrationDSN(dbName), "json", retry
		cmd := &cobra.Command{}
		cmd.SetContext(context.Background())
		err := runUpload(cmd, nil)
		uploadObjectSizeFunc, uploadFileFn = prevSize, prevPut
		uplSource, uplDestination, uplRegion = prev[0].(string), prev[1].(string), prev[2].(string)
		uplIndexDSN, uplFormat, uplRetry = prev[3].(string), prev[4].(string), prev[5].(bool)
		var at sql.NullTime
		if qerr := db.QueryRow(`SELECT s3_uploaded_at FROM archive_state WHERE partition_name = 'p_2026060510'`).Scan(&at); qerr != nil {
			t.Fatal(qerr)
		}
		t.Logf("%s: err=%v put=%v object=%d bytes stamp=%v", tc.name, err, put, objects[key], at.Valid)
		if retry {
			if err != nil {
				t.Errorf("%s: runUpload: %v", tc.name, err)
			}
			if len(put) != 0 || objects[key] != 20 {
				t.Errorf("%s: --retry replaced the 20-byte object with a 10-byte copy: put=%v object=%d", tc.name, put, objects[key])
			}
			if !at.Valid {
				t.Errorf("%s: --retry cleared the stamp of an object it left in place", tc.name)
			}
			continue
		}
		if objects[key] == 10 && at.Valid {
			t.Errorf("%s: a plain upload replaced the stamped object with another file and left the stamp naming it", tc.name)
		}
		// Replacing the recorded archive is not a clean upload: it exits
		// non-zero and says what S3 now holds.
		if err == nil || !strings.Contains(err.Error(), "S3 now holds an older copy than the recorded one") {
			t.Errorf("%s: want a non-zero exit naming the older copy, got %v", tc.name, err)
		}
	}
}

// stampUploads clears the stamp only of a row whose key this upload replaced.
func TestStampUploadsClearsOnlyTheReplacedKey(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	for _, r := range []struct{ part, key string }{{"p_2026060510", "k10"}, {"p_2026060511", "other"}} {
		testutil.MustExec(t, db, `INSERT INTO archive_state (partition_name, bintrail_id, local_path, file_size_bytes, row_count, s3_bucket, s3_key, s3_uploaded_at)
			VALUES (?, 'abc', '/a/x.parquet', 20, 2, 'bkt', ?, '2026-06-05 12:00:00')`, r.part, r.key)
	}
	files := []uploadedFile{
		{s3Key: "k10", bintrailID: "abc", partName: "p_2026060510", size: 10, sent: true},
		{s3Key: "k11", bintrailID: "abc", partName: "p_2026060511", size: 10, sent: true},
	}
	if n, cleared, err := stampUploads(context.Background(), db, "bkt", files); err != nil || n != 0 || cleared != 1 {
		t.Fatalf("n=%d cleared=%d err=%v, want 0 1 nil", n, cleared, err)
	}
	for part, want := range map[string]bool{"p_2026060510": false, "p_2026060511": true} {
		var at sql.NullTime
		if err := db.QueryRow(`SELECT s3_uploaded_at FROM archive_state WHERE partition_name = ?`, part).Scan(&at); err != nil {
			t.Fatal(err)
		}
		if at.Valid != want {
			t.Errorf("%s stamp = %v, want %v", part, at.Valid, want)
		}
	}
}
