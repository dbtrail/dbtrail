//go:build integration

package cliapp

import (
	"context"
	"database/sql"
	"testing"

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
	n, err := stampUploads(ctx, db, "bkt", files)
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
	n, err = stampUploads(ctx, db, "bkt", files[:1])
	if err != nil || n != 1 {
		t.Errorf("re-stamp: n=%d err=%v, want 1 nil", n, err)
	}
}
