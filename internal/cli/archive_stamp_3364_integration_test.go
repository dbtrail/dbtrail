//go:build integration

package cli

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// applyUpsert writes a guarded stamp only while the row still records the
// size Diff read. A rotate that archived the partition again between the
// read and the write left a new size, and the stamp would name the earlier
// file's object.
func TestApplyUpsertGuardedStamp(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	ctx := context.Background()
	stampAt := time.Date(2026, 6, 5, 9, 30, 0, 0, time.UTC)

	reset := func(size any) {
		testutil.MustExec(t, db, `DELETE FROM archive_state`)
		testutil.MustExec(t, db, `INSERT INTO archive_state (partition_name, bintrail_id, local_path, file_size_bytes, row_count, s3_bucket, s3_key)
			VALUES ('p_2026060510', 'abc', '/a/x.parquet', ?, 2, 'bkt', 'k')`, size)
	}
	stamped := func() bool {
		var at sql.NullTime
		if err := db.QueryRow(`SELECT s3_uploaded_at FROM archive_state WHERE partition_name = 'p_2026060510' AND bintrail_id = 'abc'`).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at.Valid
	}
	action := func(guard sql.NullInt64, extra ...archive.FieldChange) archive.Action {
		return archive.Action{Kind: archive.ActionUpdate, PartitionName: "p_2026060510", BintrailID: "abc",
			Changes:      append(extra, archive.FieldChange{Column: "s3_uploaded_at", Value: stampAt}),
			StampGuarded: true, StampGuardSize: guard}
	}

	// Diff read 100; a rotate has since recorded a 200-byte file.
	reset(200)
	if err := applyUpsert(ctx, db, action(sql.NullInt64{Int64: 100, Valid: true})); err != nil {
		t.Fatal(err)
	}
	if stamped() {
		t.Error("stamped a row whose file changed since Diff read it")
	}

	// Unchanged since the read: stamped.
	if err := applyUpsert(ctx, db, action(sql.NullInt64{Int64: 200, Valid: true})); err != nil {
		t.Fatal(err)
	}
	if !stamped() {
		t.Error("an unchanged row was not stamped")
	}

	// The same statement also rewrites file_size_bytes: the guard reads the
	// size before it, so it must come first.
	reset(100)
	if err := applyUpsert(ctx, db, action(sql.NullInt64{Int64: 100, Valid: true},
		archive.FieldChange{Column: "file_size_bytes", Value: int64(300)})); err != nil {
		t.Fatal(err)
	}
	if !stamped() {
		t.Error("the guard compared the size this statement wrote, not the one Diff read")
	}

	// No size read, none recorded: NULL matches NULL.
	reset(nil)
	if err := applyUpsert(ctx, db, action(sql.NullInt64{})); err != nil {
		t.Fatal(err)
	}
	if !stamped() {
		t.Error("a row with no size recorded, read as such, was not stamped")
	}

	// An unguarded stamp (none exist from Diff, kept for other callers)
	// writes as before.
	reset(200)
	a := action(sql.NullInt64{Int64: 1, Valid: true})
	a.StampGuarded = false
	if err := applyUpsert(ctx, db, a); err != nil {
		t.Fatal(err)
	}
	if !stamped() {
		t.Error("an unguarded stamp was not written")
	}
}
