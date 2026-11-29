package archive

import (
	"strings"
	"testing"
	"time"
)

// applyChanges writes an action's changes into a StateRow the way
// applyUpsert writes them into archive_state, so a test can run Diff again
// over the repaired registry.
func applyChanges(t *testing.T, row *StateRow, a Action) {
	t.Helper()
	for _, c := range a.Changes {
		switch c.Column {
		case "local_path":
			if c.Value == nil {
				row.LocalPath.Valid = false
			} else {
				row.LocalPath = nStr(c.Value.(string))
			}
		case "file_size_bytes":
			row.FileSizeBytes = nInt(c.Value.(int64))
		case "row_count":
			row.RowCount = nInt(c.Value.(int64))
		case "s3_bucket":
			if c.Value == nil {
				row.S3Bucket.Valid = false
			} else {
				row.S3Bucket = nStr(c.Value.(string))
			}
		case "s3_key":
			if c.Value == nil {
				row.S3Key.Valid = false
			} else {
				row.S3Key = nStr(c.Value.(string))
			}
		case "s3_uploaded_at":
			if c.Value == nil {
				row.S3UploadedAt.Valid = false
			} else {
				row.S3UploadedAt = nTime(c.Value.(time.Time))
			}
		case "column_set":
			row.ColumnSet = nStr(c.Value.(string))
		default:
			t.Fatalf("applyChanges: unexpected column %q", c.Column)
		}
	}
}

func stampChange(rep Report) (time.Time, bool) {
	for _, a := range rep.Actions {
		for _, c := range a.Changes {
			if c.Column == "s3_uploaded_at" && c.Value != nil {
				return c.Value.(time.Time), true
			}
		}
	}
	return time.Time{}, false
}

func withheldReason(rep Report) string {
	for _, a := range rep.Actions {
		if a.Kind == ActionSkipUnverified && strings.Contains(a.Reason, "not an upload of this file") {
			return a.Reason
		}
	}
	return ""
}

// Rotate clears s3_uploaded_at when it writes a new archive over one it had
// uploaded. Until the new file is uploaded, the object at the key is the
// earlier, smaller archive. Reconcile must not stamp it from its presence:
// rotate would then drop the partition against it and prune the local file,
// the only copy holding the rows added since.
func TestDiffWithholdsStampFromAnotherFilesObject(t *testing.T) {
	const (
		part   = "p_2026060510"
		id     = "abc"
		path   = "/a/bintrail_id=abc/event_date=2026-06-05/event_hour=10/events.parquet"
		bucket = "bkt"
		s3key  = "pre/bintrail_id=abc/event_date=2026-06-05/event_hour=10/events.parquet"
	)
	// The row rotate leaves after the re-archive: the new file's size and
	// rows, the S3 location kept, the stamp cleared.
	rearchived := func() StateRow {
		return StateRow{PartitionName: part, BintrailID: id,
			LocalPath: nStr(path), FileSizeBytes: nInt(200), RowCount: nInt(2),
			S3Bucket: nStr(bucket), S3Key: nStr(s3key), ColumnSet: nStr("cs"), ArchivedAt: tOld}
	}
	oldObject := func() ScannedFile { return s3File(part, id, bucket, s3key, 100) }
	newLocal := func() ScannedFile {
		f := localFile(part, id, path, 200, 2)
		f.ColumnSet = "cs"
		return f
	}

	t.Run("local file scanned and bigger than the object", func(t *testing.T) {
		rows := []StateRow{rearchived()}
		rep := Diff([]ScannedFile{newLocal(), oldObject()}, rows, bothScanned())
		if _, ok := stampChange(rep); ok {
			t.Fatalf("stamped an object that is not the local file's upload: %+v", rep.Actions)
		}
		if withheldReason(rep) == "" {
			t.Errorf("the withheld stamp must be reported: %+v", rep.Actions)
		}
		if rep.Err() == nil {
			t.Error("a withheld stamp must keep the exit code non-zero")
		}
	})

	t.Run("no local file: the row's size is the witness, and stays so on the next run", func(t *testing.T) {
		row := rearchived()
		opts := DiffOptions{ScannedS3: true, PruneMinAge: time.Hour, Now: tNow}
		for run := 1; run <= 2; run++ {
			rep := Diff([]ScannedFile{oldObject()}, []StateRow{row}, opts)
			if _, ok := stampChange(rep); ok {
				t.Fatalf("run %d stamped an object of another size: %+v", run, rep.Actions)
			}
			if withheldReason(rep) == "" {
				t.Fatalf("run %d: the withheld stamp must be reported: %+v", run, rep.Actions)
			}
			for _, a := range rep.Actions {
				if a.Kind == ActionUpdate {
					applyChanges(t, &row, a)
				}
			}
			if row.FileSizeBytes.Int64 != 200 {
				t.Fatalf("run %d wrote the object's size over the row's: file_size_bytes = %d", run, row.FileSizeBytes.Int64)
			}
		}
	})

	t.Run("re-archived during the S3 listing: the local scan saw the earlier file, the row the new one", func(t *testing.T) {
		earlierLocal := localFile(part, id, path, 100, 1)
		earlierLocal.ColumnSet = "cs"
		rep := Diff([]ScannedFile{earlierLocal, oldObject()}, []StateRow{rearchived()}, bothScanned())
		if _, ok := stampChange(rep); ok {
			t.Fatalf("stamped an object the row says is not its file: %+v", rep.Actions)
		}
		if withheldReason(rep) == "" {
			t.Errorf("the withheld stamp must be reported: %+v", rep.Actions)
		}
	})

	t.Run("deep: same size, the footers disagree on the rows", func(t *testing.T) {
		obj := oldObject()
		obj.SizeBytes = 200
		obj.RowCount = nInt(1)
		opts := bothScanned()
		opts.Deep = true
		rep := Diff([]ScannedFile{newLocal(), obj}, []StateRow{rearchived()}, opts)
		if _, ok := stampChange(rep); ok {
			t.Fatalf("stamped an object holding other rows: %+v", rep.Actions)
		}
		if withheldReason(rep) == "" {
			t.Errorf("the withheld stamp must be reported: %+v", rep.Actions)
		}
	})

	t.Run("row without S3 columns is not registered to another file's object", func(t *testing.T) {
		row := rearchived()
		row.S3Bucket, row.S3Key = nStr(""), nStr("")
		rep := Diff([]ScannedFile{newLocal(), oldObject()}, []StateRow{row}, bothScanned())
		for _, a := range rep.Actions {
			if _, ok := changes(a)["s3_bucket"]; ok {
				t.Fatalf("registered another file's object: %+v", a)
			}
		}
		if withheldReason(rep) == "" {
			t.Errorf("the withheld registration must be reported: %+v", rep.Actions)
		}
	})

	t.Run("insert: local file and object differ, the object is left out", func(t *testing.T) {
		rep := Diff([]ScannedFile{newLocal(), oldObject()}, nil, bothScanned())
		if rep.Inserts != 1 {
			t.Fatalf("want 1 insert, got %+v", rep)
		}
		for _, a := range rep.Actions {
			if a.Kind != ActionInsert {
				continue
			}
			ch := changes(a)
			if _, ok := ch["s3_bucket"]; ok {
				t.Errorf("insert registered another file's object: %v", ch)
			}
			if ch["local_path"] != path {
				t.Errorf("insert lost the local file: %v", ch)
			}
		}
		if withheldReason(rep) == "" {
			t.Errorf("the withheld registration must be reported: %+v", rep.Actions)
		}
	})

	t.Run("the object of this file is still stamped", func(t *testing.T) {
		obj := oldObject()
		obj.SizeBytes = 200
		for _, tc := range []struct {
			name  string
			files []ScannedFile
			opts  DiffOptions
		}{
			{"with the local file", []ScannedFile{newLocal(), obj}, bothScanned()},
			{"S3 only", []ScannedFile{obj}, DiffOptions{ScannedS3: true, PruneMinAge: time.Hour, Now: tNow}},
		} {
			rep := Diff(tc.files, []StateRow{rearchived()}, tc.opts)
			if _, ok := stampChange(rep); !ok {
				t.Errorf("%s: an upload of this file must be stamped: %+v", tc.name, rep.Actions)
			}
			if r := withheldReason(rep); r != "" {
				t.Errorf("%s: nothing to withhold, got %q", tc.name, r)
			}
		}
	})

	t.Run("no witness: nothing to compare, stamped as before", func(t *testing.T) {
		row := rearchived()
		row.LocalPath.Valid, row.FileSizeBytes = false, nInt(0)
		rep := Diff([]ScannedFile{oldObject()}, []StateRow{row}, DiffOptions{ScannedS3: true, PruneMinAge: time.Hour, Now: tNow})
		if _, ok := stampChange(rep); !ok {
			t.Errorf("with no size recorded and no local file the object is the only evidence: %+v", rep.Actions)
		}
	})
}

// The reason is what an operator reads in the reconcile report.
func TestS3ObjectMismatchReason(t *testing.T) {
	obj := s3File("p_2026060510", "abc", "bkt", "k", 100)
	got := s3ObjectMismatch(200, nInt(2), &obj)
	t.Logf("size reason: %s", got)
	if !strings.Contains(got, "100 bytes") || !strings.Contains(got, "200 bytes") || !strings.Contains(got, "rotate --retry") {
		t.Errorf("size reason = %q", got)
	}
	obj.SizeBytes, obj.RowCount = 200, nInt(1)
	got = s3ObjectMismatch(200, nInt(2), &obj)
	t.Logf("rows reason: %s", got)
	if !strings.Contains(got, "row count of 1") || !strings.Contains(got, "file has 2") {
		t.Errorf("rows reason = %q", got)
	}
	if got := s3ObjectMismatch(200, nInt(1), &obj); got != "" {
		t.Errorf("same file reported as a mismatch: %q", got)
	}
}
