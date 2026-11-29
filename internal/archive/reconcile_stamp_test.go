package archive

import (
	"database/sql"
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
		if a.Kind == ActionStampWithheld {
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

// The reasons are what an operator reads in the reconcile report: generated
// here from real Diff runs, one per outcome.
func TestReconcileMismatchReasons(t *testing.T) {
	obj := s3File("p_2026060510", "abc", "bkt", "k", 100)
	if got := s3ObjectMismatch(200, nInt(2), &obj); !strings.Contains(got, "100 bytes") || !strings.Contains(got, "200 bytes") {
		t.Errorf("size mismatch = %q", got)
	}
	obj.SizeBytes, obj.RowCount = 200, nInt(1)
	if got := s3ObjectMismatch(200, nInt(2), &obj); !strings.Contains(got, "row count of 1") || !strings.Contains(got, "file has 2") {
		t.Errorf("rows mismatch = %q", got)
	}
	if got := s3ObjectMismatch(200, nInt(1), &obj); got != "" {
		t.Errorf("same file reported as a mismatch: %q", got)
	}

	const part, id, path, key = "p_2026060510", "abc", "/a/x.parquet", "k"
	row := func(stamped bool) StateRow {
		r := StateRow{PartitionName: part, BintrailID: id, LocalPath: nStr(path), FileSizeBytes: nInt(200), RowCount: nInt(2),
			S3Bucket: nStr("bkt"), S3Key: nStr(key), ColumnSet: nStr("cs"), ArchivedAt: tOld}
		if stamped {
			r.S3UploadedAt = nTime(tOld)
		}
		return r
	}
	loc := localFile(part, id, path, 200, 2)
	loc.ColumnSet = "cs"
	old := s3File(part, id, "bkt", key, 100)
	oldDeep := old
	oldDeep.RowCount = nInt(1)
	bigger := s3File(part, id, "bkt", key, 900)
	biggerDeep := bigger
	biggerDeep.RowCount = nInt(5)
	s3only := DiffOptions{ScannedS3: true, PruneMinAge: time.Hour, Now: tNow}
	deep := DiffOptions{ScannedS3: true, ScannedLocal: true, Deep: true, PruneMinAge: time.Hour, Now: tNow}
	for _, tc := range []struct {
		name  string
		files []ScannedFile
		row   StateRow
		opts  DiffOptions
		want  []string
	}{
		{"local file, not stamped", []ScannedFile{loc, old}, row(false), bothScanned(), []string{"still to be uploaded", "bintrail upload --index-dsn"}},
		{"local file, stamped", []ScannedFile{loc, old}, row(true), bothScanned(), []string{"so it is cleared", "bintrail upload --index-dsn"}},
		{"no local file scanned, not stamped", []ScannedFile{old}, row(false), s3only, []string{"no local copy was scanned", "still in the index", "cannot repair"}},
		{"no local file found, stamped", []ScannedFile{old}, row(true), bothScanned(), []string{"it is smaller", "does not hold every row", "No local copy was found", "cannot repair", "--deep"}},
		{"no local file found, stamped, --deep", []ScannedFile{oldDeep}, row(true), deep, []string{"the row recorded 2 rows, the S3 object holds 1: 1 rows are in no archive", "cannot bring them back", "records what the object holds (100 bytes, 1 rows)", "only record"}},
		{"no local file found, stamped, bigger object", []ScannedFile{bigger}, row(true), bothScanned(), []string{"it is bigger", "likely a later archive"}},
		{"no local file found, stamped, bigger object, --deep", []ScannedFile{biggerDeep}, row(true), deep, []string{"holds more rows (5) than the row records (2)", "likely a later archive"}},
	} {
		rep := Diff(tc.files, []StateRow{tc.row}, tc.opts)
		var all []string
		for _, a := range rep.Actions {
			all = append(all, "["+string(a.Kind)+"] "+a.Reason)
		}
		text := strings.Join(all, "\n")
		t.Logf("%s:\n%s", tc.name, text)
		for _, w := range tc.want {
			if !strings.Contains(text, w) {
				t.Errorf("%s: report lacks %q:\n%s", tc.name, w, text)
			}
		}
		if strings.Contains(tc.name, "bigger") && (strings.Contains(text, "in no archive") || strings.Contains(text, "smaller")) {
			t.Errorf("%s: a bigger object is reported as a loss:\n%s", tc.name, text)
		}
		if strings.Contains(text, "--archive-s3 to upload the current file") {
			t.Errorf("%s: old advice still printed", tc.name)
		}
	}
}

// A row stamped as uploaded whose object is not the local file: a --retry
// rotate trusts the stamp, skips the upload and drops. --repair clears it.
func TestDiffClearsAStampNamingAnotherFilesObject(t *testing.T) {
	const part, id, path, bucket, key = "p_2026060510", "abc", "/a/bintrail_id=abc/event_date=2026-06-05/event_hour=10/events.parquet", "bkt", "pre/k/events.parquet"
	row := StateRow{PartitionName: part, BintrailID: id, LocalPath: nStr(path), FileSizeBytes: nInt(200), RowCount: nInt(2),
		S3Bucket: nStr(bucket), S3Key: nStr(key), S3UploadedAt: nTime(tOld), ColumnSet: nStr("cs"), ArchivedAt: tOld}
	loc := localFile(part, id, path, 200, 2)
	loc.ColumnSet = "cs"
	rep := Diff([]ScannedFile{loc, s3File(part, id, bucket, key, 100)}, []StateRow{row}, bothScanned())
	if rep.Updates != 1 {
		t.Fatalf("want 1 update clearing the stamp, got %+v", rep.Actions)
	}
	if v, ok := changes(rep.Actions[0])["s3_uploaded_at"]; !ok || v != nil {
		t.Fatalf("the stamp is not cleared: %+v", rep.Actions[0])
	}
	applyChanges(t, &row, rep.Actions[0])
	// The next run: the upload is pending, and reported as such.
	rep = Diff([]ScannedFile{loc, s3File(part, id, bucket, key, 100)}, []StateRow{row}, bothScanned())
	if _, ok := stampChange(rep); ok || withheldReason(rep) == "" || rep.StampWithheld != 1 || rep.Err() == nil {
		t.Errorf("after the clear: want a counted stamp-withheld and no stamp, got %+v", rep)
	}
}

// A stamped row with no local copy whose object holds fewer rows: the loss
// is reported as its own kind, and under --deep --repair records what the
// object holds, so the next run is in sync instead of red forever.
func TestDiffArchiveShortRecordsTheObjectAndConverges(t *testing.T) {
	const part, id, bucket, key = "p_2026060510", "abc", "bkt", "k"
	row := StateRow{PartitionName: part, BintrailID: id, FileSizeBytes: nInt(200), RowCount: nInt(2),
		S3Bucket: nStr(bucket), S3Key: nStr(key), S3UploadedAt: nTime(tOld), ArchivedAt: tOld}
	obj := s3File(part, id, bucket, key, 100)
	obj.RowCount = nInt(1)
	opts := DiffOptions{ScannedS3: true, Deep: true, PruneMinAge: time.Hour, Now: tNow}

	rep := Diff([]ScannedFile{obj}, []StateRow{row}, opts)
	if rep.ArchiveShort != 1 || rep.SkippedUnverified != 0 || rep.Err() == nil {
		t.Fatalf("want one counted archive-short (not skip-unverified) and a red report, got %+v", rep)
	}
	for _, a := range rep.Actions {
		if a.Kind == ActionArchiveShort {
			applyChanges(t, &row, a)
		}
	}
	if row.FileSizeBytes.Int64 != 100 || row.RowCount.Int64 != 1 {
		t.Fatalf("archive-short did not record the object: size=%d rows=%d", row.FileSizeBytes.Int64, row.RowCount.Int64)
	}
	rep = Diff([]ScannedFile{obj}, []StateRow{row}, opts)
	if err := rep.Err(); err != nil || rep.InSync != 1 {
		t.Errorf("second run: want in sync, got err=%v %+v", err, rep)
	}

	// Without the footer only the size is known: nothing is recorded, so
	// row_count does not stay claiming rows under a green report.
	row.FileSizeBytes, row.RowCount = nInt(200), nInt(2)
	obj.RowCount = sql.NullInt64{}
	rep = Diff([]ScannedFile{obj}, []StateRow{row}, DiffOptions{ScannedS3: true, PruneMinAge: time.Hour, Now: tNow})
	for _, a := range rep.Actions {
		if len(a.Changes) != 0 {
			t.Errorf("without a footer nothing is recorded: %+v", a)
		}
	}
	if rep.ArchiveShort != 1 {
		t.Errorf("want the archive-short reported, got %+v", rep)
	}
}

// S3-only, --deep, same size, other rows: row_count is not taken from the
// object, or the next run would find both equal and stamp it.
func TestDiffDeepRowCountNotTakenFromAnotherFilesObject(t *testing.T) {
	const part, id, bucket, key = "p_2026060510", "abc", "bkt", "k"
	row := StateRow{PartitionName: part, BintrailID: id, FileSizeBytes: nInt(200), RowCount: nInt(2),
		S3Bucket: nStr(bucket), S3Key: nStr(key), ArchivedAt: tOld}
	obj := s3File(part, id, bucket, key, 200)
	obj.RowCount = nInt(1)
	opts := DiffOptions{ScannedS3: true, Deep: true, PruneMinAge: time.Hour, Now: tNow}
	for run := 1; run <= 2; run++ {
		rep := Diff([]ScannedFile{obj}, []StateRow{row}, opts)
		if _, ok := stampChange(rep); ok {
			t.Fatalf("run %d stamped an object holding other rows", run)
		}
		for _, a := range rep.Actions {
			if a.Kind == ActionUpdate {
				applyChanges(t, &row, a)
			}
		}
		if row.RowCount.Int64 != 2 {
			t.Fatalf("run %d took row_count %d from the object", run, row.RowCount.Int64)
		}
	}
}

// Every stamp Diff writes is guarded with the size it read, so applyUpsert
// can refuse it when a rotate rewrote the row in between.
func TestDiffStampsAreGuarded(t *testing.T) {
	const part, id, bucket, key = "p_2026060510", "abc", "bkt", "k"
	obj := s3File(part, id, bucket, key, 100)
	for _, tc := range []struct {
		name string
		rows []StateRow
		want sql.NullInt64
	}{
		{"insert", nil, nInt(100)},
		{"stamp only", []StateRow{{PartitionName: part, BintrailID: id, FileSizeBytes: nInt(100), S3Bucket: nStr(bucket), S3Key: nStr(key), ArchivedAt: tOld}}, nInt(100)},
		{"register", []StateRow{{PartitionName: part, BintrailID: id, FileSizeBytes: nInt(100), ArchivedAt: tOld}}, nInt(100)},
		{"no size recorded", []StateRow{{PartitionName: part, BintrailID: id, S3Bucket: nStr(bucket), S3Key: nStr(key), ArchivedAt: tOld}}, sql.NullInt64{}},
	} {
		rep := Diff([]ScannedFile{obj}, tc.rows, DiffOptions{ScannedS3: true, PruneMinAge: time.Hour, Now: tNow})
		found := false
		for _, a := range rep.Actions {
			if _, ok := changes(a)["s3_uploaded_at"]; !ok {
				continue
			}
			found = true
			if !a.StampGuarded || a.StampGuardSize != tc.want {
				t.Errorf("%s: guard = %v %+v, want true %+v", tc.name, a.StampGuarded, a.StampGuardSize, tc.want)
			}
		}
		if !found {
			t.Errorf("%s: no stamp written: %+v", tc.name, rep.Actions)
		}
	}
}

// The run that finds a short archive is the only record of the loss once
// --repair has recorded the object, so its reason states the count.
func TestArchiveShortNamesTheLostRows(t *testing.T) {
	const part, id = "p_2026060510", "abc"
	row := StateRow{PartitionName: part, BintrailID: id, FileSizeBytes: nInt(200), RowCount: nInt(1000),
		S3Bucket: nStr("bkt"), S3Key: nStr("k"), S3UploadedAt: nTime(tOld), ArchivedAt: tOld}
	obj := s3File(part, id, "bkt", "k", 100)
	obj.RowCount = nInt(400)
	rep := Diff([]ScannedFile{obj}, []StateRow{row}, DiffOptions{ScannedS3: true, Deep: true, PruneMinAge: time.Hour, Now: tNow})
	if rep.ArchiveShort != 1 {
		t.Fatalf("want one archive-short, got %+v", rep)
	}
	for _, a := range rep.Actions {
		if a.Kind != ActionArchiveShort {
			continue
		}
		t.Logf("reason: %s", a.Reason)
		if !strings.Contains(a.Reason, "the row recorded 1000 rows, the S3 object holds 400: 600 rows are in no archive") {
			t.Errorf("reason does not state the loss: %s", a.Reason)
		}
	}
}
