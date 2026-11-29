package cli

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/archive"
)

// The two kinds the size check adds reach the exit code, the text summary
// and the JSON counts, generated from a real Diff.
func TestReconcileReportsTheStampKinds(t *testing.T) {
	now := time.Date(2026, 6, 5, 12, 0, 0, 0, time.UTC)
	obj := archive.ScannedFile{PartitionName: "p_2026060510", BintrailID: "abc", Backend: archive.BackendS3,
		S3Bucket: "bkt", S3Key: "k", SizeBytes: 100, LastModified: now}
	mk := func(stamped bool) archive.StateRow {
		r := archive.StateRow{PartitionName: "p_2026060510", BintrailID: "abc", ArchivedAt: now.Add(-24 * time.Hour)}
		r.FileSizeBytes.Int64, r.FileSizeBytes.Valid = 200, true
		r.RowCount.Int64, r.RowCount.Valid = 2, true
		r.S3Bucket.String, r.S3Bucket.Valid = "bkt", true
		r.S3Key.String, r.S3Key.Valid = "k", true
		if stamped {
			r.S3UploadedAt.Time, r.S3UploadedAt.Valid = now.Add(-24*time.Hour), true
		}
		return r
	}
	opts := archive.DiffOptions{ScannedS3: true, PruneMinAge: time.Hour, Now: now}

	withheld := archive.Diff([]archive.ScannedFile{obj}, []archive.StateRow{mk(false)}, opts)
	short := archive.Diff([]archive.ScannedFile{obj}, []archive.StateRow{mk(true)}, opts)
	deepObj := obj
	deepObj.RowCount.Int64, deepObj.RowCount.Valid = 1, true
	deepOpts := opts
	deepOpts.Deep = true
	shortDeep := archive.Diff([]archive.ScannedFile{deepObj}, []archive.StateRow{mk(true)}, deepOpts)
	if withheld.StampWithheld != 1 || short.ArchiveShort != 1 || shortDeep.ArchiveShort != 1 {
		t.Fatalf("fixtures: withheld=%+v short=%+v shortDeep=%+v", withheld, short, shortDeep)
	}

	for _, tc := range []struct {
		name         string
		rep          archive.Report
		repairExit   bool // non-zero exit after --repair
		summaryWords string
	}{
		{"stamp withheld", withheld, true, "1 S3 object(s) not the upload of their file"},
		{"archive short, no footer", short, true, "1 archive(s) whose S3 object is not the file the row describes"},
		// Exits non-zero even though --repair records the object: later
		// runs are in sync, so this run is the only signal of the loss.
		{"archive short, footer read", shortDeep, true, "1 archive(s) whose S3 object is not the file the row describes"},
	} {
		if tc.rep.Err() == nil {
			t.Errorf("%s: dry run must exit non-zero", tc.name)
		}
		err := reconcileExecuteErr(&tc.rep, 0, true, false)
		if (err != nil) != tc.repairExit {
			t.Errorf("%s: --repair exit err = %v, want non-zero %v", tc.name, err, tc.repairExit)
		}
		if err := reconcileExecuteErr(&tc.rep, 0, false, true); err == nil {
			t.Errorf("%s: --prune alone leaves it unaddressed, want non-zero", tc.name)
		}
		var text bytes.Buffer
		if err := writeReconcileReport(&text, "text", &tc.rep, 0, 0, nil, false, false); err != nil {
			t.Fatal(err)
		}
		t.Logf("%s:\n%s", tc.name, text.String())
		if !strings.Contains(text.String(), tc.summaryWords) {
			t.Errorf("%s: summary lacks %q", tc.name, tc.summaryWords)
		}
		var js bytes.Buffer
		if err := writeReconcileReport(&js, "json", &tc.rep, 0, 0, nil, false, false); err != nil {
			t.Fatal(err)
		}
		var got struct {
			StampWithheld int `json:"stamp_withheld"`
			ArchiveShort  int `json:"archive_short"`
			Actions       []struct {
				Kind    string         `json:"kind"`
				Changes map[string]any `json:"changes"`
			} `json:"actions"`
		}
		if err := json.Unmarshal(js.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.StampWithheld != tc.rep.StampWithheld || got.ArchiveShort != tc.rep.ArchiveShort {
			t.Errorf("%s: json counts %+v, want %d/%d", tc.name, got, tc.rep.StampWithheld, tc.rep.ArchiveShort)
		}
		if tc.name == "archive short, footer read" {
			found := false
			for _, a := range got.Actions {
				if a.Kind == "archive-short" && a.Changes["row_count"] == float64(1) && a.Changes["file_size_bytes"] == float64(100) {
					found = true
				}
			}
			if !found {
				t.Errorf("%s: json does not carry what --repair records: %s", tc.name, js.String())
			}
		}
	}

	// A healthy report's summary line is unchanged.
	var clean bytes.Buffer
	_ = writeReconcileReport(&clean, "text", &archive.Report{InSync: 1}, 0, 0, nil, false, false)
	if strings.Contains(clean.String(), "short") || strings.Contains(clean.String(), "not the upload") {
		t.Errorf("clean summary changed: %s", clean.String())
	}
}
