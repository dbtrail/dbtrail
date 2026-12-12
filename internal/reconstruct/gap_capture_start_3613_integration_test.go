//go:build integration

package reconstruct_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3613 on a real index: a snapshot anchored at binlog.000001:400 and a first
// change at 700, past the anchor, as on every healthy fresh install (it is
// also the index's oldest event). Whether the full-table fold warns depends
// only on where the index records that capture started.
func TestReconstructTables_coverageFromCaptureStart_3613(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	const gap = "possible gap between baseline"
	for _, tc := range []struct {
		name     string
		fromFile string // "" = no capture start recorded
		fromPos  uint64
		restored bool   // the index is then marked as restored (history unknown)
		want     string // "" = no warning; otherwise a fragment of the reason
	}{
		{name: "capture started before the snapshot", fromFile: "binlog.000001", fromPos: 200},
		{name: "capture started at the snapshot's position", fromFile: "binlog.000001", fromPos: 400},
		{name: "capture started after the snapshot", fromFile: "binlog.000001", fromPos: 500,
			want: `reason="capture started at binlog.000001:500, after the snapshot's position binlog.000001:400`},
		{name: "capture started under another binary log name", fromFile: "mysql-bin.000001", fromPos: 200,
			want: "binary logs under two names that cannot be ordered"},
		{name: "no capture start recorded",
			want: `reason="the index does not record where capture started`},
		// restore-index keeps the start an earlier capture recorded, but the
		// archives it rebuilt the index from may lack hours.
		{name: "a restored index whose capture had started before the snapshot", fromFile: "binlog.000001", fromPos: 200, restored: true,
			want: `reason="the index's history is not known`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, dbName := testutil.CreateTestDB(t)
			if err := indexer.CreateIndexTables(ctx, db, 48, false, nil); err != nil {
				t.Fatalf("CreateIndexTables: %v", err)
			}
			if err := indexer.EnsureSchema(db); err != nil {
				t.Fatalf("EnsureSchema: %v", err)
			}
			const schema = "shop"
			base := time.Now().UTC().Truncate(time.Hour)
			seedOrdersSnapshot(t, db, schema, base)
			root := t.TempDir()
			seedAnchoredBaseline(t, root, base, schema, "binlog.000001", 400)
			testutil.InsertEvent(t, db, "binlog.000001", 700, 800,
				base.Add(2*time.Minute).Format("2006-01-02 15:04:05"), nil,
				schema, "orders", 2, "1", nil, []byte(`{"id":1,"status":"new"}`),
				[]byte(`{"id":1,"status":"paid"}`))
			if tc.fromFile != "" {
				if err := indexer.RecordCaptureStart(ctx, db, tc.fromFile, tc.fromPos); err != nil {
					t.Fatal(err)
				}
			}
			if tc.restored {
				if err := indexer.MarkPartitionHistoryUnknown(ctx, db); err != nil {
					t.Fatal(err)
				}
			}
			// The record the check reads must be what the case says, or a
			// quiet case could pass on a history the index never wrote.
			h, err := indexer.ReadPartitionHistory(ctx, db, dbName)
			if err != nil {
				t.Fatal(err)
			}
			if h.Known == tc.restored || h.CaptureFromFile != tc.fromFile || h.CaptureFromPos != tc.fromPos {
				t.Fatalf("partition history = %+v, want known=%v from %s:%d", h, !tc.restored, tc.fromFile, tc.fromPos)
			}

			var logs bytes.Buffer
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			reports, err := reconstruct.ReconstructTables(ctx, reconstruct.FullTableConfig{
				IndexDSN:     testutil.BaseDSN() + "/" + dbName,
				BaselineSrc:  root,
				Tables:       []string{schema + ".orders"},
				At:           base.Add(30 * time.Minute),
				OutputDir:    root,
				OutputFormat: reconstruct.OutputFormatParquet,
			})
			slog.SetDefault(prev)
			if err != nil {
				t.Fatalf("ReconstructTables: %v", err)
			}
			if len(reports) != 1 || reports[0].EventsApplied != 1 {
				t.Fatalf("reports = %+v, want one table with the one change applied", reports)
			}
			out := logs.String()
			switch {
			case tc.want == "" && strings.Contains(out, gap):
				t.Fatalf("warned of a gap with coverage proven:\n%s", out)
			case tc.want != "" && !(strings.Contains(out, gap) && strings.Contains(out, tc.want)):
				t.Fatalf("the log lacks the gap warning with %q:\n%s", tc.want, out)
			}
		})
	}
}
