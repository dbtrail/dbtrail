//go:build integration

package icebergexport

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3613 on a real index: a baseline anchored at binlog.000001:4 and a first
// change at 700, past the anchor, as on every healthy install. Whether the
// outcome warns depends only on where the index records that capture started.
func TestIntegrationExport_coverageFromCaptureStart_3613(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fromFile string // "" = no capture start recorded
		fromPos  uint64
		restored bool   // the index is then marked as restored (history unknown)
		want     string // "" = no warning
	}{
		// restore-index keeps the start an earlier capture recorded, but the
		// archives it rebuilt the index from may lack hours: that start no
		// longer shows what the index holds.
		{name: "a restored index whose capture had started before the dump", fromFile: "binlog.000001", fromPos: 2, restored: true,
			want: "coverage between the dump and the start of capture is unproven: the index's history is not known"},
		{name: "capture started before the dump", fromFile: "binlog.000001", fromPos: 2},
		{name: "capture started at the dump's position", fromFile: "binlog.000001", fromPos: 4},
		{name: "capture started after the dump", fromFile: "binlog.000001", fromPos: 50,
			want: "coverage between the dump and the start of capture is unproven: capture started at binlog.000001:50, after the snapshot's position binlog.000001:4"},
		{name: "no capture start recorded",
			want: "coverage between the dump and the start of capture is unproven: the index does not record where capture started"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := seedFixture(t)
			f.seedFirstWindow(t)
			const createSQL = "CREATE TABLE `early` (\n  `id` int NOT NULL,\n  `v` varchar(10) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
			insertSnapshotTyped(t, f.db, 1, f.base, f.schema, "early", "id", 1, "PRI", "int", "int", "NO")
			insertSnapshotTyped(t, f.db, 1, f.base, f.schema, "early", "v", 2, "", "varchar", "varchar(10)", "YES")
			writeBaseline(t, f.baseDir, f.base, f.schema, "early", createSQL, [][]string{{"1", "a"}},
				map[string]string{baseline.MetaKeyBinlogFile: "binlog.000001", baseline.MetaKeyBinlogPos: "4"})
			testutil.InsertEvent(t, f.db, "binlog.000001", 700, 800, f.base.Add(12*time.Minute).Format("2006-01-02 15:04:05"), nil,
				f.schema, "early", 2, "1", nil, []byte(`{"id":1,"v":"a"}`), []byte(`{"id":1,"v":"b"}`))
			if tc.fromFile != "" {
				if err := indexer.RecordCaptureStart(context.Background(), f.db, tc.fromFile, tc.fromPos); err != nil {
					t.Fatal(err)
				}
			}
			if tc.restored {
				if err := indexer.MarkPartitionHistoryUnknown(context.Background(), f.db); err != nil {
					t.Fatal(err)
				}
			}
			cfg := f.config(t.TempDir(), f.base.Add(20*time.Minute))
			cfg.Tables = []string{f.schema + ".early"}
			o := runOne(t, cfg)
			t.Logf("detail: %s", o.Detail)
			if o.Verdict != VerdictLoaded || o.Events != 1 {
				t.Fatalf("outcome = %s, %d events (%s), want loaded with the one change", o.Verdict, o.Events, o.Detail)
			}
			switch {
			case tc.want == "" && strings.Contains(o.Detail, "unproven"):
				t.Fatalf("detail = %q, want no coverage warning", o.Detail)
			case tc.want != "" && !strings.Contains(o.Detail, tc.want):
				t.Fatalf("detail = %q, want it to contain %q", o.Detail, tc.want)
			}
		})
	}
}
