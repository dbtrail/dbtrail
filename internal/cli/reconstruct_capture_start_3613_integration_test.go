//go:build integration

package cli

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3613 on the single-row path: a snapshot anchored at binlog.000001:400 and
// the row's only change at 700, which is also the index's oldest event, as on
// a healthy fresh install. Where the index records that capture started
// decides the warning.
func TestRunReconstruct_coverageFromCaptureStart_3613(t *testing.T) {
	const gap = "possible gap between baseline and first indexed event"
	for _, tc := range []struct {
		name    string
		fromPos uint64
		want    string // "" = no warning
	}{
		{name: "capture started before the snapshot", fromPos: 200},
		{name: "capture started after the snapshot", fromPos: 500,
			want: `reason="capture started at binlog.000001:500, after the snapshot's position binlog.000001:400`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, dbName := testutil.CreateTestDB(t)
			testutil.InitIndexTables(t, db)
			if err := indexer.EnsureSchema(db); err != nil {
				t.Fatalf("EnsureSchema: %v", err)
			}
			h1 := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Hour)
			testutil.SetupPartitionedTable(t, db, dbName, []time.Time{h1})
			// A history recorded from the index's creation, as init writes it.
			testutil.MustExec(t, db, indexer.DDLPartitionHistory)
			testutil.MustExec(t, db, "INSERT INTO partition_history (id, history_known, created_unix) VALUES (1, 1, ?)", h1.Unix())
			if err := indexer.RecordCaptureStart(context.Background(), db, "binlog.000001", tc.fromPos); err != nil {
				t.Fatal(err)
			}

			snapTS := h1.Format("2006-01-02 15:04:05")
			testutil.InsertSnapshot(t, db, 1, snapTS, "testdb", "docs", "id", 1, "PRI", "int", "NO")
			testutil.InsertSnapshot(t, db, 1, snapTS, "testdb", "docs", "v", 2, "", "varchar", "YES")

			baselineDir := t.TempDir()
			parquetDir := filepath.Join(baselineDir, strings.ReplaceAll(h1.Format(time.RFC3339), ":", "-"), "testdb")
			if err := os.MkdirAll(parquetDir, 0o755); err != nil {
				t.Fatal(err)
			}
			cols := []baseline.Column{
				{Name: "id", MySQLType: "int", ParquetType: baseline.MysqlToParquetNode("int")},
				{Name: "v", MySQLType: "varchar", ParquetType: baseline.MysqlToParquetNode("varchar")},
			}
			w, err := baseline.NewWriter(filepath.Join(parquetDir, "docs.parquet"), cols, baseline.WriterConfig{
				Compression: "zstd", RowGroupSize: 100,
				Metadata: map[string]string{baseline.MetaKeyBinlogFile: "binlog.000001", baseline.MetaKeyBinlogPos: "400"},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := w.WriteRow([]string{"7", "a"}, []bool{false, false}); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			testutil.InsertEvent(t, db, "binlog.000001", 700, 800, h1.Add(30*time.Minute).Format("2006-01-02 15:04:05"), nil,
				"testdb", "docs", 2 /* UPDATE */, "7", nil, []byte(`{"id":7,"v":"a"}`), []byte(`{"id":7,"v":"b"}`))

			orig := captureRecFlags()
			t.Cleanup(func() { applyRecFlags(orig) })
			recIndexDSN = testutil.SnapshotDSN(dbName)
			recSchema, recTable, recPK, recPKColumns = "testdb", "docs", "7", "id"
			recBaselineDir, recBaselineS3 = baselineDir, ""
			recBaselineOnly, recHistory = false, false
			recSQL, recFormat = "", "json"
			recNoArchive, recAllowGaps = true, true
			recAt = h1.Add(45 * time.Minute).Format(time.RFC3339)
			reconstructCmd.SetContext(context.Background())
			t.Cleanup(func() { reconstructCmd.SetContext(nil) })

			var logs bytes.Buffer
			prevLog := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(prevLog) })
			oldStdout := os.Stdout
			t.Cleanup(func() { os.Stdout = oldStdout })
			r, wPipe, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			os.Stdout = wPipe
			runErr := runReconstruct(reconstructCmd, nil)
			wPipe.Close()
			os.Stdout = oldStdout
			slog.SetDefault(prevLog)
			outBytes, _ := io.ReadAll(r)
			if runErr != nil {
				t.Fatalf("runReconstruct: %v\noutput: %s\nlog: %s", runErr, outBytes, logs.String())
			}
			if !strings.Contains(string(outBytes), `"b"`) {
				t.Fatalf("the row's change was not applied: %s", outBytes)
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
