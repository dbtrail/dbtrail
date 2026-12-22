//go:build integration

package reconstruct_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

const (
	keyed3621   = "CREATE TABLE `T` (\n  `id` int NOT NULL,\n  `c` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	noKey3621   = "CREATE TABLE `T` (\n  `id` int NOT NULL,\n  `c` int DEFAULT NULL\n) ENGINE=InnoDB;\n"
	myISAM3621  = "CREATE TABLE `T` (\n  `id` int NOT NULL,\n  `c` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=MyISAM;\n"
	unique3621  = "CREATE TABLE `T` (\n  `id` int NOT NULL,\n  `c` int DEFAULT NULL,\n  UNIQUE KEY `id` (`id`)\n) ENGINE=InnoDB;\n"
	exclude3621 = "INSERT INTO snapshot_exclusions (snapshot_id, schema_name, table_name, reason) VALUES (1, 'shop', 'v', ?)"
	ddl3621     = "INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query) VALUES (?, 'binlog.000001', ?, 'shop', ?, ?, ?)"
)

// write3621 writes shop.table with one row, read from the source at base.
func write3621(t *testing.T, snapDir, table, create string, base time.Time) string {
	t.Helper()
	create = strings.Replace(create, "`T`", "`"+table+"`", 1)
	cols, err := baseline.ParseSchemaText(create)
	if err != nil {
		t.Fatal(err)
	}
	stamp := base.Format(time.RFC3339)
	path := filepath.Join(snapDir, "shop", table+".parquet")
	w, err := baseline.NewWriter(path, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 100, Metadata: map[string]string{
		baseline.MetaKeyCreateTableSQL: create, baseline.MetaKeyBinlogFile: "binlog.000001", baseline.MetaKeyBinlogPos: "4",
		baseline.MetaKeySnapshotTimestamp: stamp, baseline.MetaKeyLastDumpAt: stamp, baseline.MetaKeyFoldGeneration: "0",
		baseline.MetaKeySnapshotProducer: baseline.ProducerDump,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRow([]string{"1", "1"}, make([]bool, 2)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// #3621: a table capture leaves out is published as its full read left it,
// update after update, and the table beside it is brought up to date. It
// still refuses the update when the table changed shape since that read, and
// when it has a key now and had none then.
func TestRefreshKeepsUncapturedTable_3621(t *testing.T) {
	const notCovered, refreshed = reconstruct.RefreshVerdictNotCovered, reconstruct.RefreshVerdictRefreshed
	const refused, refusedDDL = reconstruct.RefreshVerdictRefused, reconstruct.RefreshVerdictRefusedDDL
	exclude := func(reason string) func(*testing.T, *sql.DB, func(time.Duration) string) {
		return func(t *testing.T, db *sql.DB, _ func(time.Duration) string) {
			testutil.MustExec(t, db, exclude3621, reason)
		}
	}
	ddl := func(typ, text string, at time.Duration, pos int) func(*testing.T, *sql.DB, func(time.Duration) string) {
		return func(t *testing.T, db *sql.DB, stamp func(time.Duration) string) {
			testutil.MustExec(t, db, exclude3621, metadata.ExclusionReasonNoPrimaryKey)
			testutil.MustExec(t, db, ddl3621, stamp(at), pos, "v", typ, text)
		}
	}
	for _, tc := range []struct {
		name, create string
		setup        func(*testing.T, *sql.DB, func(time.Duration) string)
		want, detail string
	}{
		{"no primary key", noKey3621, exclude(metadata.ExclusionReasonNoPrimaryKey), notCovered, "it has no primary key, so its changes are not captured"},
		{"not on InnoDB", myISAM3621, exclude(metadata.ExclusionReasonNotInnoDB), notCovered, "it is not on InnoDB"},
		{"a statement before the read", noKey3621, ddl("ALTER TABLE", "ALTER TABLE v ADD COLUMN c int", -time.Minute, 2), notCovered, "no primary key"},
		{"a column added since", noKey3621, ddl("ALTER TABLE", "ALTER TABLE v ADD COLUMN d int", 20*time.Second, 150), refusedDDL, "ALTER TABLE was recorded"},
		{"recorded late, by position", noKey3621, ddl("ALTER TABLE", "ALTER TABLE v ADD COLUMN d int", -time.Minute, 150), refusedDDL, "ALTER TABLE was recorded"},
		{"truncated since", noKey3621, ddl("TRUNCATE TABLE", "TRUNCATE TABLE v", 20*time.Second, 150), refusedDDL, "TRUNCATE"},
		{"had a key when it was read", keyed3621, exclude(metadata.ExclusionReasonNoPrimaryKey), refused, "is excluded from snapshot"},
		{"in no schema snapshot", noKey3621, func(*testing.T, *sql.DB, func(time.Duration) string) {}, refused, "not found in snapshot"},
		{"a key now, none when it was read", noKey3621, func(t *testing.T, db *sql.DB, stamp func(time.Duration) string) {
			snap(t, db, 1, stamp(-time.Hour), "v", "id", "int", "c", "int")
		}, refusedDDL, "by the definition its snapshot was read with, it has no primary key"},
		{"a unique index that stands for the key", unique3621, func(t *testing.T, db *sql.DB, stamp func(time.Duration) string) {
			snap(t, db, 1, stamp(-time.Hour), "v", "id", "int", "c", "int")
		}, refreshed, ""},
		{"InnoDB now, not when it was read", myISAM3621, func(t *testing.T, db *sql.DB, stamp func(time.Duration) string) {
			snap(t, db, 1, stamp(-time.Hour), "v", "id", "int", "c", "int")
		}, refusedDDL, "it is not on InnoDB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, dbName := testutil.CreateTestDB(t)
			if err := indexer.CreateIndexTables(ctx, db, 48, false, nil); err != nil {
				t.Fatal(err)
			}
			if err := indexer.EnsureSchema(db); err != nil {
				t.Fatal(err)
			}
			testutil.MustExec(t, db, strings.Replace(metadata.DDLSnapshotExclusions, "CREATE TABLE snapshot", "CREATE TABLE IF NOT EXISTS snapshot", 1))
			base := time.Now().UTC().Truncate(time.Hour)
			stamp := func(d time.Duration) string { return base.Add(d).Format("2006-01-02 15:04:05") }
			snap(t, db, 1, stamp(-time.Hour), "t", "id", "int", "c", "int")
			tc.setup(t, db, stamp)
			testutil.InsertEvent(t, db, "binlog.000001", 100, 200, stamp(20*time.Second), nil, "shop", "t", 1, "3", nil, nil, []byte(`{"id":3,"c":5}`))
			testutil.InsertEvent(t, db, "binlog.000001", 300, 400, stamp(40*time.Second), nil, "shop", "t", 1, "4", nil, nil, []byte(`{"id":4,"c":5}`))
			root := t.TempDir()
			first := filepath.Join(root, reconstruct.SnapshotDirName(base))
			write3621(t, first, "t", keyed3621, base)
			src := write3621(t, first, "v", tc.create, base)
			if err := baseline.WriteSuccessMarker(first); err != nil {
				t.Fatal(err)
			}
			tables := []string{"shop.t", "shop.v"}
			// Twice: the second update starts from the file the first carried.
			for i, at := range []time.Time{base.Add(time.Minute), base.Add(2 * time.Minute)} {
				reports, failures, err := reconstruct.ReconstructTablesDetailed(ctx, reconstruct.FullTableConfig{
					IndexDSN: testutil.BaseDSN() + "/" + dbName, BaselineSrc: root, Tables: tables,
					At: at, OutputDir: root, OutputFormat: reconstruct.OutputFormatParquet,
				})
				out := reconstruct.RefreshOutcomes(tables, reports, failures)
				t.Logf("update %d: %s %s", i+1, out[1].Verdict, out[1].Detail)
				if out[1].Verdict != tc.want || !strings.Contains(out[1].Detail, tc.detail) {
					t.Fatalf("shop.v = %+v, want %s with %q", out[1], tc.want, tc.detail)
				}
				if tc.want == refreshed {
					if err != nil {
						t.Fatal(err)
					}
					continue
				}
				if tc.want != notCovered {
					if err == nil {
						t.Fatal("the update was published over a refused table")
					}
					return
				}
				if err != nil || out[0].Verdict != refreshed && i == 0 {
					t.Fatalf("shop.t = %+v, err %v, want refreshed", out[0], err)
				}
				if !strings.Contains(out[1].Detail, base.Format(time.RFC3339)) {
					t.Errorf("the detail does not give the time of the full read: %s", out[1].Detail)
				}
				got, err := os.ReadFile(filepath.Join(root, reconstruct.SnapshotDirName(at), "shop", "v.parquet"))
				want, werr := os.ReadFile(src)
				if err != nil || werr != nil || string(got) != string(want) {
					t.Errorf("shop.v is not the file its full read wrote (%v, %v)", err, werr)
				}
			}
		})
	}
}
