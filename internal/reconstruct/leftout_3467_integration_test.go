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

// #3467: a snapshot update leaves out a table with a column of an extension
// type and publishes every other table, instead of refusing the whole server
// (which held the copy back until a full read was allowed, up to a day). Two
// ways a table gets there: the newest snapshot leaves it out (an ALTER TABLE
// added such a column), or it is clean now but its window holds rows a build
// before the fix stored while it had one.
func TestRefreshLeavesOutExtensionTypedTables_3467(t *testing.T) {
	for _, tc := range []struct {
		name   string
		setup  func(t *testing.T, db *sql.DB, stamp func(time.Duration) string)
		reason string
	}{
		{
			name: "left out by the newest snapshot",
			setup: func(t *testing.T, db *sql.DB, stamp func(time.Duration) string) {
				snap(t, db, 2, stamp(30*time.Second), "t", "id", "int", "c", "int")
				testutil.MustExec(t, db, metadata.DDLSnapshotExclusions)
				testutil.MustExec(t, db, "INSERT INTO snapshot_exclusions (snapshot_id, schema_name, table_name, reason) VALUES (2, 'shop', 'v', 'extension type: column x is vsql_uuid.uuid')")
			},
			reason: "column x is vsql_uuid.uuid",
		},
		{
			name: "rows stored before the fix, column dropped since",
			setup: func(t *testing.T, db *sql.DB, stamp func(time.Duration) string) {
				// Snapshot 1 (the rows' own) held v.x; snapshot 2 does not.
				snap(t, db, 1, stamp(-time.Hour), "v", "x", "vsql_uuid.uuid")
				snap(t, db, 2, stamp(30*time.Second), "t", "id", "int", "c", "int")
				snap(t, db, 2, stamp(30*time.Second), "v", "id", "int", "c", "int")
			},
			reason: "column x is vsql_uuid.uuid",
		},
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
			base := time.Now().UTC().Truncate(time.Hour)
			stamp := func(d time.Duration) string { return base.Add(d).Format("2006-01-02 15:04:05") }
			snap(t, db, 1, stamp(-time.Hour), "t", "id", "int", "c", "int")
			snap(t, db, 1, stamp(-time.Hour), "v", "id", "int", "c", "int")
			tc.setup(t, db, stamp)
			testutil.InsertEvent(t, db, "binlog.000001", 100, 200, stamp(20*time.Second), nil,
				"shop", "t", 1, "3", nil, nil, []byte(`{"id":3,"c":5}`))
			testutil.InsertEvent(t, db, "binlog.000001", 200, 300, stamp(25*time.Second), nil,
				"shop", "v", 1, "3", nil, nil, []byte("{\"id\":3,\"c\":5,\"x\":\"�\"}"))
			testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 1")
			testutil.InsertEvent(t, db, "binlog.000001", 300, 400, stamp(40*time.Second), nil,
				"shop", "other", 1, "1", nil, nil, []byte(`{"id":1}`))

			root := t.TempDir()
			snapDir := filepath.Join(root, strings.ReplaceAll(base.Format(time.RFC3339), ":", "-"))
			for _, table := range []string{"t", "v"} {
				writeTableBaseline(t, snapDir, table, base)
			}
			if err := baseline.WriteSuccessMarker(snapDir); err != nil {
				t.Fatal(err)
			}
			at := base.Add(time.Minute)
			tables := []string{"shop.t", "shop.v"}
			reports, failures, err := reconstruct.ReconstructTablesDetailed(ctx, reconstruct.FullTableConfig{
				IndexDSN: testutil.BaseDSN() + "/" + dbName, BaselineSrc: root, Tables: tables,
				At: at, OutputDir: root, OutputFormat: reconstruct.OutputFormatParquet,
			})
			if err != nil || len(failures) != 0 {
				t.Fatalf("the update must publish the other table: err=%v failures=%+v", err, failures)
			}
			outcomes := reconstruct.RefreshOutcomes(tables, reports, failures)
			for _, r := range reports {
				t.Logf("report %s.%s files=%v left_out=%q", r.Schema, r.Table, r.Files, r.LeftOut)
			}
			for _, o := range outcomes {
				t.Logf("%s: %s %s", o.Table, o.Verdict, o.Detail)
			}
			if o := outcomes[1]; o.Verdict != reconstruct.RefreshVerdictLeftOut || !strings.Contains(o.Detail, tc.reason) || o.Refused() {
				t.Errorf("shop.v = %+v, want left-out naming %q", o, tc.reason)
			}
			if o := outcomes[0]; o.Verdict != reconstruct.RefreshVerdictRefreshed {
				t.Errorf("shop.t = %+v, want refreshed", o)
			}
			published := filepath.Join(root, reconstruct.SnapshotDirName(at), "shop")
			if _, err := os.Stat(filepath.Join(published, "t.parquet")); err != nil {
				t.Errorf("shop.t not published: %v", err)
			}
			if _, err := os.Stat(filepath.Join(published, "v.parquet")); !os.IsNotExist(err) {
				t.Errorf("shop.v must not be in the published snapshot (stat err=%v)", err)
			}
			if _, err := os.Stat(filepath.Join(root, reconstruct.SnapshotDirName(at), "_SUCCESS")); err != nil {
				t.Error("the snapshot was not published (no _SUCCESS)")
			}
		})
	}
}


// snap writes snapshot id's columns of shop.table: name/type pairs, the
// first one the key.
func snap(t *testing.T, db *sql.DB, id int, at, table string, cols ...string) {
	t.Helper()
	for i := 0; i+1 < len(cols); i += 2 {
		key, nullable := "", "YES"
		if i == 0 && cols[i] == "id" {
			key, nullable = "PRI", "NO"
		}
		ord := i/2 + 1
		if cols[i] == "x" {
			ord = 3
		}
		testutil.MustExec(t, db, `INSERT INTO schema_snapshots
			(snapshot_id, snapshot_time, schema_name, table_name, column_name,
			 ordinal_position, column_key, data_type, column_type, is_nullable)
			VALUES (?, ?, 'shop', ?, ?, ?, ?, ?, ?, ?)`,
			id, at, table, cols[i], ord, key, cols[i+1], cols[i+1], nullable)
	}
}

// writeTableBaseline writes shop.table (id, c) with one row into snapDir,
// anchored at binlog.000001:4.
func writeTableBaseline(t *testing.T, snapDir, table string, base time.Time) {
	t.Helper()
	createSQL := "CREATE TABLE `" + table + "` (\n  `id` int NOT NULL,\n  `c` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n"
	cols, err := baseline.ParseSchemaText(createSQL)
	if err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(filepath.Join(snapDir, "shop", table+".parquet"), cols, baseline.WriterConfig{
		Compression: "none", RowGroupSize: 100,
		Metadata: map[string]string{
			baseline.MetaKeyCreateTableSQL:    createSQL,
			baseline.MetaKeyBinlogFile:        "binlog.000001",
			baseline.MetaKeyBinlogPos:         "4",
			baseline.MetaKeySnapshotTimestamp: base.Format(time.RFC3339),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRow([]string{"1", "1"}, make([]bool, 2)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}
