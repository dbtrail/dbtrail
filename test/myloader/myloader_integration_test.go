//go:build integration

package myloader

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// requireEnv makes the test fail instead of skip when myloader is not on
// PATH. CI sets it in the shard that installs mydumper (myloader comes in the
// same package) and runs this package.
const requireEnv = "BINTRAIL_REQUIRE_MYDUMPER"

// myloaderWait bounds one myloader run. myloader 1.0.3 does not exit after a
// failed statement: it waits. A run cut at the bound is reported as such, and
// what it did to the tables is checked like any other run's.
const myloaderWait = 25 * time.Second

// TestMyloaderLoadsReconstructOutput_3545 builds a folder with the real
// reconstruct (customers from a snapshot plus later changes; newt, created
// after the snapshot as CREATE TABLE `live`.`newt` (... REFERENCES
// `live`.`customers` ...), from its changes alone) and loads it with the real
// myloader in the three ways the docs give, checking the live tables'
// checksums:
//
//   - -s live -B scratch: scratch gets the moment, the live tables do not move,
//     and scratch.newt's foreign key points at scratch, not at the live parent;
//   - no -B, no -o: the live tables are there, so the CREATE TABLE stops at
//     "already exists" and nothing is loaded into them;
//   - -s live -o --max-threads-for-schema-creation 1: the live tables are
//     replaced by the moment, with no row of theirs left over. One thread for
//     the drops because with myloader's four, MySQL can stop the DROP TABLE of
//     customers and of newt (joined by a foreign key) with error 1213, and
//     myloader 1.0.3 can then wait without end (#3765).
//
// Then a folder with a table that has no definition (no CREATE TABLE was
// recorded for it): reconstruct writes its metadata as _METADATA, not
// metadata, and myloader refuses the folder in all three ways, so the past is
// never mixed into a live table.
//
// It also covers the metadata file's [config] line: with the line written
// before, myloader 1.0.3 loaded nothing from any reconstruct folder.
func TestMyloaderLoadsReconstructOutput_3545(t *testing.T) {
	if _, err := exec.LookPath("myloader"); err != nil {
		if os.Getenv(requireEnv) == "1" {
			t.Fatalf("%s=1 and myloader is not on PATH", requireEnv)
		}
		t.Skip("myloader is not on PATH")
	}
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()

	idxDB, idx := testutil.CreateTestDB(t)
	_, live := testutil.CreateTestDB(t)
	scratch := fmt.Sprintf("myl_scratch_%d", time.Now().UnixNano()%1e9)
	root, err := config.Connect(testutil.BaseDSN() + "/?multiStatements=true")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		root.Exec("DROP DATABASE IF EXISTS `" + scratch + "`")
		root.Close()
	})
	exec1 := func(q string) {
		t.Helper()
		if _, err := root.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	if err := indexer.CreateIndexTables(ctx, idxDB, 48, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if err := indexer.EnsureSchema(idxDB); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	base := time.Now().UTC().Truncate(time.Hour)
	at := base.Add(50 * time.Minute)
	ts := func(tm time.Time) string { return tm.Format("2006-01-02 15:04:05") }
	for _, c := range []struct {
		table, col string
		pos        int
		key, typ   string
	}{
		{"customers", "id", 1, "PRI", "int"}, {"customers", "name", 2, "", "varchar"},
		{"newt", "id", 1, "PRI", "int"}, {"newt", "cid", 2, "MUL", "int"}, {"newt", "v", 3, "", "varchar"},
		{"nodef", "id", 1, "PRI", "int"}, {"nodef", "v", 2, "", "varchar"},
	} {
		nullable := "YES"
		if c.key == "PRI" {
			nullable = "NO"
		}
		testutil.InsertSnapshot(t, idxDB, 1, ts(base), live, c.table, c.col, c.pos, c.key, c.typ, nullable)
	}

	// customers: a snapshot at base with rows 1, 4, 5, then 4 renamed.
	baselineDir := t.TempDir()
	parquetDir := filepath.Join(baselineDir, strings.ReplaceAll(base.Format(time.RFC3339), ":", "-"), live)
	if err := os.MkdirAll(parquetDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bw, err := baseline.NewWriter(filepath.Join(parquetDir, "customers.parquet"), []baseline.Column{
		{Name: "id", MySQLType: "int", ParquetType: baseline.MysqlToParquetNode("int")},
		{Name: "name", MySQLType: "varchar", ParquetType: baseline.MysqlToParquetNode("varchar")},
	}, baseline.WriterConfig{Compression: "zstd", RowGroupSize: 100, Metadata: map[string]string{
		baseline.MetaKeyCreateTableSQL: "CREATE TABLE `customers` (\n  `id` int NOT NULL,\n  `name` varchar(16) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;\n",
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range [][]string{{"1", "ann"}, {"4", "dee"}, {"5", "eve"}} {
		if err := bw.WriteRow(r, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := bw.Close(); err != nil {
		t.Fatal(err)
	}
	testutil.InsertEvent(t, idxDB, "binlog.000001", 100, 200, ts(base.Add(10*time.Minute)), nil,
		live, "customers", 2, "4", nil, []byte(`{"id":4,"name":"dee"}`), []byte(`{"id":4,"name":"dee2"}`))

	// newt: created after the snapshot, as the application wrote it.
	if _, err := idxDB.Exec(`INSERT INTO schema_changes
		(detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
		VALUES (?, 'binlog.000001', 300, ?, 'newt', 'CREATE TABLE', ?)`, base.Add(11*time.Minute), live,
		"CREATE TABLE `"+live+"`.`newt` (id int NOT NULL, cid int, v varchar(16), PRIMARY KEY (id), "+
			"FOREIGN KEY (cid) REFERENCES `"+live+"`.`customers` (id))"); err != nil {
		t.Fatal(err)
	}
	testutil.InsertEvent(t, idxDB, "binlog.000001", 400, 500, ts(base.Add(12*time.Minute)), nil,
		live, "newt", 1, "1", nil, nil, []byte(`{"id":1,"cid":4,"v":"past1"}`))
	testutil.InsertEvent(t, idxDB, "binlog.000001", 500, 600, ts(base.Add(13*time.Minute)), nil,
		live, "newt", 1, "2", nil, nil, []byte(`{"id":2,"cid":5,"v":"past2"}`))
	// nodef: no CREATE TABLE recorded at all.
	testutil.InsertEvent(t, idxDB, "binlog.000001", 600, 700, ts(base.Add(14*time.Minute)), nil,
		live, "nodef", 1, "1", nil, nil, []byte(`{"id":1,"v":"past1"}`))

	build := func(tables ...string) string {
		t.Helper()
		out := t.TempDir()
		if err := os.Chmod(out, 0o755); err != nil {
			t.Fatal(err)
		}
		_, failures, err := reconstruct.ReconstructTablesDetailed(ctx, reconstruct.FullTableConfig{
			IndexDSN:         testutil.BaseDSN() + "/" + idx,
			BaselineSrc:      baselineDir,
			Tables:           tables,
			At:               at,
			OutputDir:        out,
			OutputFormat:     reconstruct.OutputFormatMydumper,
			AllowChangesOnly: true,
		})
		if err != nil || len(failures) != 0 {
			t.Fatalf("reconstruct %v: err=%v failures=%+v", tables, err, failures)
		}
		return out
	}

	// The live tables as they are today: nothing in common with the moment.
	resetLive := func() {
		t.Helper()
		exec1("DROP DATABASE IF EXISTS `" + scratch + "`")
		exec1("SET FOREIGN_KEY_CHECKS=0; DROP TABLE IF EXISTS `" + live + "`.`newt`, `" + live + "`.`nodef`, `" + live + "`.`customers`; SET FOREIGN_KEY_CHECKS=1")
		exec1("CREATE TABLE `" + live + "`.`customers` (id INT PRIMARY KEY, name VARCHAR(16))")
		exec1("INSERT INTO `" + live + "`.`customers` VALUES (4,'dee3'),(5,'eve'),(9,'now9')")
		exec1("CREATE TABLE `" + live + "`.`newt` (id INT PRIMARY KEY, cid INT, v VARCHAR(16), FOREIGN KEY (cid) REFERENCES `" + live + "`.`customers` (id))")
		exec1("INSERT INTO `" + live + "`.`newt` VALUES (3,5,'live3')")
		exec1("CREATE TABLE `" + live + "`.`nodef` (id INT PRIMARY KEY, v VARCHAR(16))")
		exec1("INSERT INTO `" + live + "`.`nodef` VALUES (3,'live3')")
	}
	rowsOf := func(db, table string) []string {
		t.Helper()
		rs, err := root.QueryContext(ctx, "SELECT CONCAT_WS(':', id, `"+map[string]string{"customers": "name", "newt": "v", "nodef": "v"}[table]+"`) FROM `"+db+"`.`"+table+"` ORDER BY id")
		if err != nil {
			return []string{"(" + err.Error() + ")"}
		}
		defer rs.Close()
		var out []string
		for rs.Next() {
			var s string
			if err := rs.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		return out
	}
	checksums := func() map[string]int64 {
		t.Helper()
		out := map[string]int64{}
		for _, table := range []string{"customers", "newt", "nodef"} {
			var name string
			var sum sql.NullInt64
			if err := root.QueryRowContext(ctx, "CHECKSUM TABLE `"+live+"`.`"+table+"`").Scan(&name, &sum); err != nil {
				t.Fatal(err)
			}
			out[table] = sum.Int64
		}
		return out
	}
	loader := func(dir string, args ...string) (string, bool) {
		t.Helper()
		cfg, err := mysql.ParseDSN(testutil.BaseDSN() + "/")
		if err != nil {
			t.Fatal(err)
		}
		host, port, err := net.SplitHostPort(cfg.Addr)
		if err != nil {
			t.Fatal(err)
		}
		cctx, cancel := context.WithTimeout(ctx, myloaderWait)
		defer cancel()
		full := append([]string{"-h", host, "-P", port, "-u", cfg.User, "-p", cfg.Passwd, "-d", dir}, args...)
		out, _ := exec.CommandContext(cctx, "myloader", full...).CombinedOutput()
		hung := cctx.Err() != nil
		t.Logf("myloader %s: hung=%v\n%s", strings.Join(args, " "), hung, out)
		return string(out), hung
	}

	pastCustomers := []string{"1:ann", "4:dee2", "5:eve"}
	pastNewt := []string{"1:past1", "2:past2"}

	// ── A folder myloader can read: a snapshot table and a changes-only one.
	mixed := build(live+".customers", live+".newt")
	if _, err := os.Stat(filepath.Join(mixed, "metadata")); err != nil {
		t.Fatalf("the folder has no metadata file: %v", err)
	}

	t.Run("into scratch", func(t *testing.T) {
		resetLive()
		before := checksums()
		loader(mixed, "-s", live, "-B", scratch)
		if after := checksums(); !maps.Equal(before, after) {
			t.Errorf("loading into %s changed the live tables: %v -> %v", scratch, before, after)
		}
		if got := rowsOf(scratch, "customers"); !slices.Equal(got, pastCustomers) {
			t.Errorf("scratch customers = %v, want %v", got, pastCustomers)
		}
		if got := rowsOf(scratch, "newt"); !slices.Equal(got, pastNewt) {
			t.Errorf("scratch newt = %v, want %v", got, pastNewt)
		}
		var refDB string
		if err := root.QueryRowContext(ctx, `SELECT REFERENCED_TABLE_SCHEMA FROM information_schema.KEY_COLUMN_USAGE
			WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'newt' AND REFERENCED_TABLE_NAME IS NOT NULL`, scratch).Scan(&refDB); err != nil {
			t.Fatalf("scratch.newt's foreign key: %v", err)
		}
		if refDB != scratch {
			t.Errorf("scratch.newt has a foreign key into %s, want %s", refDB, scratch)
		}
	})

	t.Run("no -B, no -o: the live tables are not touched", func(t *testing.T) {
		resetLive()
		before := checksums()
		loader(mixed)
		if after := checksums(); !maps.Equal(before, after) {
			t.Errorf("myloader without -B or -o changed the live tables: %v -> %v; newt now %v",
				before, after, rowsOf(live, "newt"))
		}
	})

	t.Run("-o replaces the live tables with the moment", func(t *testing.T) {
		resetLive()
		// The command the docs give. Without the last option the two drops
		// run at once and deadlock in 5 to 17 runs of every 100 (#3765).
		out, hung := loader(mixed, "-s", live, "-o", "--max-threads-for-schema-creation", "1")
		if hung {
			t.Errorf("myloader -o did not finish within %s", myloaderWait)
		}
		if strings.Contains(out, "Deadlock found") {
			t.Errorf("myloader -o with one thread for the drops met a deadlock:\n%s", out)
		}
		if got := rowsOf(live, "customers"); !slices.Equal(got, pastCustomers) {
			t.Errorf("live customers after -o = %v, want %v", got, pastCustomers)
		}
		if got := rowsOf(live, "newt"); !slices.Equal(got, pastNewt) {
			t.Errorf("live newt after -o = %v, want %v (a row of the live table left over means it mixed instead of replacing)", got, pastNewt)
		}
	})

	// ── A folder with a table that has no definition.
	nodef := build(live+".customers", live+".nodef")
	if _, err := os.Stat(filepath.Join(nodef, "metadata")); err == nil {
		t.Fatal("the folder with a table that has no definition has a metadata file: myloader would load its rows into the live table")
	}
	if _, err := os.Stat(filepath.Join(nodef, baseline.HeldBackMetadataFile)); err != nil {
		t.Errorf("the position is not held back under %s: %v", baseline.HeldBackMetadataFile, err)
	}
	for _, mode := range [][]string{{"-s", live, "-B", scratch}, {}, {"-s", live, "-o"}} {
		t.Run("no definition, myloader "+strings.Join(mode, " "), func(t *testing.T) {
			resetLive()
			before := checksums()
			out, _ := loader(nodef, mode...)
			if after := checksums(); !maps.Equal(before, after) {
				t.Errorf("myloader %v changed the live tables: %v -> %v; nodef now %v", mode, before, after, rowsOf(live, "nodef"))
			}
			if !strings.Contains(out, "metadata file was not found") {
				t.Errorf("myloader did not refuse the folder for its missing metadata file:\n%s", out)
			}
		})
	}
}
