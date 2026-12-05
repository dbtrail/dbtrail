//go:build integration

package reconstruct_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestChangesOnly_recordedCreateNamingItsDatabaseLoadsIntoScratch is #3545 for
// a table written from its changes alone: its schema file is the CREATE TABLE
// the application ran, recorded verbatim, and an application can write
// CREATE TABLE `shop`.`NewT`. Loaded into a scratch database after the live
// table was dropped, that statement created the table again in the live
// database. The schema file now names no database, so the table and its rows
// land in scratch, and the live database gets nothing.
func TestChangesOnly_recordedCreateNamingItsDatabaseLoadsIntoScratch(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Hour)
	at := base.Add(50 * time.Minute)

	db, idx := testutil.CreateTestDB(t)
	_, live := testutil.CreateTestDB(t)
	_, scratch := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, db, 48, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	ts := func(tm time.Time) string { return tm.Format("2006-01-02 15:04:05") }
	testutil.InsertSnapshot(t, db, 1, ts(base), live, "NewT", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, ts(base), live, "NewT", "v", 2, "", "varchar", "YES")
	// As capture records it: the statement text the application sent.
	if _, err := db.Exec(`INSERT INTO schema_changes
		(detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
		VALUES (?, 'binlog.000001', 50, ?, 'NewT', 'CREATE TABLE', ?)`,
		base.Add(5*time.Minute), live,
		"CREATE TABLE `"+live+"`.`NewT` (id int NOT NULL, v varchar(16), PRIMARY KEY (id))"); err != nil {
		t.Fatalf("seed schema_changes: %v", err)
	}
	testutil.InsertEvent(t, db, "binlog.000001", 100, 200, ts(base.Add(10*time.Minute)), nil,
		live, "NewT", 1, "1", nil, nil, []byte(`{"id":1,"v":"one"}`))
	testutil.InsertEvent(t, db, "binlog.000001", 300, 400, ts(base.Add(30*time.Minute)), nil,
		live, "NewT", 1, "2", nil, nil, []byte(`{"id":2,"v":"two"}`))

	out := t.TempDir()
	reports, _, err := reconstruct.ReconstructTablesDetailed(ctx, reconstruct.FullTableConfig{
		IndexDSN:         testutil.BaseDSN() + "/" + idx,
		BaselineSrc:      t.TempDir(),
		Tables:           []string{live + ".NewT"},
		At:               at,
		OutputDir:        out,
		OutputFormat:     reconstruct.OutputFormatMydumper,
		AllowChangesOnly: true,
	})
	if err != nil || len(reports) != 1 || !reports[0].BinlogOnly {
		t.Fatalf("reconstruct: reports=%+v err=%v, want one changes-only table", reports, err)
	}
	schemaFile, err := os.ReadFile(filepath.Join(out, live+".NewT-schema.sql"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("schema file:\n%s", schemaFile)
	if strings.Contains(string(schemaFile), "`"+live+"`") {
		t.Errorf("the schema file names the live database:\n%s", schemaFile)
	}

	// The live table is gone (dropped since): the case where a CREATE naming
	// its database would quietly make it again.
	root, err := config.Connect(testutil.BaseDSN() + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	conn, err := root.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "USE `"+scratch+"`"); err != nil {
		t.Fatal(err)
	}
	files := []string{live + ".NewT-schema.sql"}
	for _, f := range reports[0].Files {
		if !strings.HasSuffix(f, "-schema.sql") {
			files = append(files, f)
		}
	}
	for _, f := range files {
		b, err := os.ReadFile(filepath.Join(out, f))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.ExecContext(ctx, string(b)); err != nil {
			t.Fatalf("load %s into %s: %v", f, scratch, err)
		}
	}

	where := func(db string) int {
		var n int
		if err := root.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'NewT'", db).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := where(live); n != 0 {
		t.Errorf("loading into %s created NewT in the live database %s", scratch, live)
	}
	if n := where(scratch); n != 1 {
		t.Fatalf("NewT is not in %s after the load", scratch)
	}
	rs, err := root.QueryContext(ctx, "SELECT CONCAT(id, ',', v) FROM `"+scratch+"`.`NewT` ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	var got []string
	for rs.Next() {
		var s string
		if err := rs.Scan(&s); err != nil {
			t.Fatal(err)
		}
		got = append(got, s)
	}
	if want := []string{"1,one", "2,two"}; !slices.Equal(got, want) {
		t.Errorf("scratch rows = %v, want %v", got, want)
	}
}
