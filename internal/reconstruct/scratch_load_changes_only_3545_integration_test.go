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
// CREATE TABLE `shop`.`NewT` (... REFERENCES `shop`.`parent` (id)).
//
//   - The database part of the name: loaded into a scratch database after the
//     live table was dropped, the statement created the table again in the
//     live database.
//   - The database part of the REFERENCES: the copy in scratch got a foreign
//     key to the LIVE parent table, which then refused to delete a referenced
//     row (1451) for as long as the copy existed.
//
// Both go. The schema file is in the shape mydumper writes (comments, the SET
// lines, CREATE TABLE `NewT` ...;), loaded here as the mysql client loads it,
// with foreign key checks off for the data as the docs say.
func TestChangesOnly_recordedCreateNamingItsDatabaseLoadsIntoScratch(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Hour)
	at := base.Add(50 * time.Minute)

	db, idx := testutil.CreateTestDB(t)
	liveDB, live := testutil.CreateTestDB(t)
	_, scratch := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, db, 48, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	// The live parent table the recorded statement points at.
	testutil.MustExec(t, liveDB, "CREATE TABLE parent (id INT PRIMARY KEY)")
	testutil.MustExec(t, liveDB, "INSERT INTO parent VALUES (4)")

	ts := func(tm time.Time) string { return tm.Format("2006-01-02 15:04:05") }
	testutil.InsertSnapshot(t, db, 1, ts(base), live, "NewT", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, ts(base), live, "NewT", "v", 2, "", "varchar", "YES")
	testutil.InsertSnapshot(t, db, 1, ts(base), live, "NewT", "pid", 3, "MUL", "int", "YES")
	// As capture records it: the statement text the application sent.
	if _, err := db.Exec(`INSERT INTO schema_changes
		(detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
		VALUES (?, 'binlog.000001', 50, ?, 'NewT', 'CREATE TABLE', ?)`,
		base.Add(5*time.Minute), live,
		"CREATE TABLE `"+live+"`.`NewT` (id int NOT NULL, v varchar(16), pid int, PRIMARY KEY (id), "+
			"FOREIGN KEY (pid) REFERENCES `"+live+"`.`parent` (id))"); err != nil {
		t.Fatalf("seed schema_changes: %v", err)
	}
	testutil.InsertEvent(t, db, "binlog.000001", 100, 200, ts(base.Add(10*time.Minute)), nil,
		live, "NewT", 1, "1", nil, nil, []byte(`{"id":1,"v":"one","pid":4}`))
	testutil.InsertEvent(t, db, "binlog.000001", 300, 400, ts(base.Add(30*time.Minute)), nil,
		live, "NewT", 1, "2", nil, nil, []byte(`{"id":2,"v":"two","pid":4}`))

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
	// its database would quietly make it again. multiStatements: the schema
	// file is several statements, as a mysql client reads it.
	root, err := config.Connect(testutil.BaseDSN() + "/?multiStatements=true")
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
	for i, f := range files {
		if i == 1 {
			// The data, as `mysql --init-command='SET FOREIGN_KEY_CHECKS=0'`:
			// the parent table is not in scratch.
			if _, err := conn.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS=0"); err != nil {
				t.Fatal(err)
			}
		}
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
	var refDB string
	if err := root.QueryRowContext(ctx, `SELECT REFERENCED_TABLE_SCHEMA FROM information_schema.KEY_COLUMN_USAGE
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'NewT' AND REFERENCED_TABLE_NAME IS NOT NULL`, scratch).Scan(&refDB); err != nil {
		t.Fatalf("the copy's foreign key: %v", err)
	}
	if refDB != scratch {
		t.Errorf("the copy in %s has a foreign key to %s.parent, want %s.parent", scratch, refDB, scratch)
	}
	// The live parent is free: its referenced row can go.
	if _, err := liveDB.ExecContext(ctx, "DELETE FROM parent WHERE id = 4"); err != nil {
		t.Errorf("the live parent table refuses a delete while the copy exists: %v", err)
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
