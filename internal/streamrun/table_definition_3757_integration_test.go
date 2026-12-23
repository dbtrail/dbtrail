//go:build integration

package streamrun

import (
	"database/sql"
	"strings"
	"testing"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3757 through One(): an ALTER TABLE that changes no column records the
// table's definition after it, and a position at or after the statement's.
func TestIntegrationAlterRecordsTheDefinition_3757(t *testing.T) {
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	sourceDB, sourceName := testutil.CreateTestDB(t)
	var logBin string
	if err := sourceDB.QueryRow("SELECT @@log_bin").Scan(&logBin); err != nil || logBin != "1" {
		t.Skip("skipping: binary logging not enabled on test MySQL")
	}
	testutil.MustExec(t, sourceDB, `CREATE TABLE items (id INT PRIMARY KEY, n INT)`)
	cfg := Config{
		IndexDSN:   testutil.IntegrationDSN(indexName),
		SourceDSN:  testutil.IntegrationDSN(sourceName),
		Flavor:     gomysql.MySQLFlavor,
		ServerID:   93757,
		BatchSize:  1,
		Schemas:    sourceName,
		Checkpoint: 1,
		GapTimeout: 30,
		Format:     "text",
		SSLMode:    "preferred",
		Deps:       testStreamDeps(),
	}
	type row struct {
		ddl, file  string
		pos        uint64
		def, rfile sql.NullString
		rpos       sql.NullInt64
	}
	read := func() []row {
		rows, err := indexDB.Query(`SELECT ddl_query, binlog_file, binlog_pos, table_definition, definition_read_file, definition_read_pos
			FROM schema_changes WHERE table_name = 'items' ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.ddl, &r.file, &r.pos, &r.def, &r.rfile, &r.rpos); err != nil {
				t.Fatal(err)
			}
			out = append(out, r)
		}
		return out
	}
	writes := func() {
		testutil.MustExec(t, sourceDB, `ALTER TABLE items ADD INDEX ix_n (n)`)
		testutil.MustExec(t, sourceDB, `ALTER TABLE items ALTER COLUMN n SET DEFAULT 7`)
		testutil.MustExec(t, sourceDB, `TRUNCATE TABLE items`)
	}
	done := func() bool { return len(read()) >= 3 }
	if err := runOneUntil(t, cfg, true, writes, done); err != nil {
		t.Fatalf("the stream stopped: %v", err)
	}
	got := read()
	if len(got) != 3 {
		t.Fatalf("%d schema_changes rows, want 3", len(got))
	}
	for i, want := range []string{"KEY `ix_n`", "DEFAULT '7'"} {
		r := got[i]
		if !r.def.Valid || !strings.Contains(r.def.String, want) || !strings.HasPrefix(r.def.String, "CREATE TABLE `items`") {
			t.Errorf("row %d (%s): definition %q, want one holding %q", i, r.ddl, r.def.String, want)
		}
		if !r.rfile.Valid || !r.rpos.Valid {
			t.Errorf("row %d: no read position", i)
			continue
		}
		// The read is after the statement: same file at a later position,
		// or a later file.
		if r.rfile.String == r.file && uint64(r.rpos.Int64) < r.pos {
			t.Errorf("row %d: read position %s:%d before the statement's %s:%d", i, r.rfile.String, r.rpos.Int64, r.file, r.pos)
		}
	}
	if got[2].def.Valid || got[2].rpos.Valid {
		t.Errorf("TRUNCATE recorded a definition: %+v", got[2])
	}
}

// An index older than the columns gains them.
func TestIntegrationEnsureSchemaAddsDefinitionColumns_3757(t *testing.T) {
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, indexDB, `ALTER TABLE schema_changes DROP COLUMN table_definition, DROP COLUMN definition_read_file, DROP COLUMN definition_read_pos`)
	if err := indexer.EnsureSchema(indexDB); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := indexDB.QueryRow(`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()
		AND TABLE_NAME = 'schema_changes' AND COLUMN_NAME IN ('table_definition', 'definition_read_file', 'definition_read_pos')`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("%d of 3 columns after EnsureSchema", n)
	}
}
