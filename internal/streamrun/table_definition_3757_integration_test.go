//go:build integration

package streamrun

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/parser"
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
	testutil.MustExec(t, sourceDB, `CREATE TABLE orders (id INT PRIMARY KEY, n INT)`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE gone (id INT PRIMARY KEY)`)
	// In a followed schema, left out by --tables.
	testutil.MustExec(t, sourceDB, `CREATE TABLE skipped (id INT PRIMARY KEY, n INT)`)
	// A schema capture does not follow: its ALTER is recorded, its
	// definition is not read.
	otherDB, otherName := testutil.CreateTestDB(t)
	testutil.MustExec(t, otherDB, `CREATE TABLE elsewhere (id INT PRIMARY KEY, n INT)`)
	cfg := Config{
		IndexDSN:   testutil.IntegrationDSN(indexName),
		SourceDSN:  testutil.IntegrationDSN(sourceName),
		Flavor:     gomysql.MySQLFlavor,
		ServerID:   93757,
		BatchSize:  1,
		Schemas:    sourceName,
		Tables:     sourceName + ".items," + sourceName + ".orders," + sourceName + ".gone",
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
	readOf := func(schema, table string) []row {
		rows, err := indexDB.Query(`SELECT ddl_query, binlog_file, binlog_pos, table_definition, definition_read_file, definition_read_pos
			FROM schema_changes WHERE schema_name = ? AND table_name = ? ORDER BY id`, schema, table)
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
	read := func() []row { return readOf(sourceName, "items") }
	writes := func() {
		testutil.MustExec(t, sourceDB, `ALTER TABLE items ADD INDEX ix_n (n)`)
		testutil.MustExec(t, sourceDB, `ALTER TABLE items ALTER COLUMN n SET DEFAULT 7`)
		testutil.MustExec(t, sourceDB, `TRUNCATE TABLE items`)
		testutil.MustExec(t, otherDB, `ALTER TABLE elsewhere ADD INDEX ix_n (n)`)
		testutil.MustExec(t, sourceDB, `ALTER TABLE skipped ADD INDEX ix_n (n)`)
		// An online schema change tool's swap: the new table, built under
		// another name with the index, takes the name.
		testutil.MustExec(t, sourceDB, `CREATE TABLE _orders_gho (id INT PRIMARY KEY, n INT, KEY ix_gho (n))`)
		testutil.MustExec(t, sourceDB, `RENAME TABLE orders TO _orders_del, _orders_gho TO orders`)
		testutil.MustExec(t, sourceDB, `ALTER TABLE gone RENAME TO gone2`)
	}
	done := func() bool { return len(readOf(sourceName, "gone")) >= 1 }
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
	if rows := readOf(otherName, "elsewhere"); len(rows) > 0 && rows[0].def.Valid {
		t.Errorf("a schema capture does not follow got a definition: %+v", rows[0])
	}
	if rows := readOf(sourceName, "skipped"); len(rows) == 0 || rows[0].def.Valid {
		t.Errorf("a table --tables leaves out: %+v, want its row with no definition", rows)
	}
	swap := readOf(sourceName, "orders")
	if len(swap) == 0 {
		t.Fatal("no schema_changes row for the renamed orders")
	}
	last := swap[len(swap)-1]
	if !last.def.Valid || !strings.Contains(last.def.String, "KEY `ix_gho`") || !strings.HasPrefix(last.def.String, "CREATE TABLE `orders`") {
		t.Errorf("orders after the swap: definition %q, want the swapped-in table's", last.def.String)
	}
	if g := readOf(sourceName, "gone"); len(g) != 1 || g[0].def.Valid {
		t.Errorf("ALTER ... RENAME TO: %+v, want one row with no definition", g)
	}
}

// RecordTableDefinition writes on its own row only, and no row is an error.
func TestIntegrationRecordTableDefinition_3757(t *testing.T) {
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	ins := func(file string, pos int, schema, table, ddlType string) {
		testutil.MustExec(t, indexDB, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
			VALUES (NOW(), ?, ?, ?, ?, ?, 'x')`, file, pos, schema, table, ddlType)
	}
	ins("binlog.000001", 100, "shop", "items", "ALTER TABLE")
	ins("binlog.000001", 100, "shop", "other", "ALTER TABLE")
	ins("binlog.000001", 100, "else", "items", "ALTER TABLE")
	ins("binlog.000001", 200, "shop", "items", "ALTER TABLE")
	ins("binlog.000002", 100, "shop", "items", "ALTER TABLE")
	ins("binlog.000001", 100, "shop", "items", "TRUNCATE TABLE")
	// The same statement recorded twice (read again after a restart).
	ins("binlog.000001", 100, "shop", "items", "ALTER TABLE")
	ev := parser.Event{BinlogFile: "binlog.000001", EndPos: 100, DDLType: parser.DDLAlterTable, Schema: "shop", Table: "items"}
	if err := indexer.RecordTableDefinition(indexDB, ev, "shop", "items", "CREATE TABLE `items` (...)", "binlog.000001", 150); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := indexDB.QueryRow(`SELECT COUNT(*) FROM schema_changes WHERE table_definition IS NOT NULL`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("%d rows written (err %v), want the statement's 2", n, err)
	}
	// The same values again change nothing and are not an error.
	if err := indexer.RecordTableDefinition(indexDB, ev, "shop", "items", "CREATE TABLE `items` (...)", "binlog.000001", 150); err != nil {
		t.Fatalf("the same values again: %v", err)
	}
	if err := indexer.RecordTableDefinition(indexDB, ev, "shop", "missing", "x", "binlog.000001", 150); err == nil || !strings.Contains(err.Error(), "no schema_changes row") {
		t.Fatalf("no row: %v", err)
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

// The connection the read bounded is never handed back: the pool's next
// session has the server's own lock_wait_timeout.
func TestIntegrationReadTableDefinitionDiscardsItsConnection_3757(t *testing.T) {
	sourceDB, sourceName := testutil.CreateTestDB(t)
	sourceDB.SetMaxOpenConns(1)
	testutil.MustExec(t, sourceDB, `CREATE TABLE items (id INT PRIMARY KEY)`)
	var before int
	if err := sourceDB.QueryRow(`SELECT @@SESSION.lock_wait_timeout`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if before == 10 {
		t.Skip("the server's own lock_wait_timeout is 10: the check cannot tell")
	}
	if _, skip, err := readTableDefinition(context.Background(), sourceDB, sourceName, "items"); err != nil || skip != "" {
		t.Fatalf("read: %q, %v", skip, err)
	}
	var after int
	if err := sourceDB.QueryRow(`SELECT @@SESSION.lock_wait_timeout`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if after != before {
		t.Fatalf("the pool's session has lock_wait_timeout %d after the read, %d before", after, before)
	}
}
