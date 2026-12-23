//go:build integration

package consoleapp

import (
	"context"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// readMySQLShapeLook against a real index: what it reads from stream_state
// and schema_changes, and that the rule acts on what it read (#3750).
func TestIntegrationReadMySQLShapeLook_3750(t *testing.T) {
	db, name := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	dsn := testutil.IntegrationDSN(name)
	ctx := context.Background()

	// No capture on record: not looked at.
	if _, ok, err := readMySQLShapeLook(ctx, dsn, 0, true); err != nil || ok {
		t.Fatalf("empty stream_state: ok=%v err=%v, want not ok", ok, err)
	}
	// A MariaDB capture: not looked at either.
	testutil.MustExec(t, db, `INSERT INTO stream_state (id, mode, binlog_file, binlog_position, flavor, last_checkpoint, server_id)
		VALUES (1, 'position', 'binlog.000003', 900, 'mariadb', NOW(), 1)`)
	if _, ok, err := readMySQLShapeLook(ctx, dsn, 0, true); err != nil || ok {
		t.Fatalf("mariadb capture: ok=%v err=%v, want not ok", ok, err)
	}
	testutil.MustExec(t, db, `UPDATE stream_state SET flavor = 'mysql' WHERE id = 1`)

	ins := func(pos int, ddlType, q string) {
		testutil.MustExec(t, db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
			VALUES (NOW(), 'binlog.000003', ?, 'shop', 'orders', ?, ?)`, pos, ddlType, q)
	}
	ins(200, "ALTER TABLE", "ALTER TABLE orders DROP COLUMN note")

	l, ok, err := readMySQLShapeLook(ctx, dsn, 0, true)
	if err != nil || !ok {
		t.Fatalf("first look: ok=%v err=%v", ok, err)
	}
	if l.maxID != 1 || len(l.rows) != 0 || l.captured != (query.BinlogPos{File: "binlog.000003", Pos: 900}) {
		t.Fatalf("first look read %+v, want max id 1, no rows, capture at binlog.000003:900", l)
	}

	ins(500, "ALTER TABLE", "ALTER TABLE orders\n  ADD COLUMN flag2 TINYINT NULL")
	ins(950, "ALTER TABLE", "ALTER TABLE orders ADD COLUMN later INT NULL")
	l, ok, err = readMySQLShapeLook(ctx, dsn, 1, false)
	if err != nil || !ok {
		t.Fatalf("second look: ok=%v err=%v", ok, err)
	}
	if l.maxID != 3 || len(l.rows) != 2 || l.rows[0].id != 2 || l.rows[0].pos.Pos != 500 ||
		l.rows[0].schema != "shop" || !strings.Contains(l.rows[0].query, "flag2") {
		t.Fatalf("second look read %+v", l)
	}
	// The ADD at 500 is passed, the one at 950 is not: an update now, and
	// the mark stays before the pending one.
	if due, next := mysqlShapeDue(1, l.rows, l.captured); !due || next != 2 {
		t.Fatalf("due=%v next=%d, want an update and the mark at 2", due, next)
	}
}
