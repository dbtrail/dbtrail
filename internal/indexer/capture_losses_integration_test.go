//go:build integration

package indexer

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// An index an older build created grows capture_losses on the next startup,
// empty: a loss stamped before it existed lives only in stream_state, and the
// readers keep reading that register.
func TestEnsureSchema_addsCaptureLossesToALegacyIndex(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	ctx := context.Background()
	if err := CreateIndexTables(ctx, db, 2, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if _, err := db.ExecContext(ctx, "DROP TABLE capture_losses"); err != nil {
		t.Fatalf("drop capture_losses to simulate a legacy index: %v", err)
	}
	if err := EnsureSchema(db); err != nil {
		t.Fatalf("EnsureSchema on a legacy index: %v", err)
	}
	var n int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'capture_losses'
		  AND COLUMN_NAME IN ('lost_from', 'lost_at', 'detected_at', 'detail', 'incident_key')`, dbName).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Fatalf("capture_losses after EnsureSchema has %d of the 5 columns", n)
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM capture_losses").Scan(&n); err != nil || n != 0 {
		t.Fatalf("capture_losses rows = %d (err %v), want an empty table", n, err)
	}
	if err := EnsureSchema(db); err != nil {
		t.Fatalf("EnsureSchema is not idempotent: %v", err)
	}
}

// An account that may read and write the index but not CREATE (a read-only
// console or MCP DSN, which also runs EnsureSchema) must not start failing
// because the table is new: it reads the register alone, as before.
func TestEnsureSchema_captureLossesWithoutCreateIsNotFatal(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	ctx := context.Background()
	if err := CreateIndexTables(ctx, db, 2, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if _, err := db.ExecContext(ctx, "DROP TABLE capture_losses"); err != nil {
		t.Fatal(err)
	}
	// Created lazily elsewhere, and EnsureSchema creates it too: give the
	// account an index that lacks capture_losses only.
	if _, err := db.ExecContext(ctx, metadata.DDLSnapshotExclusions); err != nil {
		t.Fatal(err)
	}
	user := fmt.Sprintf("lossrec_ro_%d", time.Now().UnixNano()%1_000_000_000)
	const pw = "lossrec-ro-pw-1"
	testutil.MustExec(t, db, fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY '%s'", user, pw))
	t.Cleanup(func() { _, _ = db.Exec(fmt.Sprintf("DROP USER IF EXISTS '%s'@'%%'", user)) })
	testutil.MustExec(t, db, fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE ON `%s`.* TO '%s'@'%%'", dbName, user))

	cfg, err := mysql.ParseDSN(testutil.IntegrationDSN(dbName))
	if err != nil {
		t.Fatal(err)
	}
	cfg.User, cfg.Passwd = user, pw
	ro, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if err := EnsureSchema(ro); err != nil {
		t.Fatalf("EnsureSchema without CREATE: %v", err)
	}
}
