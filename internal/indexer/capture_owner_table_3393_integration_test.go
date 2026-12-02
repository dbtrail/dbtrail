//go:build integration

package indexer

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// An index account without CREATE starts capture once capture_owner exists
// (#3393): MySQL refuses CREATE TABLE IF NOT EXISTS for such an account even
// when the table is there (Error 1142), so the claim must not send it then.
func TestIntegrationEnsureCaptureOwnerTable_noCreatePrivilege(t *testing.T) {
	root, name := testutil.CreateTestDB(t)
	ctx := context.Background()
	if err := EnsureCaptureOwnerTable(ctx, root); err != nil {
		t.Fatalf("create with root: %v", err)
	}
	user := fmt.Sprintf("mysqlfence_nc_%d", time.Now().UnixNano()%1_000_000_000)
	testutil.MustExec(t, root, fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY 'nc-pw-1'", user))
	t.Cleanup(func() { root.Exec(fmt.Sprintf("DROP USER IF EXISTS '%s'@'%%'", user)) })
	testutil.MustExec(t, root, fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE ON `%s`.* TO '%s'@'%%'", name, user))
	cfg, err := drivermysql.ParseDSN(testutil.IntegrationDSN(name))
	if err != nil {
		t.Fatal(err)
	}
	cfg.User, cfg.Passwd = user, "nc-pw-1"
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := EnsureCaptureOwnerTable(ctx, db); err != nil {
		t.Fatalf("an account without CREATE could not start capture on an index that has capture_owner: %v", err)
	}
	// The claim itself only needs to write the row.
	if _, err := db.Exec(`INSERT INTO capture_owner (id, owner, claimed_at) VALUES (1, REPEAT('a', 32), UTC_TIMESTAMP(6))
		ON DUPLICATE KEY UPDATE owner = VALUES(owner)`); err != nil {
		t.Fatalf("claim without CREATE: %v", err)
	}
}
