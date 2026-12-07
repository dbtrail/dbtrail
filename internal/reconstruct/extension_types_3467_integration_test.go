//go:build integration

package reconstruct

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3467: a single-row reconstruct (CLI, web, MCP, the shim) refuses a table
// with a column of an extension type, whether the newest snapshot still holds
// the column (written before the fix) or records the table as left out, and
// lets every other table through.
func TestCheckExtensionTypes_3467(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	ctx := context.Background()

	// No snapshot at all: nothing records such a column.
	if err := CheckExtensionTypes(ctx, db, "shop", "items"); err != nil {
		t.Fatalf("empty index: %v", err)
	}

	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "items", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "items", "ip", 2, "", "vsql_network_address.INET", "YES")
	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "orders", "id", 1, "PRI", "int", "NO")
	check := func(step, table string, refused bool) {
		t.Helper()
		err := CheckExtensionTypes(ctx, db, "shop", table)
		switch {
		case refused && (!errors.Is(err, ErrExtensionType) || !strings.Contains(err.Error(), "the row is not reconstructed")):
			t.Errorf("%s: %s = %v, want the extension-type refusal", step, table, err)
		case !refused && err != nil:
			t.Errorf("%s: %s = %v, want no refusal", step, table, err)
		}
	}
	check("legacy snapshot", "items", true)
	check("legacy snapshot", "orders", false)

	testutil.InsertSnapshot(t, db, 2, "2026-12-07 11:00:00", "shop", "orders", "id", 1, "PRI", "int", "NO")
	testutil.MustExec(t, db, metadata.DDLSnapshotExclusions)
	testutil.MustExec(t, db, "INSERT INTO snapshot_exclusions (snapshot_id, schema_name, table_name, reason) VALUES (2, 'shop', 'items', 'extension type: column ip is vsql_network_address.INET')")
	check("left out", "items", true)
	check("left out", "orders", false)
}
