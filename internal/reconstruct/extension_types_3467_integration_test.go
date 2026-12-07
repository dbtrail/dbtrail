//go:build integration

package reconstruct

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3467: the check every surface runs on the rows it read. It refuses rows
// captured under a snapshot that held a column of an extension type, while
// the newest snapshot still holds it and after the column was dropped; it
// lets every other table, rows captured after the drop, and rows with no
// schema version through, and reads nothing when there is no version.
func TestCheckExtensionTypeRows_3467(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	ctx := context.Background()
	row := func(table string, version uint32) []query.ResultRow {
		return []query.ResultRow{{SchemaName: "shop", TableName: table, SchemaVersion: version}}
	}
	check := func(step, table string, rows []query.ResultRow, refused bool) {
		t.Helper()
		err := CheckExtensionTypeRows(ctx, db, "shop", table, rows, "the row is not reconstructed")
		switch {
		case refused && (!errors.Is(err, ErrExtensionType) || !strings.Contains(err.Error(), "the row is not reconstructed")):
			t.Errorf("%s: %s = %v, want the extension-type refusal", step, table, err)
		case !refused && err != nil:
			t.Errorf("%s: %s = %v, want no refusal", step, table, err)
		}
	}

	// No snapshot at all: nothing records such a column.
	check("empty index", "items", nil, false)

	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "items", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "items", "ip", 2, "", "vsql_network_address.INET", "YES")
	testutil.InsertSnapshot(t, db, 1, "2026-12-07 10:00:00", "shop", "orders", "id", 1, "PRI", "int", "NO")
	check("legacy snapshot, no rows", "items", nil, false)
	check("legacy snapshot", "items", row("items", 1), true)
	check("legacy snapshot", "orders", row("orders", 1), false)

	testutil.InsertSnapshot(t, db, 2, "2026-12-07 11:00:00", "shop", "orders", "id", 1, "PRI", "int", "NO")
	testutil.MustExec(t, db, metadata.DDLSnapshotExclusions)
	testutil.MustExec(t, db, "INSERT INTO snapshot_exclusions (snapshot_id, schema_name, table_name, reason) VALUES (2, 'shop', 'items', 'extension type: column ip is vsql_network_address.INET')")
	check("left out, a row from before", "items", row("items", 1), true)
	check("left out", "orders", row("orders", 2), false)

	// The column dropped: the newest snapshot holds a clean table.
	testutil.InsertSnapshot(t, db, 3, "2026-12-07 12:00:00", "shop", "items", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 3, "2026-12-07 12:00:00", "shop", "orders", "id", 1, "PRI", "int", "NO")
	check("dropped, a row from before", "items", append(row("items", 3), row("items", 1)...), true)
	check("dropped, rows after", "items", row("items", 3), false)
	check("dropped, no version recorded", "items", row("items", 0), false)
}
