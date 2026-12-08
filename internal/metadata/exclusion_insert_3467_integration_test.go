//go:build integration

package metadata

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3467 on a plain MySQL: the INSERT the snapshot writes an exclusion with.
// A reason naming a 64-character column and a long type does not fit
// snapshot_exclusions.reason; written as it is, ERROR 1406 fails the whole
// snapshot (and the DDL hook with it). And on an index whose reason column
// is not utf8mb4, a name it cannot hold fails with ERROR 1366: the row is
// written again with "?" in its place.
func TestInsertSnapshotExclusion_3467(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.MustExec(t, db, "SET SESSION sql_mode = 'STRICT_ALL_TABLES'")
	testutil.MustExec(t, db, DDLSnapshotExclusions)
	ctx := context.Background()
	long := ExtensionTypeReason([]ExtensionColumn{{Name: strings.Repeat("c", 64), Type: "vsql_network_address.INET"}})
	if utf8.RuneCountInString(long) <= snapshotExclusionReasonMax {
		t.Fatalf("fixture: %q fits; the test needs a reason that does not", long)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_ALL_TABLES'"); err != nil {
		t.Fatal(err)
	}
	if err := insertSnapshotExclusion(conn, 1, snapshotExclusion{schema: "s", table: "long", reason: long}, true); err != nil {
		t.Fatalf("a long reason must be cut to fit, not fail the snapshot: %v", err)
	}
	var got string
	if err := db.QueryRow("SELECT reason FROM snapshot_exclusions WHERE table_name = 'long'").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if !IsExtensionTypeReason(got) || utf8.RuneCountInString(got) > snapshotExclusionReasonMax {
		t.Errorf("stored reason %q", got)
	}

	// An index whose reason column is latin1 (its database default).
	testutil.MustExec(t, db, "ALTER TABLE snapshot_exclusions MODIFY reason VARCHAR(64) CHARACTER SET latin1 NOT NULL")
	reason := ExtensionTypeReason([]ExtensionColumn{{Name: "uuid_日本", Type: "vsql_uuid.uuid"}})
	if err := insertSnapshotExclusion(conn, 1, snapshotExclusion{schema: "s", table: "cjk", reason: reason}, true); err != nil {
		t.Fatalf("a name the column cannot hold must not fail the snapshot: %v", err)
	}
	if err := db.QueryRow("SELECT reason FROM snapshot_exclusions WHERE table_name = 'cjk'").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "extension type: column uuid_?? is vsql_uuid.uuid" {
		t.Errorf("stored reason %q", got)
	}
}
