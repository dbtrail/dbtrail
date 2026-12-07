//go:build integration

package metadata

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"
	"unicode/utf8"

	_ "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3467 against a real VillageSQL server with the vsql_uuid, vsql_complex and
// vsql_network_address extensions installed. Skipped unless
// BINTRAIL_TEST_VILLAGESQL_DSN points at one (root-capable, no database in
// the DSN); a stock MySQL cannot make a column of an extension type.
func villageSQLSource(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("BINTRAIL_TEST_VILLAGESQL_DSN")
	if dsn == "" {
		t.Skip("BINTRAIL_TEST_VILLAGESQL_DSN not set: needs a VillageSQL server with vsql_uuid, vsql_complex and vsql_network_address")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	for _, ext := range []string{"vsql_uuid", "vsql_complex", "vsql_network_address"} {
		// An error here is most often "already installed"; a missing
		// extension shows up as the CREATE TABLE below failing on its type.
		if _, err := db.Exec("INSTALL EXTENSION " + ext); err != nil {
			t.Logf("INSTALL EXTENSION %s: %v", ext, err)
		}
	}
	return db
}

func TestIntegrationVillageSQLExtensionTypes_3467(t *testing.T) {
	src := villageSQLSource(t)
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)

	const schema = "vsql3467"
	testutil.MustExec(t, src, "DROP DATABASE IF EXISTS "+schema)
	testutil.MustExec(t, src, "CREATE DATABASE "+schema)
	t.Cleanup(func() { src.Exec("DROP DATABASE IF EXISTS " + schema) })
	longCol := strings.Repeat("c", 64)
	for _, ddl := range []string{
		// Written with the bare names, as an operator writes them.
		"CREATE TABLE " + schema + ".items (id INT PRIMARY KEY, u UUID, c COMPLEX, ip INET, note VARCHAR(20))",
		"CREATE TABLE " + schema + ".ukeys (k vsql_uuid.uuid PRIMARY KEY, v INT)",
		"CREATE TABLE " + schema + ".orders (id INT PRIMARY KEY, e ENUM('a.b','c'), note VARCHAR(20) DEFAULT 'x.y')",
		// The longest names MySQL allows: the reason must still fit its column.
		"CREATE TABLE " + schema + ".`" + strings.Repeat("t", 64) + "` (id INT PRIMARY KEY, `" + longCol + "` vsql_network_address.INET)",
		"CREATE TABLE " + schema + ".nokey (u UUID, v INT)",
	} {
		testutil.MustExec(t, src, ddl)
	}

	// What doctor and server add read: every column and its type, base tables only.
	scope, err := SnapshotTables(src, []string{schema})
	if err != nil {
		t.Fatal(err)
	}
	if scope.Capturable != 1 {
		t.Errorf("capturable = %d, want 1 (orders)", scope.Capturable)
	}
	refused := map[string]RefusedTable{}
	for _, rt := range scope.Refused {
		refused[rt.Table] = rt
	}
	if got := DescribeExtensionColumns(refused["items"].ExtensionColumns); got != "u vsql_uuid.uuid, c vsql_complex.COMPLEX, ip vsql_network_address.INET" {
		t.Errorf("items extension columns = %q (the bare names are stored qualified, measured)", got)
	}
	if rt := refused["nokey"]; !rt.NoPrimaryKey || len(rt.ExtensionColumns) != 1 {
		t.Errorf("nokey = %+v, want both reasons", rt)
	}

	// The first snapshot leaves them out and keeps orders.
	stats, err := TakeCaptureSnapshot(src, indexDB, []string{schema})
	if err != nil {
		t.Fatalf("first snapshot: %v", err)
	}
	if stats.TableCount != 1 {
		t.Errorf("tables in the snapshot = %d, want 1", stats.TableCount)
	}
	got := exclusionsOf(t, indexDB, stats.SnapshotID)
	for table, want := range map[string]string{
		"items": "extension type: column u is vsql_uuid.uuid, and 2 more columns",
		"ukeys": "extension type: column k is vsql_uuid.uuid",
		"nokey": "no primary key; extension type: column u is vsql_uuid.uuid",
	} {
		if got[schema+"."+table] != want {
			t.Errorf("recorded reason for %s = %q, want %q", table, got[schema+"."+table], want)
		}
	}
	long := got[schema+"."+strings.Repeat("t", 64)]
	if utf8.RuneCountInString(long) > snapshotExclusionReasonMax || !IsExtensionTypeReason(long) {
		t.Errorf("long-named table's reason = %q", long)
	}
	for _, e := range stats.Excluded {
		t.Logf("excluded: %s.%s: %s", e.Schema, e.Table, e.Reason)
	}

	r, err := NewResolver(indexDB, stats.SnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Resolve(schema, "ukeys"); err == nil || !strings.Contains(err.Error(), "column k is vsql_uuid.uuid") {
		t.Errorf("Resolve(ukeys) = %v", err)
	}
	if reason, err := ExtensionTypeRefusal(context.Background(), indexDB, schema, "items"); err != nil || !IsExtensionTypeReason(reason) {
		t.Errorf("ExtensionTypeRefusal(items) = %q, %v", reason, err)
	}
	if reason, err := ExtensionTypeRefusal(context.Background(), indexDB, schema, "orders"); err != nil || reason != "" {
		t.Errorf("ExtensionTypeRefusal(orders) = %q, %v; want nothing", reason, err)
	}

	// An ALTER that adds one, written bare: the next snapshot (the DDL hook's)
	// leaves orders out from then on, and nothing else changes.
	testutil.MustExec(t, src, "ALTER TABLE "+schema+".orders ADD COLUMN x UUID")
	_, err = TakeSnapshotExcludingInvalid(src, indexDB, []string{schema})
	if err == nil {
		t.Fatal("with every table left out the DDL hook's snapshot must refuse, not write an empty one")
	}
	if !strings.Contains(err.Error(), "orders (x vsql_uuid.uuid)") {
		t.Errorf("refusal = %v, want it to name orders' new column and type", err)
	}
	t.Logf("all left out: %v", err)
	testutil.MustExec(t, src, "CREATE TABLE "+schema+".plain (id INT PRIMARY KEY)")
	stats2, err := TakeSnapshotExcludingInvalid(src, indexDB, []string{schema})
	if err != nil {
		t.Fatalf("snapshot after ALTER: %v", err)
	}
	if got := exclusionsOf(t, indexDB, stats2.SnapshotID)[schema+".orders"]; got != "extension type: column x is vsql_uuid.uuid" {
		t.Errorf("orders after ADD COLUMN x UUID = %q", got)
	}

	// And the ALTER that drops it brings orders back.
	testutil.MustExec(t, src, "ALTER TABLE "+schema+".orders DROP COLUMN x")
	stats3, err := TakeSnapshotExcludingInvalid(src, indexDB, []string{schema})
	if err != nil {
		t.Fatalf("snapshot after DROP COLUMN: %v", err)
	}
	if _, left := exclusionsOf(t, indexDB, stats3.SnapshotID)[schema+".orders"]; left {
		t.Error("orders is still left out after its extension column was dropped")
	}
	r3, err := NewResolver(indexDB, stats3.SnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r3.Resolve(schema, "orders"); err != nil {
		t.Errorf("orders after DROP COLUMN: %v", err)
	}
}
