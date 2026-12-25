//go:build integration

package metadata

import (
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3780: a capture started with a list of schemas wider than the one its
// latest snapshot was taken with takes a new snapshot first, once.

func ensureID(t *testing.T, indexDB, sourceDB *sql.DB, schemas []string) *Resolver {
	t.Helper()
	r, err := EnsureResolver(indexDB, sourceDB, schemas)
	if err != nil {
		t.Fatalf("EnsureResolver(%q): %v", schemas, err)
	}
	return r
}

func runWidenedList(t *testing.T, sourceDB *sql.DB, a, b string) {
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, sourceDB, "CREATE TABLE `"+a+"`.items (id INT PRIMARY KEY)")
	testutil.MustExec(t, sourceDB, "CREATE TABLE `"+b+"`.items (id INT PRIMARY KEY)")

	first := ensureID(t, indexDB, sourceDB, []string{a})
	if _, err := first.Resolve(b, "items"); err == nil {
		t.Fatal("the first snapshot holds a schema it was not asked for")
	}
	// The list widened: a new snapshot that holds b.
	wide := ensureID(t, indexDB, sourceDB, []string{a, b})
	if wide.SnapshotID() == first.SnapshotID() {
		t.Fatalf("a start with %s added kept snapshot %d", b, first.SnapshotID())
	}
	if _, err := wide.Resolve(b, "items"); err != nil {
		t.Errorf("the new snapshot does not hold %s.items: %v", b, err)
	}
	// Started again with the same list, or a narrower one, or b twice:
	// no new snapshot.
	for _, list := range [][]string{{a, b}, {a}, {b, a, b}} {
		if got := ensureID(t, indexDB, sourceDB, list).SnapshotID(); got != wide.SnapshotID() {
			t.Errorf("a start over %q took snapshot %d after %d", list, got, wide.SnapshotID())
		}
	}
}

func TestEnsureResolverWidenedListMySQL_3780(t *testing.T) {
	sourceDB, a := testutil.CreateTestDB(t)
	_, b := testutil.CreateTestDB(t)
	runWidenedList(t, sourceDB, a, b)
}

func TestEnsureResolverWidenedListMariaDB_3780(t *testing.T) {
	testutil.SkipIfNoMariaDB(t)
	sourceDB, a := testutil.CreateTestMariaDB(t)
	_, b := testutil.CreateTestMariaDB(t)
	runWidenedList(t, sourceDB, a, b)
}

func TestEnsureResolverScopeEdges_3780(t *testing.T) {
	sourceDB, a := testutil.CreateTestDB(t)
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, sourceDB, "CREATE TABLE `"+a+"`.items (id INT PRIMARY KEY)")
	n := time.Now().UnixNano() % 1e9
	upper, lower := fmt.Sprintf("Shop_%d", n), fmt.Sprintf("shop_%d", n)
	nopk, odd := fmt.Sprintf("nopk_%d", n), fmt.Sprintf("o'b sh`op_%d", n)
	q := func(s string) string { return "`" + s + "`" }
	var lctn int
	if err := sourceDB.QueryRow("SELECT @@lower_case_table_names").Scan(&lctn); err != nil {
		t.Fatal(err)
	}
	if lctn != 0 {
		t.Skip("two schemas whose names differ only in case need lower_case_table_names=0")
	}
	for _, s := range []string{upper, lower, nopk} {
		testutil.MustExec(t, sourceDB, "CREATE DATABASE "+q(s))
		t.Cleanup(func() { _, _ = sourceDB.Exec("DROP DATABASE IF EXISTS " + q(s)) })
	}
	testutil.MustExec(t, sourceDB, "CREATE DATABASE `o'b sh``op_"+fmt.Sprint(n)+"`")
	t.Cleanup(func() { _, _ = sourceDB.Exec("DROP DATABASE IF EXISTS `o'b sh``op_" + fmt.Sprint(n) + "`") })
	testutil.MustExec(t, sourceDB, "CREATE TABLE "+q(upper)+".items (id INT PRIMARY KEY)")
	testutil.MustExec(t, sourceDB, "CREATE TABLE "+q(lower)+".items (id INT PRIMARY KEY)")
	testutil.MustExec(t, sourceDB, "CREATE TABLE "+q(nopk)+".logs (v INT)")
	testutil.MustExec(t, sourceDB, "CREATE TABLE `o'b sh``op_"+fmt.Sprint(n)+"`.items (id INT PRIMARY KEY)")

	base := ensureID(t, indexDB, sourceDB, []string{a}).SnapshotID()

	// A schema that does not exist, or has no table: nothing to snapshot.
	nosuch := fmt.Sprintf("nosuch_%d", n)
	if got := ensureID(t, indexDB, sourceDB, []string{a, nosuch}).SnapshotID(); got != base {
		t.Errorf("a start naming a schema that does not exist took snapshot %d after %d", got, base)
	}

	// Only a table without a primary key: added to the snapshot as left out,
	// so the next start does not ask again.
	onlyLeftOut := ensureID(t, indexDB, sourceDB, []string{nopk})
	if _, ok := onlyLeftOut.ExclusionReason(nopk, "logs"); !ok || onlyLeftOut.SnapshotID() == base {
		t.Errorf("snapshot %d after %d does not record %s.logs as left out", onlyLeftOut.SnapshotID(), base, nopk)
	}
	if _, err := onlyLeftOut.Resolve(a, "items"); err != nil {
		t.Errorf("the snapshot lost %s.items: %v", a, err)
	}
	base = onlyLeftOut.SnapshotID()
	if got := ensureID(t, indexDB, sourceDB, []string{nopk}).SnapshotID(); got != base {
		t.Errorf("a second start took snapshot %d after %d", got, base)
	}

	// Two schemas whose names differ only in case, one with a backtick, and
	// one whose only table is left out: one new snapshot, then none.
	list := []string{a, upper, lower, odd, nopk}
	wide := ensureID(t, indexDB, sourceDB, list)
	if wide.SnapshotID() == base {
		t.Fatal("no new snapshot for the widened list")
	}
	for _, s := range []string{lower, odd} {
		if _, err := wide.Resolve(s, "items"); err != nil {
			t.Errorf("%s.items: %v", s, err)
		}
	}
	if _, ok := wide.ExclusionReason(nopk, "logs"); !ok {
		t.Errorf("%s.logs is not recorded as left out", nopk)
	}
	for range 2 {
		if got := ensureID(t, indexDB, sourceDB, list).SnapshotID(); got != wide.SnapshotID() {
			t.Errorf("a start over the same list took snapshot %d after %d (lower_case_table_names=%d)", got, wide.SnapshotID(), lctn)
		}
	}

	// An index older than snapshot_exclusions: read as nothing left out.
	testutil.MustExec(t, indexDB, "DROP TABLE snapshot_exclusions")
	missing, err := snapshotMissesSchemas(t.Context(), indexDB, sourceDB, wide.SnapshotID(), list)
	if err != nil || !slices.Equal(missing, []string{nopk}) {
		t.Errorf("without snapshot_exclusions: missing %q, %v; want %s", missing, err, nopk)
	}

	// A source that cannot be asked: the start goes on with the snapshot.
	closed, err := sql.Open("mysql", testutil.BaseDSN()+"/")
	if err != nil {
		t.Fatal(err)
	}
	closed.Close()
	if got := snapshotForScope(indexDB, closed, wide.SnapshotID(), list); got != wide.SnapshotID() {
		t.Errorf("a check that failed changed the snapshot to %d", got)
	}
}

// columnsOf are the column names of schema.table in r, in order.
func columnsOf(t *testing.T, r *Resolver, schema, table string) []string {
	t.Helper()
	tm, err := r.Resolve(schema, table)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, c := range tm.Columns {
		out = append(out, c.Name)
	}
	return out
}

// A schema added while capture was stopped, after the tables of the schemas it
// had were altered: the capture resumes from before the ALTER, so the snapshot
// it starts on must describe those tables as they were (review of #3781).
func runAddedSchemaKeepsOldTables(t *testing.T, sourceDB *sql.DB, a, b string, first, wide []string) {
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	q := func(s string) string { return "`" + s + "`" }
	testutil.MustExec(t, sourceDB, "CREATE TABLE "+q(a)+".customers (id INT PRIMARY KEY)")
	testutil.MustExec(t, sourceDB, "CREATE TABLE "+q(a)+".orders (id INT PRIMARY KEY, name VARCHAR(20), customer INT, CONSTRAINT fk_c FOREIGN KEY (customer) REFERENCES "+q(a)+".customers (id) ON DELETE CASCADE)")
	testutil.MustExec(t, sourceDB, "CREATE TABLE "+q(a)+".logs (v INT)")
	before := ensureID(t, indexDB, sourceDB, first)
	// Taken some time ago.
	testutil.MustExec(t, indexDB, "UPDATE schema_snapshots SET snapshot_time = snapshot_time - INTERVAL 1 HOUR")
	before, err := NewResolver(indexDB, before.SnapshotID())
	if err != nil {
		t.Fatal(err)
	}

	// While stopped: a column added, one renamed, a foreign key dropped.
	testutil.MustExec(t, sourceDB, "ALTER TABLE "+q(a)+".customers ADD COLUMN extra INT FIRST")
	testutil.MustExec(t, sourceDB, "ALTER TABLE "+q(a)+".orders CHANGE name title VARCHAR(20)")
	testutil.MustExec(t, sourceDB, "ALTER TABLE "+q(a)+".orders DROP FOREIGN KEY fk_c")
	testutil.MustExec(t, sourceDB, "CREATE TABLE "+q(b)+".items (id INT PRIMARY KEY, v INT)")
	testutil.MustExec(t, sourceDB, "CREATE TABLE "+q(b)+".notes (v INT)")

	after := ensureID(t, indexDB, sourceDB, wide)
	if after.SnapshotID() == before.SnapshotID() {
		t.Fatalf("a start over %q kept snapshot %d", wide, before.SnapshotID())
	}
	for table, want := range map[string][]string{"customers": {"id"}, "orders": {"id", "name", "customer"}} {
		if got := columnsOf(t, after, a, table); !slices.Equal(got, want) {
			t.Errorf("%s.%s has columns %q in the new snapshot, want them as they were: %q", a, table, got, want)
		}
		if got := after.SnapshotTimeOf(a, table); !got.Equal(before.SnapshotTime()) {
			t.Errorf("%s.%s was read at %s, want %s", a, table, got, before.SnapshotTime())
		}
	}
	if got := columnsOf(t, after, b, "items"); !slices.Equal(got, []string{"id", "v"}) {
		t.Errorf("%s.items has columns %q", b, got)
	}
	if got := after.SnapshotTimeOf(b, "items"); !got.After(before.SnapshotTime().Add(30 * time.Minute)) {
		t.Errorf("%s.items was read at %s, not now", b, got)
	}
	for schema, table := range map[string]string{a: "logs", b: "notes"} {
		if _, ok := after.ExclusionReason(schema, table); !ok {
			t.Errorf("%s.%s is not recorded as left out", schema, table)
		}
	}
	var fks int
	if err := indexDB.QueryRow("SELECT COUNT(*) FROM fk_constraints WHERE snapshot_id = ? AND constraint_name = 'fk_c' AND delete_rule = 'CASCADE'", after.SnapshotID()).Scan(&fks); err != nil || fks != 1 {
		t.Errorf("the foreign key of the snapshot before is there %d times, want 1 (%v)", fks, err)
	}
	if got := ensureID(t, indexDB, sourceDB, wide).SnapshotID(); got != after.SnapshotID() {
		t.Errorf("a second start took snapshot %d after %d", got, after.SnapshotID())
	}
	if missing, err := SchemasNotInSnapshot(t.Context(), indexDB, sourceDB, []string{a, b}); err != nil || len(missing) > 0 {
		t.Errorf("SchemasNotInSnapshot = %q, %v", missing, err)
	}
}

func TestEnsureResolverAddedSchemaKeepsOldTablesMySQL_3780(t *testing.T) {
	sourceDB, a := testutil.CreateTestDB(t)
	_, b := testutil.CreateTestDB(t)
	runAddedSchemaKeepsOldTables(t, sourceDB, a, b, []string{a}, []string{a, b})
}

func TestEnsureResolverAddedSchemaKeepsOldTablesMariaDB_3780(t *testing.T) {
	testutil.SkipIfNoMariaDB(t)
	sourceDB, a := testutil.CreateTestMariaDB(t)
	_, b := testutil.CreateTestMariaDB(t)
	runAddedSchemaKeepsOldTables(t, sourceDB, a, b, []string{a}, []string{a, b})
}

// An empty list records every schema the user can read: one created while
// stopped is added the same way. The user reads only this test's two, so the
// schemas of other tests on the same server do not count.
func TestEnsureResolverEmptyListKeepsOldTables_3780(t *testing.T) {
	admin, a := testutil.CreateTestDB(t)
	_, b := testutil.CreateTestDB(t)
	user := fmt.Sprintf("scope3780_%d", time.Now().UnixNano()%1e9)
	testutil.MustExec(t, admin, "CREATE USER '"+user+"'@'%' IDENTIFIED BY 'Scope3780-pass'")
	t.Cleanup(func() { _, _ = admin.Exec("DROP USER IF EXISTS '" + user + "'@'%'") })
	for _, s := range []string{a, b} {
		testutil.MustExec(t, admin, "GRANT ALL ON `"+s+"`.* TO '"+user+"'@'%'")
	}
	dsn := testutil.BaseDSN()
	sourceDB, err := sql.Open("mysql", user+":Scope3780-pass"+dsn[strings.LastIndex(dsn, "@"):]+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer sourceDB.Close()
	runAddedSchemaKeepsOldTables(t, sourceDB, a, b, nil, nil)
}

// A schema of which the user sees a table and none of its columns: named as
// missing, and no snapshot is taken for it on any start.
func TestEnsureResolverTableWithoutColumns_3780(t *testing.T) {
	admin, a := testutil.CreateTestDB(t)
	_, b := testutil.CreateTestDB(t)
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, admin, "CREATE TABLE `"+a+"`.items (id INT PRIMARY KEY)")
	testutil.MustExec(t, admin, "CREATE TABLE `"+b+"`.items (id INT PRIMARY KEY)")
	user := fmt.Sprintf("nocol3780_%d", time.Now().UnixNano()%1e9)
	testutil.MustExec(t, admin, "CREATE USER '"+user+"'@'%' IDENTIFIED BY 'Scope3780-pass'")
	t.Cleanup(func() { _, _ = admin.Exec("DROP USER IF EXISTS '" + user + "'@'%'") })
	testutil.MustExec(t, admin, "GRANT SELECT ON `"+a+"`.* TO '"+user+"'@'%'")
	testutil.MustExec(t, admin, "GRANT DROP ON `"+b+"`.* TO '"+user+"'@'%'")
	dsn := testutil.BaseDSN()
	sourceDB, err := sql.Open("mysql", user+":Scope3780-pass"+dsn[strings.LastIndex(dsn, "@"):]+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer sourceDB.Close()
	first := ensureID(t, indexDB, sourceDB, []string{a}).SnapshotID()
	missing, err := snapshotMissesSchemas(t.Context(), indexDB, sourceDB, first, []string{a, b})
	if err != nil || !slices.Equal(missing, []string{b}) {
		t.Fatalf("missing = %q, %v; want %s", missing, err, b)
	}
	for range 2 {
		if got := ensureID(t, indexDB, sourceDB, []string{a, b}).SnapshotID(); got != first {
			t.Errorf("a start took snapshot %d after %d for a schema whose columns the user cannot see", got, first)
		}
	}
}
