//go:build integration

package metadata

import (
	"database/sql"
	"fmt"
	"slices"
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

	// Only a table without a primary key: the snapshot cannot be taken over
	// it alone, and the start goes on with the one there is.
	if got := ensureID(t, indexDB, sourceDB, []string{nopk}).SnapshotID(); got != base {
		t.Errorf("a snapshot that cannot be taken: started on %d, want %d", got, base)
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
	missing, err := snapshotMissesSchemas(indexDB, sourceDB, wide.SnapshotID(), list)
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
