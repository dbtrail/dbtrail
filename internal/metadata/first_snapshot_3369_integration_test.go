//go:build integration

package metadata

import (
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3369: the FIRST schema snapshot (EnsureResolver on an empty index, and
// `bintrail snapshot`) leaves out the tables it cannot capture and keeps the
// rest, like every later snapshot. Before it, one table without a primary key
// refused the whole first snapshot, and capture never started for any table.

func exclusionsOf(t *testing.T, indexDB *sql.DB, snapshotID int) map[string]string {
	t.Helper()
	out := map[string]string{}
	rows, err := indexDB.Query("SELECT schema_name, table_name, reason FROM snapshot_exclusions WHERE snapshot_id = ?", snapshotID)
	var me *mysql.MySQLError
	if errors.As(err, &me) && me.Number == 1146 {
		// Created on the first exclusion only: no table, nothing left out.
		return out
	}
	if err != nil {
		t.Fatalf("read snapshot_exclusions: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var s, tb, r string
		if err := rows.Scan(&s, &tb, &r); err != nil {
			t.Fatal(err)
		}
		out[s+"."+tb] = r
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// One key-less table and one MyISAM table among good ones: the first snapshot
// is written, the good tables resolve, the two are recorded as left out with
// their reasons, and SnapshotStats names them with their names kept apart.
func TestEnsureResolver_firstSnapshotLeavesOutWhatItCannotCapture_3369(t *testing.T) {
	sourceDB, src := testutil.CreateTestDB(t)
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, sourceDB, `CREATE TABLE orders (id INT PRIMARY KEY, amount INT)`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(20))`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE audit_log (id INT, msg VARCHAR(50))`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE legacy (id INT PRIMARY KEY) ENGINE=MyISAM`)

	resolver, err := EnsureResolver(indexDB, sourceDB, []string{src})
	if err != nil {
		t.Fatalf("EnsureResolver refused the first snapshot over tables it can leave out: %v", err)
	}
	if resolver.TableCount() != 2 {
		t.Errorf("resolver holds %d tables, want the 2 capturable ones", resolver.TableCount())
	}
	for _, tb := range []string{"orders", "customers"} {
		if _, err := resolver.Resolve(src, tb); err != nil {
			t.Errorf("%s: not in the first snapshot: %v", tb, err)
		}
	}
	for tb, want := range map[string]string{"audit_log": ExclusionReasonNoPrimaryKey, "legacy": ExclusionReasonNotInnoDB} {
		if _, err := resolver.Resolve(src, tb); err == nil {
			t.Errorf("%s: resolved, but it cannot be captured", tb)
		}
		if got, ok := resolver.ExclusionReason(src, tb); !ok || got != want {
			t.Errorf("%s: exclusion reason %q (recorded %v), want %q", tb, got, ok, want)
		}
	}
	got := exclusionsOf(t, indexDB, resolver.SnapshotID())
	want := map[string]string{src + ".audit_log": ExclusionReasonNoPrimaryKey, src + ".legacy": ExclusionReasonNotInnoDB}
	if len(got) != len(want) || got[src+".audit_log"] != want[src+".audit_log"] || got[src+".legacy"] != want[src+".legacy"] {
		t.Errorf("snapshot_exclusions = %v, want %v", got, want)
	}
}

// TakeCaptureSnapshot reports what it left out, structured: the names apart,
// the reason, and the free column for a key, for the command's report.
func TestTakeCaptureSnapshot_reportsWhatItLeftOut_3369(t *testing.T) {
	sourceDB, src := testutil.CreateTestDB(t)
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, sourceDB, `CREATE TABLE orders (id INT PRIMARY KEY)`)
	testutil.MustExec(t, sourceDB, "CREATE TABLE `audit.log` (id INT, msg VARCHAR(50))")

	stats, err := TakeCaptureSnapshot(sourceDB, indexDB, []string{src})
	if err != nil {
		t.Fatalf("TakeCaptureSnapshot: %v", err)
	}
	if len(stats.Excluded) != 1 {
		t.Fatalf("Excluded = %+v, want the one key-less table", stats.Excluded)
	}
	e := stats.Excluded[0]
	if e.Schema != src || e.Table != "audit.log" || e.Reason != ExclusionReasonNoPrimaryKey {
		t.Errorf("Excluded[0] = %+v, want %s / audit.log / %q", e, src, ExclusionReasonNoPrimaryKey)
	}
	if e.PKColumn == "" || e.PKColumn == "id" {
		t.Errorf("PKColumn = %q, want a name the table does not already use", e.PKColumn)
	}
	if !slices.Equal(stats.ExcludedTables, []string{src + ".audit.log"}) {
		t.Errorf("ExcludedTables = %v", stats.ExcludedTables)
	}
	if d := DescribeExcluded(stats.Excluded); d != src+".audit.log (no primary key)" {
		t.Errorf("DescribeExcluded = %q", d)
	}
}

// Every table in scope without a key: nothing to capture is a clear refusal,
// and no snapshot is written, so the next start asks again instead of loading
// an empty one.
func TestEnsureResolver_nothingToCaptureRefuses_3369(t *testing.T) {
	sourceDB, src := testutil.CreateTestDB(t)
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, sourceDB, `CREATE TABLE a (v INT)`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE b (id INT PRIMARY KEY) ENGINE=MyISAM`)

	_, err := EnsureResolver(indexDB, sourceDB, []string{src})
	if err == nil {
		t.Fatal("EnsureResolver started with nothing to capture")
	}
	for _, want := range []string{"no table in scope can be captured", "refusing to write an empty snapshot",
		"tables without a primary key: " + src + ".a", "tables not using InnoDB: " + src + ".b", "bintrail doctor"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal does not say %q:\n%v", want, err)
		}
	}
	t.Logf("refusal: %v", err)
	var id int
	if err := indexDB.QueryRow("SELECT COALESCE(MAX(snapshot_id), 0) FROM schema_snapshots").Scan(&id); err != nil {
		t.Fatal(err)
	}
	if id != 0 {
		t.Errorf("a refused snapshot was written: snapshot_id %d", id)
	}
}

// A key-less table plus a view: the view has columns, so the DDL hook's rule
// (no column left) would write a snapshot holding only the view, and capture
// would start with nothing to capture. The snapshot capture starts from
// counts base tables, and refuses.
func TestTakeCaptureSnapshot_aViewIsNotSomethingToCapture_3369(t *testing.T) {
	sourceDB, src := testutil.CreateTestDB(t)
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, sourceDB, `CREATE TABLE a (v INT)`)
	testutil.MustExec(t, sourceDB, `CREATE VIEW va AS SELECT v FROM a`)

	if _, err := TakeCaptureSnapshot(sourceDB, indexDB, []string{src}); err == nil ||
		!strings.Contains(err.Error(), "no table in scope can be captured") {
		t.Fatalf("TakeCaptureSnapshot over a key-less table and a view: %v, want the nothing-to-capture refusal", err)
	}
	// The DDL hook keeps its older rule on purpose: refusing there stops a
	// capture that is already running.
	if _, err := TakeSnapshotExcludingInvalid(sourceDB, indexDB, []string{src}); err != nil {
		t.Errorf("TakeSnapshotExcludingInvalid changed: %v", err)
	}
}

// A key-less table in a schema OUTSIDE the monitored scope is not looked at:
// not refused, not recorded.
func TestTakeCaptureSnapshot_aTableOutsideTheScopeIsNotLookedAt_3369(t *testing.T) {
	sourceDB, src := testutil.CreateTestDB(t)
	otherDB, other := testutil.CreateTestDB(t)
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, sourceDB, `CREATE TABLE orders (id INT PRIMARY KEY)`)
	testutil.MustExec(t, otherDB, `CREATE TABLE loose (v INT)`)

	stats, err := TakeCaptureSnapshot(sourceDB, indexDB, []string{src})
	if err != nil {
		t.Fatalf("TakeCaptureSnapshot: %v", err)
	}
	if len(stats.Excluded) != 0 || len(exclusionsOf(t, indexDB, stats.SnapshotID)) != 0 {
		t.Errorf("a table in %s, outside the scope, was recorded: %+v", other, stats.Excluded)
	}
	scope, err := SnapshotTables(sourceDB, []string{src})
	if err != nil || len(scope.Refused) != 0 || scope.Capturable != 1 {
		t.Errorf("SnapshotTables = %+v, %v; want nothing refused and 1 capturable", scope, err)
	}
}

// A left-out table that later gets a key is in the next snapshot, and nothing
// is recorded as left out any more. That next snapshot is taken while another
// table still has no key: before #3369 `bintrail snapshot` refused exactly
// that, so the documented fix (add the key, run it again) could not work.
func TestTakeCaptureSnapshot_aTableThatGetsAKeyIsIncluded_3369(t *testing.T) {
	sourceDB, src := testutil.CreateTestDB(t)
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, sourceDB, `CREATE TABLE orders (id INT PRIMARY KEY)`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE audit_log (msg VARCHAR(50))`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE scratch (msg VARCHAR(50))`)

	if _, err := EnsureResolver(indexDB, sourceDB, []string{src}); err != nil {
		t.Fatalf("first snapshot: %v", err)
	}
	testutil.MustExec(t, sourceDB, `ALTER TABLE audit_log ADD COLUMN id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY FIRST`)

	stats, err := TakeCaptureSnapshot(sourceDB, indexDB, []string{src})
	if err != nil {
		t.Fatalf("snapshot after the key was added: %v", err)
	}
	r, err := NewResolver(indexDB, 0)
	if err != nil {
		t.Fatal(err)
	}
	tm, err := r.Resolve(src, "audit_log")
	if err != nil {
		t.Fatalf("audit_log has a key now and is still not in the snapshot: %v", err)
	}
	if pk := tm.PKColumnMetas(); len(pk) != 1 || pk[0].Name != "id" {
		t.Errorf("audit_log key = %+v, want id", pk)
	}
	if _, ok := r.ExclusionReason(src, "audit_log"); ok {
		t.Error("audit_log is still recorded as left out")
	}
	if got := exclusionsOf(t, indexDB, stats.SnapshotID); len(got) != 1 || got[src+".scratch"] == "" {
		t.Errorf("exclusions of the new snapshot = %v, want only scratch", got)
	}
	// The strict snapshot still refuses the same scope: nothing else changed.
	if _, err := TakeSnapshot(sourceDB, indexDB, []string{src}); err == nil {
		t.Error("the strict TakeSnapshot no longer refuses a key-less table")
	}
}
