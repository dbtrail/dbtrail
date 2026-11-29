//go:build integration

package doctor

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestPrimaryKeyFindingFailsOnlyWhenNothingIsLeft drives Build against a real
// MySQL (#3369). A key-less table beside one that can be captured is a WARN in
// every index state, since the first schema snapshot leaves it out and
// captures the rest; a scope where NO table can be captured is a FAIL while
// the first snapshot is pending (absent index database, empty
// schema_snapshots, or ForUnsavedServer), since that snapshot then refuses,
// and a WARN once one exists. ForUnsavedServer (#1767) leaves the index checks
// out, since the write-access probe creates a database and Test connection
// must leave nothing behind.
func TestPrimaryKeyFindingFailsOnlyWhenNothingIsLeft(t *testing.T) {
	src, srcName := testutil.CreateTestDB(t)
	testutil.MustExec(t, src, "CREATE TABLE nokey (a INT)")
	testutil.MustExec(t, src, "CREATE TABLE withkey (id INT PRIMARY KEY)")
	testutil.MustExec(t, src, "CREATE TABLE legacy (id INT PRIMARY KEY) ENGINE=MyISAM")
	// A second schema holding only refused tables: one key-less, one MyISAM,
	// and a view, which keeps a snapshot non-empty and is never captured.
	bad, badName := testutil.CreateTestDB(t)
	testutil.MustExec(t, bad, "CREATE TABLE nokey (a INT)")
	testutil.MustExec(t, bad, "CREATE TABLE legacy (id INT PRIMARY KEY) ENGINE=MyISAM")
	testutil.MustExec(t, bad, "CREATE VIEW v AS SELECT a FROM nokey")
	source := testutil.BaseDSN() + "/?parseTime=true"
	named := func(t *testing.T, r *Report, name string) CheckResult {
		t.Helper()
		for _, c := range r.Checks {
			if c.Name == name {
				return c
			}
		}
		t.Fatalf("no %q check in the report", name)
		return CheckResult{}
	}
	pk := func(t *testing.T, r *Report) CheckResult { t.Helper(); return named(t, r, PrimaryKeyCheckName) }

	absent := fmt.Sprintf("bintrail_doctor_pk_%d", time.Now().UnixNano())
	t.Cleanup(func() {
		if root, err := sql.Open("mysql", source); err == nil {
			root.Exec("DROP DATABASE IF EXISTS `" + absent + "`")
			root.Close()
		}
	})
	first := Build(t.Context(), source, testutil.IntegrationDSN(absent), srcName, 0)
	if got := pk(t, first); got.Status != StatusWarn || !strings.Contains(got.Detail, srcName+".nokey") {
		t.Errorf("index database absent, a table left to capture: %v (%s), want a WARN naming it: the first snapshot leaves it out", got.Status, got.Detail)
	}
	if engine := named(t, first, InnoDBCheckName); engine.Status != StatusWarn || !strings.Contains(engine.Detail, srcName+".legacy") {
		t.Errorf("the MyISAM table before the first snapshot: %+v, want a WARN naming it", engine)
	}
	if err := first.ErrExcluding(CapacityCheckName); err != nil && strings.Contains(err.Error(), PrimaryKeyCheckName) {
		t.Errorf("a key-less table beside a good one refuses boot: %v", err)
	}

	t.Logf("WARN, a table left to capture:\n%s\n\n%s", pk(t, first).Detail, pk(t, first).Remediation)
	nothing := Build(t.Context(), source, testutil.IntegrationDSN(absent), badName, 0)
	t.Logf("FAIL, nothing left to capture:\n%s\n\n%s", pk(t, nothing).Detail, pk(t, nothing).Remediation)
	if got := pk(t, nothing); got.Status != StatusFail || !strings.Contains(got.Remediation, "no table in scope can be captured") {
		t.Errorf("nothing left to capture, index absent: %v (%s), want FAIL saying so", got.Status, got.Remediation)
	}
	if got := named(t, nothing, InnoDBCheckName); got.Status != StatusFail {
		t.Errorf("nothing left to capture: the InnoDB check is %v, want FAIL too", got.Status)
	}

	idx, idxName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, idx)
	if got := pk(t, Build(t.Context(), source, testutil.IntegrationDSN(idxName), badName, 0)); got.Status != StatusFail {
		t.Errorf("empty schema_snapshots, nothing left: %v, want FAIL", got.Status)
	}
	if got := pk(t, Build(t.Context(), source, testutil.IntegrationDSN(idxName), srcName, 0)); got.Status != StatusWarn {
		t.Errorf("empty schema_snapshots, a table left: %v, want WARN", got.Status)
	}
	testutil.MustExec(t, idx, `INSERT INTO schema_snapshots
		(snapshot_id, snapshot_time, schema_name, table_name, column_name, ordinal_position, column_key, data_type, is_nullable)
		VALUES (1, NOW(), ?, 'withkey', 'id', 1, 'PRI', 'int', 'NO')`, srcName)
	if got := pk(t, Build(t.Context(), source, testutil.IntegrationDSN(idxName), badName, 0)); got.Status != StatusWarn {
		t.Errorf("snapshot taken, nothing left: %v, want WARN: a running capture is not refused", got.Status)
	}

	if got := pk(t, Build(t.Context(), source, "", badName, 0)); got.Status != StatusWarn {
		t.Errorf("no index to ask: %v, want WARN", got.Status)
	}
	if got := pk(t, Build(t.Context(), source, "", srcName, 0, ForUnsavedServer())); got.Status != StatusWarn {
		t.Errorf("ForUnsavedServer, a table left: %v, want WARN", got.Status)
	}
	unsaved := Build(t.Context(), source, "", badName, 0, ForUnsavedServer())
	if got := pk(t, unsaved); got.Status != StatusFail {
		t.Errorf("ForUnsavedServer, nothing left: %v, want FAIL: a new server's first snapshot is certainly pending", got.Status)
	}
	for _, c := range unsaved.Checks {
		if c.Name == "Index database" || c.Name == IndexConnectionCheckName || c.Name == IndexWriteAccessCheckName {
			t.Errorf("ForUnsavedServer ran the index check %q; the write-access probe creates a database", c.Name)
		}
	}
}
