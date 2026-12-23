//go:build integration

package doctor

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestBuild_MariaDBFixesWithoutSetPersist_3764 runs doctor against a real
// MariaDB source with sync_binlog=0: Build must hand the checks the flavor it
// read, so the sync_binlog fix says SET GLOBAL, and no fix in the report runs
// SET PERSIST, which MariaDB does not have.
func TestBuild_MariaDBFixesWithoutSetPersist_3764(t *testing.T) {
	testutil.SkipIfNoMariaDB(t)
	dsn := testutil.MariaDBBaseDSN() + "/?parseTime=true"
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var was string
	if err := db.QueryRow("SELECT @@GLOBAL.sync_binlog").Scan(&was); err != nil {
		t.Fatal(err)
	}
	if was != "0" {
		if _, err := db.Exec("SET GLOBAL sync_binlog = 0"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = db.Exec("SET GLOBAL sync_binlog = " + was) })
	}

	r := Build(t.Context(), dsn, "", "", 0)
	var sync *CheckResult
	for i, c := range r.Checks {
		if strings.Contains(c.Remediation, "  SET PERSIST") {
			t.Errorf("%q on MariaDB suggests SET PERSIST:\n%s", c.Name, c.Remediation)
		}
		if c.Name == "Source sync_binlog=1 (crash-safety)" {
			sync = &r.Checks[i]
		}
	}
	if sync == nil {
		t.Fatalf("no sync_binlog row. Checks: %+v", r.Checks)
	}
	t.Logf("%s: %s\n%s", sync.Name, sync.Detail, sync.Remediation)
	if sync.Status != StatusWarn || !strings.Contains(sync.Remediation, "  SET GLOBAL sync_binlog = 1;") ||
		!strings.Contains(sync.Remediation, "  [mysqld]\n  sync_binlog = 1") {
		t.Errorf("sync_binlog = %s, want a warning whose fix is SET GLOBAL plus the my.cnf line:\n%s", sync.Status, sync.Remediation)
	}
}
