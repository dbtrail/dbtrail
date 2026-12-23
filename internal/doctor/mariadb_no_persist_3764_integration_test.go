//go:build integration

package doctor

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestBuild_MariaDBFixesWithoutSetPersist_3764 runs doctor against a real
// MariaDB source with every setting whose fix used SET PERSIST lowered, so
// each of those rows carries a fix: Build must hand each check the flavor it
// read, so each fix says SET GLOBAL plus the my.cnf line, and no row of the
// report names SET PERSIST, which MariaDB does not have.
//
// The settings are global and the server is shared, which is safe because no
// doctor test runs in parallel and the integration jobs run one package at a
// time (-p 1, scripts/integration-by-name.sh). Each is put back at cleanup.
func TestBuild_MariaDBFixesWithoutSetPersist_3764(t *testing.T) {
	testutil.SkipIfNoMariaDB(t)
	dsn := testutil.MariaDBBaseDSN() + "/?parseTime=true"
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	// Each value as SET GLOBAL takes it: quoted for the string variables.
	for _, s := range []struct {
		variable, value string
		quoted          bool
	}{
		{"binlog_format", "MIXED", true},
		{"binlog_row_image", "MINIMAL", true},
		{"binlog_expire_logs_seconds", "3600", false},
		{"sync_binlog", "0", false},
		{"binlog_row_metadata", "NO_LOG", true},
	} {
		var was string
		if err := db.QueryRow("SELECT @@GLOBAL." + s.variable).Scan(&was); err != nil {
			t.Fatalf("read %s: %v", s.variable, err)
		}
		literal := func(v string) string {
			if s.quoted {
				return "'" + v + "'"
			}
			return v
		}
		// Registered before the change: a SET the server applied and the
		// driver reported as failed is still put back.
		variable, restore := s.variable, literal(was)
		t.Cleanup(func() {
			if _, err := db.Exec(fmt.Sprintf("SET GLOBAL %s = %s", variable, restore)); err != nil {
				t.Errorf("restore %s = %s: %v", variable, restore, err)
			}
		})
		if _, err := db.Exec(fmt.Sprintf("SET GLOBAL %s = %s", s.variable, literal(s.value))); err != nil {
			t.Fatalf("set %s: %v", s.variable, err)
		}
	}

	r := Build(t.Context(), dsn, "", "", 0)
	byName := map[string]CheckResult{}
	for _, c := range r.Checks {
		byName[c.Name] = c
		if c.Remediation != "" {
			t.Logf("row with a fix: %s = %s\n%s", c.Name, c.Status, c.Remediation)
		}
		if suggestsSetPersist(c) {
			t.Errorf("%q on MariaDB names SET PERSIST:\ndetail: %s\nfix: %s", c.Name, c.Detail, c.Remediation)
		}
	}
	for _, want := range []struct {
		row, statement, cnf string
	}{
		{"binlog_format=ROW", "  SET GLOBAL binlog_format = 'ROW';", "  [mysqld]\n  binlog_format = ROW"},
		{"binlog_row_image=FULL", "  SET GLOBAL binlog_row_image = 'FULL';", "  [mysqld]\n  binlog_row_image = FULL"},
		{"Binlog retention >= 2 days", "  SET GLOBAL binlog_expire_logs_seconds = 172800;", "  [mysqld]\n  binlog_expire_logs_seconds = 172800"},
		{"Source sync_binlog=1 (crash-safety)", "  SET GLOBAL sync_binlog = 1;", "  [mysqld]\n  sync_binlog = 1"},
		{"Schema-drift detection (binlog_row_metadata)", "  SET GLOBAL binlog_row_metadata = 'FULL';", "  [mysqld]\n  binlog_row_metadata = FULL"},
	} {
		c, ok := byName[want.row]
		if !ok {
			t.Errorf("no %q row in the report", want.row)
			continue
		}
		if !strings.Contains(c.Remediation, want.statement) || !strings.Contains(c.Remediation, want.cnf) {
			t.Errorf("%q = %s, want a fix with %q and %q:\n%s", want.row, c.Status, want.statement, want.cnf, c.Remediation)
		}
	}
}
