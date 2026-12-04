//go:build integration

package consoleapp

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The daemon's own checks of a source under an RDS endpoint name (dialed to
// the test MySQL), whose account has RELOAD and PROCESS, which passed before,
// and no LOCK TABLES.
func TestIntegrationDoctorAsksRDSForLockTables(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	trigger, mode, set, err0 := upConsoleBaselineTrigger, upConsoleBaselineLockMode, upConsoleBaselineLockModeSet, upConsoleBaselineLockModeErr
	defer func() {
		upConsoleBaselineTrigger, upConsoleBaselineLockMode, upConsoleBaselineLockModeSet, upConsoleBaselineLockModeErr = trigger, mode, set, err0
	}()
	upConsoleBaselineTrigger, upConsoleBaselineLockMode, upConsoleBaselineLockModeSet, upConsoleBaselineLockModeErr = true, baseline.DefaultLockMode, false, nil

	db, schema := testutil.CreateTestDB(t)
	user := fmt.Sprintf("lck_%d", time.Now().UnixNano()%1_000_000_000)
	acct := "'" + user + "'@'%'"
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY)",
		"CREATE USER " + acct + " IDENTIFIED BY 'Lck-pw-1'",
		"GRANT RELOAD, PROCESS, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO " + acct,
		"GRANT SELECT ON `" + schema + "`.* TO " + acct,
	} {
		testutil.MustExec(t, db, q)
	}
	t.Cleanup(func() { _, _ = db.Exec("DROP USER " + acct) })
	cfg, err := drivermysql.ParseDSN(testutil.IntegrationDSN(""))
	if err != nil {
		t.Fatal(err)
	}
	addr := cfg.Addr
	drivermysql.RegisterDialContext("rdstest", func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	})
	cfg.User, cfg.Passwd = user, "Lck-pw-1"
	own := console.ServerEntry{Name: "own", SourceDSN: cfg.FormatDSN(), Schemas: schema, SSLMode: "disabled"}
	cfg.Net, cfg.Addr = "rdstest", "DB1.abc123xyz.us-west-2.RDS.amazonaws.com:3306"
	rds := own
	rds.SourceDSN = cfg.FormatDSN()

	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	m := &monitorSupervisor{baseCtx: t.Context(), registry: reg, jobs: map[string]*monitorJob{}}
	check := func(e console.ServerEntry, unsaved bool) console.DoctorCheck {
		t.Helper()
		f := m.Doctor
		if unsaved {
			f = m.DoctorUnsaved
		}
		r, err := f(t.Context(), e)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range r.Checks {
			if c.Name == doctor.FullReadLockGrantsCheckName {
				t.Logf("%s: %s\n%s", c.Status, c.Detail, c.Remediation)
				return c
			}
		}
		t.Fatalf("no such check: %+v", r.Checks)
		return console.DoctorCheck{}
	}
	grant := "GRANT LOCK TABLES ON `" + schema + "`.* TO `" + user + "`@`%`;"
	if c := check(rds, true); c.Status != "fail" || !strings.Contains(c.Remediation, grant) {
		t.Errorf("adding it: %+v", c)
	}
	if c := check(rds, false); c.Status != "warn" || c.Optional || !strings.Contains(c.Remediation, grant) {
		t.Errorf("already added: %+v", c)
	}
	if c := check(own, true); c.Status != "pass" {
		t.Errorf("not RDS: %+v", c)
	}
	upConsoleBaselineTrigger = false
	if c := check(rds, true); c.Status != "pass" {
		t.Errorf("a daemon that takes no full read: %+v", c)
	}
	upConsoleBaselineTrigger = true
	testutil.MustExec(t, db, grant)
	if c := check(rds, true); c.Status != "pass" || !strings.Contains(c.Detail, "lock-all") {
		t.Errorf("after the GRANT: %+v", c)
	}
}
