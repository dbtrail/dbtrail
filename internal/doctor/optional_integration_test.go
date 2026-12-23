//go:build integration

package doctor

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestRDSRetentionGrantAccountAgainstRealMySQL connects as accounts whose
// names need quoting, builds the RDS warning from the real refusal (a user
// with no privileges is refused mysql.rds_configuration with 1142; on this
// plain MySQL the retention check itself no longer warns about it, #3452), and
// then asks the server itself, as root, for the grants of the account the fix
// names. SHOW GRANTS FOR fails on an account that does not exist, so a GRANT
// that names the wrong account, or quotes it wrong, fails here.
func TestRDSRetentionGrantAccountAgainstRealMySQL(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := t.Context()
	root, err := sql.Open("mysql", testutil.BaseDSN()+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000)
	const pw = "Doctor-Grant-1"
	users := []string{"o'b`q_" + suffix, "a@b_" + suffix}
	for _, u := range users {
		acct := grantAccount(u + "@%")
		if acct == "" {
			t.Fatalf("setup: grantAccount(%q) = empty", u+"@%")
		}
		if _, err := root.ExecContext(ctx, "CREATE USER "+acct+" IDENTIFIED BY '"+pw+"'"); err != nil {
			t.Fatalf("create %s: %v", acct, err)
		}
		t.Cleanup(func() { _, _ = root.Exec("DROP USER IF EXISTS " + acct) })
	}
	// An IPv6 host is quoted too; SHOW GRANTS FOR is enough to prove it.
	v6 := grantAccount("u6_" + suffix + "@::1")
	if _, err := root.ExecContext(ctx, "CREATE USER "+v6); err != nil {
		t.Fatalf("create %s: %v", v6, err)
	}
	t.Cleanup(func() { _, _ = root.Exec("DROP USER IF EXISTS " + v6) })
	if _, err := root.ExecContext(ctx, "SHOW GRANTS FOR "+v6); err != nil {
		t.Errorf("SHOW GRANTS FOR %s: %v", v6, err)
	}

	base, err := mysql.ParseDSN(testutil.BaseDSN() + "/")
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range users {
		t.Run(u, func(t *testing.T) {
			cfg := base.Clone()
			cfg.User, cfg.Passwd = u, pw
			db, err := sql.Open("mysql", cfg.FormatDSN())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			// A plain MySQL is not RDS, so since #3452 checkBinlogRetention
			// stays quiet about this refusal: build the warning the way an
			// RDS server would get it, from the real refusal.
			_, _, probeErr := rdsBinlogRetentionHours(ctx, db)
			var me *mysql.MySQLError
			if !errors.As(probeErr, &me) || me.Number != 1142 {
				t.Fatalf("the probe was not refused with 1142: %v", probeErr)
			}
			got := rdsProbeErrorCheck(ctx, db, probeErr)
			t.Logf("%s\n%s", got.Detail, got.Remediation)
			const prefix = "GRANT SELECT ON mysql.rds_configuration TO "
			i := strings.Index(got.Remediation, prefix)
			if i < 0 {
				t.Fatalf("no GRANT in the fix (did the probe not fail?): %+v", got)
			}
			acct := strings.TrimSuffix(got.Remediation[i+len(prefix):], ";")
			if acct == placeholderAccount {
				t.Fatalf("the fix kept the placeholder for %q", u)
			}
			var line string
			if err := root.QueryRowContext(ctx, "SHOW GRANTS FOR "+acct).Scan(&line); err != nil {
				t.Fatalf("SHOW GRANTS FOR %s (the account the fix names): %v", acct, err)
			}
			if !strings.Contains(line, "@`%`") {
				t.Errorf("grants for %s: %q", acct, line)
			}
		})
	}
}

// TestRetentionQuickStartGrantsNoRDSWarning pins #3452 on a real MySQL: the
// account the Quick Start creates (SELECT on its own schema only) is refused
// mysql.rds_configuration with 1142 although the table does not exist there,
// and the retention check must not turn that into an RDS warning. It also
// pins the assumption the fix rests on: this server's own paths have no RDS
// shape, so deniedOffRDS can say so.
func TestRetentionQuickStartGrantsNoRDSWarning(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := t.Context()
	root, err := sql.Open("mysql", testutil.BaseDSN()+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var version string
	if err := root.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToLower(version), "mariadb") {
		t.Skipf("BACKUP_ADMIN is MySQL 8.0+; %s", version)
	}

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000)
	schema, user := "qs3452_"+suffix, "qs3452_"+suffix
	const pw = "Quick-Start-3452"
	acct := "'" + user + "'@'%'"
	for _, stmt := range []string{
		"CREATE DATABASE `" + schema + "`",
		"CREATE USER " + acct + " IDENTIFIED BY '" + pw + "'",
		// The Quick Start's grants, word for word.
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO " + acct,
		"GRANT SELECT, SHOW VIEW ON `" + schema + "`.* TO " + acct,
	} {
		if _, err := root.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	t.Cleanup(func() {
		_, _ = root.Exec("DROP USER IF EXISTS " + acct)
		_, _ = root.Exec("DROP DATABASE IF EXISTS `" + schema + "`")
	})

	base, err := mysql.ParseDSN(testutil.BaseDSN() + "/" + schema)
	if err != nil {
		t.Fatal(err)
	}
	cfg := base.Clone()
	cfg.User, cfg.Passwd = user, pw
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, _, probeErr := rdsBinlogRetentionHours(ctx, db)
	var me *mysql.MySQLError
	if !errors.As(probeErr, &me) || me.Number != 1142 {
		t.Fatalf("want the 1142 refusal the Quick Start account gets, got %v", probeErr)
	}
	var basedir, datadir string
	if err := db.QueryRowContext(ctx, serverPathsQuery).Scan(&basedir, &datadir); err != nil {
		t.Fatalf("the Quick Start account must be able to read the server's paths: %v", err)
	}
	t.Logf("basedir=%q datadir=%q", basedir, datadir)
	if !deniedOffRDS(ctx, db, probeErr) {
		t.Fatalf("a self-hosted MySQL (basedir=%q datadir=%q) was not recognized as not RDS", basedir, datadir)
	}

	got := checkBinlogRetention(ctx, db, false)
	t.Logf("%s: %s\n%s", got.Status, got.Detail, got.Remediation)
	if strings.Contains(got.Detail+got.Remediation, "rds_configuration") {
		t.Errorf("RDS warning on a self-hosted MySQL: %+v", got)
	}
}
