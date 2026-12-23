package doctor

import (
	"database/sql/driver"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

// rdsPaths answers SELECT @@basedir, @@datadir. A nil pointer is SQL NULL.
func rdsPaths(mock sqlmock.Sqlmock, basedir, datadir *string) {
	r := sqlmock.NewRows([]string{"@@basedir", "@@datadir"})
	var b, d driver.Value
	if basedir != nil {
		b = *basedir
	}
	if datadir != nil {
		d = *datadir
	}
	mock.ExpectQuery(regexp.QuoteMeta(serverPathsQuery)).WillReturnRows(r.AddRow(b, d))
}

func strp(s string) *string { return &s }

// expectRDSPaths registers the server paths of an RDS instance, for the tests
// that drive the probe-error warning: since #3452 a permission error on
// mysql.rds_configuration is reported only where the server looks like RDS.
func expectRDSPaths(mock sqlmock.Sqlmock) {
	rdsPaths(mock, strp("/rdsdbbin/mysql-8.0.35.R2/"), strp("/rdsdbdata/db/"))
}

// TestCheckBinlogRetentionDeniedOffRDS pins #3452. A user with SELECT on its
// own schema only gets 1142 on mysql.rds_configuration whether or not the
// table exists (MySQL checks the privilege first), so the error alone cannot
// tell RDS from a self-hosted server. The server's own paths can: RDS and
// Aurora run from /rdsdbbin/ with data in /rdsdbdata/, and @@basedir and
// @@datadir need no privilege. The warning is dropped only when both were
// read and neither has an RDS shape; anything less keeps it.
func TestCheckBinlogRetentionDeniedOffRDS(t *testing.T) {
	denied := &mysql.MySQLError{Number: 1142, Message: "SELECT command denied to user 'dbtrail'@'10.0.0.5' for table 'rds_configuration'"}
	type paths struct {
		err              error
		basedir, datadir *string
	}
	cases := []struct {
		name     string
		probeErr error
		paths    *paths // nil: the paths query must not matter
		// silent: the RDS warning is gone and the engine variable decides.
		silent bool
		// unconsumed: the paths answer is registered but the right code
		// never asks for it; a code that does is caught by the verdict.
		unconsumed bool
	}{
		{name: "self-hosted MySQL", probeErr: denied, paths: &paths{basedir: strp("/usr/"), datadir: strp("/var/lib/mysql/")}, silent: true},
		{name: "self-hosted, basedir without slash", probeErr: denied, paths: &paths{basedir: strp("/usr"), datadir: strp("/var/lib/mysql")}, silent: true},
		{name: "self-hosted, datadir only names rds elsewhere", probeErr: denied, paths: &paths{basedir: strp("/opt/mysql/"), datadir: strp("/data/rds-mirror/")}, silent: true},
		{name: "RDS MySQL", probeErr: denied, paths: &paths{basedir: strp("/rdsdbbin/mysql-8.0.35.R2/"), datadir: strp("/rdsdbdata/db/")}},
		{name: "Aurora MySQL", probeErr: denied, paths: &paths{basedir: strp("/rdsdbbin/oscar-8.0.mysql_aurora.3.05.2.0.0.0/"), datadir: strp("/rdsdbdata/db/")}},
		{name: "RDS datadir alone", probeErr: denied, paths: &paths{basedir: strp("/usr/"), datadir: strp("/rdsdbdata/db/")}},
		{name: "RDS basedir alone", probeErr: denied, paths: &paths{basedir: strp("/rdsdbbin/mysql-8.0.35.R2/"), datadir: strp("/var/lib/mysql/")}},
		{name: "upper case and spaces", probeErr: denied, paths: &paths{basedir: strp("  /RDSDBBIN/MYSQL-8.0/ "), datadir: strp("/var/lib/mysql/")}},
		{name: "paths query fails", probeErr: denied, paths: &paths{err: &mysql.MySQLError{Number: 1227, Message: "Access denied"}}},
		{name: "basedir NULL", probeErr: denied, paths: &paths{basedir: nil, datadir: strp("/var/lib/mysql/")}},
		{name: "datadir NULL", probeErr: denied, paths: &paths{basedir: strp("/usr/"), datadir: nil}},
		{name: "basedir empty", probeErr: denied, paths: &paths{basedir: strp("  "), datadir: strp("/var/lib/mysql/")}},
		{name: "datadir empty", probeErr: denied, paths: &paths{basedir: strp("/usr/"), datadir: strp("")}},
		// Not a permission error: the paths are not the question. A code that
		// asked anyway would read these non-RDS paths and go silent. The lost
		// connection is the driver's ErrInvalidConn, not driver.ErrBadConn:
		// database/sql retries a query on ErrBadConn, so the check would
		// never see that error.
		{name: "connection lost", probeErr: mysql.ErrInvalidConn, paths: &paths{basedir: strp("/usr/"), datadir: strp("/var/lib/mysql/")}, unconsumed: true},
		{name: "lock wait timeout", probeErr: &mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"}, paths: &paths{basedir: strp("/usr/"), datadir: strp("/var/lib/mysql/")}, unconsumed: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectQuery("mysql.rds_configuration").WillReturnError(c.probeErr)
			if c.paths != nil {
				if c.paths.err != nil {
					mock.ExpectQuery(regexp.QuoteMeta(serverPathsQuery)).WillReturnError(c.paths.err)
				} else {
					rdsPaths(mock, c.paths.basedir, c.paths.datadir)
				}
			}
			if c.silent {
				mock.ExpectQuery("SELECT @@binlog_expire_logs_seconds").
					WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow("604800"))
			}

			got := checkBinlogRetention(t.Context(), db, false)
			t.Logf("%s: %s\n%s", got.Status, got.Detail, got.Remediation)
			mentions := strings.Contains(got.Detail+got.Remediation, "rds_configuration")
			if c.silent {
				if got.Status != StatusPass || got.Detail != "168h" || mentions {
					t.Errorf("a self-hosted server must get the engine variable's verdict, no RDS warning: %+v", got)
				}
			} else {
				if got.Status != StatusWarn || !strings.Contains(got.Detail, "could not read mysql.rds_configuration") || !mentions {
					t.Errorf("the RDS probe warning must stay: %+v", got)
				}
			}
			if !c.unconsumed {
				if err := mock.ExpectationsWereMet(); err != nil {
					t.Errorf("unmet expectations: %v", err)
				}
			}
		})
	}
}
