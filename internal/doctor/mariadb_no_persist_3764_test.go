package doctor

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

// suggestsSetPersist is whether a check's fix or detail names SET PERSIST
// anywhere, inline or on its own line, apart from the one sentence that says
// MariaDB has none.
func suggestsSetPersist(c CheckResult) bool {
	text := strings.ReplaceAll(c.Remediation+"\n"+c.Detail, mariadbNoPersist, "")
	return strings.Contains(strings.ToUpper(text), "SET PERSIST")
}

// asMySQL is a check that takes the source's flavor, run as on MySQL.
func asMySQL(fn func(context.Context, *sql.DB, bool) CheckResult) func(context.Context, *sql.DB) CheckResult {
	return func(ctx context.Context, db *sql.DB) CheckResult { return fn(ctx, db, false) }
}

// #3764: MariaDB has no SET PERSIST, so every fix a MariaDB source can reach
// gives it SET GLOBAL and the configuration file line instead. The MySQL text
// of each is the one shipped before, byte for byte.
func TestSetPersistFixes_MariaDB_3764(t *testing.T) {
	noRDS := func(m sqlmock.Sqlmock) {
		m.ExpectQuery("mysql.rds_configuration").
			WillReturnError(&mysql.MySQLError{Number: 1146, Message: "Table 'mysql.rds_configuration' doesn't exist"})
	}
	cases := []struct {
		name        string
		fn          func(context.Context, *sql.DB, bool) CheckResult
		setup       func(sqlmock.Sqlmock)
		kind        string
		subject     string
		wantMySQL   string
		wantMariaDB string
	}{
		{
			name: "binlog_format", fn: checkBinlogFormat,
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("binlog_format").WillReturnRows(sqlmock.NewRows([]string{"n", "v"}).AddRow("binlog_format", "MIXED"))
			},
			kind: KindBinlogSettings, subject: "binlog_format",
			wantMySQL: "Set on the source MySQL (MySQL 8.0+ — survives restart without editing my.cnf):\n\n" +
				"  SET PERSIST binlog_format = 'ROW';\n\n" +
				"On MySQL 5.7 use SET GLOBAL and also add to my.cnf:\n\n" +
				"  [mysqld]\n" +
				"  binlog_format = ROW",
			wantMariaDB: "Set on the source MariaDB:\n\n" +
				"  SET GLOBAL binlog_format = 'ROW';\n\n" +
				"MariaDB has no SET PERSIST, so to keep it after the server restarts, also add it to the server's configuration file (my.cnf):\n\n" +
				"  [mysqld]\n" +
				"  binlog_format = ROW",
		},
		{
			name: "binlog_row_image", fn: checkBinlogRowImage,
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("binlog_row_image").WillReturnRows(sqlmock.NewRows([]string{"n", "v"}).AddRow("binlog_row_image", "MINIMAL"))
			},
			kind: KindBinlogSettings, subject: "binlog_row_image",
			wantMySQL: "Set on the source MySQL (MySQL 8.0+ — survives restart):\n\n" +
				"  SET PERSIST binlog_row_image = 'FULL';\n\n" +
				"On MySQL 5.7 use SET GLOBAL and also add to my.cnf:\n\n" +
				"  [mysqld]\n" +
				"  binlog_row_image = FULL\n\n" +
				"Without FULL, UPDATE/DELETE binlog events omit unchanged columns, " +
				"so bintrail cannot reconstruct full before/after images for recovery.",
			wantMariaDB: "Set on the source MariaDB:\n\n" +
				"  SET GLOBAL binlog_row_image = 'FULL';\n\n" +
				"MariaDB has no SET PERSIST, so to keep it after the server restarts, also add it to the server's configuration file (my.cnf):\n\n" +
				"  [mysqld]\n" +
				"  binlog_row_image = FULL\n\n" +
				"Without FULL, UPDATE/DELETE binlog events omit unchanged columns, " +
				"so bintrail cannot reconstruct full before/after images for recovery.",
		},
		{
			name: "binlog_expire_logs_seconds", fn: checkBinlogRetention,
			setup: func(m sqlmock.Sqlmock) {
				noRDS(m)
				row("3600").apply(m.ExpectQuery("SELECT @@binlog_expire_logs_seconds"), "@@binlog_expire_logs_seconds")
			},
			wantMySQL: "Set retention to at least 2 days (172800s) so bintrail can fill gaps after a restart:\n\n" +
				"  SET PERSIST binlog_expire_logs_seconds = 172800;",
			wantMariaDB: "Set retention to at least 2 days (172800s) so bintrail can fill gaps after a restart:\n\n" +
				"  SET GLOBAL binlog_expire_logs_seconds = 172800;\n\n" +
				"MariaDB has no SET PERSIST, so to keep it after the server restarts, also add it to the server's configuration file (my.cnf):\n\n" +
				"  [mysqld]\n" +
				"  binlog_expire_logs_seconds = 172800",
		},
		{
			// MariaDB before 10.6 has only expire_logs_days.
			name: "expire_logs_days", fn: checkBinlogRetention,
			setup: func(m sqlmock.Sqlmock) {
				noRDS(m)
				mysqlErrResp(1193, "Unknown system variable 'binlog_expire_logs_seconds'").
					apply(m.ExpectQuery("SELECT @@binlog_expire_logs_seconds"), "@@binlog_expire_logs_seconds")
				row("1").apply(m.ExpectQuery("SELECT @@expire_logs_days"), "@@expire_logs_days")
			},
			wantMySQL: "Set retention to at least 2 days so bintrail can fill gaps after a restart:\n\n" +
				"  SET PERSIST expire_logs_days = 2;",
			wantMariaDB: "Set retention to at least 2 days so bintrail can fill gaps after a restart:\n\n" +
				"  SET GLOBAL expire_logs_days = 2;\n\n" +
				"MariaDB has no SET PERSIST, so to keep it after the server restarts, also add it to the server's configuration file (my.cnf):\n\n" +
				"  [mysqld]\n" +
				"  expire_logs_days = 2",
		},
		{
			name: "sync_binlog", fn: checkSyncBinlog,
			setup: func(m sqlmock.Sqlmock) {
				row("0").apply(m.ExpectQuery("SELECT @@sync_binlog"), "@@sync_binlog")
			},
			wantMySQL: "Set sync_binlog=1 on the source for crash-safe binary logging (fsyncs the binlog on every " +
				"commit — a throughput/durability tradeoff you may already be making deliberately):\n\n" +
				"  SET PERSIST sync_binlog = 1;\n\n" +
				"If you keep sync_binlog at a weaker setting for throughput reasons, be aware that a source crash can " +
				"silently lose committed data bintrail never had a chance to capture.",
			wantMariaDB: "Set sync_binlog=1 on the source for crash-safe binary logging (fsyncs the binlog on every " +
				"commit — a throughput/durability tradeoff you may already be making deliberately):\n\n" +
				"  SET GLOBAL sync_binlog = 1;\n\n" +
				"MariaDB has no SET PERSIST, so to keep it after the server restarts, also add it to the server's configuration file (my.cnf):\n\n" +
				"  [mysqld]\n" +
				"  sync_binlog = 1\n\n" +
				"If you keep sync_binlog at a weaker setting for throughput reasons, be aware that a source crash can " +
				"silently lose committed data bintrail never had a chance to capture.",
		},
		{
			// MariaDB's default is NO_LOG.
			name: "binlog_row_metadata", fn: checkRowMetadata,
			setup: func(m sqlmock.Sqlmock) {
				row("NO_LOG").apply(m.ExpectQuery("SELECT @@binlog_row_metadata"), "@@binlog_row_metadata")
			},
			wantMySQL: "Notice if someone renames a column. Without it, the column can keep its old name\n" +
				"in saved changes, with no error. To turn it on:\n\n" +
				"  SET PERSIST binlog_row_metadata = 'FULL';\n\n" +
				"On MariaDB 10.5+, which has no SET PERSIST, run this and add it under [mysqld] in my.cnf:\n\n" +
				"  SET GLOBAL binlog_row_metadata = 'FULL';",
			wantMariaDB: "Notice if someone renames a column. Without it, the column can keep its old name\n" +
				"in saved changes, with no error. To turn it on:\n\n" +
				"  SET GLOBAL binlog_row_metadata = 'FULL';\n\n" +
				"MariaDB has no SET PERSIST, so to keep it after the server restarts, also add it to the server's configuration file (my.cnf):\n\n" +
				"  [mysqld]\n" +
				"  binlog_row_metadata = FULL",
		},
	}
	for _, c := range cases {
		for _, flavor := range []struct {
			name    string
			mariadb bool
		}{{"mysql", false}, {"mariadb", true}} {
			t.Run(c.name+"/"+flavor.name, func(t *testing.T) {
				db, mock, err := sqlmock.New()
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				c.setup(mock)
				got := c.fn(t.Context(), db, flavor.mariadb)
				t.Logf("%s on %s:\n%s", got.Name, flavor.name, got.Remediation)
				want := c.wantMySQL
				if flavor.mariadb {
					want = c.wantMariaDB
					if suggestsSetPersist(got) {
						t.Errorf("a MariaDB fix runs SET PERSIST")
					}
				}
				if got.Remediation != want {
					t.Errorf("remediation =\n%s\nwant\n%s", got.Remediation, want)
				}
				// The RDS rewrite keys on these; MariaDB must keep them.
				var subject string
				if len(got.Subjects) > 0 {
					subject = got.Subjects[0]
				}
				if got.Kind != c.kind || subject != c.subject {
					t.Errorf("kind, subject = %q, %q, want %q, %q", got.Kind, subject, c.kind, c.subject)
				}
				if err := mock.ExpectationsWereMet(); err != nil {
					t.Errorf("unmet expectations: %v", err)
				}
			})
		}
	}
}

// The flavor the fixes are picked by is the one VERSION() names. An unread
// version keeps the MySQL text, as before #3764.
func TestSetPersistFixes_flavorFromVersion_3764(t *testing.T) {
	for version, want := range map[string]bool{
		"10.11.8-MariaDB-log":                   true,
		"5.5.5-10.11.6-MariaDB-1:10.11.6+maria": true,
		"12.3.4-MARIADB":                        true,
		"8.0.36-28":                             false, // Percona Server
		"8.4.8-8.1":                             false, // Percona XtraDB Cluster
		"8.0.40":                                false,
		"":                                      false,
	} {
		if got := isMariaDB(version); got != want {
			t.Errorf("%q: MariaDB = %v, want %v", version, got, want)
		}
	}
}
