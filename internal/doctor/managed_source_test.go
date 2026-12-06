package doctor

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

const (
	rdsHost    = "db1.abc123xyz.us-west-2.rds.amazonaws.com"
	auroraHost = "shop.cluster-abc123xyz.us-west-2.rds.amazonaws.com"
)

func mockDB(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
		db.Close()
	})
	return db, mock
}

func pathRows(base, data any) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"basedir", "datadir"}).AddRow(base, data)
}

func TestSourceIsRDS(t *testing.T) {
	for _, c := range []struct {
		name, host string
		rows       *sqlmock.Rows
		err        error
		want       bool
		wantErr    bool
	}{
		{name: "the endpoint", host: rdsHost, want: true},
		{name: "the endpoint in capitals", host: strings.ToUpper(rdsHost), want: true},
		{name: "by IP", host: "10.0.0.5", rows: pathRows("/rdsdbbin/mysql-8.4.6/", "/rdsdbdata/db/"), want: true},
		{name: "a name of its own in front", host: "db.example.com", rows: pathRows("/rdsdbbin/oscar/", "/rdsdbdata/db/"), want: true},
		{name: "only one path says so", host: "db.example.com", rows: pathRows("/usr/", "/RDSDBDATA/db/"), want: true},
		{name: "not RDS", host: "db.example.com", rows: pathRows("/usr/", "/var/lib/mysql/")},
		{name: "a name that only ends alike", host: "myrds.amazonaws.com", rows: pathRows("/usr/", "/var/lib/mysql/")},
		{name: "unreadable", host: "10.0.0.5", err: errors.New("boom"), wantErr: true},
		{name: "NULL", host: "10.0.0.5", rows: pathRows(nil, nil), wantErr: true},
		{name: "empty", host: "10.0.0.5", rows: pathRows("", "/var/lib/mysql/"), wantErr: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, mock := mockDB(t)
			if c.err != nil {
				mock.ExpectQuery("@@basedir").WillReturnError(c.err)
			} else if c.rows != nil {
				mock.ExpectQuery("@@basedir").WillReturnRows(c.rows)
			}
			got, err := sourceIsRDS(t.Context(), db, c.host)
			if got != c.want || (err != nil) != c.wantErr {
				t.Errorf("got %v, %v", got, err)
			}
		})
	}
}

func TestFullReadLockGrantsOfAnRDSSource(t *testing.T) {
	answer := func(l FullReadLock, err error) func(context.Context, *sql.DB, []string) (FullReadLock, error) {
		return func(context.Context, *sql.DB, []string) (FullReadLock, error) { return l, err }
	}
	lockAll := func(l FullReadLock) FullReadLock { l.Mode = "lock-all"; return l }
	acct := func(m sqlmock.Sqlmock) {
		m.ExpectQuery("CURRENT_USER").WillReturnRows(sqlmock.NewRows([]string{"u"}).AddRow("dbtrail@10.0.0.5"))
	}
	for _, c := range []struct {
		name          string
		lock          FullReadLock
		err           error
		saved         bool
		expect        func(sqlmock.Sqlmock)
		status        CheckStatus
		says, saysNot []string
	}{
		{name: "missing on the schema", lock: lockAll(FullReadLock{Missing: []string{"shop"}}), expect: acct, status: StatusFail,
			says: []string{"missing: LOCK TABLES on shop", "  GRANT LOCK TABLES ON `shop`.* TO `dbtrail`@`10.0.0.5`;"}, saysNot: []string{"*.*"}},
		{name: "missing on two", lock: lockAll(FullReadLock{Missing: []string{"shop", "my_x"}}), expect: acct, status: StatusFail,
			says: []string{"ON `shop`.* TO", "ON `my_x`.* TO"}, saysNot: []string{"*.*"}},
		{name: "as the grants spell it", lock: lockAll(FullReadLock{Missing: []string{"my_x"}, Object: map[string]string{"my_x": "`my\\_x`.*"}}), expect: acct, status: StatusFail,
			says: []string{"ON `my\\_x`.* TO"}},
		{name: "a backquote in the name", lock: lockAll(FullReadLock{Missing: []string{"a`b"}}), expect: acct, status: StatusFail, says: []string{"ON `a``b`.* TO"}},
		{name: "a line break in the name", lock: lockAll(FullReadLock{Missing: []string{"a\nb"}}), expect: acct, status: StatusFail, says: []string{"ON <schema>.* TO"}},
		{name: "every schema, none granted", lock: lockAll(FullReadLock{Everywhere: true}), expect: acct, status: StatusFail, says: []string{"GRANT LOCK TABLES ON *.* TO `dbtrail`@`10.0.0.5`;"}},
		{name: "a saved server warns", saved: true, lock: lockAll(FullReadLock{Missing: []string{"shop"}}), expect: acct, status: StatusWarn, says: []string{"GRANT LOCK TABLES ON `shop`.*"}},
		{name: "no table seen is not ok", lock: lockAll(FullReadLock{NoTables: true}), status: StatusWarn, says: []string{"sees no table"}, saysNot: []string{"GRANT"}},
		{name: "a lock mode nobody can read warns, about the mode", lock: FullReadLock{ModeErr: "unknown lock mode \"x\""}, status: StatusWarn,
			says: []string{"unknown lock mode", "BINTRAIL_CONSOLE_BASELINE_LOCK_MODE", "recorded all the same"}, saysNot: []string{"GRANT", "SHOW GRANTS"}},
		{name: "not decided warns", lock: lockAll(FullReadLock{Unsure: []string{"shop"}}), expect: acct, status: StatusWarn, says: []string{"could not tell", "GRANT LOCK TABLES ON `shop`.*"}},
		{name: "account unreadable", lock: lockAll(FullReadLock{Missing: []string{"shop"}}), status: StatusFail,
			expect: func(m sqlmock.Sqlmock) { m.ExpectQuery("CURRENT_USER").WillReturnError(errors.New("boom")) }, says: []string{"TO '<user>'@'%';"}},
		{name: "granted", lock: lockAll(FullReadLock{}), status: StatusPass, says: []string{"lock-all"}},
		{name: "unreadable is not ok", err: errors.New("boom"), status: StatusFail, says: []string{"boom"}},
		{name: "unreadable is not ok on a saved one", saved: true, err: errors.New("boom"), status: StatusWarn, says: []string{"boom"}},
		{name: "ftwrl cannot work there", lock: FullReadLock{Mode: "ftwrl"}, status: StatusFail, says: []string{"ftwrl", "lock-all"}, saysNot: []string{"GRANT"}},
		{name: "no lock, nothing needed", lock: FullReadLock{Mode: "safe-no-lock"}, status: StatusSkip, says: []string{"safe-no-lock"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, mock := mockDB(t)
			if c.expect != nil {
				c.expect(mock)
			}
			cfg := &buildConfig{sourceOnly: !c.saved}
			WithFullReadLock(answer(c.lock, c.err))(cfg)
			got := cfg.fullReadLockGrants(t.Context(), db, rdsHost, []string{"shop"})
			text := got.Detail + "\n" + got.Remediation
			if got.Name != FullReadLockGrantsCheckName || got.Status != c.status || got.Optional {
				t.Fatalf("got %+v", got)
			}
			// Only a privilege known to be missing is said to be.
			if claims := got.Kind == KindMissingPrivilege; claims != (c.lock.Everywhere || len(c.lock.Missing) > 0) || claims != (len(got.Subjects) > 0) {
				t.Errorf("kind %q, subjects %v", got.Kind, got.Subjects)
			}
			for _, s := range c.says {
				if !strings.Contains(text, s) {
					t.Errorf("lacks %q:\n%s", s, text)
				}
			}
			for _, s := range c.saysNot {
				if strings.Contains(text, s) {
					t.Errorf("says %q:\n%s", s, text)
				}
			}
			t.Logf("%s: %s", got.Status, text)
		})
	}
}

// A source that is not RDS, and a process that takes no full read, keep the
// check they had.
func TestFullReadLockGrantsElsewhereAsBefore(t *testing.T) {
	never := func(context.Context, *sql.DB, []string) (FullReadLock, error) {
		t.Error("asked about a source that is not RDS")
		return FullReadLock{}, nil
	}
	grants := func(m sqlmock.Sqlmock, g string) {
		m.ExpectQuery("SHOW GRANTS").WillReturnRows(sqlmock.NewRows([]string{"g"}).AddRow(g))
	}
	t.Run("not RDS", func(t *testing.T) {
		db, mock := mockDB(t)
		mock.ExpectQuery("@@basedir").WillReturnRows(pathRows("/usr/", "/var/lib/mysql/"))
		grants(mock, "GRANT SELECT ON *.* TO `d`@`%`")
		cfg := &buildConfig{sourceOnly: true, fullReadLock: never}
		if got := cfg.fullReadLockGrants(t.Context(), db, "db1", nil); got.Status != StatusSkip {
			t.Errorf("%+v", got)
		}
	})
	t.Run("no full reads here, on RDS", func(t *testing.T) {
		db, mock := mockDB(t)
		grants(mock, "GRANT RELOAD, PROCESS ON *.* TO `d`@`%`")
		if got := (&buildConfig{sourceOnly: true}).fullReadLockGrants(t.Context(), db, rdsHost, nil); got.Status != StatusPass {
			t.Errorf("%+v", got)
		}
	})
	t.Run("could not tell is a warning", func(t *testing.T) {
		db, mock := mockDB(t)
		mock.ExpectQuery("@@basedir").WillReturnError(errors.New("boom"))
		grants(mock, "GRANT RELOAD, PROCESS ON *.* TO `d`@`%`")
		cfg := &buildConfig{sourceOnly: true, fullReadLock: never}
		if got := cfg.fullReadLockGrants(t.Context(), db, "db1", nil); got.Status != StatusWarn || !strings.Contains(got.Detail, "boom") {
			t.Errorf("%+v", got)
		}
	})
	t.Run("could not tell keeps the warning there was", func(t *testing.T) {
		db, mock := mockDB(t)
		mock.ExpectQuery("@@basedir").WillReturnError(errors.New("boom"))
		grants(mock, "GRANT RELOAD ON *.* TO `d`@`%`")
		cfg := &buildConfig{sourceOnly: true, fullReadLock: never}
		if got := cfg.fullReadLockGrants(t.Context(), db, "db1", nil); got.Status != StatusWarn || !strings.Contains(got.Detail, "PROCESS") {
			t.Errorf("%+v", got)
		}
	})
}

func TestRDSBinlogFix(t *testing.T) {
	failed := func(setting string) CheckResult {
		return CheckResult{Name: "x", Status: StatusFail, Kind: KindBinlogSettings, Subjects: []string{setting}, Remediation: "edit my.cnf", Detail: "d"}
	}
	dsn := func(host string) string { return "u:p@tcp(" + host + ":3306)/" }
	aurora := func(m sqlmock.Sqlmock) {
		m.ExpectQuery("aurora_version").WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow("3.10.6"))
	}
	notAurora := func(m sqlmock.Sqlmock) {
		m.ExpectQuery("aurora_version").WillReturnError(&mysql.MySQLError{Number: 1193})
	}
	unread := func(m sqlmock.Sqlmock) { m.ExpectQuery("aurora_version").WillReturnError(errors.New("boom")) }
	for _, c := range []struct {
		name, dsn     string
		in            CheckResult
		expect        func(sqlmock.Sqlmock)
		same          bool
		says, saysNot []string
	}{
		{name: "RDS, binlog off", dsn: dsn(rdsHost), in: failed("log_bin"), expect: notAurora,
			says: []string{"backup retention period to at least 1 day"}, saysNot: []string{"Aurora", "my.cnf", "parameter group"}},
		{name: "Aurora, binlog off", dsn: dsn(auroraHost), in: failed("log_bin"), expect: aurora,
			says: []string{"binlog_format to ROW in the DB cluster parameter group", "reboot"}, saysNot: []string{"backup", "my.cnf"}},
		{name: "an Aurora instance endpoint looks like RDS", dsn: dsn(rdsHost), in: failed("log_bin"), expect: aurora,
			says: []string{"cluster parameter group"}, saysNot: []string{"backup"}},
		{name: "an RDS Multi-AZ cluster endpoint looks like Aurora", dsn: dsn(auroraHost), in: failed("log_bin"), expect: notAurora,
			says: []string{"backup"}, saysNot: []string{"Aurora"}},
		{name: "not known which: both", dsn: dsn(rdsHost), in: failed("log_bin"), expect: unread,
			says: []string{"On Amazon RDS, binary", "On Amazon Aurora, set"}, saysNot: []string{"my.cnf"}},
		{name: "RDS, format", dsn: dsn(rdsHost), in: failed("binlog_format"), expect: notAurora,
			says: []string{"binlog_format to ROW in the instance's DB parameter group"}, saysNot: []string{"my.cnf", "PERSIST"}},
		{name: "Aurora, row image", dsn: dsn(auroraHost), in: failed("binlog_row_image"), expect: aurora,
			says: []string{"binlog_row_image to full in the DB cluster parameter group"}},
		{name: "RDS by IP", dsn: dsn("10.0.0.5"), in: failed("log_bin"), expect: func(m sqlmock.Sqlmock) {
			m.ExpectQuery("@@basedir").WillReturnRows(pathRows("/rdsdbbin/mysql/", "/rdsdbdata/db/"))
			notAurora(m)
		}, says: []string{"backup"}},
		{name: "not RDS", dsn: dsn("db1"), in: failed("log_bin"), same: true, expect: func(m sqlmock.Sqlmock) {
			m.ExpectQuery("@@basedir").WillReturnRows(pathRows("/usr/", "/var/lib/mysql/"))
		}},
		{name: "paths unreadable", dsn: dsn("db1"), in: failed("log_bin"), same: true, expect: func(m sqlmock.Sqlmock) {
			m.ExpectQuery("@@basedir").WillReturnError(errors.New("boom"))
		}},
		{name: "a pass asks nothing", dsn: dsn(rdsHost), in: CheckResult{Name: "x", Status: StatusPass}, same: true},
		{name: "a failed read asks nothing", dsn: dsn(rdsHost), in: CheckResult{Name: "x", Status: StatusFail, Remediation: "retry"}, same: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, mock := mockDB(t)
			if c.expect != nil {
				c.expect(mock)
			}
			got := rdsBinlogFix(t.Context(), db, c.dsn, c.in)
			if c.same {
				if got.Remediation != c.in.Remediation || got.Kind != c.in.Kind {
					t.Errorf("changed: %+v", got)
				}
				return
			}
			if got.Status != StatusFail || got.Detail != "d" || got.Kind != "" {
				t.Errorf("%+v", got)
			}
			for _, s := range c.says {
				if !strings.Contains(got.Remediation, s) {
					t.Errorf("lacks %q: %s", s, got.Remediation)
				}
			}
			for _, s := range c.saysNot {
				if strings.Contains(got.Remediation, s) {
					t.Errorf("says %q: %s", s, got.Remediation)
				}
			}
			t.Log(got.Remediation)
		})
	}
}

func TestSchemaGrantsRemediationNamesTheSchemas(t *testing.T) {
	for _, c := range []struct {
		name    string
		schemas []string
		cu      any
		says    []string
	}{
		{"the chosen ones", []string{"shop", "a`b"}, "dbtrail@10.0.0.5", []string{"  GRANT SELECT, SHOW VIEW ON `shop`.* TO `dbtrail`@`10.0.0.5`;\n", "ON `a``b`.* TO"}},
		{"none chosen", nil, "dbtrail@%", []string{"GRANT SELECT, SHOW VIEW ON <schema>.* TO `dbtrail`@`%`;"}},
		{"account unreadable", []string{"shop"}, "", []string{"GRANT SELECT, SHOW VIEW ON `shop`.* TO '<user>'@'%';"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, mock := mockDB(t)
			mock.ExpectQuery("CURRENT_USER").WillReturnRows(sqlmock.NewRows([]string{"u"}).AddRow(c.cu))
			got := schemaGrantsRemediation(t.Context(), db, c.schemas)
			if strings.Contains(got, "*.*") {
				t.Errorf("grants everything:\n%s", got)
			}
			for _, s := range c.says {
				if !strings.Contains(got, s) {
					t.Errorf("lacks %q:\n%s", s, got)
				}
			}
			t.Log(got)
		})
	}
}
