package doctor

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

// The strings below were read from the published VillageSQL 0.0.8 images
// (villagesql/server:mysql-8.4_0.0.8, :percona-8.4_0.0.8, :mysql-9.7_0.0.8)
// on 2026-12-07, #3466: VERSION() and @@villagesql_server_version.

func TestIsVillageSQL(t *testing.T) {
	for v, want := range map[string]bool{
		"8.4.11-villagesql-0.0.8": true,
		"9.7.2-villagesql-0.0.8":  true,
		"8.4.11-VillageSQL-0.0.8": true,
		"8.4.3":                   false,
		"8.0.45-36":               false, // Percona Server
		"11.4.2-MariaDB":          false,
		"":                        false,
	} {
		if got := IsVillageSQL(v); got != want {
			t.Errorf("IsVillageSQL(%q) = %v, want %v", v, got, want)
		}
	}
}

func TestDescribeVillageSQL(t *testing.T) {
	cases := []struct{ name, version, server, want string }{
		{"mysql 8.4 base", "8.4.11-villagesql-0.0.8", "mysql-8.4_0.0.8", "VillageSQL 0.0.8 on MySQL 8.4.11"},
		{"percona 8.4 base", "8.4.11-villagesql-0.0.8", "percona-8.4_0.0.8", "VillageSQL 0.0.8 on Percona Server 8.4.11"},
		{"mysql 9.7 base", "9.7.2-villagesql-0.0.8", "mysql-9.7_0.0.8", "VillageSQL 0.0.8 on MySQL 9.7.2"},
		// Case and spaces around either value do not change the answer.
		{"upper case", "8.4.11-VILLAGESQL-0.0.8", " Percona-8.4_0.0.8\n", "VillageSQL 0.0.8 on Percona Server 8.4.11"},
		// No release after the base: the one VERSION() carries.
		{"no release in the variable", "8.4.11-villagesql-0.0.9", "mysql-8.4", "VillageSQL 0.0.9 on MySQL 8.4.11"},
		// Nothing to say: the caller keeps its plain line.
		{"not villagesql", "8.4.3", "mysql-8.4_0.0.8", ""},
		{"empty variable", "8.4.11-villagesql-0.0.8", "", ""},
		{"unknown base", "8.4.11-villagesql-0.0.8", "mariadb-11.4_0.0.8", ""},
		{"no version", "", "mysql-8.4_0.0.8", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := DescribeVillageSQL(c.version, c.server); got != c.want {
				t.Errorf("DescribeVillageSQL(%q, %q) = %q, want %q", c.version, c.server, got, c.want)
			}
		})
	}
}

var villageSQLVarQuery = regexp.QuoteMeta("SELECT @@villagesql_server_version")

// The source connection check names a VillageSQL and its code base, which is
// what server add's checks, doctor and the web interface's check cards show.
func TestCheckSourceConnection_namesVillageSQL(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT VERSION()")).
		WillReturnRows(sqlmock.NewRows([]string{"VERSION()"}).AddRow("8.4.11-villagesql-0.0.8"))
	mock.ExpectQuery(villageSQLVarQuery).
		WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow("percona-8.4_0.0.8"))
	got, version := checkSourceConnection(context.Background(), db)
	if got.Status != StatusPass || got.Detail != "VillageSQL 0.0.8 on Percona Server 8.4.11" {
		t.Errorf("check = %+v", got)
	}
	if version != "8.4.11-villagesql-0.0.8" {
		t.Errorf("version = %q: the raw VERSION() must reach the rows that read it", version)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

// The variable is asked only of a VillageSQL: a nil *sql.DB panics on any
// query, so a plain MySQL or MariaDB that got one more query fails here
// (sqlmock would not: it reports unmet expectations, never a surplus query).
func TestSourceDescription_asksNothingMoreOfOtherServers(t *testing.T) {
	for _, v := range []string{"8.4.3", "8.0.45-36", "11.4.2-MariaDB", ""} {
		if got := sourceDescription(context.Background(), (*sql.DB)(nil), v); got != "MySQL "+v {
			t.Errorf("sourceDescription(%q) = %q", v, got)
		}
	}
}

// The check is about the connection: a variable that cannot be read, or reads
// NULL or something unknown, keeps the line it always had and never fails.
func TestSourceDescription_fallsBackToThePlainLine(t *testing.T) {
	for name, expect := range map[string]func(sqlmock.Sqlmock){
		"error": func(m sqlmock.Sqlmock) { m.ExpectQuery(villageSQLVarQuery).WillReturnError(errors.New("Unknown system variable")) },
		"null": func(m sqlmock.Sqlmock) {
			m.ExpectQuery(villageSQLVarQuery).WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow(nil))
		},
		"unknown base": func(m sqlmock.Sqlmock) {
			m.ExpectQuery(villageSQLVarQuery).WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow("other-1.0_0.0.8"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			expect(mock)
			if got := sourceDescription(context.Background(), db, "8.4.11-villagesql-0.0.8"); got != "MySQL 8.4.11-villagesql-0.0.8" {
				t.Errorf("got %q", got)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
		})
	}
}
