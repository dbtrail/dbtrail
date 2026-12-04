package mydumperlock

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

// The schema-by-schema answer the checks of a new RDS server give before the
// first copy.
func TestLockTablesOn(t *testing.T) {
	const repl = "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `d`@`h`"
	sel := func(db string) string { return "GRANT SELECT, SHOW VIEW ON " + db + " TO `d`@`h`" }
	lock := func(db string) string { return "GRANT LOCK TABLES ON " + db + " TO `d`@`h`" }
	both := func(db string) string { return "GRANT SELECT, LOCK TABLES ON " + db + " TO `d`@`h`" }
	for _, c := range []struct {
		name            string
		grants          []string
		schemas         []string
		partial         string // "", "0", "1", "1193", "err": the answer to @@partial_revokes
		missing, unsure []string
		object          map[string]string
	}{
		{name: "none", grants: []string{repl, sel("`shop`.*")}, schemas: []string{"shop"}, missing: []string{"shop"}, object: map[string]string{"shop": "`shop`.*"}},
		{name: "global", grants: []string{"GRANT SELECT, LOCK TABLES ON *.* TO `d`@`h`"}, schemas: []string{"shop"}},
		{name: "all privileges", grants: []string{"GRANT ALL PRIVILEGES ON *.* TO `d`@`h` WITH GRANT OPTION"}, schemas: []string{"shop"}},
		{name: "on the schema", grants: []string{repl, both("`shop`.*")}, schemas: []string{"shop"}, object: map[string]string{"shop": "`shop`.*"}},
		{name: "on the schema, ALL", grants: []string{"GRANT ALL PRIVILEGES ON `shop`.* TO `d`@`h`"}, schemas: []string{"shop"}, object: map[string]string{"shop": "`shop`.*"}},
		{name: "on another schema only, which the copy's own check takes", grants: []string{sel("`shop`.*"), both("`other`.*")}, schemas: []string{"shop"}, missing: []string{"shop"}, object: map[string]string{"shop": "`shop`.*"}},
		{name: "one of two", grants: []string{both("`a`.*"), sel("`b`.*")}, schemas: []string{"a", "b"}, missing: []string{"b"}, object: map[string]string{"a": "`a`.*", "b": "`b`.*"}},
		{name: "a name that starts the same", grants: []string{both("`shop2`.*")}, schemas: []string{"shop"}, missing: []string{"shop"}},
		{name: "underscore, escaped", grants: []string{sel("`my\\_shop`.*")}, schemas: []string{"my_shop"}, missing: []string{"my_shop"}, object: map[string]string{"my_shop": "`my\\_shop`.*"}},
		{name: "underscore, escaped, with it", grants: []string{both("`my\\_shop`.*")}, schemas: []string{"my_shop"}, object: map[string]string{"my_shop": "`my\\_shop`.*"}},
		{name: "underscore, plain, is the name itself", grants: []string{both("`my_shop`.*")}, schemas: []string{"my_shop"}, object: map[string]string{"my_shop": "`my_shop`.*"}},
		{name: "underscore as a wildcard", grants: []string{both("`my_shop`.*")}, schemas: []string{"myXshop"}, partial: "0"},
		{name: "underscore is one character, not a byte", grants: []string{both("`my_shop`.*")}, schemas: []string{"myñshop"}, partial: "1193"},
		{name: "escaped underscore is no wildcard", grants: []string{both("`my\\_shop`.*")}, schemas: []string{"myXshop"}, missing: []string{"myXshop"}},
		{name: "percent", grants: []string{both("`sh%`.*")}, schemas: []string{"shop"}, partial: "0"},
		{name: "percent on MariaDB, no partial_revokes there", grants: []string{both("`sh%`.*")}, schemas: []string{"shop"}, partial: "1193"},
		{name: "percent is literal with partial_revokes", grants: []string{both("`sh%`.*")}, schemas: []string{"shop"}, partial: "1", missing: []string{"shop"}},
		{name: "percent, partial_revokes unreadable", grants: []string{both("`sh%`.*")}, schemas: []string{"shop"}, partial: "err"},
		{name: "percent that does not match", grants: []string{both("`x%`.*")}, schemas: []string{"shop"}, missing: []string{"shop"}},
		{name: "a wildcard beside a grant that names it: MySQL reads one row", grants: []string{sel("`shop`.*"), lock("`sh%`.*")}, schemas: []string{"shop"}, unsure: []string{"shop"}, object: map[string]string{"shop": "`shop`.*"}},
		{name: "two spellings, one without", grants: []string{sel("`my\\_shop`.*"), lock("`my_shop`.*")}, schemas: []string{"my_shop"}, unsure: []string{"my_shop"}},
		{name: "two spellings, neither", grants: []string{sel("`my\\_shop`.*"), sel("`my_shop`.*")}, schemas: []string{"my_shop"}, missing: []string{"my_shop"}},
		{name: "two wildcards, one without", grants: []string{sel("`sh%`.*"), lock("`s%`.*")}, schemas: []string{"shop"}, unsure: []string{"shop"}},
		{name: "other capitals", grants: []string{both("`Shop`.*")}, schemas: []string{"shop"}, unsure: []string{"shop"}},
		{name: "a pattern in other capitals (lower_case_table_names=1)", grants: []string{both("`qa%`.*")}, schemas: []string{"QA_shop"}, unsure: []string{"QA_shop"}},
		{name: "a pattern in other capitals without it", grants: []string{sel("`qa%`.*")}, schemas: []string{"QA_shop"}, missing: []string{"QA_shop"}},
		{name: "other capitals without it", grants: []string{sel("`Shop`.*")}, schemas: []string{"shop"}, missing: []string{"shop"}},
		{name: "ANSI_QUOTES", grants: []string{`GRANT SELECT ON "my\_shop".* TO "d"@"h"`}, schemas: []string{"my_shop"}, missing: []string{"my_shop"}, object: map[string]string{"my_shop": "`my\\_shop`.*"}},
		{name: "ANSI_QUOTES with it", grants: []string{`GRANT SELECT, LOCK TABLES ON "shop".* TO "d"@"h"`}, schemas: []string{"shop"}, object: map[string]string{"shop": "`shop`.*"}},
		{name: "MariaDB's hash after the account", grants: []string{"GRANT LOCK TABLES ON *.* TO `d`@`h` IDENTIFIED BY PASSWORD '*AB12'"}, schemas: []string{"shop"}},
		{name: "ALL on a table has no LOCK TABLES", grants: []string{"GRANT ALL PRIVILEGES ON `shop`.`t` TO `d`@`h`"}, schemas: []string{"shop"}, missing: []string{"shop"}},
		{name: "an active role's privileges are listed", grants: []string{both("`shop`.*"), "GRANT `r`@`%` TO `d`@`h`"}, schemas: []string{"shop"}, object: map[string]string{"shop": "`shop`.*"}},
		{name: "a role not active gives nothing", grants: []string{repl, "GRANT `r`@`%` TO `d`@`h`"}, schemas: []string{"shop"}, missing: []string{"shop"}},
		{name: "global taken back on the schema", grants: []string{"GRANT LOCK TABLES ON *.* TO `d`@`h`", "REVOKE LOCK TABLES ON `shop`.* FROM `d`@`h`"}, schemas: []string{"shop", "b"}, missing: []string{"shop"}},
		{name: "global taken back on a pattern", grants: []string{"GRANT LOCK TABLES ON *.* TO `d`@`h`", "REVOKE LOCK TABLES ON `s%`.* FROM `d`@`h`"}, schemas: []string{"shop"}, unsure: []string{"shop"}},
		{name: "a backquote in the name", grants: []string{both("`a``b`.*")}, schemas: []string{"a`b"}, object: map[string]string{"a`b": "`a``b`.*"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectQuery("SHOW GRANTS FOR CURRENT_USER").WillReturnRows(grantRows(c.grants...))
			switch c.partial {
			case "":
			case "1193":
				mock.ExpectQuery("partial_revokes").WillReturnError(&mysql.MySQLError{Number: 1193})
			case "err":
				mock.ExpectQuery("partial_revokes").WillReturnError(errors.New("boom"))
			default:
				mock.ExpectQuery("partial_revokes").WillReturnRows(sqlmock.NewRows([]string{"v"}).AddRow(c.partial))
			}
			got, err := LockTablesOn(context.Background(), db, c.schemas)
			if c.partial == "err" {
				if err == nil || !strings.Contains(err.Error(), "boom") {
					t.Fatalf("err = %v, want the failed read", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.object == nil {
				c.object = map[string]string{}
			}
			if !reflect.DeepEqual(got, LockTablesCover{Missing: c.missing, Unsure: c.unsure, Object: c.object}) {
				t.Errorf("got %+v", got)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestLockTablesOnEverySchema(t *testing.T) {
	ask := func(t *testing.T, grants []string, schemata *sqlmock.Rows, schemataErr error) (LockTablesCover, error) {
		t.Helper()
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		mock.ExpectQuery("SHOW GRANTS").WillReturnRows(grantRows(grants...))
		switch {
		case schemataErr != nil:
			mock.ExpectQuery("information_schema.TABLES WHERE TABLE_TYPE = .BASE TABLE.").WillReturnError(schemataErr)
		case schemata != nil:
			mock.ExpectQuery("information_schema.TABLES WHERE TABLE_TYPE = .BASE TABLE.").WillReturnRows(schemata)
		}
		got, err := LockTablesOn(context.Background(), db, nil)
		if merr := mock.ExpectationsWereMet(); merr != nil {
			t.Error(merr)
		}
		return got, err
	}
	names := func(n ...string) *sqlmock.Rows {
		r := sqlmock.NewRows([]string{"SCHEMA_NAME"})
		for _, s := range n {
			r.AddRow(s)
		}
		return r
	}
	if got, err := ask(t, []string{"GRANT SELECT ON *.* TO `d`@`h`"}, nil, nil); err != nil || !got.Everywhere {
		t.Errorf("none at all: %+v %v", got, err)
	}
	if got, err := ask(t, []string{"GRANT LOCK TABLES ON *.* TO `d`@`h`"}, names("a", "b"), nil); err != nil || got.Everywhere || got.Missing != nil {
		t.Errorf("global: %+v %v", got, err)
	}
	if got, err := ask(t, []string{"GRANT SELECT ON *.* TO `d`@`h`", "GRANT LOCK TABLES ON `a`.* TO `d`@`h`"}, names("a", "b"), nil); err != nil || !reflect.DeepEqual(got.Missing, []string{"b"}) {
		t.Errorf("one of two: %+v %v", got, err)
	}
	if got, err := ask(t, []string{"GRANT LOCK TABLES ON `a`.* TO `d`@`h`"}, names(), nil); err != nil || !got.NoTables {
		t.Errorf("no table seen: %+v %v", got, err)
	}
	if got, err := ask(t, []string{"GRANT LOCK TABLES ON *.* TO `d`@`h`"}, names(), nil); err != nil || got.NoTables || got.Missing != nil {
		t.Errorf("no table seen, granted on everything: %+v %v", got, err)
	}
	if got, err := ask(t, []string{"GRANT LOCK TABLES ON *.* TO `d`@`h`", "REVOKE LOCK TABLES ON `a`.* FROM `d`@`h`"}, names(), nil); err != nil || !got.NoTables {
		t.Errorf("no table seen, taken back somewhere: %+v %v", got, err)
	}
	if _, err := ask(t, []string{"GRANT LOCK TABLES ON `a`.* TO `d`@`h`"}, nil, errors.New("boom")); err == nil {
		t.Error("an unreadable schema list passed")
	}
}

func TestLockTablesOnUnreadableGrants(t *testing.T) {
	db, mock, _ := sqlmock.New()
	defer db.Close()
	mock.ExpectQuery("SHOW GRANTS").WillReturnError(errors.New("boom"))
	if _, err := LockTablesOn(context.Background(), db, []string{"shop"}); err == nil {
		t.Fatal("unreadable grants passed")
	}
}
