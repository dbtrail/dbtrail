//go:build integration

package mydumperlock

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// LockTablesOn against what LOCK TABLES itself answers: covered locks, missing
// is denied, and what it will not decide is only logged. With the GRANT it
// suggests for a missing one, LOCK TABLES works.
func TestIntegrationLockTablesOnAgreesWithTheServer(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	admin, schema := testutil.CreateTestDB(t)
	run := func(q string) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if !strings.Contains(schema, "_") {
		t.Fatalf("the test needs an underscore in its schema, got %q", schema)
	}
	var version string
	if err := admin.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	n := time.Now().UnixNano() % 1_000_000_000
	esc := strings.ReplaceAll(schema, "_", `\_`)
	wild := schema[:len(schema)-1] + "%"
	role := fmt.Sprintf("ltcr%d", n)
	run("CREATE TABLE t (id INT PRIMARY KEY)")
	run("CREATE ROLE " + role)
	run("GRANT LOCK TABLES, SELECT ON `" + schema + "`.* TO " + role)
	t.Cleanup(func() { _, _ = admin.Exec("DROP ROLE " + role) })
	base := testutil.BaseDSN()
	addr := base[strings.LastIndex(base, "@")+1:]
	for i, c := range []struct {
		name   string
		grants []string // the privileges and what they are ON
		role   string
		want   string // covered, missing, unsure
		ansi   bool
	}{
		{name: "select only", grants: []string{"SELECT ON `" + schema + "`.*"}, want: "missing"},
		{name: "global", grants: []string{"SELECT, LOCK TABLES ON *.*"}, want: "covered"},
		{name: "schema", grants: []string{"SELECT, LOCK TABLES ON `" + schema + "`.*"}, want: "covered"},
		{name: "schema, escaped", grants: []string{"SELECT, LOCK TABLES ON `" + esc + "`.*"}, want: "covered"},
		{name: "escaped, select only", grants: []string{"SELECT ON `" + esc + "`.*"}, want: "missing"},
		{name: "wildcard", grants: []string{"SELECT, LOCK TABLES ON `" + wild + "`.*"}, want: "covered"},
		{name: "wildcard beside its own", grants: []string{"SELECT ON `" + schema + "`.*", "LOCK TABLES ON `" + wild + "`.*"}, want: "unsure"},
		{name: "another schema", grants: []string{"SELECT ON `" + schema + "`.*", "LOCK TABLES ON `other" + schema + "`.*"}, want: "missing"},
		{name: "role active", grants: []string{"USAGE ON *.*"}, role: "default", want: "covered"},
		{name: "role not active", grants: []string{"SELECT ON `" + schema + "`.*"}, role: "granted", want: "missing"},
		{name: "ANSI_QUOTES, escaped, select only", grants: []string{"SELECT ON `" + esc + "`.*"}, want: "missing", ansi: true},
		{name: "ANSI_QUOTES, schema", grants: []string{"SELECT, LOCK TABLES ON `" + schema + "`.*"}, want: "covered", ansi: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			user := fmt.Sprintf("ltc%d_%d", n, i)
			acct := "'" + user + "'@'%'"
			run("CREATE USER " + acct + " IDENTIFIED BY 'Ltc-pw-1'")
			t.Cleanup(func() { _, _ = admin.Exec("DROP USER " + acct) })
			for _, g := range c.grants {
				run("GRANT " + g + " TO " + acct)
			}
			if c.role != "" {
				run("GRANT " + role + " TO " + acct)
			}
			if c.role == "default" {
				if _, err := admin.Exec("SET DEFAULT ROLE " + role + " TO " + acct); err != nil {
					run("SET DEFAULT ROLE " + role + " FOR " + acct) // MariaDB
				}
			}
			dsn := user + ":Ltc-pw-1@" + addr + "/"
			if c.ansi {
				dsn += "?sql_mode=%27ANSI_QUOTES%27"
			}
			db, err := sql.Open("mysql", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			locks := func() error {
				conn, err := db.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				if _, err := conn.ExecContext(ctx, "LOCK TABLES "+quoteFor(c.ansi, schema)+".t READ"); err != nil {
					return err
				}
				_, err = conn.ExecContext(ctx, "UNLOCK TABLES")
				return err
			}
			got, err := LockTablesOn(ctx, db, []string{schema})
			if err != nil {
				t.Fatal(err)
			}
			verdict := "covered"
			switch {
			case len(got.Missing) > 0:
				verdict = "missing"
			case len(got.Unsure) > 0:
				verdict = "unsure"
			}
			lerr := locks()
			t.Logf("%s; LOCK TABLES: %v; object %q", verdict, lerr, got.Object[schema])
			if c.role == "default" && strings.Contains(version, "MariaDB") {
				// MariaDB's SHOW GRANTS FOR CURRENT_USER() leaves an active
				// role's privileges out. The full read's own check reads the
				// same lines and refuses, so the answer here is missing too.
				if verdict != "missing" || lerr != nil {
					t.Fatalf("got %s, LOCK TABLES said %v", verdict, lerr)
				}
				return
			}
			if verdict != c.want || (c.want == "covered" && lerr != nil) || (c.want == "missing" && lerr == nil) {
				t.Fatalf("got %s (%+v), LOCK TABLES said %v, want %s", verdict, got, lerr, c.want)
			}
			if c.want == "covered" {
				return
			}
			object := got.Object[schema]
			if object == "" {
				object = "`" + schema + "`.*"
			}
			run("GRANT LOCK TABLES ON " + object + " TO " + acct)
			if err := locks(); err != nil {
				t.Errorf("after GRANT LOCK TABLES ON %s: %v", object, err)
			}
			if got, err := LockTablesOn(ctx, db, []string{schema}); err != nil || len(got.Missing) > 0 {
				t.Errorf("after the GRANT: %+v %v", got, err)
			}
		})
	}
}

func quoteFor(ansi bool, name string) string {
	if ansi {
		return `"` + name + `"`
	}
	return "`" + name + "`"
}

// With no schemas named, a schema with no table in it (empty, or only a view)
// takes no lock and asks for no grant; one with a table does.
func TestIntegrationLockTablesOnEverySchema(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	with, withName := testutil.CreateTestDB(t)
	_, empty := testutil.CreateTestDB(t)
	views, viewsName := testutil.CreateTestDB(t)
	testutil.MustExec(t, with, "CREATE TABLE t (id INT PRIMARY KEY)")
	testutil.MustExec(t, views, "CREATE VIEW v AS SELECT 1 AS a")
	user := fmt.Sprintf("lte%d", time.Now().UnixNano()%1_000_000_000)
	acct := "'" + user + "'@'%'"
	testutil.MustExec(t, with, "CREATE USER "+acct+" IDENTIFIED BY 'Ltc-pw-1'")
	t.Cleanup(func() { _, _ = with.Exec("DROP USER " + acct) })
	testutil.MustExec(t, with, "GRANT SELECT ON *.* TO "+acct)
	testutil.MustExec(t, with, "GRANT LOCK TABLES ON `"+viewsName+"_x`.* TO "+acct) // somewhere, on none of them
	base := testutil.BaseDSN()
	db, err := sql.Open("mysql", user+":Ltc-pw-1@"+base[strings.LastIndex(base, "@")+1:]+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	got, err := LockTablesOn(ctx, db, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Other tests' schemas may be there too.
	if !slices.Contains(got.Missing, withName) || slices.Contains(got.Missing, empty) || slices.Contains(got.Missing, viewsName) {
		t.Errorf("missing %v, want %s and neither %s nor %s", got.Missing, withName, empty, viewsName)
	}
}
