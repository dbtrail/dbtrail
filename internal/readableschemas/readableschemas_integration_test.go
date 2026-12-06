//go:build integration

package readableschemas

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestIntegrationFind asks a real server, as accounts with each shape of
// grant, which databases they read: the test MySQL, and a MySQL 8.4 with
// BINTRAIL_TEST_MYSQL84_DSN.
func TestIntegrationFind(t *testing.T) {
	t.Run("mysql", func(t *testing.T) {
		testutil.SkipIfNoMySQL(t)
		findOn(t, testutil.BaseDSN())
	})
	if d := os.Getenv("BINTRAIL_TEST_MYSQL84_DSN"); d != "" {
		t.Run("mysql 8.4", func(t *testing.T) { findOn(t, d) })
	}
}

// TestIntegrationFind_MariaDB is the same on the test MariaDB (the CI's
// MariaDB job runs it by name).
func TestIntegrationFind_MariaDB(t *testing.T) {
	testutil.SkipIfNoMariaDB(t)
	findOn(t, testutil.MariaDBBaseDSN())
}

func findOn(t *testing.T, base string) {
	base = strings.TrimSuffix(base, "/")
	root, err := sql.Open("mysql", base+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var version string
	if err := root.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatalf("the server: %v", err)
	}
	maria := strings.Contains(strings.ToLower(version), "mariadb")
	t.Logf("server: %s", version)
	n := time.Now().UnixNano() % 1e8
	db := func(s string) string { return fmt.Sprintf("rs%d_%s", n, s) }
	shop, otra, shop2, caps, empty, trap := db("shop"), db("otra"), db("shop2"), db("Caps"), db("vacia"), db("trap")
	mustExec := func(q string) {
		t.Helper()
		if _, err := root.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var users []string
	t.Cleanup(func() {
		for _, s := range []string{shop, otra, shop2, caps, empty} {
			_, _ = root.Exec("DROP DATABASE IF EXISTS `" + s + "`")
		}
		for _, u := range users {
			_, _ = root.Exec("DROP USER IF EXISTS '" + u + "'@'%'")
		}
		_, _ = root.Exec(fmt.Sprintf("DROP ROLE IF EXISTS 'rs%d_r'", n))
		_, _ = root.Exec(fmt.Sprintf("DROP ROLE IF EXISTS 'rs%d_rg'", n))
		_, _ = root.Exec("DROP DATABASE IF EXISTS `" + trap + "`")
	})
	for _, s := range []string{shop, otra, shop2, caps} {
		mustExec("CREATE DATABASE `" + s + "`")
		mustExec("CREATE TABLE `" + s + "`.t (id INT PRIMARY KEY)")
	}
	mustExec("CREATE DATABASE `" + empty + "`")
	user := func(name string, grants ...string) string {
		u := fmt.Sprintf("rs%d_%s", n, name)
		users = append(users, u)
		mustExec("CREATE USER '" + u + "'@'%' IDENTIFIED BY 'Rs-pass-1'")
		for _, g := range grants {
			mustExec(strings.ReplaceAll(g, "{u}", "'"+u+"'@'%'"))
		}
		return u
	}
	find := func(u string) Result {
		t.Helper()
		cfg, err := mysql.ParseDSN(base + "/")
		if err != nil {
			t.Fatal(err)
		}
		cfg.User, cfg.Passwd, cfg.TLSConfig = u, "Rs-pass-1", "preferred"
		udb, err := sql.Open("mysql", cfg.FormatDSN())
		if err != nil {
			t.Fatal(err)
		}
		defer udb.Close()
		udb.SetMaxOpenConns(4) // as the console's connection
		udb.SetMaxIdleConns(4)
		r, err := Find(context.Background(), udb)
		if err != nil {
			t.Fatalf("%s: %v", u, err)
		}
		// Only this test's databases: the server holds others' too.
		mine := func(in []string) []string {
			var out []string
			for _, s := range in {
				if strings.HasPrefix(strings.ToLower(s), fmt.Sprintf("rs%d_", n)) {
					out = append(out, s)
				}
			}
			return out
		}
		r.Schemas, r.Unreadable = mine(r.Schemas), mine(r.Unreadable)
		return r
	}
	check := func(name string, got Result, want Result) {
		t.Helper()
		if got.All != want.All || got.Role != want.Role || !slices.Equal(got.Schemas, want.Schemas) || !slices.Equal(got.Unreadable, want.Unreadable) {
			t.Errorf("%s: got %+v, want %+v", name, got, want)
		} else {
			t.Logf("%s: %+v", name, got)
		}
	}
	sorted := func(s ...string) []string { slices.Sort(s); return s }

	check("SELECT on *.*", find(user("glob", "GRANT SELECT ON *.* TO {u}")), Result{All: true})
	check("the Quick Start's grants (SELECT, SHOW VIEW on shop)",
		find(user("qs", "GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, PROCESS ON *.* TO {u}", "GRANT SELECT, SHOW VIEW ON `"+shop+"`.* TO {u}")),
		Result{Schemas: []string{shop}})
	check("INSERT on otra beside SELECT on shop",
		find(user("ins", "GRANT SELECT ON `"+shop+"`.* TO {u}", "GRANT INSERT ON `"+otra+"`.* TO {u}")),
		Result{Schemas: []string{shop}, Unreadable: []string{otra}})
	check("SELECT on one table", find(user("tbl", "GRANT SELECT ON `"+shop+"`.t TO {u}")), Result{Unreadable: []string{shop}})
	check("no read privilege", find(user("none", "GRANT REPLICATION SLAVE ON *.* TO {u}")), Result{})
	check("a pattern, rsN\\_shop%",
		find(user("pat", fmt.Sprintf("GRANT SELECT ON `rs%d\\_shop%%`.* TO {u}", n))),
		Result{Schemas: sorted(shop, shop2)})
	check("_ in a pattern matches any one character",
		find(user("und", fmt.Sprintf("GRANT SELECT ON `rs%d_sho_`.* TO {u}", n))),
		Result{Schemas: []string{shop}})
	check("capitals kept", find(user("caps", "GRANT SELECT ON `"+caps+"`.* TO {u}")), Result{Schemas: []string{caps}})
	check("an empty database it reads", find(user("empty", "GRANT SELECT ON `"+empty+"`.* TO {u}")), Result{Schemas: []string{empty}})

	role := fmt.Sprintf("rs%d_r", n)
	mustExec("CREATE ROLE '" + role + "'")
	mustExec("GRANT SELECT ON `" + shop + "`.* TO '" + role + "'")
	def := "SET DEFAULT ROLE '" + role + "' TO {u}"
	if maria {
		def = "SET DEFAULT ROLE '" + role + "' FOR {u}"
	}
	check("a default role", find(user("role", "GRANT '"+role+"' TO {u}", def)), Result{Schemas: []string{shop}, Role: true})
	check("a role not active on login", find(user("rolenodef", "GRANT '"+role+"' TO {u}")), Result{Role: true})

	// SELECT on *.* through a role active on login.
	roleAll := fmt.Sprintf("rs%d_rg", n)
	mustExec("CREATE ROLE '" + roleAll + "'")
	mustExec("GRANT SELECT ON *.* TO '" + roleAll + "'")
	defAll := strings.ReplaceAll(def, role, roleAll)
	got := find(user("roleall", "GRANT '"+roleAll+"' TO {u}", defAll))
	t.Logf("SELECT on *.* through a default role: %+v", got)
	if !maria && !got.All {
		t.Errorf("SELECT on *.* through a default role: got %+v, want every database", got)
	}
	// MariaDB's SHOW GRANTS names the role, not its SELECT on *.*: a list
	// of every database there is now (measured on 11.4).
	if maria && (got.All || !slices.Contains(got.Schemas, shop) || !slices.Contains(got.Schemas, otra)) {
		t.Errorf("SELECT on *.* through a default role on MariaDB: got %+v, want a list of every database", got)
	}

	// An account allowed one connection at a time, with 300 databases: the
	// probes that run at once are refused (1226) and Find goes on one at a
	// time.
	const many = 300
	for i := range many {
		mustExec(fmt.Sprintf("CREATE DATABASE `rs%d_mc_%03d`", n, i))
	}
	t.Cleanup(func() {
		for i := range many {
			_, _ = root.Exec(fmt.Sprintf("DROP DATABASE IF EXISTS `rs%d_mc_%03d`", n, i))
		}
	})
	mc := user("mc", fmt.Sprintf("GRANT SELECT ON `rs%d\\_mc\\_%%`.* TO {u}", n), "ALTER USER {u} WITH MAX_USER_CONNECTIONS 1")
	if got := find(mc); len(got.Schemas) != many || got.All {
		t.Errorf("MAX_USER_CONNECTIONS 1: got %d databases (%+v), want %d", len(got.Schemas), got.All, many)
	} else {
		t.Logf("MAX_USER_CONNECTIONS 1: all %d databases found", many)
	}

	// A real table named like the probe, readable alone: its database is
	// still not read as a whole.
	mustExec("CREATE DATABASE `" + trap + "`")
	mustExec("CREATE TABLE `" + trap + "`.dbtrail_readable_probe (id INT)")
	check("SELECT on a real table named like the probe",
		find(user("trap", "GRANT SELECT ON `"+trap+"`.dbtrail_readable_probe TO {u}")), Result{Unreadable: []string{trap}})

	if maria {
		return // no partial revokes
	}
	var was int
	if err := root.QueryRow("SELECT @@GLOBAL.partial_revokes").Scan(&was); err != nil {
		t.Fatal(err)
	}
	mustExec("SET GLOBAL partial_revokes = ON")
	pr := user("pr", "GRANT SELECT ON *.* TO {u}", "REVOKE SELECT ON `"+otra+"`.* FROM {u}")
	got = find(pr)
	// Every other database on the server is readable too: only otra must
	// be out, and the answer must be a list.
	if got.All || !slices.Contains(got.Schemas, shop) || slices.Contains(got.Schemas, otra) {
		t.Errorf("SELECT on *.* revoked on otra: got %+v, want a list without %s", got, otra)
	} else {
		t.Logf("SELECT on *.* revoked on otra: a list of %d of this test's databases, without it", len(got.Schemas))
	}
	mustExec("DROP USER '" + pr + "'@'%'")
	// REVOKE SELECT ON mysql.*, as the least-privilege setup suggests:
	// nothing recorded is taken back, so still every database.
	prs := user("prsys", "GRANT SELECT ON *.* TO {u}", "REVOKE SELECT ON mysql.* FROM {u}")
	check("SELECT on *.* revoked on mysql only", find(prs), Result{All: true})
	mustExec("DROP USER '" + prs + "'@'%'")
	if was == 0 {
		mustExec("SET GLOBAL partial_revokes = OFF")
	}
}
