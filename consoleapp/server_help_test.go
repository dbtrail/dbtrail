package consoleapp

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func flat(s string) string { return strings.Join(strings.Fields(s), " ") }

// Someone with a PostgreSQL server reads no other database's name in the help
// of server, of any of its commands, or in its line of the general help. The
// lowercase words are the mysql client and the values --flavor takes.
func TestServerHelpIsForEitherDatabase(t *testing.T) {
	check := func(name, text string) {
		t.Helper()
		t.Logf("%s\n%s", name, text)
		for _, not := range []string{"MySQL", "MYSQL", "MariaDB", "your mysql", "your mariadb"} {
			if strings.Contains(text, not) {
				t.Errorf("%s says %q:\n%s", name, not, text)
			}
		}
	}
	check("server --help", mainHelp(t, "server", "--help"))
	help := map[string]string{}
	for _, sub := range serverCmd.Commands() {
		help[sub.Name()] = mainHelp(t, "server", sub.Name(), "--help")
		check(sub.Name(), help[sub.Name()])
	}
	// What each family has to find there.
	for cmd, wants := range map[string][]string{
		"add": {
			"server add --flavor postgres -h pg1 -u dbtrail -p -d shop --publication bintrail_pub",
			"CREATE ROLE dbtrail WITH LOGIN REPLICATION PASSWORD",
			"Without --flavor postgres, DBTrail's user",
			"CREATE USER 'dbtrail'@'%' IDENTIFIED BY",
			"GRANT RELOAD, BACKUP_ADMIN, PROCESS, SHOW VIEW ON *.* TO 'dbtrail'@'%';",
			"With --flavor mariadb there is no BACKUP_ADMIN",
			"GRANT SELECT ON mysql.rds_configuration TO 'dbtrail'@'%';",
			"[dbtrail-forward]", "mysql, mariadb or postgres",
		},
		"forward-user": {
			"CREATE ROLE shop_fwd LOGIN PASSWORD", "GRANT SELECT ON ALL TABLES IN SCHEMA public TO shop_fwd;",
			"CREATE USER 'shop_fwd'@'%' IDENTIFIED BY", "GRANT SELECT ON shop.* TO 'shop_fwd'@'%';",
			"port routing on", "3309", "--capture-account",
		},
		"edit": {"psql as the database"},
	} {
		for _, want := range wants {
			if !strings.Contains(help[cmd], want) {
				t.Errorf("server %s --help lacks %q", cmd, want)
			}
		}
	}
	for _, cmd := range []string{"add", "forward-user"} {
		if pg, my := strings.Index(help[cmd], "CREATE ROLE"), strings.Index(help[cmd], "CREATE USER"); pg < 0 || my < pg {
			t.Errorf("%s: CREATE ROLE at %d, CREATE USER at %d", cmd, pg, my)
		}
	}
	found := false
	for line := range strings.SplitSeq(mainHelp(t, "--help"), "\n") {
		if strings.HasPrefix(line, "  server ") {
			found = true
			check("general help", line)
		}
	}
	if !found {
		t.Error("the general help does not list server")
	}
}

// Every text that says any user opens the PostgreSQL port carries the
// exception: the port's two kinds of login.
func TestPGPortAnyUserTextsSayTheException(t *testing.T) {
	texts := pgLinesPrinted(t)
	delete(texts, "port connect") // the psql line alone
	texts["pg-router start-up"] = pgRouterStartupLines(pgRouterSettings{Listen: "127.0.0.1:5433", Workers: 2, Threads: 2, MaxConns: 16}, "2GB", "the default", nil, 1, true)
	for _, p := range []string{"docs/docker.md", "docs/postgres.md", "internal/console/assets/app.js"} {
		b, err := os.ReadFile(filepath.Join("..", filepath.FromSlash(p)))
		if err != nil {
			t.Fatal(err)
		}
		texts[p] = string(b)
	}
	for where, text := range texts {
		want := pgPortUserExcept
		if where == "docs/postgres.md" {
			want = "The username is free, except that a server's application login, used as the username, opens that server and no other, and the monitor login's opens none."
		}
		if !strings.Contains(flat(text), want) {
			t.Errorf("%s lacks %q", where, want)
		}
	}
	t.Log(texts["server add"], texts["port status"], texts["pg-router start-up"])
}
