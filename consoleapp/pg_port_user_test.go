package consoleapp

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

// Someone with a PostgreSQL server reads no other database's name in the help
// of port, of any of its commands, or in its line of the general help.
func TestPortHelpIsForEitherDatabase(t *testing.T) {
	check := func(name, text string) {
		t.Helper()
		t.Logf("%s\n%s", name, text)
		if strings.Contains(text, "MySQL") || strings.Contains(strings.ToLower(text), "mariadb") {
			t.Errorf("%s names another database:\n%s", name, text)
		}
	}
	parent := mainHelp(t, "port", "--help")
	check("port --help", parent)
	// The mysql client's part comes after PostgreSQL's.
	if pg, my := strings.Index(parent, "PostgreSQL"), strings.Index(parent, "mysql"); pg < 0 || my < pg {
		t.Errorf("PostgreSQL at %d, the mysql client at %d:\n%s", pg, my, parent)
	}
	for _, want := range []string{`psql "host=127.0.0.1 port=5433 dbname=shop user=dbtrail_connect sslmode=require"`, "mysql -h 127.0.0.1 -P 3309 -u shop -p", "routing on", "max-behind shop 5m", "port cert"} {
		if !strings.Contains(parent, want) {
			t.Errorf("port --help lacks %q", want)
		}
	}
	subs := portCmd.Commands()
	if len(subs) < 8 {
		t.Fatalf("port has %d commands", len(subs))
	}
	for _, sub := range subs {
		check(sub.Name(), mainHelp(t, "port", sub.Name(), "--help"))
	}
	found := false
	for line := range strings.SplitSeq(mainHelp(t, "--help"), "\n") {
		if strings.HasPrefix(line, "  port ") {
			found = true
			check("general help", line)
		}
	}
	if !found {
		t.Error("the general help does not list port")
	}
}

var psqlLineUser = regexp.MustCompile(`port=5433 dbname=.*? user=([^ "]+)`)

// pgLinesPrinted is every psql line the commands print.
func pgLinesPrinted(t *testing.T) map[string]string {
	t.Helper()
	on := true
	var status, added bytes.Buffer
	printPortPG(&status, ctlPort{Enabled: &on}, "staging")
	printNewServerPortPG(&added, &ctlNewServerPort{ctlPort: ctlPort{Enabled: &on}, TurnedOn: true}, "staging", false, portSaved{})
	return map[string]string{
		"port connect": pgPsqlLine("staging"), "port status": status.String(), "server add": added.String(),
		"port --help": mainHelp(t, "port", "--help"), "pg-router --help": mainHelp(t, "pg-router", "--help"),
	}
}

// The user of the printed psql line opens the server the line names, with
// other servers' application logins called what a person, the guide or a
// proxy's set-up would call them.
func TestPGPrintedLineOpensTheServerItNames(t *testing.T) {
	f := newRouterFiles(t)
	if _, err := addServedPG(t, f.owner, console.ServerEntry{Name: "staging", DSN: "u:p@tcp(127.0.0.1:1)/idx_staging"}); err != nil {
		t.Fatal(err)
	}
	for _, login := range []string{"app", "dbtrail"} {
		s, err := addServedPG(t, f.owner, console.ServerEntry{Name: "server-of-" + login, DSN: "u:p@tcp(127.0.0.1:1)/idx_" + login})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.owner.SetPortLogin(s.ID, login, "pw-"+login); err != nil {
			t.Fatal(err)
		}
	}
	f.savePortFile(t, true, "port-pw")
	srv, runner, err := newRouterConsole(f.settings(""), console.SQLPool{Workers: 1, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	srv.RefreshFollowedFiles()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- servePGPort(ctx, srv, ln, 0) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the port did not stop with its context")
		}
	})
	addr := ln.Addr().String()
	// Both logins are in force: the collision the line must not meet, and
	// what someone who connects as app gets, unchanged.
	for _, login := range []string{"app", "dbtrail"} {
		if got := pgLoginCode(t, addr, login, "port-pw", "staging"); got != "28000" {
			t.Fatalf("%s: SQLSTATE %q, want 28000", login, got)
		}
		if got := pgLoginCode(t, addr, login, "pw-"+login, "server-of-"+login); got != "" {
			t.Errorf("%s on its own server: SQLSTATE %q", login, got)
		}
	}
	for where, text := range pgLinesPrinted(t) {
		m := psqlLineUser.FindStringSubmatch(text)
		if m == nil {
			t.Errorf("%s prints no psql line:\n%s", where, text)
			continue
		}
		if got := pgLoginCode(t, addr, m[1], "port-pw", "staging"); got != "" {
			t.Errorf("%s: the line's user %q is refused with %q", where, m[1], got)
		}
	}
}

// The same name everywhere the line is written by hand, dbtrail.sh included.
func TestPGLineUserIsOneNameEverywhere(t *testing.T) {
	root := ".."
	docs, err := filepath.Glob(filepath.Join(root, "docs", "*.md"))
	if err != nil || len(docs) == 0 {
		t.Fatal(docs, err)
	}
	files := append(docs, filepath.Join(root, "README.md"), filepath.Join(root, "docker-compose.yml"))
	seen := 0
	for _, p := range files {
		if filepath.Base(p) == "CHANGELOG.md" {
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range psqlLineUser.FindAllStringSubmatch(string(b), -1) {
			seen++
			if m[1] != pgPortUser {
				t.Errorf("%s: user=%s, want %s", p, m[1], pgPortUser)
			}
		}
	}
	if seen < 6 {
		t.Errorf("%d psql lines found", seen)
	}
	for p, want := range map[string]string{
		filepath.Join(root, "internal", "console", "assets", "app.js"): "' user=" + pgPortUser + ` sslmode=require"'`,
		filepath.Join(root, "dbtrail.sh"):                              "PGUSER=" + pgPortUser + " ",
	} {
		if b, err := os.ReadFile(p); err != nil || !strings.Contains(string(b), want) {
			t.Errorf("%s lacks %q (%v)", p, want, err)
		}
	}
}
