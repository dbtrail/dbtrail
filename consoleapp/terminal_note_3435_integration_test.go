//go:build integration

package consoleapp

import (
	"context"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3435, end to end through the real port and a real MySQL: a connection
// whose client names itself mysql or mysqlsh gets, with each statement the
// copy or MySQL answers, one note saying which; every other connection gets
// nothing new. The source's orders say "live", the copy's "copy".
func TestIntegrationTerminalAnswerNote_3435(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)
	srcDB, srcName := testutil.CreateTestDB(t)
	for _, q := range []string{
		"CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, status VARCHAR(32))",
		"INSERT INTO orders VALUES (1,'live'),(2,'live'),(3,'live')",
		"ANALYZE TABLE orders",
	} {
		if _, err := srcDB.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	sourceDSN := testutil.IntegrationDSN(srcName)
	baseDir := t.TempDir()
	writeRoutingBaseline(t, baseDir, srcName, time.Minute, 2)
	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg,
		FlashbackListen: "127.0.0.1:3308", ReadRouting: console.ReadRoutingConfig{MaxCopyAge: time.Hour, ScanRows: 2},
		StatementShape: readrouter.Fingerprint})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() {
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{RouteMaxCopyAge: time.Hour, RoutePolicy: readrouter.Policy{ScanRows: 2}, RouteStatus: true})
		close(served)
	}()
	t.Cleanup(func() { cancel(); <-served })
	addr := ln.Addr().String()

	// The scan rule at 2 rows: the point lookup is MySQL's (cheap_plan), the
	// GROUP BY over the 3-row table the copy's.
	const lookup = "SELECT status FROM orders WHERE id = 1"
	const scan = "SELECT status, count(*) FROM orders GROUP BY status"

	connect := func(t *testing.T, user string, attrs map[string]string) *client.Conn {
		t.Helper()
		c, err := client.Connect(addr, user, "tok", srcName, func(c *client.Conn) error {
			c.SetAttributes(attrs)
			return nil
		})
		if err != nil {
			t.Fatalf("connect as %s: %v", user, err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	// ask runs q and SHOW WARNINGS after it: q's first cell, the count its
	// answer carried, and the warnings as "Level|Code|Message".
	ask := func(t *testing.T, c *client.Conn, q string) (string, uint16, []string) {
		t.Helper()
		r, err := c.Execute(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		first := ""
		if r.Resultset != nil && len(r.Values) > 0 {
			first, _ = r.GetString(0, 0)
		}
		w, err := c.Execute("SHOW WARNINGS")
		if err != nil {
			t.Fatalf("SHOW WARNINGS after %s: %v", q, err)
		}
		var shown []string
		for i := range w.Values {
			level, _ := w.GetString(i, 0)
			code, _ := w.GetString(i, 1)
			msg, _ := w.GetString(i, 2)
			shown = append(shown, level+"|"+code+"|"+msg)
		}
		return first, r.Warnings, shown
	}
	noted := func(t *testing.T, c *client.Conn, copyOnly bool) {
		t.Helper()
		if !copyOnly {
			side, n, shown := ask(t, c, lookup)
			if side != "live" || n != 1 || len(shown) != 1 || shown[0] != "Note|1105|answered by MySQL: cheap_plan" {
				t.Errorf("lookup: %s, %d warning(s), %q; want MySQL's row and its note", side, n, shown)
			}
			// MySQL's own warnings stay: SHOW WARNINGS lists them, then the
			// note. The count on a resultset MySQL streamed is the note's
			// alone: go-mysql's client does not read the count off the packet
			// that ends a resultset under CLIENT_DEPRECATE_EOF, which the
			// port's connection to a MySQL source uses (session tracking,
			// #2127), so on such a source the port has never had MySQL's
			// count there, for any client.
			_, n, shown = ask(t, c, "SELECT 1/0")
			if n != 1 || len(shown) != 2 || shown[0] != "Warning|1365|Division by 0" || !strings.HasPrefix(shown[1], "Note|1105|answered by MySQL: ") {
				t.Errorf("SELECT 1/0: %d warning(s), %q; want 1 and MySQL's warning listed before the note", n, shown)
			}
			// On an OK the count is MySQL's and one more.
			_, n, shown = ask(t, c, "SET @x = CAST('1a' AS UNSIGNED)")
			if n != 2 || len(shown) != 2 || !strings.HasPrefix(shown[0], "Warning|1292|") || shown[1] != "Note|1105|answered by MySQL: session_setting" {
				t.Errorf("SET with a warning: %d warning(s), %q; want MySQL's and the note", n, shown)
			}
		}
		side, n, shown := ask(t, c, scan)
		if side != "copy" || n != 1 || len(shown) != 1 || !strings.HasPrefix(shown[0], "Note|1105|answered by the copy") {
			t.Errorf("scan: %s, %d warning(s), %q; want the copy's row and its note", side, n, shown)
		}
		// The note says what SHOW ROUTER STATUS says of the same answer.
		st, err := c.Execute("SHOW ROUTER STATUS")
		if err != nil {
			t.Fatal(err)
		}
		status := map[string]string{}
		for i := range st.Values {
			k, _ := st.GetString(i, 0)
			v, _ := st.GetString(i, 1)
			status[k] = v
		}
		want := "Note|1105|answered by the copy"
		if at := status["last_answer_indexed_through"]; at != "unknown" {
			unit := "seconds"
			if status["last_answer_age_seconds"] == "1" {
				unit = "second"
			}
			want += ", data indexed through " + at + " (" + status["last_answer_age_seconds"] + " " + unit + " old)"
		}
		if status["last_answer"] != "copy" || len(shown) != 1 || shown[0] != want {
			t.Errorf("the note %q, SHOW ROUTER STATUS %v: want %q", shown, status, want)
		}
		// SHOW ROUTER STATUS is the port's own: nothing on it, nothing left.
		if _, n, shown := ask(t, c, "SHOW ROUTER STATUS"); n != 0 || len(shown) != 0 {
			t.Errorf("SHOW ROUTER STATUS: %d warning(s), %q", n, shown)
		}
	}
	quiet := func(t *testing.T, c *client.Conn, copyOnly bool) {
		t.Helper()
		qs := []string{scan}
		if !copyOnly {
			qs = append(qs, lookup)
		}
		for _, q := range qs {
			if _, n, shown := ask(t, c, q); n != 0 || len(shown) != 0 {
				t.Errorf("%s: %d warning(s), %q; want none", q, n, shown)
			}
		}
	}

	for _, name := range []string{"mysql", "mysqlsh"} {
		t.Run(name+" routed", func(t *testing.T) { noted(t, connect(t, ent.ID, map[string]string{"program_name": name}), false) })
		t.Run(name+" on the copy alone", func(t *testing.T) {
			noted(t, connect(t, ent.ID+copyOnlySuffix, map[string]string{"program_name": name}), true)
		})
	}
	for _, attrs := range []map[string]string{nil, {"program_name": "mysqldump"}, {"program_name": "MySQL"}} {
		t.Run("not a terminal "+attrs["program_name"], func(t *testing.T) {
			quiet(t, connect(t, ent.ID, attrs), false)
			quiet(t, connect(t, ent.ID+copyOnlySuffix, attrs), true)
		})
	}
	// A change of user and a reset bind the connection again: the client is
	// the same program, and the note stays.
	t.Run("after a change of user and a reset", func(t *testing.T) {
		c := connect(t, ent.ID, map[string]string{"program_name": "mysql"})
		if r := changeUser(t, c, ent.ID, "tok", srcName); r.code != 0 || r.closed {
			t.Fatalf("change user: %+v", r)
		}
		noted(t, c, false)
		if r := resetConnection(t, c); r.code != 0 || r.closed {
			t.Fatalf("reset: %+v", r)
		}
		if _, err := c.Execute("USE " + srcName); err != nil {
			t.Fatal(err)
		}
		noted(t, c, false)
		d := connect(t, ent.ID, nil)
		if r := changeUser(t, d, ent.ID, "tok", srcName); r.code != 0 || r.closed {
			t.Fatalf("change user: %+v", r)
		}
		quiet(t, d, false)
	})

	// The real clients, when on PATH: what a person sees.
	host, port, _ := net.SplitHostPort(addr)
	if bin, err := exec.LookPath("mysql"); err != nil {
		t.Log("no mysql client on PATH: the real client's leg did not run")
	} else {
		script := lookup + ";\n" + scan + ";\n\\W\n" + lookup + ";\n" + scan + ";\nSELECT 1/0;\nSET @x = CAST('1a' AS UNSIGNED);\n"
		cmd := exec.Command(bin, "-h", host, "-P", port, "-u", ent.ID, "-ptok", "-t", "-vvv", srcName)
		cmd.Stdin = strings.NewReader(script)
		out, err := cmd.CombinedOutput()
		t.Logf("mysql client, real output:\n%s", out)
		if err != nil {
			t.Fatalf("mysql client: %v", err)
		}
		for _, want := range []string{
			"1 row in set, 1 warning",
			"Note (Code 1105): answered by MySQL: cheap_plan",
			"Note (Code 1105): answered by the copy",
			"Warning (Code 1365): Division by 0\nNote (Code 1105): answered by MySQL: ",
			"Query OK, 0 rows affected, 2 warnings",
			"Note (Code 1105): answered by MySQL: session_setting",
		} {
			if !strings.Contains(string(out), want) {
				t.Errorf("the mysql client's output has no %q", want)
			}
		}
		// Before \W the client prints the count and not the note.
		if before, _, _ := strings.Cut(string(out), "Note (Code 1105)"); !strings.Contains(before, "1 warning") ||
			strings.Count(string(out), "Note (Code 1105)") != 4 {
			t.Errorf("want the count alone before \\W and the note after each of the four statements after it")
		}
		// A login that asks for another authentication method than the
		// port's: go-mysql does not read the attributes on that login, so
		// there is no note (said in the docs). Logged, not asserted: a later
		// go-mysql that reads them would only make the note appear.
		cmd = exec.Command(bin, "-h", host, "-P", port, "-u", ent.ID, "-ptok", "-t", "-vvv", "--default-auth=caching_sha2_password", srcName)
		cmd.Stdin = strings.NewReader(lookup + ";\n")
		out, err = cmd.CombinedOutput()
		t.Logf("mysql client with --default-auth=caching_sha2_password (err %v), real output:\n%s", err, out)
	}
	if bin, err := exec.LookPath("mysqlsh"); err != nil {
		t.Log("no mysqlsh on PATH: MySQL Shell's leg did not run")
	} else {
		cmd := exec.Command(bin, "--sql", "--mysql", "--host="+host, "--port="+port, "--user="+ent.ID, "--password=tok", "--schema="+srcName,
			"--table", "--show-warnings=true", "--interactive")
		cmd.Stdin = strings.NewReader(lookup + ";\n" + scan + ";\nSELECT 1/0;\nSET @x = CAST('1a' AS UNSIGNED);\n")
		out, err := cmd.CombinedOutput()
		t.Logf("mysqlsh, real output:\n%s", out)
		if err != nil {
			t.Fatalf("mysqlsh: %v", err)
		}
		for _, want := range []string{"answered by MySQL: cheap_plan", "answered by the copy"} {
			if !strings.Contains(string(out), want) {
				t.Errorf("MySQL Shell's output has no %q", want)
			}
		}
	}
}
