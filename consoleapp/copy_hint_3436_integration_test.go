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
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3436, end to end through the real port and a real MySQL: on a routed
// connection, a statement with /*+ DBTRAIL_COPY */ is answered by the copy
// even where the router would send it to MySQL, one the copy cannot run is
// refused, and MySQL runs neither (not even an EXPLAIN). The source's orders
// say "live", the copy's "copy".
func TestIntegrationCopyHint_3436(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)
	srcDB, srcName := testutil.CreateTestDB(t)
	for _, q := range []string{
		"CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, status VARCHAR(32))",
		"INSERT INTO orders VALUES (1,'live'),(2,'live'),(3,'live')",
		"ANALYZE TABLE orders",
		// only_live is on the source and not in the copy.
		"CREATE TABLE only_live (id INT NOT NULL PRIMARY KEY)",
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
	routeDSN := routeAccountDSN(t, sourceDSN)
	routeCfg, err := drivermysql.ParseDSN(routeDSN)
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srvh", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeDSN, BaselineDir: baseDir})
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

	// ran counts the statements naming the table that the source ran (an
	// EXPLAIN and a PREPARE included) on the port's connections: the
	// statement history of the threads of the account the port forwards
	// with, which is this test's own. Not the digest table, which a shared
	// server may have filled (performance_schema_digests_size), past which
	// new statements are counted under no text at all.
	ran := func(t *testing.T, table string) int {
		t.Helper()
		var n int
		err := srcDB.QueryRow(`SELECT COUNT(*) FROM performance_schema.events_statements_history h
			JOIN performance_schema.threads th ON th.THREAD_ID = h.THREAD_ID
			WHERE th.PROCESSLIST_USER = ? AND h.SQL_TEXT LIKE ?`,
			routeCfg.User, "%"+table+"%").Scan(&n)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	c, err := client.Connect(addr, ent.ID, "tok", srcName, func(c *client.Conn) error {
		c.SetAttributes(map[string]string{"program_name": "mysql"})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	warnings := func(t *testing.T) []string {
		t.Helper()
		w, err := c.Execute("SHOW WARNINGS")
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for i := range w.Values {
			level, _ := w.GetString(i, 0)
			code, _ := w.GetString(i, 1)
			msg, _ := w.GetString(i, 2)
			out = append(out, level+"|"+code+"|"+msg)
		}
		return out
	}

	// A point lookup: a cheap plan, which the router sends to MySQL. With
	// the hint, the copy answers it and MySQL runs nothing of it.
	const lookup = "SELECT status FROM orders WHERE id = 1"
	r, err := c.Execute("SELECT /*+ DBTRAIL_COPY */ status FROM orders WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := r.GetString(0, 0); got != "copy" {
		t.Errorf("with the hint: answered %q, want the copy's row", got)
	}
	if w := warnings(t); len(w) != 1 || !strings.HasPrefix(w[0], "Note|1105|answered by the copy") {
		t.Errorf("with the hint: SHOW WARNINGS %q, want the copy's note", w)
	}
	// Prepared with the hint: never prepared on the source.
	st, err := c.Prepare("SELECT /*+ DBTRAIL_COPY */ status FROM orders WHERE id = ?")
	if err != nil {
		t.Fatal(err)
	}
	pr, err := st.Execute(2)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := pr.GetString(0, 0); got != "copy" {
		t.Errorf("prepared with the hint: answered %q, want the copy's row", got)
	}
	_ = st.Close()
	// A table the copy does not hold: refused with the copy's reason, and
	// not handed to MySQL.
	_, err = c.Execute("SELECT /*+ DBTRAIL_COPY */ id FROM only_live")
	if err == nil || !strings.Contains(err.Error(), "only_live") {
		t.Errorf("a table the copy lacks: %v, want the copy's refusal naming it", err)
	}
	t.Logf("a table the copy lacks, the client's error: %v", err)
	if n := ran(t, "orders"); n != 0 {
		t.Errorf("the source ran %d statements over orders for the hinted ones, want none", n)
	}
	if n := ran(t, "only_live"); n != 0 {
		t.Errorf("the source ran %d statements over only_live, want none", n)
	}

	// Without the hint: MySQL, as today, and the source's digests see it
	// (so the zero above is not a digest table that sees nothing).
	r, err = c.Execute(lookup)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := r.GetString(0, 0); got != "live" {
		t.Errorf("without the hint: answered %q, want MySQL's row", got)
	}
	if w := warnings(t); len(w) != 1 || w[0] != "Note|1105|answered by MySQL: cheap_plan" {
		t.Errorf("without the hint: SHOW WARNINGS %q", w)
	}
	if n := ran(t, "orders"); n == 0 {
		t.Error("the source's statement history does not show the statement MySQL ran: the check above proves nothing")
	}

	// SHOW ROUTER STATUS counts the hinted statements apart.
	sr, err := c.Execute("SHOW ROUTER STATUS")
	if err != nil {
		t.Fatal(err)
	}
	status := map[string]string{}
	for i := range sr.Values {
		k, _ := sr.GetString(i, 0)
		v, _ := sr.GetString(i, 1)
		status[k] = v
	}
	if status["reason_copy_hint"] != "3" || status["statements_refused"] != "1" || status["statements_copy"] != "2" || status["reason_cheap_plan"] != "1" {
		t.Errorf("SHOW ROUTER STATUS %v: want reason_copy_hint 3 (2 copy, 1 refused) and the lookup under cheap_plan", status)
	}

	// The real client, when on PATH: what a person sees.
	host, port, _ := net.SplitHostPort(addr)
	if bin, err := exec.LookPath("mysql"); err != nil {
		t.Log("no mysql client on PATH: the real client's leg did not run")
	} else {
		script := "\\W\n" + lookup + ";\nSELECT /*+ DBTRAIL_COPY */ status FROM orders WHERE id = 1;\n" +
			"SELECT /*+ DBTRAIL_COPY */ id FROM only_live;\nSHOW ROUTER STATUS;\n"
		cmd := exec.Command(bin, "-h", host, "-P", port, "-u", ent.ID, "-ptok", "-t", "-vvv", "--force", srcName)
		cmd.Stdin = strings.NewReader(script)
		out, _ := cmd.CombinedOutput()
		t.Logf("mysql client, real output:\n%s", out)
		for _, want := range []string{"answered by MySQL: cheap_plan", "answered by the copy", "only_live"} {
			if !strings.Contains(string(out), want) {
				t.Errorf("the mysql client's output has no %q", want)
			}
		}
	}
}
