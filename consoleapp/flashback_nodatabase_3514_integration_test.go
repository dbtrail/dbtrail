//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/shim"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3514: on a connection with no database, a statement that names a table
// without one answers as MySQL does, ERROR 1046 (3D000): No database
// selected, not with the copy's catalog error. Each statement runs on the
// test MySQL with no database too, and the two answers (code, SQLSTATE and
// message) must be the same. What has a database in it, or names no table,
// answers as before.
func TestIntegrationFlashbackNoDatabaseSelected3514(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	now := time.Now().UTC().Truncate(time.Hour)
	dsn := seedFlashbackIndex(t, "alice", now)
	baseDir := t.TempDir()
	writeFreeSQLBaseline(t, baseDir)

	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	// The source DSN names no database: the connection starts with none,
	// as after `server add` for a source with no database in its address.
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: dsn, SourceDSN: "r:p@tcp(x:3306)/", BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg})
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
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{ResultBudget: shim.NewResultBudget(64 << 20)})
		close(served)
	}()
	defer func() { cancel(); <-served }()
	addr := ln.Addr().String()

	single := func(t *testing.T, db *sql.DB) *sql.Conn {
		t.Helper()
		c, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	portDB := openFlashback(t, addr, ent.ID, "tok", "")
	defer portDB.Close()
	port := single(t, portDB)
	mysqlDB, err := sql.Open("mysql", testutil.BaseDSN()+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer mysqlDB.Close()
	my := single(t, mysqlDB)

	answer := func(c *sql.Conn, q string) string {
		rows, err := c.QueryContext(context.Background(), q)
		if err != nil {
			var me *drivermysql.MySQLError
			if errors.As(err, &me) {
				return fmt.Sprintf("ERROR %d (%s): %s", me.Number, string(me.SQLState[:]), me.Message)
			}
			return "error: " + err.Error()
		}
		defer rows.Close()
		for rows.Next() {
		}
		if err := rows.Err(); err != nil {
			return "error: " + err.Error()
		}
		return "ok"
	}

	// No database on either side.
	for _, c := range []*sql.Conn{port, my} {
		var db sql.NullString
		if err := c.QueryRowContext(context.Background(), "SELECT DATABASE()").Scan(&db); err != nil || db.Valid {
			t.Fatalf("SELECT DATABASE() = %v (%v), want NULL", db, err)
		}
	}

	const noDB = "ERROR 1046 (3D000): No database selected"
	for _, q := range []string{
		"SELECT COUNT(*) FROM orders",
		"select count(*) from ORDERS",
		"SELECT COUNT(*) FROM `orders`",
		"SELECT COUNT(*)\nFROM\n  orders\nWHERE id > 0",
		"SELECT COUNT(*) FROM orders;",
		"WITH t AS (SELECT * FROM orders) SELECT * FROM t",
		"SELECT (SELECT COUNT(*) FROM orders) AS n",
		"SELECT * FROM (SELECT id FROM orders) AS d",
		"SHOW COLUMNS FROM orders",
	} {
		got, want := answer(port, q), answer(my, q)
		t.Logf("%q\n  port:  %s\n  mysql: %s", q, got, want)
		if want != noDB {
			t.Fatalf("%q: MySQL answered %q, want %q: the test's MySQL is not the reference it should be", q, want, noDB)
		}
		if got != want {
			t.Errorf("%q: port answered %q, MySQL %q", q, got, want)
		}
	}

	// Names no table, or a WITH or an alias: runs on both.
	for _, q := range []string{
		"SELECT 1",
		"SELECT NOW()",
		"WITH t AS (SELECT 1 AS x) SELECT * FROM t",
		"WITH orders AS (SELECT 1 AS id) SELECT * FROM orders",
		"SELECT * FROM (SELECT 1 AS x) AS orders",
		"SELECT COUNT(*) FROM information_schema.tables",
	} {
		if got, want := answer(port, q), answer(my, q); got != "ok" || want != "ok" {
			t.Errorf("%q: port %q, MySQL %q, want both ok", q, got, want)
		}
	}

	// A qualified name: the copy's table answers, and one it lacks keeps
	// today's error, not 1046.
	if got := answer(port, "SELECT COUNT(*) FROM shop.orders"); got != "ok" {
		t.Errorf("shop.orders: %s", got)
	}
	if got := answer(port, "SELECT * FROM shop.nope"); !strings.HasPrefix(got, "ERROR 1105 (HY000): ") || !strings.Contains(got, "does not exist") {
		t.Errorf("shop.nope: %s, want today's 1105 naming the missing table", got)
	}

	// USE shop, then the same statement runs, and a missing table there is
	// still today's 1105, not 1046.
	if _, err := port.ExecContext(context.Background(), "USE shop"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := port.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM orders").Scan(&n); err != nil || n != 2 {
		t.Errorf("after USE shop: count = %d (%v), want 2", n, err)
	}
	if got := answer(port, "SELECT * FROM nope"); !strings.HasPrefix(got, "ERROR 1105 (HY000): ") {
		t.Errorf("after USE shop, a missing table: %s, want today's 1105", got)
	}

	// The real client, as port connect runs it: with and without -D.
	mysqlCLI, err := exec.LookPath("mysql")
	if err != nil {
		t.Skip("no mysql client on PATH; the client leg did not run")
	}
	host, p, _ := net.SplitHostPort(addr)
	cli := func(args ...string) string {
		all := append([]string{"-h", host, "-P", p, "-u", ent.ID, "-ptok", "--table"}, args...)
		out, _ := exec.Command(mysqlCLI, all...).CombinedOutput()
		return string(out)
	}
	// The same client on the test MySQL, with no database: the line it
	// prints is the reference.
	cfg, err := drivermysql.ParseDSN(testutil.BaseDSN() + "/")
	if err != nil {
		t.Fatal(err)
	}
	myHost, myPort, _ := net.SplitHostPort(cfg.Addr)
	errorLine := func(out []byte) string {
		for _, l := range strings.Split(string(out), "\n") {
			if strings.HasPrefix(l, "ERROR ") {
				return l
			}
		}
		return ""
	}
	without := cli("-e", "SELECT COUNT(*) FROM orders")
	ref, _ := exec.Command(mysqlCLI, "-h", myHost, "-P", myPort, "-u", cfg.User, "-p"+cfg.Passwd, "--table",
		"-e", "SELECT COUNT(*) FROM orders").CombinedOutput()
	t.Logf("mysql -e (no database), port:\n%s\nMySQL:\n%s", without, ref)
	if got, want := errorLine([]byte(without)), errorLine(ref); got != want || want != "ERROR 1046 (3D000) at line 1: No database selected" {
		t.Errorf("client with no database: port %q, MySQL %q", got, want)
	}
	with := cli("--database=shop", "-e", "SELECT COUNT(*) FROM orders")
	t.Logf("mysql --database=shop -e:\n%s", with)
	if !strings.Contains(with, "|        2 |") {
		t.Errorf("client with --database=shop:\n%s\nwant the count", with)
	}
}
