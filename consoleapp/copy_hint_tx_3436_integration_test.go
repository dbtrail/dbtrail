//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// scopedRouteAccountDSN is sourceDSN as a new forwarding account granted
// what an application's account has on one schema, and reads of the system
// schemas, so the views and stored functions it can see outside those are
// that schema's alone.
func scopedRouteAccountDSN(t *testing.T, sourceDSN, schema string, extraGrants ...string) string {
	t.Helper()
	cfg, err := drivermysql.ParseDSN(sourceDSN)
	if err != nil {
		t.Fatal(err)
	}
	admin := cfg.Clone()
	admin.DBName = ""
	db, err := sql.Open("mysql", admin.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	user := fmt.Sprintf("fwdtx_%d_%d", time.Now().UnixNano()%1_000_000_000, routeAccountSeq.Add(1))
	const pass = "Fwd-tx-3436"
	grants := []string{
		fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY '%s'", user, pass),
		fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE, EXECUTE, LOCK TABLES, CREATE TEMPORARY TABLES ON `%s`.* TO '%s'@'%%'", schema, user),
		// The system schemas' views and functions, which a hinted statement
		// does not count.
		fmt.Sprintf("GRANT SELECT, EXECUTE ON sys.* TO '%s'@'%%'", user),
		fmt.Sprintf("GRANT SELECT ON mysql.* TO '%s'@'%%'", user),
	}
	for _, g := range extraGrants {
		grants = append(grants, fmt.Sprintf(g, user))
	}
	for _, q := range grants {
		if _, err := db.Exec(q); err != nil {
			_ = db.Close()
			t.Fatalf("%s: %v", q, err)
		}
	}
	t.Cleanup(func() {
		_, _ = db.Exec(fmt.Sprintf("DROP USER IF EXISTS '%s'@'%%'", user))
		_ = db.Close()
	})
	route := cfg.Clone()
	route.User, route.Passwd = user, pass
	return route.FormatDSN()
}

// #3436, end to end: a statement with /*+ DBTRAIL_COPY */ inside a
// transaction, through the real port and a real MySQL, from Go's MySQL
// driver with autocommit off (it sends SET autocommit=0 when it connects,
// as PyMySQL and mysql-connector do). The copy answers while the
// transaction has changed nothing, and the statement is refused once it may
// have. The source's orders say "live", the copy's "copy".
func TestIntegrationCopyHintTransaction_3436(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestDB(t)
	pin, routeUser := copyHintTxPort(t, srcDB, srcName, testutil.IntegrationDSN(srcName))
	copyHintTransaction(t, srcDB, pin, routeUser)
}

// copyHintTxPort makes the source's tables (orders, which say "live" there
// and "copy" in the copy, and other), a forwarding account granted what an
// application's has on the schema (and extraGrants, each with %s for the
// account), and a port routing to it. pin opens one connection of a pool
// through the port and holds it, with autocommit as given: a transaction
// lives on one connection.
func copyHintTxPort(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string, extraGrants ...string) (pin func(t *testing.T, autocommit string) *sql.Conn, routeUser string) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)
	for _, q := range []string{
		"CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, status VARCHAR(32))",
		"INSERT INTO orders VALUES (1,'live'),(2,'live'),(3,'live')",
		"CREATE TABLE other (id INT NOT NULL PRIMARY KEY)",
		"ANALYZE TABLE orders",
	} {
		if _, err := srcDB.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	baseDir := t.TempDir()
	writeRoutingBaseline(t, baseDir, srcName, time.Minute, 2)
	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	routeDSN := scopedRouteAccountDSN(t, sourceDSN, srcName, extraGrants...)
	routeCfg, err := drivermysql.ParseDSN(routeDSN)
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srvtx", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeDSN, BaselineDir: baseDir})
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

	pin = func(t *testing.T, autocommit string) *sql.Conn {
		t.Helper()
		db := openRaw(t, fmt.Sprintf("%s:tok@tcp(%s)/%s?timeout=5s&autocommit=%s", ent.ID, addr, srcName, autocommit))
		c, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	return pin, routeCfg.User
}

// copyHintHelpers are the steps the tests below are written in, on one held
// connection.
type copyHintHelpers struct {
	run         func(t *testing.T, c *sql.Conn, q string, args ...any)
	read        func(c *sql.Conn, q string, args ...any) (string, error)
	copyAnswers func(t *testing.T, c *sql.Conn, step string, args ...any)
	refused     func(t *testing.T, c *sql.Conn, step, want string, args ...any)
}

const (
	copyHintChanged = "has sent a statement that can change data"
	copyHintWriters = "can see views or stored functions"
)

func newCopyHintHelpers() copyHintHelpers {
	bg := context.Background()
	run := func(t *testing.T, c *sql.Conn, q string, args ...any) {
		t.Helper()
		if _, err := c.ExecContext(bg, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	read := func(c *sql.Conn, q string, args ...any) (string, error) {
		var s string
		err := c.QueryRowContext(bg, q, args...).Scan(&s)
		return s, err
	}
	const hinted = "SELECT /*+ DBTRAIL_COPY */ status FROM orders WHERE id = 1"
	copyAnswers := func(t *testing.T, c *sql.Conn, step string, args ...any) {
		t.Helper()
		q := hinted
		if len(args) > 0 {
			q = "SELECT /*+ DBTRAIL_COPY */ status FROM orders WHERE id = ?"
		}
		got, err := read(c, q, args...)
		if err != nil || got != "copy" {
			t.Errorf("%s: answered %q, %v; want the copy's row", step, got, err)
		}
	}
	refused := func(t *testing.T, c *sql.Conn, step, want string, args ...any) {
		t.Helper()
		q := hinted
		if len(args) > 0 {
			q = "SELECT /*+ DBTRAIL_COPY */ status FROM orders WHERE id = ?"
		}
		got, err := read(c, q, args...)
		var me *drivermysql.MySQLError
		if !errors.As(err, &me) || me.Number != 1235 || !strings.Contains(me.Message, want) {
			t.Errorf("%s: answered %q, %v; want a 1235 saying %q", step, got, err, want)
			return
		}
		t.Logf("%s, the client reads: %v", step, err)
	}
	return copyHintHelpers{run: run, read: read, copyAnswers: copyAnswers, refused: refused}
}

// copyHintTransaction walks one transaction after another through the port.
func copyHintTransaction(t *testing.T, srcDB *sql.DB, pin func(t *testing.T, autocommit string) *sql.Conn, routeUser string) {
	hh := newCopyHintHelpers()
	run, read, copyAnswers, refused := hh.run, hh.read, hh.copyAnswers, hh.refused
	const changed, writers = copyHintChanged, copyHintWriters

	c := pin(t, "0")
	if ac, err := read(c, "SELECT @@autocommit"); err != nil || ac != "0" {
		t.Fatalf("autocommit on the source session: %q, %v; want 0", ac, err)
	}
	copyAnswers(t, c, "first statement of the transaction")
	if got, err := read(c, "SELECT status FROM orders WHERE id = 1"); err != nil || got != "live" {
		t.Fatalf("a read MySQL answers: %q, %v", got, err)
	}
	copyAnswers(t, c, "after a read, with no view or function to see")
	copyAnswers(t, c, "prepared, after a read", 1)

	run(t, c, "INSERT INTO other VALUES (1)")
	refused(t, c, "after a write to another table", changed)
	refused(t, c, "prepared, after a write", changed, 1)
	run(t, c, "ROLLBACK")
	copyAnswers(t, c, "after ROLLBACK")

	// A write the driver prepares on the source (it has an argument).
	run(t, c, "INSERT INTO other VALUES (?)", 2)
	refused(t, c, "after a prepared write", changed)
	run(t, c, "COMMIT")
	copyAnswers(t, c, "after COMMIT")

	run(t, c, "SAVEPOINT s1")
	run(t, c, "INSERT INTO other VALUES (3)")
	run(t, c, "ROLLBACK TO SAVEPOINT s1")
	refused(t, c, "after ROLLBACK TO SAVEPOINT", changed)
	run(t, c, "ROLLBACK")

	if _, err := read(c, "SELECT status FROM orders WHERE id = 2 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	refused(t, c, "after a locking read", changed)
	run(t, c, "ROLLBACK")

	if _, err := read(c, "SELECT /*+ DBTRAIL_COPY */ status FROM orders WHERE id = 1 FOR UPDATE"); err == nil ||
		!strings.Contains(err.Error(), "the copy takes no locks") {
		t.Errorf("a hinted locking read: %v, want the copy's refusal", err)
	}
	run(t, c, "ROLLBACK")

	// A view the account can read: a read may have run a function.
	if _, err := srcDB.Exec("CREATE VIEW v_orders AS SELECT id FROM orders"); err != nil {
		t.Fatal(err)
	}
	copyAnswers(t, c, "first statement, with a view to see")
	if _, err := read(c, "SELECT status FROM orders WHERE id = 3"); err != nil {
		t.Fatal(err)
	}
	refused(t, c, "after a read, with a view to see", writers)
	run(t, c, "ROLLBACK")
	if _, err := srcDB.Exec("DROP VIEW v_orders"); err != nil {
		t.Fatal(err)
	}
	// A stored function that writes, called by a read.
	if _, err := srcDB.Exec("CREATE FUNCTION fw() RETURNS INT DETERMINISTIC MODIFIES SQL DATA BEGIN INSERT INTO other VALUES (100); RETURN 1; END"); err != nil {
		t.Fatal(err)
	}
	if got, err := read(c, "SELECT fw()"); err != nil || got != "1" {
		t.Fatalf("SELECT fw(): %q, %v", got, err)
	}
	refused(t, c, "after a read that ran a function that wrote", writers)
	run(t, c, "ROLLBACK")

	// LOCK TABLES with autocommit on: each write commits as it runs, and the
	// copy answers as it does outside a transaction. With autocommit off,
	// LOCK TABLES opens a transaction, and counts.
	on := pin(t, "1")
	run(t, on, "LOCK TABLES other WRITE")
	run(t, on, "INSERT INTO other VALUES (5)")
	copyAnswers(t, on, "LOCK TABLES and a write, autocommit on")
	run(t, on, "UNLOCK TABLES")
	run(t, c, "LOCK TABLES other WRITE")
	refused(t, c, "LOCK TABLES, autocommit off", changed)
	run(t, c, "UNLOCK TABLES")
	run(t, c, "ROLLBACK")

	// None of the hinted statements reached the source.
	var n int
	if err := srcDB.QueryRow(`SELECT COUNT(*) FROM performance_schema.events_statements_history h
		JOIN performance_schema.threads th ON th.THREAD_ID = h.THREAD_ID
		WHERE th.PROCESSLIST_USER = ? AND h.SQL_TEXT LIKE '%DBTRAIL_COPY%'`, routeUser).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("the source ran %d statements with the hint", n)
	}
}

// A schema of the client's whose name is a system schema's in other case
// (SYS) is not taken for the system one: a stored function there that
// writes, called by a read in the transaction, refuses a hinted statement
// after it.
func TestIntegrationCopyHintSysSchema_3436(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestDB(t)
	copyHintSysSchema(t, srcDB, srcName, testutil.IntegrationDSN(srcName))
}

// The same against a MariaDB source. Its own function, with MariaDB in its
// name: the MariaDB job picks its tests by name.
func TestIntegrationCopyHintSysSchemaMariaDB_3436(t *testing.T) {
	testutil.SkipIfNoMariaDB(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	copyHintSysSchema(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true")
}

func copyHintSysSchema(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string) {
	// SYS is a schema of its own only where names keep their case: with
	// lower_case_table_names set it IS sys, which this test must never
	// create or drop.
	var lctn int
	if err := srcDB.QueryRow("SELECT @@lower_case_table_names").Scan(&lctn); err != nil {
		t.Fatal(err)
	}
	if lctn != 0 {
		t.Skipf("lower_case_table_names = %d: SYS is the sys schema here", lctn)
	}
	const schema = "SYS"
	if _, err := srcDB.Exec("CREATE DATABASE `" + schema + "`"); err != nil {
		t.Fatalf("create schema %s (left over from another run?): %v", schema, err)
	}
	t.Cleanup(func() { _, _ = srcDB.Exec("DROP DATABASE IF EXISTS `" + schema + "`") })
	pin, _ := copyHintTxPort(t, srcDB, srcName, sourceDSN, "GRANT EXECUTE ON `"+schema+"`.* TO '%s'@'%%'")
	// Defined by the server's own sys account, so that only the schema's
	// name tells it from what the server comes with.
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	definer := "mysql.sys"
	if strings.Contains(version, "MariaDB") {
		definer = "mariadb.sys"
	}
	if _, err := srcDB.Exec("CREATE DEFINER='" + definer + "'@'localhost' FUNCTION `" + schema + "`.fw() RETURNS INT DETERMINISTIC MODIFIES SQL DATA SQL SECURITY INVOKER BEGIN INSERT INTO `" +
		srcName + "`.other VALUES (100); RETURN 1; END"); err != nil {
		t.Fatal(err)
	}
	hh := newCopyHintHelpers()
	c := pin(t, "0")
	hh.copyAnswers(t, c, "first statement, with SYS.fw to see")
	if got, err := hh.read(c, "SELECT `"+schema+"`.fw()"); err != nil || got != "1" {
		t.Fatalf("SELECT SYS.fw(): %q, %v", got, err)
	}
	hh.refused(t, c, "after a read that ran SYS.fw, which wrote", copyHintWriters)
	hh.run(t, c, "ROLLBACK")
}

// The transactions above against a MariaDB source.
func TestIntegrationCopyHintTransactionMariaDB_3436(t *testing.T) {
	testutil.SkipIfNoMariaDB(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	pin, routeUser := copyHintTxPort(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true")
	copyHintTransaction(t, srcDB, pin, routeUser)
}

// A function somebody put in the sys schema itself counts too.
func TestIntegrationCopyHintFunctionInSys_3436(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestDB(t)
	pin, _ := copyHintTxPort(t, srcDB, srcName, testutil.IntegrationDSN(srcName))
	fn := fmt.Sprintf("sys.bt_fw_%d", time.Now().UnixNano())
	if _, err := srcDB.Exec("CREATE FUNCTION " + fn + "() RETURNS INT DETERMINISTIC MODIFIES SQL DATA SQL SECURITY INVOKER BEGIN INSERT INTO `" +
		srcName + "`.other VALUES (100); RETURN 1; END"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = srcDB.Exec("DROP FUNCTION IF EXISTS " + fn) })
	hh := newCopyHintHelpers()
	c := pin(t, "0")
	if got, err := hh.read(c, "SELECT "+fn+"()"); err != nil || got != "1" {
		t.Fatalf("SELECT %s(): %q, %v", fn, got, err)
	}
	// The read did write, inside this transaction.
	if got, err := hh.read(c, "SELECT COUNT(*) FROM other"); err != nil || got != "1" {
		t.Fatalf("rows the read wrote: %q, %v; want 1", got, err)
	}
	hh.refused(t, c, "after a read that ran a function in sys", copyHintWriters)
	hh.run(t, c, "ROLLBACK")
}

// A MariaDB package is listed as a PACKAGE, not as the functions it holds.
func TestIntegrationCopyHintPackageMariaDB_3436(t *testing.T) {
	testutil.SkipIfNoMariaDB(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	pin, _ := copyHintTxPort(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true")
	admin, err := srcDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	hh := newCopyHintHelpers()
	hh.run(t, admin, "SET sql_mode = ORACLE")
	hh.run(t, admin, "CREATE PACKAGE pk AS FUNCTION fw RETURN INT; END")
	hh.run(t, admin, "CREATE PACKAGE BODY pk AS FUNCTION fw RETURN INT AS BEGIN INSERT INTO other VALUES (100); RETURN 1; END; END")
	c := pin(t, "0")
	hh.run(t, c, "SET sql_mode = ORACLE")
	if got, err := hh.read(c, "SELECT pk.fw()"); err != nil || got != "1" {
		t.Fatalf("SELECT pk.fw(): %q, %v", got, err)
	}
	hh.run(t, c, "SET sql_mode = DEFAULT")
	if got, err := hh.read(c, "SELECT COUNT(*) FROM other"); err != nil || got != "1" {
		t.Fatalf("rows the read wrote: %q, %v; want 1", got, err)
	}
	hh.refused(t, c, "after a read that ran a package's function", copyHintWriters)
	hh.run(t, c, "ROLLBACK")
}
