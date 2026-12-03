//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3451 against a real MySQL and a real copy: a column the statement gives
// no name of its own is headed the way MySQL heads it, whoever answered.
// Over <server>@copy the copy answers alone and the port reads the names
// from the statement; over <server> the copy answers an expensive statement
// and the port asks the source. Each statement runs on MySQL itself too,
// and the two lists of names must be equal.
func TestIntegrationCopyColumnNamesAsMySQL(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)
	sourceDSN := testutil.IntegrationDSN(srcName)
	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	if _, err := src.Exec("CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, status VARCHAR(10), x INT, n INT)"); err != nil {
		t.Fatal(err)
	}
	rows := [][]string{{"1", "a", "1", "1"}, {"2", "b", "2", "2"}, {"3", "a", "3", "3"}, {"4", "b", `\N`, "4"}, {"5", "c", "5", "5"}}
	for _, r := range rows {
		vals := make([]string, len(r))
		for i, v := range r {
			vals[i] = "'" + v + "'"
			if v == `\N` {
				vals[i] = "NULL"
			}
		}
		if _, err := src.Exec("INSERT INTO orders VALUES (" + strings.Join(vals, ",") + ")"); err != nil {
			t.Fatal(err)
		}
	}
	var name, ddl string
	if err := src.QueryRow("SHOW CREATE TABLE orders").Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	// The copy holds one more row, of a status of its own: what a routed
	// answer holds says who gave it.
	copyRows := append(append([][]string{}, rows...), []string{"6", "copy", "6", "6"})
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, []orderTable{{name: "orders", ddl: ddl + ";\n", rows: rows, copyRows: copyRows, footer: true}})

	indexDSN := seedFlashbackIndex(t, "alice", time.Now().UTC().Truncate(time.Hour))
	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "shop", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg,
		FlashbackListen: "127.0.0.1:3308", ReadRouting: console.ReadRoutingConfig{MaxCopyAge: 24 * time.Hour, ScanRows: 2}})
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
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{RouteMaxCopyAge: 24 * time.Hour, RoutePolicy: readrouter.Policy{ScanRows: 2}})
		close(served)
	}()
	t.Cleanup(func() { cancel(); <-served })
	addr := ln.Addr().String()
	only := openRaw(t, withZone(fmt.Sprintf("%s@copy:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, addr, srcName), "+00:00"))
	routed := openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, addr, srcName), "+00:00"))

	names := func(db *sql.DB, who, stmt string, args ...any) []string {
		t.Helper()
		rs, err := db.Query(stmt, args...)
		if err != nil {
			t.Errorf("%s: %q: %v", who, stmt, err)
			return nil
		}
		defer rs.Close()
		cols, err := rs.Columns()
		if err != nil {
			t.Fatal(err)
		}
		for rs.Next() {
		}
		if err := rs.Err(); err != nil {
			t.Errorf("%s: %q: %v", who, stmt, err)
		}
		return cols
	}

	// Each named as MySQL names it: the expression's text, as written.
	for _, stmt := range []string{
		"SELECT status, count(*) FROM orders GROUP BY status", // the Quick Start's
		"SELECT COUNT(*) FROM orders",
		"select count( * ), count(1), sum(x), avg(x), SUM(X), MAX(n), min(status) from orders",
		"SELECT n+1, n + 1, n  +  1, orders.n*2 FROM orders",
		"SELECT sum(x)\n  + 1 FROM orders",
		"SELECT\tcount(*) /* c */ , /* pre */ sum(x), count(/* in */ *) FROM orders",
		"SELECT x IS NULL, CASE WHEN x>1 THEN 'a' ELSE 'b' END, NOT (x > 1), -n FROM orders",
		"SELECT n BETWEEN 1 AND 2, n IN (1,2), status LIKE 'a%', status = 'a', concat(status, 'ñ') FROM orders",
		"SELECT count(*) OVER (PARTITION BY status), (SELECT max(n) FROM orders) FROM orders",
		"SELECT DISTINCT n+1 FROM orders",
		"SELECT n + CASE WHEN n>1 THEN 1 ELSE 0 END, (n)+(x) FROM orders",
		"SELECT 1+1",
		"SELECT null, true, false, Null, NULL, TRUE",
		"SELECT n IS null, n = true FROM orders",
		"SELECT n+orders.n, n*`orders`.`x` FROM orders",
		"SELECT count(*), count(*) FROM orders",
		// An alias, a bare column and a column in parentheses: the copy
		// already names them as MySQL does, and keeps doing so.
		"SELECT count(*) AS n, count(*) n2, sum(x) `total`, status, orders.n, (n), (orders.n) FROM orders GROUP BY status, orders.n",
	} {
		want := names(src, "MySQL", stmt)
		if got := names(only, "copy", stmt); !reflect.DeepEqual(got, want) {
			t.Errorf("%q over %s@copy: columns %q, MySQL's %q", stmt, ent.ID, got, want)
		}
	}
	// A prepared statement, as the driver sends one with an argument:
	// MySQL heads the column by the statement as prepared.
	const prepared = "SELECT ?+1, count(*) FROM orders WHERE n > ?"
	want := names(src, "MySQL", prepared, 5, 0)
	if !reflect.DeepEqual(want, []string{"?+1", "count(*)"}) {
		t.Fatalf("MySQL heads the prepared statement's columns %q; the test expects ?+1 and count(*)", want)
	}
	if got := names(only, "copy", prepared, 5, 0); !reflect.DeepEqual(got, want) {
		t.Errorf("prepared over %s@copy: columns %q, MySQL's %q", ent.ID, got, want)
	}

	// The copy's own SQL, which <server>@copy takes and MySQL does not:
	// each column keeps the name the copy's engine gives it, here an
	// in-memory engine over a table of the same columns.
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	if _, err := duck.Exec("CREATE TABLE orders (id INTEGER, status VARCHAR, x INTEGER, n INTEGER)"); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"SELECT * EXCLUDE (id, x, n) FROM orders",
		"SELECT COLUMNS('status') FROM orders",
		"SELECT DISTINCT ON (status) n+1, status FROM orders",
		"SELECT total: sum(x) FROM orders",
		"SELECT n::VARCHAR, n+1 FROM orders",
	} {
		want := names(duck, "the copy's engine", stmt)
		if got := names(only, "copy", stmt); !reflect.DeepEqual(got, want) {
			t.Errorf("%q over %s@copy: columns %q, the copy's engine names them %q", stmt, ent.ID, got, want)
		}
	}

	// What the port leaves as the copy names it, said in the log: a lone
	// string (MySQL heads it with its value), a leading +, a bare column
	// in another case than declared.
	for _, stmt := range []string{"SELECT 'abc' FROM orders", "SELECT +n FROM orders", "SELECT STATUS FROM orders"} {
		t.Logf("kept: %q: copy %q, MySQL %q", stmt, names(only, "copy", stmt), names(src, "MySQL", stmt))
	}

	// Over <server>, the copy answers the Quick Start's statement (a full
	// scan, past ScanRows) and the source names its columns.
	const quick = "SELECT status, count(*) FROM orders GROUP BY status ORDER BY status"
	rs, err := routed.Query(quick)
	if err != nil {
		t.Fatal(err)
	}
	cols, _ := rs.Columns()
	copyAnswered := false
	for rs.Next() {
		var st string
		var c int
		if err := rs.Scan(&st, &c); err != nil {
			t.Fatal(err)
		}
		copyAnswered = copyAnswered || st == "copy"
	}
	rs.Close()
	if !copyAnswered {
		t.Errorf("%q over %s: MySQL answered, want the copy (the test is about the copy's answer)", quick, ent.ID)
	}
	if !reflect.DeepEqual(cols, []string{"status", "count(*)"}) {
		t.Errorf("%q over %s: columns %q, want MySQL's [status count(*)]", quick, ent.ID, cols)
	}
}
