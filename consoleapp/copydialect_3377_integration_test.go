//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3377 against a real MySQL and a real copy: tplytics' DuckDB text of its
// sales trend (Q04) and order intake trend (Q13), sent to a routed
// connection, cannot be planned by MySQL, which refuses TIMESTAMP
// '1970-01-01' with 1525. The copy answers them, counted as copy_dialect, with
// the rows a <server>@copy connection gets. One the copy cannot take (a table
// not in the copy) goes to MySQL, and its error keeps MySQL's code and text
// and says after it why; a statement written for MySQL that fails the same
// way keeps MySQL's error byte for byte.
func TestIntegrationCopyDialectHint(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	copyDialectHint(t, srcDB, srcName, testutil.IntegrationDSN(srcName))
}

// The same against a MariaDB source, whose MEDIAN and own functions differ
// from MySQL's: the list must be no function there either. A test of its
// own, with MariaDB in its name: the MariaDB job picks its tests by name.
func TestIntegrationCopyDialectHintMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	copyDialectHint(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true")
}

const (
	// tplytics b5f3430, q04_sales_trend.toml, [sql].duckdb, with the
	// parameters of a run on the MySQL board, over one table.
	tplyticsQ04Copy = `SELECT time_bucket(to_seconds(1800), o.o_entry_d, TIMESTAMP '1970-01-01') AS period_start,
       COUNT(*)                                                     AS orders,
       SUM(o.o_amount)                                              AS revenue,
       ROUND(SUM(o.o_amount) / NULLIF(COUNT(*), 0), 2)              AS avg_order_value
FROM   orders o
WHERE  o.o_w_id BETWEEN 1 AND 5
  AND  o.o_entry_d >= TIMESTAMP '2026-11-29 06:00:00' AND o.o_entry_d < TIMESTAMP '2026-11-29 08:00:00'
GROUP  BY 1
ORDER  BY 1`
	// q13_order_intake_trend.toml: the bucket in a subquery, a window over it.
	tplyticsQ13Copy = `SELECT period_start, orders,
       SUM(orders) OVER (ORDER BY period_start) AS cumulative_orders
FROM (
  SELECT time_bucket(to_seconds(3600), o.o_entry_d, TIMESTAMP '1970-01-01') AS period_start,
         COUNT(*) AS orders
  FROM   orders o
  GROUP  BY 1
) b
ORDER  BY 1`
)

func copyDialectHint(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string) {
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)

	// Each listed function is no built-in of the source (a call that MySQL
	// counts the arguments of exists there), and one of the copy's engine.
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	for _, name := range readrouter.CopyOnlyFunctions() {
		_, err := srcDB.Exec("SELECT " + name + "(1)")
		var me *drivermysql.MySQLError
		switch {
		case err == nil:
			t.Errorf("%s(1) runs on the source: it is no function of the copy's SQL alone", name)
		case !errors.As(err, &me):
			t.Fatalf("%s(1) on the source: %v", name, err)
		case me.Number != 1305 && me.Number != 1630 && me.Number != 1064:
			t.Errorf("%s(1) on the source: %v, want 1305, 1630 or 1064 (a function it does not have)", name, err)
		}
		var n int
		if err := duck.QueryRow("SELECT count(*) FROM duckdb_functions() WHERE function_name = ?", name).Scan(&n); err != nil {
			t.Fatal(err)
		} else if n == 0 {
			t.Errorf("%s is no function of the copy's engine", name)
		}
	}

	now := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	indexDSN := seedFlashbackIndex(t, "alice", now.Truncate(time.Hour))
	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	const create = "CREATE TABLE orders (o_id INT NOT NULL PRIMARY KEY, o_w_id INT, o_entry_d DATETIME, o_amount DECIMAL(10,2))"
	if _, err := src.Exec(create); err != nil {
		t.Fatal(err)
	}
	rows := [][]string{
		{"1", "1", "2026-11-29 06:10:00", "10.00"},
		{"2", "2", "2026-11-29 06:20:00", "20.00"},
		{"3", "3", "2026-11-29 06:40:00", "30.00"},
		{"4", "9", "2026-11-29 06:45:00", "99.00"},
		{"5", "4", "2026-11-29 07:05:00", "15.50"},
	}
	for _, r := range rows {
		if _, err := src.Exec("INSERT INTO orders VALUES ('" + strings.Join(r, "','") + "')"); err != nil {
			t.Fatal(err)
		}
	}
	// A table of the source's that is not in the copy, and one in both that
	// the forwarding account may not read.
	if _, err := src.Exec("CREATE TABLE live_only (id INT NOT NULL PRIMARY KEY, d DATETIME)"); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Exec("CREATE TABLE secret (id INT NOT NULL PRIMARY KEY, d DATETIME, v VARCHAR(16))"); err != nil {
		t.Fatal(err)
	}
	secretRows := [][]string{{"1", "2026-11-29 06:10:00", "hidden-one"}, {"2", "2026-11-29 07:10:00", "hidden-two"}}
	for _, r := range secretRows {
		if _, err := src.Exec("INSERT INTO secret VALUES ('" + strings.Join(r, "','") + "')"); err != nil {
			t.Fatal(err)
		}
	}
	var name, ddl, secretDDL string
	if err := src.QueryRow("SHOW CREATE TABLE orders").Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	if err := src.QueryRow("SHOW CREATE TABLE secret").Scan(&name, &secretDDL); err != nil {
		t.Fatal(err)
	}
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, []orderTable{
		{name: "orders", ddl: ddl + ";\n", rows: rows, footer: true},
		{name: "secret", ddl: secretDDL + ";\n", rows: secretRows, footer: true},
	})

	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: tableAccountDSN(t, srcDB, sourceDSN, srcName, "orders", "live_only"), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	// An application login, as a proxy or a reporting tool logs in with: it
	// has no @copy of its own, so the hint names the server's id.
	if _, err := reg.SetPortLogin(ent.ID, "reportapp", "report-pw"); err != nil {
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
	routed := openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, addr, srcName), "+00:00"))
	only := openRaw(t, withZone(fmt.Sprintf("%s@copy:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, addr, srcName), "+00:00"))

	// What the source itself says of the copy's text.
	sourceErr := func(stmt string) *drivermysql.MySQLError {
		t.Helper()
		_, err := src.Exec(stmt)
		var me *drivermysql.MySQLError
		if !errors.As(err, &me) {
			t.Fatalf("the source answered %q: %v; the test needs it refused", stmt, err)
		}
		return me
	}
	viaLogin := openRaw(t, withZone(fmt.Sprintf("reportapp:report-pw@tcp(%s)/%s?parseTime=true&timeout=5s", addr, srcName), "+00:00"))
	mark := heavyMark(t, srv, ent.ID)

	// What a connection to the copy alone answers, with the buckets the rows
	// fall in, in the copy's own SQL: there a DECIMAL divided by a count is a
	// DOUBLE, so the average of one bucket is 15 and not MySQL's 15.00.
	wantQ04 := "2026-11-29T06:00:00Z|2|30.00|15;2026-11-29T06:30:00Z|1|30.00|30;2026-11-29T07:00:00Z|1|15.50|15.5"
	wantQ13 := "2026-11-29T06:00:00Z|4|4;2026-11-29T07:00:00Z|1|5"
	if got := scanRows(t, only, tplyticsQ04Copy); got != wantQ04 {
		t.Errorf("Q04 as %s@copy = %s, want %s", ent.ID, got, wantQ04)
	}
	if got := scanRows(t, only, tplyticsQ13Copy); got != wantQ13 {
		t.Errorf("Q13 as %s@copy = %s, want %s", ent.ID, got, wantQ13)
	}
	mark()

	// The same on a routed connection, and through an application login:
	// the source cannot plan them, and the copy answers them.
	for _, c := range []struct {
		name, stmt, want string
		conn             *sql.DB
	}{{"Q04", tplyticsQ04Copy, wantQ04, routed}, {"Q13", tplyticsQ13Copy, wantQ13, routed}, {"Q04 via an application login", tplyticsQ04Copy, wantQ04, viaLogin}} {
		sourceErr(c.stmt)
		got := scanRows(t, c.conn, c.stmt)
		added := mark()
		t.Logf("%s routed: %s, counted %s", c.name, got, added)
		// The driver's SET of the session's zone on a new connection is
		// counted too.
		if got != c.want || !slices.Contains(strings.Split(added, "+"), "copy_dialect") || strings.Contains(added, "copy_refused") {
			t.Errorf("%s routed = %s counted %q, want the copy's %s counted copy_dialect", c.name, got, added, c.want)
		}
	}

	// One the copy cannot take: MySQL's error, with why and what to do.
	const notInCopy = "SELECT time_bucket(to_seconds(60), d, TIMESTAMP '1970-01-01') AS p, COUNT(*) FROM live_only GROUP BY 1"
	want := sourceErr(notInCopy)
	_, err = routed.Exec(notInCopy)
	added := mark()
	var me *drivermysql.MySQLError
	if !errors.As(err, &me) {
		t.Fatalf("a table not in the copy, routed: %v, want MySQL's error", err)
	}
	t.Logf("a table not in the copy, routed: %d %s (counted %s)", me.Number, me.Message, added)
	if me.Number != want.Number || me.SQLState != want.SQLState || added == "copy_dialect" {
		t.Errorf("a table not in the copy, routed: %d (%s) counted %q, want the source's %d (%s), not the copy's", me.Number, me.SQLState, added, want.Number, want.SQLState)
	}
	for _, part := range []string{want.Message + " (DBTrail: time_bucket is DuckDB SQL, for the copy. This connection is routed", "connect as " + ent.ID + "@copy with the port's password)"} {
		if !strings.Contains(me.Message, part) {
			t.Errorf("a table not in the copy, routed: message %q, missing %q", me.Message, part)
		}
	}

	// What the forwarding account may not read is never the copy's to
	// answer: MySQL parses before it checks a privilege, so its refusal of
	// the copy's SQL says nothing of one, and the copy asks the source. The
	// same for what is no table of the copy the source can be asked about.
	for _, stmt := range []string{
		// MySQL refuses the literal before it checks the privilege (1525):
		// only the copy's own question to the source keeps these off it.
		"SELECT time_bucket(to_seconds(60), d, TIMESTAMP '1970-01-01') AS p, COUNT(*), SUM(id) FROM secret GROUP BY 1",
		"SELECT time_bucket(to_seconds(60), o.o_entry_d, TIMESTAMP '1970-01-01') AS p, SUM(s.id) FROM orders o JOIN secret s ON s.id = o.o_id GROUP BY 1",
		"SELECT time_bucket(to_seconds(60), event_timestamp, TIMESTAMP '1970-01-01') AS p, COUNT(*) FROM events GROUP BY 1",
		// MySQL refuses the privilege (1142): never the copy's.
		"SELECT date_trunc('day', d) AS p, COUNT(*) FROM secret GROUP BY 1",
		"SELECT o.o_id, s.id FROM orders o JOIN secret s ON s.id = o.o_id WHERE strftime(o.o_entry_d, '%Y') = '2026'",
		"SELECT date_trunc('day', event_timestamp) AS p, COUNT(*) FROM events GROUP BY 1",
	} {
		rows, err := routed.Query(stmt)
		if err == nil {
			got := ""
			for rows.Next() {
				got += "row "
			}
			rows.Close()
			t.Errorf("%s: answered (%s), want MySQL's refusal", stmt, got)
			continue
		}
		added := mark()
		var me *drivermysql.MySQLError
		if !errors.As(err, &me) || strings.Contains(added, "copy_dialect") || strings.Contains(err.Error(), "hidden-") {
			t.Errorf("%s: %v counted %q, want MySQL's error and not the copy's", stmt, err, added)
		}
		// A privilege refused is not answered with the way to the copy.
		if me != nil && me.Number == 1142 && strings.Contains(me.Message, "@copy") {
			t.Errorf("%s: a privilege refused names the copy: %s", stmt, me.Message)
		}
		t.Logf("%s: %v (counted %s)", stmt, err, added)
	}

	// Written for MySQL and refused the same way: MySQL's error as it is.
	const mysqlText = "SELECT COUNT(*) FROM orders WHERE o_entry_d >= TIMESTAMP '1970-01-01'"
	want = sourceErr(mysqlText)
	_, err = routed.Exec(mysqlText)
	if !errors.As(err, &me) || me.Number != want.Number || me.Message != want.Message {
		t.Errorf("MySQL text routed: %v, want the source's own %d %q", err, want.Number, want.Message)
	}
}

// scanRows runs q and returns its rows, cells joined with | and rows with ;,
// times in RFC 3339.
func scanRows(t *testing.T, db *sql.DB, q string) string {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		cells := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range cells {
			ptrs[i] = &cells[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, len(cells))
		for i, c := range cells {
			switch v := c.(type) {
			case time.Time:
				parts[i] = v.UTC().Format(time.RFC3339)
			case []byte:
				parts[i] = string(v)
			default:
				parts[i] = fmt.Sprint(v)
			}
		}
		out = append(out, strings.Join(parts, "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, ";")
}

// tableAccountDSN creates, on the source, a forwarding account that may read
// the named tables of schema only, and returns its DSN. Dropped when the
// test ends.
func tableAccountDSN(t *testing.T, admin *sql.DB, sourceDSN, schema string, tables ...string) string {
	t.Helper()
	cfg, err := drivermysql.ParseDSN(sourceDSN)
	if err != nil {
		t.Fatal(err)
	}
	user := fmt.Sprintf("fwdt_%d_%d", time.Now().UnixNano()%1_000_000_000, routeAccountSeq.Add(1))
	const pass = "Fwd-pw-3377"
	if _, err := admin.Exec(fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY '%s'", user, pass)); err != nil {
		t.Fatalf("create the forwarding account: %v", err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(fmt.Sprintf("DROP USER IF EXISTS '%s'@'%%'", user)) })
	for _, tb := range tables {
		if _, err := admin.Exec(fmt.Sprintf("GRANT SELECT ON `%s`.`%s` TO '%s'@'%%'", schema, tb, user)); err != nil {
			t.Fatalf("grant %s: %v", tb, err)
		}
	}
	route := cfg.Clone()
	route.User, route.Passwd = user, pass
	return route.FormatDSN()
}
