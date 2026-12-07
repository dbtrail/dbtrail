//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3515: ROUND of an AVG of a DECIMAL, answered by the copy, is MySQL's text
// and type: ROUND(AVG(amount), 2) of a DECIMAL(10,2) is a DECIMAL with 2
// decimals, 255.30 and not 255.3. On every way the copy answers: the routing
// port (an expensive statement), a server with no forwarding account (server
// add --no-forward), a <server>@copy connection and the DBTRAIL_COPY hint.
// Sent as text and prepared; an average that ends in a zero, a half on each
// side of zero, an average MySQL prints as 1.005000 and rounds to 1.00 (it
// rounds the quotient, not the printed AVG), a group of NULLs only, every
// number of decimals, a SUM over a COUNT, and the AVG of a whole number and
// of a DOUBLE (a DOUBLE on MySQL too).
func TestIntegrationSQLCompareRoundAvgDecimal(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	roundAvgDecimal(t, srcDB, srcName, testutil.IntegrationDSN(srcName))
}

// The same against a MariaDB source.
func TestIntegrationSQLCompareRoundAvgDecimalMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	roundAvgDecimal(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true")
}

// roundAvgPorts are two servers over the same source and copy on one port:
// routed, and with no forwarding account (the copy answers alone).
type roundAvgPorts struct {
	srv              *console.Server
	routedID, bareID string
	addr             string
}

func newRoundAvgPorts(t *testing.T, srcName, sourceDSN string, tables []orderTable) roundAvgPorts {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	indexDSN := seedFlashbackIndex(t, "alice", now.Truncate(time.Hour))
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, tables)
	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	routed, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	bare, err := reg.Add(console.ServerEntry{Name: "srvb", DSN: indexDSN, SourceDSN: sourceDSN, BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg, StatementShape: readrouter.Fingerprint,
		FlashbackListen: "127.0.0.1:3308", ReadRouting: console.ReadRoutingConfig{MaxCopyAge: time.Hour, CostThreshold: 1, ScanRows: 2}})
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
		_ = serveFlashback(ctx, srv, ln, flashbackConfig{RouteMaxCopyAge: time.Hour, RoutePolicy: readrouter.Policy{CostThreshold: 1, ScanRows: 2}})
		close(served)
	}()
	t.Cleanup(func() { cancel(); <-served })
	return roundAvgPorts{srv: srv, routedID: routed.ID, bareID: bare.ID, addr: ln.Addr().String()}
}

func roundAvgDecimal(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string) {
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)
	const n = `\N`
	// id, side, created_at, country, customer_id, status, amount, qty, price.
	rows := [][]string{
		// The average of these two is 255.300000: MySQL prints 255.30.
		{"1", "live", "2025-07-03 10:00:00", "GB", "1", "paid", "255.20", "1", "1.25"},
		{"2", "live", "2025-07-04 10:00:00", "GB", "2", "shipped", "255.40", "2", "2.5"},
		// A half below zero: -1.005000 is -1.01 on MySQL, away from zero.
		{"3", "live", "2025-07-05 10:00:00", "NG", "3", "paid", "-1.00", "-1", "-1.25"},
		{"4", "live", "2025-07-05 11:00:00", "NG", "4", "paid", "-1.01", "-2", "-2.5"},
		// And above it: 1.005000 is 1.01.
		{"5", "live", "2025-07-06 10:00:00", "PO", "5", "shipped", "1.00", "1", "1"},
		{"6", "live", "2025-07-06 11:00:00", "PO", "5", "shipped", "1.01", "2", "2"},
		// NULLs only.
		{"7", "live", "2025-07-07 10:00:00", "NU", "6", "paid", n, n, n},
		{"8", "live", "2025-07-07 11:00:00", "NU", "7", "paid", n, n, n},
		// Not counted by the WHERE of the issue's statement.
		{"9", "live", "2025-07-08 10:00:00", "GB", "8", "pending", "999.99", "9", "9.5"},
	}
	// 39,999 rows of 1.00 and one of 200.99, and the same below zero: the
	// quotient is 1.00499975, which MySQL prints as AVG 1.005000 and rounds
	// to 1.00 (it rounds the quotient, not the printed AVG).
	for i := range 40000 {
		a := "1.00"
		if i == 0 {
			a = "200.99"
		}
		rows = append(rows, []string{fmt.Sprint(1000 + i), "live", "2025-08-01 12:00:00", "DR", "9", "paid", a, "1", "1"},
			[]string{fmt.Sprint(100000 + i), "live", "2025-08-01 12:00:00", "DN", "9", "paid", "-" + a, "1", "1"})
	}
	countries := []string{"DE", "FR", "US", "ES"}
	for i := range 400 {
		cents := (i*7919)%99991 + 1
		amount := fmt.Sprintf("%d.%02d", cents/100, cents%100)
		if i%17 == 0 {
			amount = "-" + amount
		}
		status := []string{"paid", "shipped", "pending"}[i%3]
		rows = append(rows, []string{fmt.Sprint(200000 + i), "live", fmt.Sprintf("2025-%02d-%02d 12:00:00", 6+i%3, 1+i%28), countries[i%4],
			fmt.Sprint(i % 37), status, amount, fmt.Sprint(i % 11), fmt.Sprintf("%d.%d", i%13, i%7)})
	}
	// d5 and d14: 5 and 14 decimals, where MySQL works the quotient out to
	// exactly the decimals AVG prints (9 and 18) and cuts it there.
	for i, r := range rows {
		id, _ := strconv.Atoi(r[0])
		sign := ""
		if id%5 == 0 {
			sign = "-"
		}
		d5, d14 := fmt.Sprintf("%s%d.%05d", sign, (id*7919)%997, (id*104729)%100000), fmt.Sprintf("%s0.%014d", sign, (id*15485863)%100000000000000)
		if r[6] == n {
			d5, d14 = n, n
		}
		rows[i] = append(r, d5, d14)
	}
	tables := createAndSnapshot(t, openRaw(t, withZone(sourceDSN, "+00:00")), []struct {
		create string
		rows   [][]string
	}{{
		create: "CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, side VARCHAR(8), created_at DATETIME, country VARCHAR(2), customer_id INT, status VARCHAR(16), " +
			"amount DECIMAL(10,2), qty INT, price DOUBLE, d5 DECIMAL(12,5), d14 DECIMAL(20,14))",
		rows: rows,
	}})
	ports := newRoundAvgPorts(t, srcName, sourceDSN, tables)

	const issue = `SELECT DATE_FORMAT(created_at, '%Y-%m') AS month, country,
       COUNT(*) AS orders,
       COUNT(DISTINCT customer_id) AS customers,
       ROUND(SUM(amount), 2) AS revenue,
       ROUND(AVG(amount), 2) AS avg_order
FROM orders
WHERE status IN ('paid', 'shipped')
GROUP BY month, country
ORDER BY month, country`
	cases := []struct {
		stmt string
		args []any
		// routed: which side the routing port must answer from, "copy" or
		// "live"; "" for either.
		routed string
		why    string
		// copyFails: the copy alone answers it with an error (MySQL's
		// function is not the copy's).
		copyFails bool
		// aloneDiffers: where the copy answers alone, its answer is known to
		// differ from MySQL's, and why: it is logged beside MySQL's, and must
		// not be an error.
		aloneDiffers string
		// mariaDBDiffers, mysql9Differs: on that source, every answer is
		// known to differ from the source's, and why. Each is logged beside
		// the source's, and must not be an error.
		mariaDBDiffers, mysql9Differs string
	}{
		{stmt: issue, why: "the issue's statement"},
		{stmt: "SELECT MIN(side), country, ROUND(SUM(amount), 2) AS revenue, ROUND(AVG(amount), 2) AS avg_order FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "ROUND(AVG, 2)"},
		{stmt: "SELECT MIN(side), country, AVG(amount), ROUND(AVG(amount)), ROUND(AVG(amount), 0), ROUND(AVG(amount), 1) FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "no decimals, 0 and 1"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(amount), 4), ROUND(AVG(amount), 5), ROUND(AVG(amount), 6) FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "up to as many decimals as the AVG has"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(amount), 8), ROUND(AVG(amount), 30) FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "more decimals than the AVG has",
			mariaDBDiffers: "MariaDB widens the scale to the ROUND's digits (1.00499975), MySQL and the copy keep the AVG's (1.005000)"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(amount), -1), ROUND(AVG(amount), -2) FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "fewer than none"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(DISTINCT amount), 2) FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "DISTINCT"},
		{stmt: "SELECT MIN(side), country, ROUND((AVG(amount)), 2) AS a FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "in parentheses"},
		{stmt: "SELECT MIN(side), country, TRUNCATE(AVG(amount), 2), TRUNCATE(AVG(amount), 0) FROM orders GROUP BY country ORDER BY country", why: "TRUNCATE", copyFails: true},
		{stmt: "SELECT MIN(side), country, ROUND(SUM(amount) / COUNT(*), 2), ROUND(SUM(amount) / COUNT(amount), 2) FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "a SUM over a COUNT",
			aloneDiffers:  "the copy alone divides as its own /, a DOUBLE",
			mysql9Differs: "MySQL 9.7 rounds this quotient to 1.01 where 8.0 and 8.4 round it to 1.00; the copy's division (#3384) follows 8.0 and 8.4"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(qty), 2), ROUND(AVG(qty)) FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "whole numbers"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(price), 2) FROM orders GROUP BY country ORDER BY country", why: "a DOUBLE: a DOUBLE on MySQL too",
			mariaDBDiffers: "the same values; MariaDB declares 2 decimals for the DOUBLE, the copy 31"},
		{stmt: "SELECT MIN(side), ROUND(AVG(amount), 2) FROM orders WHERE country = 'NU'", routed: "copy", why: "NULLs only"},
		{stmt: "SELECT MIN(side), ROUND(AVG(amount), 2) FROM orders WHERE id < 0", why: "no row"},
		{stmt: "SELECT MIN(side), country, AVG(d5), ROUND(AVG(d5), 4), ROUND(AVG(d5), 8), ROUND(AVG(d5), 9), ROUND(AVG(d5)) FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "5 decimals: the quotient cut at 9"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(d5), 10) FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "5 decimals, rounded past the AVG's 9",
			mariaDBDiffers: "MariaDB widens the scale to the ROUND's digits, MySQL and the copy keep the AVG's"},
		{stmt: "SELECT MIN(side), country, AVG(d14), ROUND(AVG(d14), 14), ROUND(AVG(d14), 17), ROUND(AVG(d14), 18), ROUND(AVG(d14), -1) FROM orders GROUP BY country ORDER BY country", routed: "copy", why: "14 decimals: the quotient cut at 18"},
		{stmt: "SELECT id, country, AVG(amount) OVER (PARTITION BY country) AS w FROM orders WHERE id < 10 ORDER BY id", why: "a window",
			aloneDiffers: "the copy alone averages a window as its own avg, a DOUBLE"},

		{stmt: strings.Replace(issue, "WHERE status", "WHERE id > ? AND status", 1), args: []any{0}, why: "prepared, the issue's statement"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(amount), 2), ROUND(AVG(amount)), ROUND(AVG(amount), 6) FROM orders WHERE id > ? GROUP BY country ORDER BY country", args: []any{0}, why: "prepared"},
	}
	asText := func(dsn string) string { return strings.Replace(dsn, "parseTime=true", "parseTime=false", 1) }
	open := func(dsn string) *sql.DB {
		db := openRaw(t, asText(withZone(dsn, "+00:00")))
		db.SetMaxOpenConns(1)
		if _, err := db.Exec("SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci"); err != nil {
			t.Fatal(err)
		}
		return db
	}
	portDSN := func(user string) string {
		return fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", user, ports.addr, srcName)
	}
	routed, live := open(portDSN(ports.routedID)), open(sourceDSN)
	// Where the copy answers alone.
	alone := []struct {
		name string
		db   *sql.DB
		hint bool
	}{
		{"no forwarding account", open(portDSN(ports.bareID)), false},
		{"<server>@copy", open(portDSN(ports.routedID + "@copy")), false},
		{"the copy hint", routed, true},
	}
	same := func(got string) string { return strings.ReplaceAll(got, "(copy,", "(live,") }
	mariaDB := strings.Contains(strings.ToLower(version), "mariadb")
	major, _ := strconv.Atoi(strings.SplitN(version, ".", 2)[0])
	for _, c := range cases {
		known := ""
		switch {
		case mariaDB && c.mariaDBDiffers != "":
			known = c.mariaDBDiffers
		case !mariaDB && major >= 9 && c.mysql9Differs != "":
			known = c.mysql9Differs
		}
		want := scaledAnswer(live, c.stmt, c.args...)
		t.Logf("live   %-60.1500s %s", want, c.stmt)
		if strings.HasPrefix(want, "ERROR ") {
			t.Fatalf("%q (%s): MySQL answered %s", c.stmt, c.why, want)
		}

		mark := heavyMark(t, ports.srv, ports.routedID)
		got := scaledAnswer(routed, c.stmt, c.args...)
		added := mark()
		t.Logf("routed %-60.1500s (%s)", got, added)
		if strings.HasPrefix(got, "ERROR ") || (c.routed != "" && !strings.Contains(got, "("+c.routed+",")) {
			t.Errorf("routed %q (%s): got %s (%s), want it answered by %s", c.stmt, c.why, got, added, c.routed)
		} else if known != "" {
			t.Logf("routed %q (%s): %s; the same as the source's: %v", c.stmt, c.why, known, same(got) == want)
		} else if same(got) != want {
			t.Errorf("routed %q (%s):\n  got  %s\n  want %s, the source's own answer", c.stmt, c.why, got, want)
		}

		for _, a := range alone {
			stmt := c.stmt
			if a.hint {
				stmt = strings.Replace(stmt, "SELECT ", "SELECT /*+ DBTRAIL_COPY */ ", 1)
			}
			got := scaledAnswer(a.db, stmt, c.args...)
			t.Logf("%-22s %-60.1500s", a.name, got)
			why := c.aloneDiffers
			if known != "" {
				why = known
			}
			switch {
			case why != "":
				if strings.HasPrefix(got, "ERROR ") {
					t.Errorf("%s %q (%s): got %s, want an answer", a.name, stmt, c.why, got)
				} else {
					t.Logf("%s %q (%s): %s; the same as the source's: %v", a.name, stmt, c.why, why, same(got) == want)
				}
			case c.copyFails:
				if !strings.HasPrefix(got, "ERROR ") {
					t.Errorf("%s %q (%s): got %s, want the copy's error", a.name, stmt, c.why, got)
				}
			case strings.HasPrefix(got, "ERROR ") || (strings.Contains(c.stmt, "MIN(side)") && strings.Contains(want, "(live,") && !strings.Contains(got, "(copy,")):
				t.Errorf("%s %q (%s): got %s, want the copy's answer", a.name, stmt, c.why, got)
			case same(got) != want:
				t.Errorf("%s %q (%s):\n  got  %s\n  want %s, the source's own answer", a.name, stmt, c.why, got, want)
			}
		}
	}

	// The copy's own SQL, which only a connection the copy answers alone
	// takes: an AVG with a FILTER is answered, as before.
	for _, a := range alone {
		stmt := "SELECT country, avg(amount) FILTER (WHERE qty > 1) AS f FROM orders GROUP BY country ORDER BY country"
		if a.hint {
			stmt = strings.Replace(stmt, "SELECT ", "SELECT /*+ DBTRAIL_COPY */ ", 1)
		}
		got := scaledAnswer(a.db, stmt)
		t.Logf("%-22s %-60.1500s %s", a.name, got, stmt)
		if strings.HasPrefix(got, "ERROR ") {
			t.Errorf("%s %q: got %s, want the copy's answer", a.name, stmt, got)
		}
	}
}
