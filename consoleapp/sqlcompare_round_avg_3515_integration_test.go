//go:build integration

package consoleapp

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3515: ROUND of an AVG of a DECIMAL, answered by the copy, has MySQL's type
// and scale: ROUND(AVG(amount), 2) of a DECIMAL(10,2) is a DECIMAL with 2
// decimals, 255.30 and not 255.3. Sent as text and prepared, an average that
// ends in a zero, a half on each side of zero, a group of NULLs only, every
// number of decimals, TRUNCATE, a SUM over a COUNT, and the AVG of a whole
// number and of a DOUBLE (a DOUBLE on MySQL too).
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
	countries := []string{"DE", "FR", "US", "ES"}
	for i := range 400 {
		cents := (i*7919)%99991 + 1
		amount := fmt.Sprintf("%d.%02d", cents/100, cents%100)
		if i%17 == 0 {
			amount = "-" + amount
		}
		status := []string{"paid", "shipped", "pending"}[i%3]
		rows = append(rows, []string{fmt.Sprint(100 + i), "live", fmt.Sprintf("2025-%02d-%02d 12:00:00", 6+i%3, 1+i%28), countries[i%4],
			fmt.Sprint(i % 37), status, amount, fmt.Sprint(i % 11), fmt.Sprintf("%d.%d", i%13, i%7)})
	}
	tables := createAndSnapshot(t, openRaw(t, withZone(sourceDSN, "+00:00")), []struct {
		create string
		rows   [][]string
	}{{
		create: "CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, side VARCHAR(8), created_at DATETIME, country CHAR(2), customer_id INT, status VARCHAR(16), " +
			"amount DECIMAL(10,2), qty INT, price DOUBLE)",
		rows: rows,
	}})
	port := newDivRoutedPort(t, srcName, sourceDSN, tables)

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
		// who: which side must answer, "copy" or "live"; "" for either.
		who string
		why string
	}{
		{stmt: issue, why: "the issue's statement"},
		{stmt: "SELECT MIN(side), country, ROUND(SUM(amount), 2) AS revenue, ROUND(AVG(amount), 2) AS avg_order FROM orders GROUP BY country ORDER BY country", who: "copy", why: "ROUND(AVG, 2)"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(amount)), ROUND(AVG(amount), 0), ROUND(AVG(amount), 1) FROM orders GROUP BY country ORDER BY country", who: "copy", why: "no decimals, 0 and 1"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(amount), 4), ROUND(AVG(amount), 6), ROUND(AVG(amount), 8), ROUND(AVG(amount), 30) FROM orders GROUP BY country ORDER BY country", who: "copy", why: "as many decimals as the AVG has, and more"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(amount), -1), ROUND(AVG(amount), -2) FROM orders GROUP BY country ORDER BY country", who: "copy", why: "fewer than none"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(DISTINCT amount), 2) FROM orders GROUP BY country ORDER BY country", who: "copy", why: "DISTINCT"},
		{stmt: "SELECT MIN(side), country, TRUNCATE(AVG(amount), 2), TRUNCATE(AVG(amount), 0) FROM orders GROUP BY country ORDER BY country", why: "TRUNCATE"},
		{stmt: "SELECT MIN(side), country, ROUND(SUM(amount) / COUNT(*), 2), ROUND(SUM(amount) / COUNT(amount), 2) FROM orders GROUP BY country ORDER BY country", who: "copy", why: "a SUM over a COUNT"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(qty), 2), ROUND(AVG(qty)) FROM orders GROUP BY country ORDER BY country", who: "copy", why: "whole numbers"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(price), 2) FROM orders GROUP BY country ORDER BY country", why: "a DOUBLE: a DOUBLE on MySQL too"},
		{stmt: "SELECT MIN(side), ROUND(AVG(amount), 2) FROM orders WHERE country = 'NU'", who: "copy", why: "NULLs only"},
		{stmt: "SELECT MIN(side), ROUND(AVG(amount), 2) FROM orders WHERE id < 0", why: "no row"},

		{stmt: strings.Replace(issue, "WHERE status", "WHERE id > ? AND status", 1), args: []any{0}, why: "prepared, the issue's statement"},
		{stmt: "SELECT MIN(side), country, ROUND(AVG(amount), 2), ROUND(AVG(amount)), ROUND(AVG(amount), 8) FROM orders WHERE id > ? GROUP BY country ORDER BY country", args: []any{0}, why: "prepared"},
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
	routed, live := open(port.portDSN), open(sourceDSN)
	for _, c := range cases {
		mark := heavyMark(t, port.srv, port.entID)
		got := scaledAnswer(routed, c.stmt, c.args...)
		added := mark()
		want := scaledAnswer(live, c.stmt, c.args...)
		t.Logf("routed %-60.1500s %s (%s)", got, c.stmt, added)
		t.Logf("live   %-60.1500s", want)
		if strings.HasPrefix(got, "ERROR ") || (c.who != "" && !strings.Contains(got, "("+c.who+",")) {
			t.Errorf("%q (%s): got %s (%s), want it answered by %s", c.stmt, c.why, got, added, c.who)
			continue
		}
		if strings.ReplaceAll(got, "(copy,", "(live,") != want {
			t.Errorf("%q (%s):\n  got  %s\n  want %s, the source's own answer", c.stmt, c.why, got, want)
		}
	}
}
