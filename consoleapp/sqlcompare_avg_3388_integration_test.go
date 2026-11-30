//go:build integration

package consoleapp

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3388: an AVG of a DECIMAL is the copy's, MySQL's text and type, and one of a
// DOUBLE the copy's DOUBLE. The batteries plan every statement over two rows
// as expensive, and the session is in UTC, so a statement sent as text is let
// past the rules on where an AVG stands and on an expression in it. What the
// copy does not average as MySQL does (text, a date, an expression it may
// type otherwise, more than 14 decimals) it refuses before it reads a row, and
// MySQL answers under the veto. Prepared, an AVG of a DECIMAL column that is a
// whole column of the select list is the copy's too, with the type the
// statement was prepared with.
func TestIntegrationSQLCompareAvgDecimal(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	avgDecimal(t, srcDB, srcName, testutil.IntegrationDSN(srcName))
}

// The same against a MariaDB source.
func TestIntegrationSQLCompareAvgDecimalMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	avgDecimal(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true")
}

func avgDecimal(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string) {
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)
	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	const n = `\N`
	rows := [][]string{
		{"1", "live", "1", "1", "1", "0.12", "3", "0.5", "1.5", "2026-01-01", "0.1234", "1.00001", "1.000001", "0.00000000000001", "9999999999999999999999999999.99", "0.000000000000001"},
		{"2", "live", "1", "2", "0", "0.13", "4", "0.25", "2.5", "2026-01-03", "0.1234", "1.00001", "1.000001", "0.00000000000001", "9999999999999999999999999999.98", "0.000000000000001"},
		{"3", "live", "1", "4", "1", "0.14", "4", "0.25", "2.5", "2026-01-04", "0.1235", "1.00003", "1.000003", "0.00000000000003", "-9999999999999999999999999999.99", "0.000000000000001"},
		{"4", "live", "2", "-1", n, "-1.25", "-1", "-0.25", "0", n, "-0.1234", "-1.00001", "-1.000001", "-0.00000000000002", "-0.01", n},
		{"5", "live", "2", "-2", n, "5.80", n, n, n, n, "-0.1235", "-1.00004", "-1.000004", "-0.00000000000002", "0.04", n},
		{"6", "live", "3", n, n, n, n, n, n, n, n, n, n, n, n, n},
	}
	// Halves at the last decimal printed, each way: one 0.01 (0.0001, ...)
	// among 32 rows; and quotients of many decimals.
	for g, v := range []string{"0.01", "-0.01"} {
		for i := range 32 {
			c := v
			if i > 0 {
				c = "0.00"
			}
			small := func(d string) string { return strings.Replace(c, "0.01", d, 1) }
			rows = append(rows, []string{fmt.Sprint(7 + g*32 + i), "live", fmt.Sprint(4 + g), "0", "0", c, "0", "0", "0", n,
				small("0.0001"), small("0.00001"), small("0.000001"), small("0.00000000000001"), c, n})
		}
	}
	for i := range 210 {
		v := fmt.Sprintf("%d.%06d", (i*7919)%997, (i*104729)%1000000)
		if i%3 == 0 {
			v = "-" + v
		}
		at := func(scale int) string { return v[:strings.IndexByte(v, '.')+1+scale] }
		frac := "0." + v[strings.IndexByte(v, '.')+1:][:4]
		rows = append(rows, []string{fmt.Sprint(100 + i), "live", fmt.Sprint(10 + i%13), fmt.Sprint(i), "1", at(2), strings.TrimSuffix(at(0), "."), "0.5", "1", n,
			frac, at(5), at(6), "0." + v[strings.IndexByte(v, '.')+1:] + "00000001", at(2), n})
	}
	for i := range rows {
		// f, dt2, y.
		last := [][]string{{"1.1", "2026-02-03", "2024"}, {"2.2", "2026-03-01", "2025"}, {n, n, n}}[i%3]
		rows[i] = append(rows[i], last...)
	}
	tables := createAndSnapshot(t, src, []struct {
		create string
		rows   [][]string
	}{{
		create: "CREATE TABLE ev (id INT NOT NULL PRIMARY KEY, side VARCHAR(8), g INT, k INT, bo TINYINT(1), dc DECIMAL(10,2), d0 DECIMAL(10,0), dbl DOUBLE, s VARCHAR(20), dt DATE, " +
			"d4 DECIMAL(4,4), d5 DECIMAL(12,5), d6 DECIMAL(12,6), d14 DECIMAL(20,14), big DECIMAL(30,2), d15 DECIMAL(20,15), f FLOAT, dt2 DATE, y YEAR)",
		rows: rows,
	}, {
		create: "CREATE TABLE ev2 (id INT NOT NULL PRIMARY KEY, side VARCHAR(8), dc DECIMAL(12,6))",
		rows:   [][]string{{"1", "live", "0.120000"}, {"2", "live", "0.130000"}, {"3", "live", "5.800000"}, {"4", "live", "7.000000"}},
	}})
	port := newDivRoutedPort(t, srcName, sourceDSN, tables)

	cases := []struct {
		stmt string
		args []any
		who  string
		why  string
	}{
		{stmt: "SELECT MIN(side), AVG(dc) FROM ev", who: "copy", why: "a DECIMAL"},
		{stmt: "SELECT MIN(side), AVG(dc), AVG(d0), AVG(d4), AVG(d5), AVG(d6), AVG(d14) FROM ev GROUP BY g ORDER BY g", who: "copy", why: "every scale: halves, negatives, NULLs only, a cut at 5 and 14 decimals"},
		{stmt: "SELECT MIN(side), AVG(DISTINCT dc), AVG(DISTINCT d0), AVG(DISTINCT d4), AVG(DISTINCT d6) FROM ev GROUP BY g ORDER BY g", who: "copy", why: "DISTINCT"},
		{stmt: "SELECT MIN(side), AVG(big), AVG(DISTINCT big) FROM ev GROUP BY g ORDER BY g", who: "copy", why: "28 digits before the point"},
		{stmt: "SELECT MIN(side), AVG(dc) FROM ev WHERE dc = 5.80", who: "copy", why: "one value"},
		{stmt: "SELECT MIN(side), AVG(dc) FROM ev WHERE g = 3", who: "copy", why: "one NULL"},
		{stmt: "SELECT MIN(side), AVG(dc) FROM ev WHERE k > 1000", why: "no row"},
		{stmt: "SELECT MIN(side), ROUND(100 * AVG(d4), 2) FROM ev GROUP BY g ORDER BY g", who: "copy", why: "Q01's shape"},
		{stmt: "SELECT MIN(side), ROUND(AVG(d5), 8), ROUND(AVG(dc), 1), ROUND(AVG(d6)) FROM ev GROUP BY g ORDER BY g", who: "copy", why: "ROUND"},
		{stmt: "SELECT MIN(side), AVG(dbl), AVG(DISTINCT dbl) FROM ev", who: "copy", why: "a DOUBLE"},
		{stmt: "SELECT MIN(side), AVG(k), AVG(dc), AVG(dbl) FROM ev", who: "copy", why: "each its own type"},
		{stmt: "SELECT MIN(side), AVG(dc * k), AVG(k * 1.50), AVG(dc * (1 - d4)), AVG(dc + d6), AVG(-dc) FROM ev GROUP BY g ORDER BY g", who: "copy", why: "expressions"},
		{stmt: "SELECT MIN(side), AVG(CASE WHEN k > 1 THEN dc END), AVG(CASE side WHEN 'x' THEN 0 ELSE d6 END) FROM ev GROUP BY g ORDER BY g", who: "copy", why: "a CASE"},
		{stmt: "SELECT MIN(side), SUM(dc) FROM ev GROUP BY g HAVING AVG(dc) > 0.125 ORDER BY g", who: "copy", why: "in HAVING"},
		{stmt: "SELECT MIN(side), SUM(dc) FROM ev GROUP BY g ORDER BY AVG(d6), g", who: "copy", why: "in ORDER BY"},
		{stmt: "SELECT MIN(side), ROUND(AVG(v), 2) FROM (SELECT side, dc AS v, FLOOR(k / 10) * 10 AS b FROM ev) t GROUP BY b ORDER BY b", who: "copy", why: "a derived table's column (Q02's shape)"},
		{stmt: "WITH w AS (SELECT MIN(side) AS side, g, SUM(dc) AS total, SUM(dc * d4) AS p FROM ev GROUP BY g) SELECT MIN(side), AVG(total), AVG(p) FROM w", who: "copy", why: "a WITH's SUM"},
		{stmt: "SELECT side, dc FROM ev WHERE dc < (SELECT AVG(dc) FROM ev) AND id < 7 ORDER BY id", who: "copy", why: "a subquery"},
		{stmt: "SELECT MIN(side), SUM(dbl) / 2, AVG(dc) FROM ev", who: "copy", why: "beside a division of a DOUBLE"},

		{stmt: "SELECT MIN(side), ROUND(AVG(dc), 2) AS dc FROM ev GROUP BY g ORDER BY g", who: "copy", why: "named as its column"},
		{stmt: "SELECT MIN(side), AVG(dc) AS dc, AVG(d4) d4 FROM ev GROUP BY g ORDER BY g", who: "copy", why: "named as its column"},
		{stmt: "WITH w AS (SELECT MIN(side) AS side, g, AVG(dc) AS dc FROM ev GROUP BY g) SELECT side, dc FROM w ORDER BY g", who: "copy", why: "named as its column in a WITH"},
		{stmt: "SELECT side, k / dc, k / 2, AVG(dc) FROM ev GROUP BY id, side, k, dc ORDER BY id", who: "copy", why: "beside a division by its column"},
		{stmt: "SELECT MIN(side), AVG(f), AVG(DISTINCT f) FROM ev", who: "copy", why: "a FLOAT"},
		{stmt: "SELECT MIN(side), AVG(COALESCE(dc, 0)), AVG(IFNULL(d6, 0)), AVG(COALESCE(ev.d4, 0)) FROM ev GROUP BY g ORDER BY g", who: "copy", why: "COALESCE and IFNULL with 0"},
		{stmt: "SELECT MIN(side), AVG(CASE WHEN k = 1 THEN d6 WHEN k = 2 THEN 2 ELSE 1 END), AVG(CASE WHEN k = 1 THEN d4 ELSE 100 END) FROM ev", who: "copy", why: "whole numbers beside a DECIMAL of more decimals"},
		{stmt: "SELECT MIN(side), AVG(y) FROM ev", who: "copy", why: "a YEAR"},
		{stmt: "SELECT MIN(ev.side), AVG(dc) FROM ev JOIN ev2 USING (dc)", who: "copy", why: "USING, the left table's type"},
		{stmt: "SELECT MIN(ev.side), AVG(dc) FROM ev LEFT JOIN ev2 USING (dc)", who: "copy", why: "USING, the left table's type"},

		{stmt: "SELECT MIN(side), AVG(dt2 - dt) FROM ev", who: "live", why: "one date less another"},
		{stmt: "SELECT MIN(side), AVG(d) FROM (SELECT MIN(side) AS side, MAX(dt2) - MIN(dt) AS d FROM ev GROUP BY g) x", who: "live", why: "one date less another, from a subquery"},
		{stmt: "SELECT MIN(side), AVG(b - a) FROM (SELECT side, dt2 AS b, dt AS a FROM ev) x", who: "live", why: "one date less another under other names"},
		{stmt: "SELECT MIN(side), AVG(f * 2), AVG(f * k), AVG(f * dc) FROM ev", who: "live", why: "a FLOAT in an expression"},
		{stmt: "SELECT MIN(side), AVG(v) FROM (SELECT side, SUM(f * 2) AS v FROM ev GROUP BY g, side) x", who: "live", why: "a FLOAT in an expression, summed"},
		{stmt: "SELECT MIN(sd), AVG(v) FROM ((SELECT side, k / 2 FROM ev)) AS x(sd, v)", who: "live", why: "renamed columns"},
		{stmt: "SELECT MIN(sd), AVG(v) FROM (WITH w AS (SELECT side, k / 2 FROM ev) SELECT * FROM w) AS x(sd, v)", who: "live", why: "renamed columns of a WITH"},
		{stmt: "WITH w(a, sd, v) AS (TABLE ev2) SELECT MIN(sd), AVG(v) FROM w", who: "live", why: "renamed columns of a TABLE"},
		{stmt: "SELECT MIN(side), SUM(dbl) / 2, AVG(s) FROM ev", who: "live", why: "text, beside a division of a DOUBLE"},
		{stmt: "SELECT MIN(side), AVG(DISTINCT d5) FROM ev", who: "live", why: "DISTINCT of 5 decimals, which MySQL 9 prints otherwise"},
		{stmt: "SELECT MIN(side), AVG(d15) FROM ev", who: "live", why: "15 decimals"},
		{stmt: "SELECT MIN(side), AVG(k / 2) FROM ev", who: "live", why: "a quotient"},
		{stmt: "SELECT MIN(side), AVG(CAST(dc AS DECIMAL)) FROM ev", who: "live", why: "a DECIMAL with no precision"},
		{stmt: "SELECT MIN(side), AVG(ROUND(dc, 1)), AVG(COALESCE(dc, d6)), AVG(IF(k > 1, dc, 0)) FROM ev", who: "live", why: "calls whose type is not read"},
		{stmt: "SELECT MIN(side), AVG(CASE WHEN k > 1 THEN dc ELSE d6 END) FROM ev", who: "live", why: "a CASE of two scales"},
		{stmt: "SELECT MIN(side), AVG(q) FROM (SELECT side, k / 2 AS q FROM ev) t", who: "live", why: "a derived table's quotient"},
		{stmt: "SELECT MIN(side), AVG(v) FROM (SELECT side, AVG(dc) AS v FROM ev GROUP BY side) t", who: "live", why: "the average of an average"},
		{stmt: "SELECT MIN(side), AVG(s) FROM ev", who: "live", why: "text"},
		{stmt: "SELECT MIN(side), AVG(dt) FROM ev", who: "live", why: "a date"},

		{stmt: "SELECT MIN(side), AVG(k), AVG(DISTINCT k), AVG(bo) FROM ev", who: "copy", why: "whole numbers"},
		{stmt: "SELECT MIN(side), ROUND(AVG(k), 2) FROM ev GROUP BY g ORDER BY g", who: "copy", why: "ROUND of one"},
		{stmt: "SELECT MIN(side), AVG(k * g), AVG(CASE WHEN k > 1 THEN k END) FROM ev", who: "copy", why: "whole-number expressions"},
		{stmt: "SELECT MIN(side), AVG(CASE WHEN dc > 0.13 THEN 1 ELSE 0 END), AVG(COALESCE(k, 0)), AVG(LENGTH(s)) FROM ev", who: "copy", why: "whole numbers by an expression the router does not read"},
		{stmt: "WITH w AS (SELECT MIN(side) AS side, g, SUM(k) AS total, COUNT(*) AS c FROM ev GROUP BY g) SELECT MIN(side), AVG(total), AVG(c) FROM w", who: "copy", why: "a WITH's SUM and COUNT of whole numbers"},

		{stmt: "SELECT MIN(side), AVG(dc), AVG(d4), AVG(d5), AVG(d14), AVG(k), AVG(DISTINCT dc) FROM ev WHERE id > ? GROUP BY g ORDER BY g", args: []any{0}, who: "copy", why: "prepared"},
		{stmt: "SELECT MIN(side), AVG(dc) AS dc FROM ev WHERE id > ? GROUP BY g ORDER BY g", args: []any{0}, who: "copy", why: "prepared, named as its column"},
		{stmt: "SELECT side, k / dc, k / 2, AVG(dc) FROM ev WHERE id > ? GROUP BY id, side, k, dc ORDER BY id", args: []any{0}, who: "copy", why: "prepared, beside a division by its column"},
		{stmt: "SELECT MIN(side), AVG(f) FROM ev WHERE id > ?", args: []any{0}, who: "live", why: "prepared, a FLOAT"},
		{stmt: "SELECT MIN(side), AVG(dt2 - dt) FROM ev WHERE id > ?", args: []any{0}, who: "live", why: "prepared, one date less another"},
		{stmt: "SELECT MIN(side), AVG(d15) FROM ev WHERE id > ?", args: []any{0}, who: "live", why: "prepared, 15 decimals"},
		{stmt: "SELECT MIN(side), AVG(dbl) FROM ev WHERE id > ?", args: []any{0}, who: "live", why: "prepared, a DOUBLE"},
		{stmt: "SELECT MIN(side), ROUND(100 * AVG(dc), 2) FROM ev WHERE id > ?", args: []any{0}, who: "live", why: "prepared, in arithmetic"},
		{stmt: "SELECT MIN(side), AVG(dc * k) FROM ev WHERE id > ?", args: []any{0}, who: "live", why: "prepared, an expression"},
		{stmt: "SELECT MIN(side), g FROM ev WHERE id > ? GROUP BY g HAVING AVG(dc) > 0.125 ORDER BY g", args: []any{0}, who: "live", why: "prepared, in HAVING"},
	}
	asText := func(dsn string) string { return strings.Replace(dsn, "parseTime=true", "parseTime=false", 1) }
	// A collation the copy compares as (MariaDB 10.11's default for utf8mb4
	// keeps a session on MySQL), set on the one connection each pool has.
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
		if strings.HasPrefix(c.why, "renamed columns") && strings.Contains(version, "MariaDB") {
			continue // MariaDB has neither
		}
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
		if c.who == "live" && len(c.args) == 0 && added != "veto" && !(added == "copy_columns_differ" && strings.Contains(c.why, "one date less another")) {
			t.Errorf("%q (%s): counted %q, want MySQL's under the veto", c.stmt, c.why, added)
		}
		if strings.ReplaceAll(got, "(copy,", "(live,") != want {
			t.Errorf("%q (%s):\n  got  %s\n  want %s, the source's own answer", c.stmt, c.why, got, want)
		}
	}
}
