//go:build integration

package consoleapp

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3388: the batteries plan every statement over two rows as expensive, and
// the session is in UTC, so a statement sent as text is let past the rule
// that keeps an AVG of anything but a whole-number column on MySQL. The
// copy's average of whole numbers then rounded each value of a DECIMAL or a
// DOUBLE before averaging, and answered that. Now it refuses the statement
// before it reads a row, and MySQL answers under the veto. An AVG of whole
// numbers is the copy's, as before, in an expression and over a derived
// table's SUM too.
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
	tables := createAndSnapshot(t, src, []struct {
		create string
		rows   [][]string
	}{{
		create: "CREATE TABLE ev (id INT NOT NULL PRIMARY KEY, side VARCHAR(8), g INT, k INT, bo TINYINT(1), dc DECIMAL(10,2), d0 DECIMAL(10,0), dbl DOUBLE, s VARCHAR(20), dt DATE)",
		rows: [][]string{
			{"1", "live", "1", "1", "1", "0.12", "3", "0.4", "1.5", "2026-01-01"},
			{"2", "live", "1", "2", "0", "0.13", "4", "0.4", "2.5", "2026-01-03"},
			{"3", "live", "1", "4", "1", "0.14", "4", "0.3", "2.5", "2026-01-04"},
			{"4", "live", "2", "-1", n, "-1.25", "-1", "-0.2", "0", n},
			{"5", "live", "2", "-2", n, "5.80", n, n, n, n},
			{"6", "live", "3", n, n, n, n, n, n, n},
		},
	}})
	port := newDivRoutedPort(t, srcName, sourceDSN, tables)

	cases := []struct {
		stmt string
		args []any
		who  string
		why  string
	}{
		{stmt: "SELECT MIN(side), AVG(dc) FROM ev", who: "live", why: "a DECIMAL"},
		{stmt: "SELECT MIN(side), ROUND(100 * AVG(dc), 2) FROM ev", who: "live", why: "Q01's shape"},
		{stmt: "SELECT MIN(side), AVG(d0) FROM ev", who: "live", why: "a DECIMAL with no decimals"},
		{stmt: "SELECT MIN(side), AVG(dbl) FROM ev", who: "live", why: "a DOUBLE"},
		{stmt: "SELECT MIN(side), AVG(DISTINCT dc), AVG(DISTINCT dbl) FROM ev", who: "live", why: "DISTINCT"},
		{stmt: "SELECT MIN(side), AVG(k), AVG(dc) FROM ev", who: "live", why: "beside an AVG of whole numbers"},
		{stmt: "SELECT MIN(side), AVG(dc * k), AVG(k * 1.5) FROM ev", who: "live", why: "an expression"},
		{stmt: "SELECT MIN(side), AVG(CASE WHEN k > 1 THEN dc END), AVG(IF(k > 1, dc, 0)) FROM ev", who: "live", why: "a CASE and an IF"},
		{stmt: "SELECT MIN(side), AVG(COALESCE(dc, 0)) FROM ev", who: "live", why: "COALESCE"},
		{stmt: "SELECT MIN(side), AVG(k / 2) FROM ev", who: "live", why: "a quotient"},
		{stmt: "SELECT MIN(side), g FROM ev GROUP BY g HAVING AVG(dc) > 0.125 ORDER BY g", who: "live", why: "in HAVING"},
		{stmt: "SELECT MIN(side), g FROM ev GROUP BY g ORDER BY AVG(dc)", who: "live", why: "in ORDER BY"},
		{stmt: "SELECT MIN(side), ROUND(AVG(v), 2) FROM (SELECT side, dc AS v FROM ev) t", who: "live", why: "a derived table's column"},
		{stmt: "WITH w AS (SELECT MIN(side) AS side, g, SUM(dc) AS total FROM ev GROUP BY g) SELECT MIN(side), ROUND(AVG(total), 2) FROM w", who: "live", why: "a WITH's SUM"},
		{stmt: "SELECT side, dc FROM ev WHERE dc > (SELECT AVG(dc) FROM ev) ORDER BY id", who: "live", why: "a subquery"},
		{stmt: "SELECT MIN(side), SUM(dbl) / 2, AVG(dc) FROM ev", who: "live", why: "beside a division the copy answers as its own after refusing it"},
		{stmt: "SELECT MIN(side), AVG(s) FROM ev", who: "live", why: "text"},
		{stmt: "SELECT MIN(side), AVG(dt) FROM ev", who: "live", why: "a date"},
		{stmt: "SELECT MIN(side), AVG(dc) FROM ev WHERE k > 100", why: "no row"},

		{stmt: "SELECT MIN(side), AVG(k), AVG(DISTINCT k), AVG(bo) FROM ev", who: "copy", why: "whole numbers"},
		{stmt: "SELECT MIN(side), ROUND(AVG(k), 2) FROM ev GROUP BY g ORDER BY g", who: "copy", why: "ROUND of one"},
		{stmt: "SELECT MIN(side), AVG(k * g), AVG(CASE WHEN k > 1 THEN k END) FROM ev", who: "copy", why: "whole-number expressions"},
		{stmt: "SELECT MIN(side), AVG(CASE WHEN dc > 0.13 THEN 1 ELSE 0 END) FROM ev", who: "copy", why: "whole numbers picked by a DECIMAL"},
		{stmt: "WITH w AS (SELECT MIN(side) AS side, g, SUM(k) AS total, COUNT(*) AS c FROM ev GROUP BY g) SELECT MIN(side), AVG(total), AVG(c) FROM w", who: "copy", why: "a WITH's SUM and COUNT of whole numbers"},

		// Prepared: never let past the rule, before and after.
		{stmt: "SELECT MIN(side), AVG(dc), AVG(dbl) FROM ev WHERE id > ?", args: []any{0}, who: "live", why: "prepared"},
		{stmt: "SELECT MIN(side), ROUND(100 * AVG(dc), 2) FROM ev WHERE id > ?", args: []any{0}, who: "live", why: "prepared"},
		{stmt: "SELECT MIN(side), AVG(dc * k), AVG(DISTINCT dc) FROM ev WHERE id > ?", args: []any{0}, who: "live", why: "prepared"},
		{stmt: "SELECT MIN(side), AVG(k) FROM ev WHERE id > ?", args: []any{0}, who: "copy", why: "prepared, whole numbers"},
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
		mark := heavyMark(t, port.srv, port.entID)
		got := scaledAnswer(routed, c.stmt, c.args...)
		added := mark()
		want := scaledAnswer(live, c.stmt, c.args...)
		t.Logf("routed %-60.400s %s (%s)", got, c.stmt, added)
		t.Logf("live   %-60.400s", want)
		if strings.HasPrefix(got, "ERROR ") || (c.who != "" && !strings.Contains(got, "("+c.who+",")) {
			t.Errorf("%q (%s): got %s (%s), want it answered by %s", c.stmt, c.why, got, added, c.who)
			continue
		}
		if c.who != "copy" && len(c.args) == 0 && added != "veto" {
			t.Errorf("%q (%s): counted %q, want MySQL's under the veto", c.stmt, c.why, added)
		}
		if strings.ReplaceAll(got, "(copy,", "(live,") != want {
			t.Errorf("%q (%s):\n  got  %s\n  want %s, the source's own answer", c.stmt, c.why, got, want)
		}
	}
}
