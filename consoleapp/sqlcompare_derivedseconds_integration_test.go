//go:build integration

package consoleapp

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A date and time that is a derived table's FROM_UNIXTIME of whole seconds
// (#2849), as an expensive statement: the copy answers it with MySQL's
// values, type and digits. Where the digits are not certain from the text
// and the tables, MySQL answers.
func TestIntegrationSQLCompareDerivedSeconds(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	derivedSeconds(t, srcDB, srcName, testutil.IntegrationDSN(srcName))
}

// The same against a MariaDB source. A test of its own, with MariaDB in its
// name: the MariaDB job picks its tests by name.
func TestIntegrationSQLCompareDerivedSecondsMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	derivedSeconds(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true")
}

// timestampFromUnixTime says a source types FROM_UNIXTIME a TIMESTAMP, which
// the copy declares a DATETIME: MariaDB 11.8 and later (#2858), no other.
func timestampFromUnixTime(version string) bool {
	var major, minor int
	fmt.Sscanf(version, "%d.%d", &major, &minor)
	return strings.Contains(version, "MariaDB") && (major > 11 || major == 11 && minor >= 8)
}

func derivedSeconds(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string) {
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)
	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	tables := createAndSnapshot(t, src, []struct {
		create string
		rows   [][]string
	}{
		{"CREATE TABLE ev (id INT NOT NULL PRIMARY KEY, d DATE, dt DATETIME, ts TIMESTAMP NULL, dt3 DATETIME(3), txt VARCHAR(30), price DECIMAL(12,2), secs BIGINT)", [][]string{
			{"1", "2026-01-15", "2026-01-15 12:34:56", "2026-01-15 12:34:56", "2026-01-15 12:34:56.250", "2026-01-15 12:34:56", "1768480496.00", "1768480496"},
			{"2", "2026-01-15", "2026-01-15 12:59:59", "2026-01-15 12:59:59", "2026-01-15 12:59:59.999", "2026-01-15 12:59:59", "1768481999.00", "1768481999"},
			{"3", "1999-12-31", "1999-12-31 23:59:59", "1999-12-31 23:59:59", "1999-12-31 23:59:59.000", "1999-12-31 23:59:59", "946684799.00", "946684799"},
		}},
		{"CREATE TABLE ev2 (id INT NOT NULL PRIMARY KEY, dt DATETIME(3), dtn DATETIME)", [][]string{
			{"1", "2026-01-15 12:34:56.000", `\N`}, {"2", "2026-01-15 12:59:59.000", "2026-01-15 12:34:56"}, {"3", "1999-12-31 23:59:59.000", "2026-01-15 12:34:56"}}},
		// On each side of a bucket's edge, for buckets of 3600, 19999, 20000 and
		// 86400 seconds.
		{"CREATE TABLE edge (id INT NOT NULL PRIMARY KEY, dt DATETIME)", [][]string{
			{"1", "1999-12-31 23:59:59"}, {"2", "2000-01-01 00:00:00"}, {"3", "2000-01-01 00:00:01"},
			{"4", "1999-12-31 20:37:43"}, {"5", "1999-12-31 20:37:44"}, {"6", "1999-12-31 20:37:45"},
			{"7", "1999-12-31 22:39:59"}, {"8", "1999-12-31 22:40:00"}, {"9", "1999-12-31 22:40:01"}}},
	})
	for i := range tables {
		tables[i].footer = true // a DATETIME told from a TIMESTAMP, for the zones
	}
	if _, err := src.Exec("CREATE VIEW vev AS SELECT id, dt3 AS dt FROM ev"); err != nil {
		t.Fatal(err)
	}
	port := newDivRoutedPort(t, srcName, sourceDSN, tables)
	asText := func(dsn string) string { return strings.Replace(dsn, "parseTime=true", "parseTime=false", 1) }

	const hour = "FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt) / 3600) * 3600)"
	const inUTC = "copy" // an expensive statement is the copy's in UTC only
	cases := []struct{ stmt, who string }{
		{"SELECT h, n FROM (SELECT " + hour + " AS h, COUNT(*) AS n FROM ev GROUP BY 1) b ORDER BY h", inUTC},
		{"SELECT b.H, SUM(n) OVER (ORDER BY b.h) FROM (SELECT " + hour + " AS h, COUNT(*) AS n FROM ev GROUP BY 1 LIMIT 10) b ORDER BY h", inUTC},
		{"SELECT h, COUNT(*) FROM (SELECT " + hour + " AS h FROM ev) b GROUP BY h ORDER BY h", inUTC},
		{"SELECT MIN(h), MAX(h) FROM (SELECT " + hour + " AS h FROM ev) b", inUTC},
		{"SELECT COALESCE(h, NULL), CASE WHEN h IS NULL THEN NULL ELSE h END FROM (SELECT " + hour + " AS h FROM ev) b ORDER BY h", inUTC},
		{"SELECT h + INTERVAL 1 HOUR, h FROM (SELECT " + hour + " AS h FROM ev) b ORDER BY h", inUTC},
		{"SELECT h FROM (SELECT DISTINCT " + hour + " AS h FROM ev) b ORDER BY h", inUTC},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(CEIL(UNIX_TIMESTAMP(ts) / 60) * 60) AS h FROM ev) b ORDER BY h", inUTC},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(ts)) AS h FROM ev) b ORDER BY h", inUTC},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(d)) AS h FROM ev) b ORDER BY h", inUTC},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(e.dt)) AS h FROM ev e JOIN ev2 f ON e.id = f.id) b ORDER BY h", inUTC},
		{"SELECT dt FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS dt FROM ev) b ORDER BY dt", inUTC}, // an alias over a column's name
		{"SELECT dt3 FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS dt3 FROM ev) ev ORDER BY dt3", inUTC},

		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt3)) AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt3) / 60) * 60) AS h FROM ev WHERE id = 3) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS h FROM ev2) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt3)) AS h FROM ev WHERE id = 3) b", "mysql"}, // .000
		{"SELECT h FROM (SELECT FROM_UNIXTIME(price) AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(secs) AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(txt)) AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt) / 3600) * 3600.0) AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt) / 1) AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS h FROM vev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT " + hour + " AS h FROM ev UNION ALL SELECT dt3 FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT h FROM (SELECT " + hour + " AS h FROM ev) a) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS h FROM (SELECT dt3 AS dt FROM ev) a) b ORDER BY h", "mysql"},
		{"SELECT b.h, ev2.dt FROM (SELECT id, " + hour + " AS h FROM ev) b JOIN ev2 ON ev2.id = b.id ORDER BY h, ev2.dt", "mysql"},
		{"SELECT * FROM (SELECT " + hour + " AS h FROM ev) b ORDER BY h", "mysql"},
		{"WITH w AS (SELECT " + hour + " AS h FROM ev) SELECT h FROM w ORDER BY h", "mysql"},
		{"WITH RECURSIVE w AS (SELECT " + hour + " AS h, 1 AS n FROM ev UNION ALL SELECT h, n + 1 FROM w WHERE n < 2) SELECT h FROM w ORDER BY h", "mysql"},
		{"SELECT h FROM (WITH ev AS (SELECT dt3 AS dt FROM ev2 JOIN ev AS e USING (id)) SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT NOW(3) - INTERVAL 0 SECOND IS NULL AS h, dt3 AS x FROM ev) b ORDER BY h", ""},
		{"SELECT h FROM (SELECT CAST(dt3 AS DATETIME(2)) AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT dt3 + INTERVAL 1 SECOND AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT MIN(dt3) AS h FROM ev) b", "mysql"},
		{"SELECT h FROM (SELECT COALESCE(" + hour + ", dt3) AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT COALESCE(h, TIMESTAMP '2026-01-01 00:00:00.5') FROM (SELECT " + hour + " AS h FROM ev) b ORDER BY h", "mysql"},
		{"SELECT h FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dtn)) AS h FROM ev2) b ORDER BY h", "mysql"}, // a NULL: the macro declines it
		{"SELECT h FROM (SELECT DATE_FORMAT(dt, '%Y-%m-%d %H:00:00') AS h FROM ev) b ORDER BY h", ""},
	}
	for _, c := range []struct{ n, who string }{{"3600", inUTC}, {"19999", inUTC}, {"20000", "mysql"}, {"86400", "mysql"}} {
		for _, fn := range []string{"FLOOR", "CEIL"} {
			cases = append(cases, struct{ stmt, who string }{"SELECT h, n FROM (SELECT FROM_UNIXTIME(" + fn + "(UNIX_TIMESTAMP(dt) / " + c.n + ") * " + c.n +
				") AS h, COUNT(*) AS n FROM edge GROUP BY 1) b ORDER BY h", c.who})
		}
	}
	// A FROM_UNIXTIME outside the derived table, of what MySQL types with a
	// fraction.
	for _, items := range []string{"COALESCE(h, FROM_UNIXTIME(price))", "h, FROM_UNIXTIME(price)",
		"h FROM (SELECT " + hour + " AS h FROM ev) a UNION ALL SELECT FROM_UNIXTIME(price)"} {
		cases = append(cases, struct{ stmt, who string }{"SELECT " + items + " FROM (SELECT " + hour + " AS h, price FROM ev) b ORDER BY 1", "mysql"})
	}
	for _, zone := range []string{"+00:00", "+05:00", "America/New_York"} {
		routed, live := openRaw(t, asText(withZone(port.portDSN, zone))), openRaw(t, asText(withZone(sourceDSN, zone)))
		if got := scaledAnswer(live, "SELECT 1"); strings.HasPrefix(got, "ERROR ") {
			t.Fatalf("time zone %s on the source: %s", zone, got)
		}
		scaledAnswer(routed, "SELECT 1") // the session's SET is counted here
		for _, c := range cases {
			mark := heavyMark(t, port.srv, port.entID)
			got := scaledAnswer(routed, c.stmt)
			added, want := mark(), scaledAnswer(live, c.stmt)
			onCopy := strings.Contains(added, "heavy_on_copy") || strings.Contains(added, "expensive_plan") || strings.Contains(added, "tables_unchanged")
			if onCopy && timestampFromUnixTime(version) {
				want = strings.ReplaceAll(want, "TIMESTAMP/", "DATETIME/")
			}
			wantCopy := c.who == inUTC && zone == "+00:00"
			t.Logf("[%s] %-20s same: %v  %s", zone, added, got == want, c.stmt)
			if strings.HasPrefix(want, "ERROR ") || c.who != "" && onCopy != wantCopy {
				t.Errorf("[%s] %s: answered under %q, want the copy: %v; MySQL: %.200s", zone, c.stmt, added, wantCopy, want)
			}
			if c.who != "" && got != want {
				t.Errorf("[%s] %s, under %q:\n  routed %.500s\n  live   %.500s", zone, c.stmt, added, got, want)
			}
		}
	}
}
