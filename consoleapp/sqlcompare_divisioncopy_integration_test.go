//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/go-mysql-org/go-mysql/client"
	drivermysql "github.com/go-sql-driver/mysql"
)

// Under routing, a division of whole numbers and DECIMALs is answered by the
// copy as MySQL divides it: a DECIMAL, with MySQL's text where MySQL prints
// it, groups or sorts by it, or rounds it (k / 7 is 0.1429, ROUND(dc / 3, 1)
// 0.5), and compared as MySQL compares it. A divisor of zero is NULL, typed
// as the quotient. A quotient in arithmetic or under SUM stays on MySQL
// (MySQL 9 computes with the printed quotient, MySQL 8 with the inner one),
// and so do what the rewrite does not read and a side that is a DOUBLE; an
// expensive statement sent as text with a DOUBLE side is answered by the
// copy's own /, as before.
func TestIntegrationSQLCompareDivisionOnCopy(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	divisionOnCopy(t, srcDB, srcName, testutil.IntegrationDSN(srcName))
}

// The same against a MariaDB source. A test of its own, with MariaDB in its
// name: the MariaDB job picks its tests by name.
func TestIntegrationSQLCompareDivisionOnCopyMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	divisionOnCopy(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true")
}

// divRoutedPort is a console with one routed server over the source, its
// copy the given tables (copyRows keep the source's rows, side apart), and
// the routed port's DSN.
type divRoutedPort struct {
	srv     *console.Server
	entID   string
	portDSN string
}

func newDivRoutedPort(t *testing.T, srcName, sourceDSN string, tables []orderTable) divRoutedPort {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	indexDSN := seedFlashbackIndex(t, "alice", now.Truncate(time.Hour))
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, tables)
	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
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
	return divRoutedPort{srv: srv, entID: ent.ID, portDSN: fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, ln.Addr().String(), srcName)}
}

// createAndSnapshot creates each table on the source with its rows and
// returns them as the copy's tables, the copy's rows with "copy" for "live"
// wherever a cell is the word live.
func createAndSnapshot(t *testing.T, src *sql.DB, tables []struct {
	create string
	rows   [][]string
}) []orderTable {
	t.Helper()
	var out []orderTable
	for _, tb := range tables {
		if _, err := src.Exec(tb.create); err != nil {
			t.Fatal(err)
		}
		for start := 0; start < len(tb.rows); start += 500 {
			var vals []string
			for _, r := range tb.rows[start:min(start+500, len(tb.rows))] {
				cells := make([]string, len(r))
				for i, v := range r {
					cells[i] = "'" + v + "'"
					if v == `\N` {
						cells[i] = "NULL"
					}
				}
				vals = append(vals, "("+strings.Join(cells, ",")+")")
			}
			name := strings.Fields(tb.create)[2]
			if _, err := src.Exec("INSERT INTO " + name + " VALUES " + strings.Join(vals, ",")); err != nil {
				t.Fatal(err)
			}
		}
		name := strings.Fields(tb.create)[2]
		if _, err := src.Exec("ANALYZE TABLE " + name); err != nil {
			t.Fatal(err)
		}
		var n, ddl string
		if err := src.QueryRow("SHOW CREATE TABLE "+name).Scan(&n, &ddl); err != nil {
			t.Fatal(err)
		}
		copyRows := make([][]string, len(tb.rows))
		for i, r := range tb.rows {
			copyRows[i] = slices.Clone(r)
			for j, v := range copyRows[i] {
				if v == "live" {
					copyRows[i][j] = "copy"
				}
			}
		}
		out = append(out, orderTable{name: name, ddl: ddl + ";\n", rows: tb.rows, copyRows: copyRows, footer: true})
	}
	return out
}

func divisionOnCopy(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string) {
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
		create: "CREATE TABLE ev (id INT NOT NULL PRIMARY KEY, side VARCHAR(8), k INT, b BIGINT, dc DECIMAL(10,2), d5 DECIMAL(12,5), d6 DECIMAL(12,6), dbl DOUBLE, z INT, g INT)",
		rows: [][]string{
			{"1", "live", "1", "9223372036854775807", "1.50", "1.00000", "2.000000", "0.5", "0", "1"},
			{"2", "live", "2", "-9223372036854775808", "-2.25", "-2.50000", "-1.000001", "1.25", "0", "1"},
			{"3", "live", "3", "3", "0.01", "0.33333", "3.333333", "-3", "0", "2"},
			{"4", "live", "-4", "-4", "99999999.99", "12345.67891", "1.500000", "10", "0", "2"},
			{"5", "live", "5", "5", "-0.05", "0.00001", "0.000001", "2", "0", "3"},
			{"6", "live", "6", "6", "3.33", "6.66666", "6.666666", "7", "0", "3"},
			{"7", "live", "7", "7", "7.00", "7.00000", "7.000000", "0.25", "0", "3"},
			{"8", "live", n, n, n, n, n, n, n, n},
		},
	}, {
		// Quotients whose printed and inner values part: 1, 2 and 3 over
		// 70000 all print 0.0000; 12345 / 100000 is 0.12345 inside, a half
		// at the printed scale; 1 / 3 is 0.333333333 inside.
		create: "CREATE TABLE p (id INT NOT NULL PRIMARY KEY, side VARCHAR(8), k INT, n INT)",
		rows: [][]string{
			{"1", "live", "1", "12345"},
			{"2", "live", "2", "12345"},
			{"3", "live", "3", "12345"},
		},
	}})
	port := newDivRoutedPort(t, srcName, sourceDSN, tables)

	// who: "copy" asserts the copy answered with MySQL's text and types;
	// "live" that MySQL answered under the division's veto. The session is
	// at +01:00, where an expensive statement is not let past a veto
	// (heavy.go), so a "live" case is MySQL's for its rule and nothing else.
	cases := []struct {
		stmt string
		args []any
		who  string
		why  string
	}{
		{stmt: "SELECT side, k / 7, -k / 7, k / -7, (k / 7) AS r FROM ev ORDER BY k", who: "copy", why: "whole numbers and signs"},
		{stmt: "SELECT side, k / 0, k / z, k / NULLIF(z, 0), z / k, k / (dc - dc) FROM ev ORDER BY k", who: "copy", why: "by zero, a DECIMAL zero, NULL"},
		{stmt: "SELECT side, b / 3, b / 7, b / k, b / -1 FROM ev ORDER BY k", who: "copy", why: "BIGINT at its limits, the smallest over -1"},
		{stmt: "SELECT side, dc / 3, dc / dc, dc / k FROM ev ORDER BY k", who: "copy", why: "a DECIMAL(10,2)"},
		{stmt: "SELECT side, d5 / 3, d6 / 3, k / d6, dc / d5, d6 / d6 FROM ev ORDER BY k", who: "copy", why: "scales 5 and 6: 9 and 18 inner decimals"},
		{stmt: "SELECT side, k / 7.0, k / 7.000000, 1.5 / k FROM ev ORDER BY k", who: "copy", why: "decimal literals"},
		{stmt: "SELECT side, (k - 2) / 32, (k - 2) / 100000, (k - 6) / 100000 FROM ev ORDER BY k", who: "copy", why: "negative halves, and a negative that prints as zero"},
		{stmt: "SELECT side, ROUND(k / 7, 2), ROUND(k / 7, 4), ROUND(k / 7), ROUND(dc / 3, 1), ROUND(-k / 7, 3), ROUND(d6 / 7, 4), ROUND((k - 2) / 7) FROM ev ORDER BY k", who: "copy", why: "ROUND"},
		{stmt: "SELECT MIN(side), SUM(k) / COUNT(*), ROUND(SUM(dc) / COUNT(*), 2), ROUND(100.0 * SUM(CASE WHEN k > 2 THEN 1 ELSE 0 END) / COUNT(*), 3) FROM ev", who: "copy", why: "SUM over COUNT, the report's shapes"},
		{stmt: "SELECT s, ROUND(1.0 * l / o, 2), ROUND(100.0 * r / o, 2) FROM (SELECT MIN(side) AS s, SUM(k) AS l, COUNT(*) AS o, SUM(CASE WHEN g = 3 THEN 1 ELSE 0 END) AS r FROM ev) b", who: "copy", why: "Q13's: a derived table's columns"},
		{stmt: "SELECT side, b FROM ev WHERE k / 3 > 1 ORDER BY k", who: "copy", why: "compared in WHERE"},
		{stmt: "SELECT side, k / 3 FROM ev WHERE k IS NOT NULL ORDER BY k / 3 DESC, k", who: "copy", why: "in ORDER BY"},
		{stmt: "SELECT MIN(side), g / 3 AS q, COUNT(*) FROM ev GROUP BY 2 ORDER BY 2", who: "copy", why: "GROUP BY its position"},
		{stmt: "SELECT DISTINCT side, k / 7 FROM ev WHERE k IS NOT NULL ORDER BY 2", who: "copy", why: "DISTINCT"},
		// Where the printed and the inner value part.
		{stmt: "SELECT MIN(side), k / 70000 AS q, COUNT(*) FROM p GROUP BY 2", who: "copy", why: "grouped by the printed value: one group"},
		{stmt: "SELECT DISTINCT side, k / 70000 FROM p", who: "copy", why: "duplicates removed by the printed value: one row"},
		{stmt: "SELECT side, n / k FROM p ORDER BY k / 70000, id DESC", who: "copy", why: "sorted by the printed value: a tie, broken by id"},
		{stmt: "SELECT side, n / k FROM p WHERE k / 3 > 0.3333333333 ORDER BY k", who: "copy", why: "compared by the macro, not the copy's own / (1 / 3 is 0.333333333 on MySQL)"},

		{stmt: "SELECT side, FLOOR(k / 7), CEIL(k / 3) FROM ev ORDER BY k", who: "live", why: "FLOOR and CEIL: a BIGINT on MySQL"},
		{stmt: "SELECT side, CONCAT(k / 7) FROM ev ORDER BY k", who: "live", why: "the quotient as text"},
		{stmt: "SELECT side, CASE WHEN k > 0 THEN k / 7 ELSE 0 END FROM ev ORDER BY k", who: "live", why: "a CASE's value"},
		{stmt: "SELECT side, dbl / 2, k / 2e0 FROM ev ORDER BY k", who: "live", why: "a DOUBLE side: refused by the copy's division, MySQL's under the veto"},
		{stmt: "SELECT side, side / 2 FROM ev ORDER BY k", who: "live", why: "a text side"},
		{stmt: "SELECT side, k / ? FROM ev ORDER BY k", args: []any{7}, who: "live", why: "a placeholder"},
		{stmt: "SELECT side, k / 7 * 100, 1 - k / 7, k / 7 / 3 FROM ev ORDER BY k", who: "live", why: "a quotient in arithmetic: MySQL 9 computes with the printed quotient, MySQL 8 with the inner one"},
		{stmt: "SELECT MIN(side), SUM(k / 3), MAX(dc / 7) FROM ev", who: "live", why: "SUM and MAX of a quotient"},
		{stmt: "SELECT side, q FROM (SELECT side, k / 7 AS q FROM ev) d ORDER BY q, side", who: "live", why: "a derived table's quotient"},
		{stmt: "SELECT side, ROUND(k / 7, 6), ROUND(d6 / 7, 12) FROM ev ORDER BY k", who: "live", why: "ROUND past 4 decimals"},
		{stmt: "SELECT MIN(side), g, SUM(k) / COUNT(*) AS q FROM ev GROUP BY g HAVING q > 2", who: "live", why: "HAVING its alias"},
		{stmt: "SELECT MIN(side), g / 3 AS q, COUNT(*) FROM ev GROUP BY q", who: "live", why: "GROUP BY its alias"},
		{stmt: "SELECT side, k / 7 AS q FROM ev ORDER BY q * 2, side LIMIT 10", who: "live", why: "its alias in arithmetic"},
		{stmt: "SELECT side, k / 7 FROM ev UNION ALL SELECT side, d6 / 3 FROM ev", who: "live", why: "UNION ALL of two scales: MySQL 8 widens the inner quotient"},
		{stmt: "SELECT side, k / 7 FROM ev UNION SELECT side, 0.123456 FROM ev", who: "live", why: "UNION with a wider literal"},
		{stmt: "SELECT side, k FROM ev WHERE k / 3 LIKE '0%' ORDER BY k", who: "live", why: "LIKE compares text"},
		{stmt: "SELECT side, b FROM ev WHERE k / 3 >= g - 1 ORDER BY k", who: "live", why: "compared with a column"},
	}
	asText := func(dsn string) string { return strings.Replace(dsn, "parseTime=true", "parseTime=false", 1) }
	routedText := openRaw(t, asText(withZone(port.portDSN, "+01:00")))
	liveText := openRaw(t, asText(withZone(sourceDSN, "+01:00")))
	for _, c := range cases {
		mark := heavyMark(t, port.srv, port.entID)
		got := scaledAnswer(routedText, c.stmt, c.args...)
		added := mark()
		want := scaledAnswer(liveText, c.stmt, c.args...)
		t.Logf("routed %-90.500s %s (%s)", got, c.stmt, added)
		t.Logf("live   %-90.500s", want)
		if strings.HasPrefix(got, "ERROR ") || !strings.Contains(got, "("+c.who+",") {
			t.Errorf("routed %q (%s):\n  got  %s\n  want it answered by %s (%s)", c.stmt, c.why, got, c.who, added)
			continue
		}
		if c.who == "live" && added != "veto" {
			t.Errorf("routed %q (%s): counted %q, want MySQL's under the veto", c.stmt, c.why, added)
		}
		if same := strings.ReplaceAll(got, "(copy,", "(live,"); same != want {
			t.Errorf("routed %q (%s):\n  got  %s\n  want %s, the source's own answer", c.stmt, c.why, got, want)
		}
	}

	// ROUND rounds the inner quotient on MySQL 8 and MariaDB, the printed
	// one on MySQL 9: 12345 / 100000 is 0.12345 inside, so ROUND(.., 3) is
	// 0.123 there and 0.124 on MySQL 9. The copy answers MySQL 8's.
	const half = "SELECT side, ROUND(n / 100000, 3) FROM p WHERE k = 1"
	got, want := scaledAnswer(routedText, half), scaledAnswer(liveText, half)
	t.Logf("ROUND of a half at the printed scale: copy %s, source %s", got, want)
	if !strings.Contains(got, "(copy, 0.123)") {
		t.Errorf("ROUND(12345 / 100000, 3) on the copy: %s, want 0.123 (the inner quotient rounded)", got)
	}

	// An expensive statement sent as text in UTC with a DOUBLE side: the
	// copy's macro refuses the side, and the copy answers with its own /, a
	// DOUBLE as MySQL's, counted as let past the division's veto.
	utc := openRaw(t, asText(withZone(port.portDSN, "+00:00")))
	mark := heavyMark(t, port.srv, port.entID)
	got = scaledAnswer(utc, "SELECT side, dbl / 2 FROM ev ORDER BY k")
	if added := mark(); !strings.Contains(got, "(copy,") || !strings.Contains(added, "heavy_on_copy") {
		t.Errorf("an expensive statement with a DOUBLE divided: %s (%s), want the copy's answer counted heavy_on_copy", got, added)
	}
	// And one whose side is text is MySQL's under the veto there too: the
	// copy's own / would not divide text as MySQL does.
	mark = heavyMark(t, port.srv, port.entID)
	got = scaledAnswer(utc, "SELECT side, side / 2 FROM ev ORDER BY k")
	if added := mark(); !strings.Contains(got, "(live,") || added != "veto" {
		t.Errorf("an expensive statement with a text side: %s (%s), want MySQL's under the veto", got, added)
	}

	divisionPrepared(t, port, sourceDSN)

	// The router's statement table says who answered each statement. A
	// DOUBLE divided in a prepared statement is MySQL's under the veto, as
	// before the copy was sent the division as its macro: never counted as
	// the copy's fault. The expensive text statement is the copy's.
	sawPrepared, sawText := false, false
	for _, r := range port.srv.RouterNumbers().Servers[port.entID].Statements.Rows {
		t.Logf("statement table: %-5s %v errors=%d %.120s", r.Side, r.Reasons, r.Errors, r.Statement)
		switch {
		case strings.HasPrefix(r.Statement, "select side, dbl / ? from ev where id > ?"):
			sawPrepared = true
			if r.Side != "mysql" || r.Reasons["veto"] == 0 || r.Reasons["copy_refused"] != 0 {
				t.Errorf("prepared DOUBLE division: side %s, reasons %v; want MySQL's under the veto, never copy_refused", r.Side, r.Reasons)
			}
		case r.Statement == "select side, dbl / ? from ev order by k" && r.Side == "copy":
			sawText = true
			if r.Reasons["heavy_on_copy"] == 0 || r.Errors != 0 {
				t.Errorf("expensive DOUBLE division as text: reasons %v, errors %d; want heavy_on_copy and no error", r.Reasons, r.Errors)
			}
		}
	}
	if !sawPrepared || !sawText {
		t.Errorf("statement table: prepared DOUBLE division seen %v, expensive text one on the copy seen %v", sawPrepared, sawText)
	}
}

// divisionPrepared runs prepared statements through the binary protocol,
// with the arguments' types declared, against the routed port and the
// source, and compares who answered, each column's type and decimals as
// the protocol declares them, and every value. The column types are what a
// client that prepared the statement against MySQL reads the copy's answer
// by: they must be MySQL's whichever side answers.
func divisionPrepared(t *testing.T, port divRoutedPort, sourceDSN string) {
	conn := func(dsn string) *client.Conn {
		cfg, err := drivermysql.ParseDSN(dsn)
		if err != nil {
			t.Fatal(err)
		}
		c, err := client.Connect(cfg.Addr, cfg.User, cfg.Passwd, cfg.DBName)
		if err != nil {
			t.Fatalf("connect %s: %v", cfg.Addr, err)
		}
		t.Cleanup(func() { c.Close() })
		// A collation the copy compares as (MariaDB 10.11's default for
		// utf8mb4, utf8mb4_general_ci, keeps a session on MySQL).
		for _, set := range []string{"SET time_zone = '+00:00'", "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci"} {
			if _, err := c.Execute(set); err != nil {
				t.Fatal(err)
			}
		}
		return c
	}
	routed, live := conn(port.portDSN), conn(sourceDSN)
	run := func(c *client.Conn, stmt string, args []any) (who string, fields []string, rows []string, err error) {
		st, err := c.Prepare(stmt)
		if err != nil {
			return "", nil, nil, err
		}
		defer st.Close()
		res, err := st.Execute(args...)
		if err != nil {
			return "", nil, nil, err
		}
		for _, f := range res.Fields {
			fields = append(fields, fmt.Sprintf("%s:type=%d/decimals=%d", f.Name, f.Type, f.Decimal))
			// The declared length (a display width) and the flags are the
			// copy's own and not compared (under DISTINCT or GROUP BY MySQL
			// adds NUM_FLAG): logged, for what a client sizing a column sees.
			t.Logf("%s: length %d, flags %#x", f.Name, f.ColumnLength, f.Flag)
		}
		for i := 0; i < res.RowNumber(); i++ {
			var cells []string
			for j := range res.Fields {
				s, _ := res.GetString(i, j)
				if v, _ := res.GetValue(i, j); v == nil {
					s = "NULL"
				}
				cells = append(cells, s)
			}
			rows = append(rows, strings.Join(cells, "|"))
		}
		if len(rows) > 0 {
			who, _, _ = strings.Cut(rows[0], "|")
		}
		return who, fields, rows, nil
	}
	for _, c := range []struct {
		stmt string
		args []any
		who  string
	}{
		{"SELECT side, k / 7, -k / 7, dc / 3, d6 / 3 FROM ev WHERE id > ? ORDER BY k", []any{int64(0)}, "copy"},
		{"SELECT side, ROUND(k / 7, 2), ROUND(dc / d5, 4), k / 0 FROM ev WHERE dbl > ? ORDER BY k", []any{float64(-100)}, "copy"},
		{"SELECT side, SUM(k) / COUNT(*), ROUND(100.0 * SUM(CASE WHEN g = 3 THEN 1 ELSE 0 END) / COUNT(*), 2) FROM ev WHERE id > ? GROUP BY side", []any{int64(0)}, "copy"},
		{"SELECT side, ROUND(k / 7), ROUND(k / 7, 3) FROM ev WHERE id > ? ORDER BY k", []any{int64(0)}, "copy"},
		{"SELECT DISTINCT side, k / 7 FROM ev WHERE id > ? ORDER BY 2", []any{int64(0)}, "copy"},
		{"SELECT MIN(side), g / 3, COUNT(*) FROM ev WHERE id > ? GROUP BY 2 ORDER BY 2", []any{int64(0)}, "copy"},
		{"SELECT side, k / 7 > 1 FROM ev WHERE id > ? ORDER BY k", []any{int64(0)}, "live"},
		{"SELECT side, k / ? FROM ev ORDER BY k", []any{int64(7)}, "live"},
		{"SELECT side, k / ? FROM ev ORDER BY k", []any{float64(7)}, "live"},
		{"SELECT side, dbl / 2 FROM ev WHERE id > ? ORDER BY k", []any{int64(0)}, "live"},
		{"SELECT side, FLOOR(k / 7) FROM ev WHERE id > ? ORDER BY k", []any{int64(0)}, "live"},
	} {
		// Twice: the second execution is the one a client that cached the
		// first one's columns reads.
		for range 2 {
			gotWho, gotFields, gotRows, err := run(routed, c.stmt, c.args)
			if err != nil {
				t.Errorf("prepared %q on the port: %v", c.stmt, err)
				continue
			}
			_, wantFields, wantRows, err := run(live, c.stmt, c.args)
			if err != nil {
				t.Errorf("prepared %q on the source: %v", c.stmt, err)
				continue
			}
			t.Logf("prepared %q %v\n  port   %v %v\n  source %v %v", c.stmt, c.args, gotFields, gotRows, wantFields, wantRows)
			if gotWho != c.who {
				t.Errorf("prepared %q %v: answered by %q, want %q", c.stmt, c.args, gotWho, c.who)
			}
			// The first column (side) is VARCHAR on both and its length is
			// not what this compares.
			if !slices.Equal(gotFields[1:], wantFields[1:]) {
				t.Errorf("prepared %q %v: columns\n  port   %v\n  source %v", c.stmt, c.args, gotFields, wantFields)
			}
			for i := range gotRows {
				gotRows[i] = strings.Replace(gotRows[i], "copy|", "live|", 1)
			}
			if !slices.Equal(gotRows, wantRows) {
				t.Errorf("prepared %q %v: rows\n  port   %v\n  source %v", c.stmt, c.args, gotRows, wantRows)
			}
		}
	}
}
