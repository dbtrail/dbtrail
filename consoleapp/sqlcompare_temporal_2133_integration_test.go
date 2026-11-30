//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlcompare"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #2133 against a real MySQL: arithmetic on a date column, bit operators and
// a two-digit year are answered by both sides, each with another value and
// no error. See temporalColumns.
func TestIntegrationSQLCompareTemporalColumns(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	temporalColumns(t, srcDB, srcName, testutil.IntegrationDSN(srcName))
}

// The same against a MariaDB source. A test of its own, with MariaDB in its
// name: the MariaDB job picks its tests by name.
func TestIntegrationSQLCompareTemporalColumnsMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	srcDB, srcName := testutil.CreateTestMariaDB(t)
	temporalColumns(t, srcDB, srcName, testutil.MariaDBBaseDSN()+"/"+srcName+"?parseTime=true")
}

// temporalColumns is the body of both tests. One table, created on the
// source in plain DDL; the copy's file carries what that server's own SHOW
// CREATE TABLE prints, as a dump does, so the column types the copy reads
// are the ones that server writes. The rows are the same on both sides but
// for the column side, which says who answered: "live" on the source, "copy"
// on the copy.
//
// Two parts. What the copy answers when nobody asked for MySQL's answer
// (sql-compare, a port with no routing): every statement here is DIFFERENT,
// which is the bug's shape, and the ones the text alone can tell are vetoed.
// Then the same shapes under read routing, where each must be the source's
// answer, but for the two listed as known differences.
func temporalColumns(t *testing.T, srcDB *sql.DB, srcName, sourceDSN string) {
	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)

	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("source: %s", version)

	row := func(side string) [][]string {
		return [][]string{
			{"1", "2026-01-01", "2026-01-01 10:00:00", "10:00:00", "2026", "-8", side},
			{"2", "2026-01-15", "2026-01-15 11:30:00", "11:30:00", "2026", "5", side},
			{"3", "2026-02-03", "2026-02-03 12:00:01", "12:00:01", "2025", "-1", side},
		}
	}
	if _, err := srcDB.Exec("CREATE TABLE ev (id INT NOT NULL PRIMARY KEY, created_on DATE, dt DATETIME, tm TIME, yr YEAR, n INT, side VARCHAR(8))"); err != nil {
		t.Fatal(err)
	}
	for _, r := range row("live") {
		if _, err := srcDB.Exec("INSERT INTO ev VALUES ('" + strings.Join(r, "','") + "')"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := srcDB.Exec("ANALYZE TABLE ev"); err != nil {
		t.Fatal(err)
	}
	var name, ddl string
	if err := srcDB.QueryRow("SHOW CREATE TABLE ev").Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	// A table whose TIME column a star reaches without naming it: two
	// negative times, and one of a hundred hours beside one of ninety-nine.
	// The same rows on both sides.
	spans := [][]string{{"1", "-01:30:00"}, {"2", "-05:00:00"}, {"3", "99:00:00"}, {"4", "100:00:00"}, {"5", "10:00:00"}}
	if _, err := srcDB.Exec("CREATE TABLE v (id INT NOT NULL PRIMARY KEY, tm TIME)"); err != nil {
		t.Fatal(err)
	}
	for _, r := range spans {
		if _, err := srcDB.Exec("INSERT INTO v VALUES ('" + strings.Join(r, "','") + "')"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := srcDB.Exec("ANALYZE TABLE v"); err != nil {
		t.Fatal(err)
	}
	var vddl string
	if err := srcDB.QueryRow("SHOW CREATE TABLE v").Scan(&name, &vddl); err != nil {
		t.Fatal(err)
	}
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, []orderTable{
		{name: "ev", ddl: ddl + ";\n", rows: row("live"), copyRows: row("copy"), footer: true},
		{name: "v", ddl: vddl + ";\n", rows: spans, footer: true},
	})

	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	// A second server over the same copy, for the comparison only (see
	// compareInHalves).
	entB, err := reg.Add(console.ServerEntry{Name: "srvb", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg,
		FlashbackListen: "127.0.0.1:3308", ReadRouting: console.ReadRoutingConfig{MaxCopyAge: time.Hour, ScanRows: 2}})
	if err != nil {
		t.Fatal(err)
	}
	serve := func(cfg flashbackConfig) string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		served := make(chan struct{})
		go func() { _ = serveFlashback(ctx, srv, ln, cfg); close(served) }()
		t.Cleanup(func() { cancel(); <-served })
		return ln.Addr().String()
	}
	policy := readrouter.Policy{ScanRows: 2}

	const (
		plus     = "SELECT created_on + 1 FROM ev ORDER BY n"
		minus    = "SELECT MAX(created_on) - MIN(created_on) FROM ev"
		avg      = "SELECT AVG(dt) FROM ev"
		alias    = "SELECT d + 1 FROM (SELECT created_on AS d, n FROM ev) x ORDER BY n"
		timeText = "SELECT n FROM ev WHERE tm >= '9:00:00' ORDER BY n"
		bitOr    = "SELECT n | 0 FROM ev ORDER BY n"
		yearTwo  = "SELECT n FROM ev WHERE created_on = '26-01-15' ORDER BY n"
		castFrac = "SELECT CAST('2026-01-01 10:00:00.6' AS DATETIME)"
		// The date under a name a column list gives it, over a star written
		// with no space: its own name is nowhere in the statement.
		renamed = "WITH q(i, a, b, c, e, f, g) AS (SELECT*FROM ev) SELECT a - 1 FROM q ORDER BY f"
		// A TIME reached through a star: the copy sorts it as text.
		timeStar = "SELECT * FROM v ORDER BY 2"
		// The two known differences this change leaves, each with its line in
		// docs/time-travel-sql.md.
		interval = "SELECT created_on + INTERVAL 1 DAY FROM ev ORDER BY n"
		concat   = "SELECT CONCAT(dt, '') FROM ev ORDER BY n"
	)

	// 1. The copy, asked as a port with no routing answers: another value
	// with no error.
	copyAddr := serve(flashbackConfig{})
	copies := [2]string{
		fmt.Sprintf("%s:tok@tcp(%s)/%s", ent.ID, copyAddr, srcName),
		fmt.Sprintf("%s:tok@tcp(%s)/%s", entB.ID, copyAddr, srcName),
	}
	diff := sqlcompare.Different
	fixtures := []valuesFixture{
		{plus, diff, "", "a DATE plus a number: 20260102 on the source, 2026-01-02 on the copy"},
		{minus, diff, "", "the difference of two numbers on the source (102), a count of days on the copy (33)"},
		{avg, diff, "", "a number on the source, a date and time on the copy"},
		{alias, diff, "", "the same date under an alias, from outside its subquery"},
		{timeText, diff, "rows", "a TIME is text on the copy: '10:00:00' sorts before '9:00:00' there"},
		{bitOr, diff, "", "64 unsigned bits on the source (18446744073709551608), signed on the copy (-8)"},
		{yearTwo, diff, "rows", "the year 2026 on the source (one row), the year 26 on the copy (none)"},
		{castFrac, diff, "", "the fraction is rounded by MySQL, cut by MariaDB and kept by the copy"},
		{renamed, diff, "", "20260100 on the source, 2025-12-31 on the copy"},
		{timeStar, diff, "", "by time on the source (-05:00:00 first, 100:00:00 last); as text on the copy"},
		{interval, diff, "", "the same day: a DATE on the source, a date and time on the copy"},
		{concat, diff, "", "a DATETIME as text ends in +00 on the copy"},
	}
	by := compareInHalves(t, sourceDSN, copies, policy, fixtures)
	checkValuesFixtures(t, sourceDSN, copies[0], fixtures, by)
	// What the text alone can tell is kept on the source before the plan is
	// asked for; the rest is the table's to tell, which sql-compare does not
	// ask (part 2 does).
	for stmt, veto := range map[string]string{
		bitOr: "bit operator", yearTwo: "two-digit year", castFrac: "CAST to DATETIME or TIME",
		avg:  "AVG or MEDIAN", // #2806, before the columns are asked
		plus: "", minus: "", alias: "", renamed: "", timeStar: "", timeText: "", interval: "",
		// Kept on MySQL for its NULLs since #2633.
		concat: "CONCAT/LEAST/GREATEST",
	} {
		r := by[stmt]
		if veto == "" && r.RouteRule == "veto" {
			t.Errorf("%q: vetoed from the text (%s); it is the table's column types that tell", stmt, r.RouteReason)
		}
		if veto != "" && (r.Route != "mysql" || r.RouteRule != "veto" || !strings.Contains(r.RouteReason, veto)) {
			t.Errorf("%q: route=%s rule=%s (%s), want it kept on the source by the veto %q", stmt, r.Route, r.RouteRule, r.RouteReason, veto)
		}
	}

	// Measured for the record, on each server: what a star over the TIME
	// column returns on the source and on the copy.
	{
		cp := openRaw(t, copies[0])
		raw := openRaw(t, sourceDSN)
		for _, stmt := range []string{"SELECT * FROM v ORDER BY 2 LIMIT 1", timeStar, "SELECT MAX(b) FROM (SELECT tm AS b FROM v) q"} {
			t.Logf("star    %s\n    source: %s\n    copy:   %s", stmt, answerText(raw, stmt), answerText(cp, stmt))
		}
	}

	// 2. The same server with read routing on. The table has three rows and
	// the scan rule is at two, and no statement here reads by the key, so
	// each plan is the copy's unless something keeps the statement on the
	// source. Every statement selects side, which says who answered.
	src := openRaw(t, sourceDSN)
	routed := openFlashback(t, serve(flashbackConfig{RouteMaxCopyAge: time.Hour, RoutePolicy: policy}), ent.ID, "tok", srcName)
	defer routed.Close()
	for _, c := range []struct {
		stmt, who, why string
		args           []any
	}{
		{stmt: "SELECT side, created_on + 1 FROM ev ORDER BY n", who: "live", why: "a DATE column next to +"},
		{stmt: "SELECT side, `ev`.`created_on` - 1 FROM `ev` ORDER BY `n`", who: "live", why: "the same, the way an ORM quotes it"},
		{stmt: "SELECT MIN(side), MAX(created_on) - MIN(created_on) FROM ev", who: "live", why: "one date minus another, each inside a call"},
		{stmt: "SELECT MIN(side), AVG(dt) FROM ev", who: "live", why: "AVG of a DATETIME column"},
		{stmt: "SELECT side, d + 1 FROM (SELECT created_on AS d, n, side FROM ev) x ORDER BY n", who: "live", why: "an alias of the date, used outside its subquery"},
		{stmt: "SELECT MIN(side), AVG(x) FROM (SELECT created_on AS x, side FROM ev) q", who: "live", why: "AVG of an alias of the date, from outside its subquery"},
		{stmt: "WITH q(i, a, b, c, e, f, side) AS (SELECT*FROM ev) SELECT side, a - 1 FROM q ORDER BY f", who: "live", why: "the date renamed by a column list over a star"},
		{stmt: "SELECT side, YEAR(created_on) + 1, n - -1 FROM ev WHERE n > -9 ORDER BY n", who: "live", why: "a number out of the date, and the sign of a number: not arithmetic on a date; YEAR is unsigned on MySQL 8.4, so arithmetic on it is MySQL's since #2848"},
		{stmt: "SELECT side, n FROM ev WHERE tm >= '9:00:00' ORDER BY n", who: "live", why: "a TIME column named"},
		{stmt: "SELECT side, n FROM ev WHERE yr = 26 ORDER BY n", who: "live", why: "a YEAR column named"},
		{stmt: "SELECT side, n | 0 FROM ev ORDER BY n", who: "live", why: "a bit operator: kept on the source from the text"},
		{stmt: "SELECT side, created_on + ? FROM ev ORDER BY n", args: []any{1}, who: "live", why: "as a prepared statement: the number is bound, the + is in the template"},
		{stmt: "SELECT side, n FROM ev WHERE created_on = ? ORDER BY n", args: []any{"26-01-15"}, who: "live", why: "a two-digit year bound to a prepared statement"},
		// What the copy goes on answering over the same table.
		{stmt: "SELECT side, n + 1, created_on FROM ev WHERE created_on >= '2026-01-15' ORDER BY n", who: "copy", why: "a + that is not next to the date"},
		{stmt: "SELECT side, n FROM ev WHERE created_on = ? ORDER BY n", args: []any{"2026-01-15"}, who: "copy", why: "a date with its whole year bound to a prepared statement"},
		{stmt: "SELECT side, created_on + INTERVAL 1 DAY FROM ev ORDER BY n", who: "live", why: "a date plus a day is a DATE on MySQL and a date and time on the copy (#2849)"},
		// #2532: DISTINCT inside an aggregate, decided by the column's type.
		{stmt: "SELECT MIN(side), COUNT(DISTINCT n), COUNT(DISTINCT ev.id) FROM ev", who: "copy", why: "DISTINCT over whole numbers: counted alike"},
		{stmt: "SELECT MIN(side), COUNT(DISTINCT created_on) FROM ev", who: "live", why: "DISTINCT over a date: the copy holds a zero date as NULL"},
		{stmt: "SELECT MIN(side), COUNT(DISTINCT side) FROM ev", who: "live", why: "DISTINCT over text: the copy does not fold its case"},
		{stmt: "SELECT MIN(side), COUNT(DISTINCT n + 1) FROM ev", who: "live", why: "DISTINCT over an expression"},
		{stmt: "SELECT MIN(side), COUNT(DISTINCT n) FROM (SELECT side, side AS n FROM ev) q", who: "live", why: "DISTINCT over a name a subquery defines"},
	} {
		mark := heavyMark(t, srv, ent.ID)
		got := answerText(routed, c.stmt, c.args...)
		if heavyOnCopy(t, mark(), c.who, c.stmt, got, answerText(src, c.stmt, c.args...)) {
			continue
		}
		t.Logf("routed  %-60s %s", got, c.stmt)
		if strings.HasPrefix(got, "ERROR ") || !strings.HasPrefix(got, c.who+"|") {
			t.Errorf("routed %q (%s):\n  got  %s\n  want it answered by %s", c.stmt, c.why, got, c.who)
			continue
		}
		if c.who == "live" {
			if want := answerText(src, c.stmt, c.args...); got != want {
				t.Errorf("routed %q (%s):\n  got  %s\n  want %s, the source's own answer", c.stmt, c.why, got, want)
			}
		}
	}
	// A star over the TIME column, and a number built from a date's digits:
	// expensive here, so the copy's for their cost (heavy_on_copy), which
	// sorts the text (-01:30:00 first, 100:00:00 before 99:00:00) and says
	// 2026-01-02. Inside a transaction they are MySQL's, with MySQL's
	// answer: the way the docs give to it.
	if got := answerText(routed, timeStar); got != "1|-01:30:00 / 2|-05:00:00 / 4|100:00:00 / 5|10:00:00 / 3|99:00:00" {
		t.Logf("routed %q: %s (the copy's order of the text)", timeStar, got)
	}
	if got := txAnswerText(t, routed, timeStar); got != "2|-05:00:00 / 1|-01:30:00 / 5|10:00:00 / 3|99:00:00 / 4|100:00:00" {
		t.Errorf("routed %q in a transaction: got %s, want the times in the source's order", timeStar, got)
	}
	if got := txAnswerText(t, routed, "SELECT created_on + 1 FROM ev ORDER BY n"); got != "20260102 / 20260204 / 20260116" {
		t.Errorf("routed created_on + 1 in a transaction: got %s, want 20260102 / 20260204 / 20260116", got)
	}

	// Who answered, and why the source: sixteen statements declined by the
	// copy for a column's type (ten in the list, four DISTINCT aggregates
	// over a date, text, an expression or a subquery's name (#2532), the star over
	// the TIME column and the one just now), two kept on the source from the
	// text (the bit operator, the bound two-digit year), five answered by the
	// copy, and the copy at fault in none.
	req := httptest.NewRequest("GET", "http://127.0.0.1/api/flashback", nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	var fb struct {
		Routing struct {
			Servers map[string]struct {
				Reasons map[string]uint64 `json:"reasons"`
			} `json:"servers"`
		} `json:"routing"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &fb); err != nil {
		t.Fatalf("decode /api/flashback: %v (%s)", err, rec.Body.String())
	}
	reasons := fb.Routing.Servers[ent.ID].Reasons
	t.Logf("routing reasons: %v", reasons)
	// Under routing the AVG text veto of #2806 is left to the router's own
	// AVG rule since #2920 (readrouter.AvgVeto, asked once the table's columns
	// are known), so the two AVG statements, AVG(dt) over a DATETIME column
	// and AVG(x) over an alias in a subquery, are refused by it, let past it
	// for their cost, and refused by the copy's average of whole numbers,
	// which is the veto's (#3388). They are still answered by the source. YEAR(created_on) + 1 is vetoed from the text since #2848. A
	// date plus a day is the copy's to decline since #2849: MySQL answers it
	// as a DATE.
	//
	// Every statement here is expensive: what the copy declined for how it
	// reads a type, and YEAR(created_on) + 1, are the copy's for their cost
	// (heavy_on_copy), or MySQL's when the copy then cannot run them
	// (copy_refused); the two in a transaction are MySQL's (in_transaction).
	// What the copy reads as another question (a name it holds otherwise)
	// stays copy_columns_differ, and the two prepared statements veto, as the
	// two AVGs.
	if declined := reasons["copy_columns_differ"] + reasons["heavy_on_copy"] + reasons["copy_refused"]; declined != 15 ||
		reasons["heavy_on_copy"] == 0 || reasons["veto"] != 4 || reasons["expensive_plan"] != 3 || reasons["in_transaction"] < 2 || reasons["explain_failed"] != 0 {
		t.Errorf("reasons = %v, want copy_columns_differ, heavy_on_copy and copy_refused adding up to 15, veto 4, expensive_plan 3, in_transaction 2 or more, explain_failed 0", reasons)
	}
}
