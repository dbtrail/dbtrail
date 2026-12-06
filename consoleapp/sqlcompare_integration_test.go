//go:build integration

package consoleapp

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlcompare"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// sql-compare against a real MySQL source and the port as the copy. The copy
// holds the SAME rows as the source, so every difference the run reports is a
// semantic one. The copy's default collation folds case as MySQL's does
// (sqlsandbox lock-down), so the mixed-case rows compare EQUAL in GROUP BY,
// WHERE and ORDER BY; 'straße' against 'strasse' is the documented accent
// difference of nocase (#2532) and must be reported; LIKE differs too, and
// it is vetoed.
func TestIntegrationSQLCompare(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)

	srcDB, srcName := testutil.CreateTestDB(t)
	for _, q := range []string{
		"CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, status VARCHAR(32))",
		"INSERT INTO orders VALUES (1,'live'),(2,'live'),(3,'LIVE'),(4,'straße')",
		"ANALYZE TABLE orders",
	} {
		if _, err := srcDB.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	sourceDSN := testutil.IntegrationDSN(srcName)

	baseDir := t.TempDir()
	writeCompareBaseline(t, baseDir, srcName, [][]string{{"1", "live"}, {"2", "live"}, {"3", "LIVE"}, {"4", "straße"}})

	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeAccountDSN(t, sourceDSN), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { _ = serveFlashback(ctx, srv, ln, flashbackConfig{}); close(served) }()
	defer func() { cancel(); <-served }()
	copyDSN := fmt.Sprintf("%s:tok@tcp(%s)/%s", ent.ID, ln.Addr(), srcName)

	stmts := filepath.Join(t.TempDir(), "stmts.sql")
	if err := os.WriteFile(stmts, []byte(`
-- identical data, deterministic order
SELECT id, status FROM orders ORDER BY id;
-- the copy's default collation folds live/LIVE like MySQL's: EQUAL
SELECT status, count(*) FROM orders GROUP BY status;
SELECT id FROM orders WHERE status = 'live';
SELECT status FROM orders ORDER BY status, id;
-- LIKE is not folded on the copy (DuckDB #10416): DIFFERENT, but vetoed
SELECT id FROM orders WHERE status LIKE 'L%';
-- utf8mb4_0900_ai_ci equates ß and ss; the copy's collation (nocase, #2532) does not: DIFFERENT
SELECT id FROM orders WHERE status = 'strasse';
-- AVG is a DECIMAL with four more decimals on MySQL; the copy alone is sent it as its exact average, the same DECIMAL (#3515): EQUAL, though the router keeps it on MySQL here (#2806)
SELECT AVG(id) FROM orders WHERE status <> 'x';
-- MySQL syntax the copy lacks
SELECT CONVERT(status USING utf8mb4) s, count(*) FROM orders GROUP BY s;
-- the router vetoes CURRENT_TIMESTAMP: a difference here does not count
SELECT id, CURRENT_TIMESTAMP FROM orders ORDER BY id;
UPDATE orders SET status = 'x';
WITH c AS (SELECT id FROM orders) DELETE FROM orders WHERE id IN (SELECT id FROM c);
SELECT * FROM nope;
`+"-- what an ORM sends: backtick names, which reach the copy in double quotes (#2081)\nSELECT `status`, count(*) FROM `orders` GROUP BY `status`;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	fh, err := os.Open(stmts)
	if err != nil {
		t.Fatal(err)
	}
	statements, err := sqlcompare.ParseStatements(fh)
	fh.Close()
	if err != nil {
		t.Fatal(err)
	}
	// Scan rule at 2 rows: the 3-row full scans are "copy", the PK order
	// scan is not ALL and stays "mysql"; cost rule off (3 rows cost ~1).
	rep, err := sqlcompare.Run(context.Background(), sqlcompare.Options{
		SourceDSN: sourceDSN, CopyDSN: copyDSN, Policy: readrouter.Policy{ScanRows: 2},
	}, statements)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	by := map[string]sqlcompare.Result{}
	for _, r := range rep.Results {
		by[r.Statement] = r
	}
	want := map[string]struct {
		verdict sqlcompare.Verdict
		kind    string
		route   string
	}{
		"SELECT id, status FROM orders ORDER BY id":                                           {sqlcompare.Equal, "", ""},
		"SELECT status, count(*) FROM orders GROUP BY status":                                 {sqlcompare.Equal, "", "copy"},
		"SELECT id FROM orders WHERE status = 'live'":                                         {sqlcompare.Equal, "", "copy"},
		"SELECT status FROM orders ORDER BY status, id":                                       {sqlcompare.Equal, "", "copy"},
		"SELECT `status`, count(*) FROM `orders` GROUP BY `status`":                           {sqlcompare.Equal, "", "copy"},
		"SELECT id FROM orders WHERE status LIKE 'L%'":                                        {sqlcompare.Different, "rows", "mysql"},
		"SELECT id FROM orders WHERE status = 'strasse'":                                      {sqlcompare.Different, "rows", "copy"},
		"SELECT AVG(id) FROM orders WHERE status <> 'x'":                                      {sqlcompare.Equal, "", "mysql"},
		"SELECT CONVERT(status USING utf8mb4) s, count(*) FROM orders GROUP BY s":             {sqlcompare.NotOnCopy, "", "copy"},
		"WITH c AS (SELECT id FROM orders) DELETE FROM orders WHERE id IN (SELECT id FROM c)": {sqlcompare.Skipped, "not_read_only", "mysql"},
		"UPDATE orders SET status = 'x'":                                                      {sqlcompare.Skipped, "not_a_select", "mysql"},
		"SELECT * FROM nope":                                                                  {sqlcompare.SourceError, "", "mysql"},
	}
	for stmt, w := range want {
		r, ok := by[stmt]
		if !ok {
			t.Errorf("no result for %q", stmt)
			continue
		}
		if r.Verdict != w.verdict || (w.kind != "" && r.Kind != w.kind) || (w.route != "" && r.Route != w.route) {
			t.Errorf("%q: got %s/%s route=%s (%s) %q, want %s/%s route=%s", stmt, r.Verdict, r.Kind, r.Route, r.RouteReason, r.Detail, w.verdict, w.kind, w.route)
		}
	}
	// CURRENT_TIMESTAMP moves between the two source reads (INCONCLUSIVE: source changed)
	// or not (DIFFERENT) depending on the second boundary; either way the
	// router vetoes it, so it never counts.
	if r := by["SELECT id, CURRENT_TIMESTAMP FROM orders ORDER BY id"]; r.Route != "mysql" || !strings.Contains(r.RouteReason, "veto: NOW") || (r.Verdict != sqlcompare.Different && r.Verdict != sqlcompare.Inconclusive) {
		t.Errorf("CURRENT_TIMESTAMP: got %s route=%s (%s), want DIFFERENT or INCONCLUSIVE, vetoed", r.Verdict, r.Route, r.RouteReason)
	}
	if rep.CopyDiffers != 1 || rep.CopyOrderDiffers != 0 || !rep.Failed() {
		t.Errorf("CopyDiffers = %d, CopyOrderDiffers = %d, want 1 and 0: the case difference is gone (the copy folds case), ß/ss is the documented accent difference of the nocase collation (#2532) and the remainder the harness must still catch, LIKE and CURRENT_TIMESTAMP are vetoed, and AVG, the same on the copy since #3515, is kept on MySQL by the router (#2806)", rep.CopyDiffers, rep.CopyOrderDiffers)
	}
	// The rule travels beside the reason, so a JSON consumer never parses
	// prose: a veto, a failed EXPLAIN and the plan's own rule each name
	// themselves, and the EXPLAIN-failed count is taken from it.
	if r := by["SELECT * FROM nope"]; r.RouteRule != "explain_failed" || rep.ExplainFailed != 1 {
		t.Errorf("nope: route_rule = %q, ExplainFailed = %d; want explain_failed and 1", r.RouteRule, rep.ExplainFailed)
	}
	if r := by["SELECT id FROM orders WHERE status LIKE 'L%'"]; r.RouteRule != "veto" {
		t.Errorf("LIKE: route_rule = %q, want veto", r.RouteRule)
	}
	if r := by["SELECT id FROM orders WHERE status = 'live'"]; r.RouteRule != "scan" {
		t.Errorf("full scan: route_rule = %q (%s), want scan (the policy's scan rule, 2 rows)", r.RouteRule, r.RouteReason)
	}
	if r := by["SELECT id FROM orders WHERE status LIKE 'L%'"]; !strings.Contains(r.RouteReason, "veto: LIKE") || r.SourceRows != 3 || r.CopyRows != 1 {
		t.Errorf("LIKE: got %s route=%s (%s) source %d copy %d; want the veto, 3 rows on MySQL and 1 on the copy", r.Verdict, r.Route, r.RouteReason, r.SourceRows, r.CopyRows)
	}
	var status string
	var n int
	if err := srcDB.QueryRow("SELECT status, (SELECT count(*) FROM orders) FROM orders WHERE id = 1").Scan(&status, &n); err != nil || status != "live" || n != 4 {
		t.Errorf("the source was written to (status=%q, rows=%d, err=%v): the UPDATE and the WITH ... DELETE must have been skipped", status, n, err)
	}
	// A routed connection to the copy port is refused before anything runs,
	// and the same port taken as <server>@copy, which the copy answers
	// alone, is compared.
	routed := serveRouting(t, srv, flashbackConfig{RouteMaxCopyAge: time.Hour, RoutePolicy: readrouter.Policy{ScanRows: 2}})
	if _, err := sqlcompare.Run(context.Background(), sqlcompare.Options{SourceDSN: sourceDSN, CopyDSN: fmt.Sprintf("%s:tok@tcp(%s)/%s", ent.ID, routed, srcName)}, statements); err == nil || !strings.Contains(err.Error(), "this connection is routed") || !strings.Contains(err.Error(), "@copy") {
		t.Errorf("a routed connection was accepted as the copy, or the refusal does not say how to ask for the copy alone: err = %v", err)
	}
	if rep, err := sqlcompare.Run(context.Background(), sqlcompare.Options{SourceDSN: sourceDSN, CopyDSN: fmt.Sprintf("%s@copy:tok@tcp(%s)/%s", ent.ID, routed, srcName)}, statements); err != nil || rep == nil {
		t.Errorf("the routing port taken as <server>@copy: %v, want a comparison", err)
	}
	var out bytes.Buffer
	sqlcompare.WriteText(&out, rep)
	for _, s := range []string{"DIFFERENT    router=mysql", "veto: LIKE", "NOT_ON_COPY", "SKIPPED", "1 statement(s) the router would send to the copy answer DIFFERENTLY"} {
		if !strings.Contains(out.String(), s) {
			t.Errorf("text report lacks %q:\n%s", s, out.String())
		}
	}

	// Sampling from performance_schema: the statements this test just ran on
	// the source are there when the consumer is on (the test container
	// enables it); otherwise the error names the consumer.
	sampled, err := sqlcompare.SampleSource(context.Background(), sourceDSN, 50, srcName)
	if err != nil {
		if !strings.Contains(err.Error(), "events_statements_history_long") {
			t.Errorf("SampleSource error does not name the consumer: %v", err)
		}
		t.Logf("sampling unavailable here: %v", err)
		return
	}
	if !contains(sampled, "SELECT status, count(*) FROM orders GROUP BY status") {
		t.Errorf("sampled statements lack the GROUP BY this test ran: %q", sampled)
	}
	for _, s := range sampled {
		if readrouter.Classify(s) != readrouter.KindSelect {
			t.Errorf("sampled a non-SELECT: %q", s)
		}
	}
}

func writeCompareBaseline(t *testing.T, dir, schema string, rows [][]string) {
	t.Helper()
	snap := time.Now().UTC().Add(-time.Minute).Format("2006-01-02T15-04-05Z")
	path := filepath.Join(dir, snap, schema, "orders.parquet")
	schemaFile := filepath.Join(t.TempDir(), schema+".orders-schema.sql")
	ddl := "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"
	if err := os.WriteFile(schemaFile, []byte(ddl), 0o644); err != nil {
		t.Fatal(err)
	}
	cols, err := baseline.ParseSchema(schemaFile)
	if err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(path, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if err := w.WriteRow(r, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// serveRouting opens a second port on the same console with the given config.
func serveRouting(t *testing.T, srv *console.Server, cfg flashbackConfig) string {
	t.Helper()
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
