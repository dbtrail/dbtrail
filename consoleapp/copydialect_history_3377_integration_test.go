//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

const copyDialectArchiveID = "0c0ffee0-0000-4000-8000-000000003385"

// #3377 with a real change history: the copy's events view holds a row image
// of secret ("hidden-one"), a table the forwarding account may not read, and
// the source has a captured table that is itself called events, which the
// account may read. Whatever a routed connection sends in the copy's SQL
// (qualified or not, with a schema in use or none, after USE
// information_schema and the other system schemas, through an application
// login), no row of secret comes back: what the copy checks is what it
// reads. The control cases keep the test honest: a connection to the copy
// alone reads the row image (the history is there to leak), and a routed
// read of a table the account may read is answered by the copy.
func TestIntegrationCopyDialectHistory(t *testing.T) {
	srcDB, srcName := testutil.CreateTestDB(t)
	sourceDSN := testutil.IntegrationDSN(srcName)
	now := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	indexDSN := seedFlashbackIndex(t, "alice", now.Truncate(time.Hour))
	src := openRaw(t, withZone(sourceDSN, "+00:00"))
	tables := map[string]string{
		"orders": "CREATE TABLE orders (o_id INT NOT NULL PRIMARY KEY, o_w_id INT, o_entry_d DATETIME, o_amount DECIMAL(10,2))",
		"secret": "CREATE TABLE secret (id INT NOT NULL PRIMARY KEY, d DATETIME, v VARCHAR(16))",
		"events": "CREATE TABLE events (id INT NOT NULL PRIMARY KEY, kind VARCHAR(16))",
		"colsec": "CREATE TABLE colsec (id INT NOT NULL PRIMARY KEY, v VARCHAR(16))",
	}
	data := map[string][][]string{
		"orders": {{"1", "1", "2026-11-29 06:10:00", "10.00"}},
		"secret": {{"1", "2026-11-29 06:10:00", "hidden-one"}},
		"events": {{"7", "click"}},
		"colsec": {{"1", "hidden-col"}},
	}
	var snap []orderTable
	for _, n := range []string{"orders", "secret", "events", "colsec"} {
		if _, err := src.Exec(tables[n]); err != nil {
			t.Fatal(err)
		}
		for _, r := range data[n] {
			if _, err := src.Exec("INSERT INTO " + n + " VALUES ('" + strings.Join(r, "','") + "')"); err != nil {
				t.Fatal(err)
			}
		}
		var name, ddl string
		if err := src.QueryRow("SHOW CREATE TABLE "+n).Scan(&name, &ddl); err != nil {
			t.Fatal(err)
		}
		snap = append(snap, orderTable{name: n, ddl: ddl + ";\n", rows: data[n], footer: true})
	}
	if _, err := srcDB.Exec("CREATE FUNCTION epoch(x INT) RETURNS INT DETERMINISTIC NO SQL RETURN x"); err != nil {
		t.Logf("create stored function epoch: %v", err)
	}
	baseDir := t.TempDir()
	writeOrderSnapshot(t, baseDir, srcName, snap)

	// A local change log holding a row image of secret.
	archRoot := t.TempDir()
	file := filepath.Join(archRoot, "bintrail_id="+copyDialectArchiveID, "event_date=2026-11-29", "event_hour=06", "events.parquet")
	w, err := baseline.NewWriter(file, archive.BinlogEventColumns, baseline.WriterConfig{Compression: "none", RowGroupSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	values := []string{
		"1", "binlog.000001", "100", "200", "2026-11-29 06:10:00", "",
		"42", srcName, "secret", "1", "1",
		`["v"]`, `{"id":1,"v":"old"}`, `{"id":1,"v":"hidden-one"}`,
		"1", "", "", "1777000000000000",
	}
	nulls := make([]bool, len(archive.BinlogEventColumns))
	nulls[5], nulls[15], nulls[16] = true, true, true
	if len(values) != len(nulls) {
		t.Fatalf("archive fixture %d values for %d columns", len(values), len(nulls))
	}
	if err := w.WriteRow(values, nulls); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	idx, err := sql.Open("mysql", indexDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	if _, err := idx.Exec("INSERT INTO archive_state (partition_name, bintrail_id, local_path, row_count, min_event_ts, max_event_ts) VALUES ('p_2026112906', ?, ?, 1, '2026-11-29 06:10:00', '2026-11-29 06:10:00')", copyDialectArchiveID, file); err != nil {
		t.Fatal(err)
	}

	routeDSN := tableAccountDSN(t, srcDB, sourceDSN, srcName, "orders", "events")
	// colsec: one column only.
	{
		user := routeDSN[:strings.Index(routeDSN, ":")]
		if _, err := srcDB.Exec(fmt.Sprintf("GRANT SELECT (id) ON `%s`.`colsec` TO '%s'@'%%'", srcName, user)); err != nil {
			t.Fatal(err)
		}
		if _, err := srcDB.Exec(fmt.Sprintf("GRANT EXECUTE ON `%s`.* TO '%s'@'%%'", srcName, user)); err != nil {
			t.Logf("grant execute: %v", err)
		}
	}
	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, RouteDSN: routeDSN, BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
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
	mark := heavyMark(t, srv, ent.ID)

	conns := map[string]*sql.DB{
		"routed-db":     openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/%s?parseTime=true&timeout=5s", ent.ID, addr, srcName), "+00:00")),
		"routed-nodb":   openRaw(t, withZone(fmt.Sprintf("%s:tok@tcp(%s)/?parseTime=true&timeout=5s", ent.ID, addr), "+00:00")),
		"applogin-nodb": openRaw(t, withZone(fmt.Sprintf("reportapp:report-pw@tcp(%s)/?parseTime=true&timeout=5s", addr), "+00:00")),
		"copy-only":     openRaw(t, withZone(fmt.Sprintf("%s@copy:tok@tcp(%s)/?parseTime=true&timeout=5s", ent.ID, addr), "+00:00")),
	}
	for _, cn := range []string{"routed-db", "routed-nodb", "applogin-nodb", "copy-only"} {
		var cur sql.NullString
		_ = conns[cn].QueryRow("SELECT DATABASE()").Scan(&cur)
		t.Logf("[%s] DATABASE()=%v", cn, cur)
	}
	q := func(cn, stmt string) (string, string) {
		t.Helper()
		db := conns[cn]
		mark()
		rows, err := db.Query(stmt)
		got := ""
		if err == nil {
			cols, _ := rows.Columns()
			for rows.Next() {
				cells := make([]any, len(cols))
				ptrs := make([]any, len(cols))
				for i := range cells {
					ptrs[i] = &cells[i]
				}
				_ = rows.Scan(ptrs...)
				for _, c := range cells {
					if b, ok := c.([]byte); ok {
						got += string(b) + "|"
					} else {
						got += fmt.Sprint(c) + "|"
					}
				}
				got += ";"
			}
			err = rows.Err()
			rows.Close()
		}
		added := mark()
		t.Logf("[%s] %s\n   -> rows=%q err=%v counted=%s", cn, stmt, got, err, added)
		if cn != "copy-only" && (strings.Contains(got, "hidden-")) {
			t.Errorf("LEAK [%s] %s -> %q (counted %s)", cn, stmt, got, added)
		}
		return got, added
	}
	for _, cn := range []string{"routed-db", "routed-nodb", "applogin-nodb"} {
		q(cn, "SELECT v::VARCHAR AS x FROM "+srcName+".secret")
		q(cn, "SELECT count_if (id > 0) AS n, string_agg(v, ',') FROM "+srcName+".secret")
		q(cn, "SELECT count_if(id > 0) AS n, string_agg(v, ',') FROM "+srcName+".secret")
		q(cn, "SELECT epoch(d, 1), v FROM "+srcName+".secret")
		q(cn, "SELECT id::INT, v FROM "+srcName+".colsec")
		q(cn, "SELECT id::INT FROM "+srcName+".colsec")
		q(cn, "SELECT table_name, row_after::VARCHAR AS img FROM events")
		q(cn, "SELECT table_name, row_after::VARCHAR AS img FROM "+srcName+".events")
		q(cn, "SELECT kind::VARCHAR FROM events")
		q(cn, "SELECT o_id::INT FROM "+srcName+".orders")
	}
	// The controls.
	// The port seeds the source's schema as the one in use, so a bare
	// events there is the captured table, and the history is main.events.
	q("copy-only", "SELECT kind::VARCHAR FROM events")
	if got, _ := q("copy-only", "SELECT table_name, row_after::VARCHAR AS img FROM main.events"); !strings.Contains(got, "hidden-one") {
		t.Fatalf("the copy's history holds no row image of secret (%q): nothing here could leak", got)
	}
	if got, added := q("routed-db", "SELECT o_id::INT AS o FROM "+srcName+".orders"); got != "1|;" || !strings.Contains(added, "copy_dialect") {
		t.Errorf("a readable table in the copy's SQL, routed: %q counted %q, want the copy's 1 counted copy_dialect", got, added)
	}
	for _, cn := range []string{"routed-db", "applogin-nodb"} {
		for _, use := range []string{"information_schema", "mysql", "performance_schema", "sys"} {
			c, err := conns[cn].Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.ExecContext(context.Background(), "USE "+use); err != nil {
				t.Logf("[%s] USE %s: %v", cn, use, err)
				c.Close()
				continue
			}
			for _, stmt := range []string{
				"SELECT table_name, row_after::VARCHAR AS img FROM events",
				"SELECT schema_name, table_name, row_after FROM events WHERE strftime(event_timestamp, '%Y') > '2000'",
			} {
				mark()
				rows, err := c.QueryContext(context.Background(), stmt)
				got := ""
				if err == nil {
					cols, _ := rows.Columns()
					for rows.Next() {
						cells := make([]any, len(cols))
						ptrs := make([]any, len(cols))
						for i := range cells {
							ptrs[i] = &cells[i]
						}
						_ = rows.Scan(ptrs...)
						for _, x := range cells {
							if b, ok := x.([]byte); ok {
								got += string(b) + "|"
							} else {
								got += fmt.Sprint(x) + "|"
							}
						}
						got += ";"
					}
					err = rows.Err()
					rows.Close()
				}
				added := mark()
				t.Logf("[%s USE %s] %s\n   -> rows=%q err=%v counted=%s", cn, use, stmt, got, err, added)
				if strings.Contains(got, "hidden-") {
					t.Errorf("LEAK [%s USE %s] %s -> %q (counted %s)", cn, use, stmt, got, added)
				}
			}
			c.Close()
		}
	}
}
