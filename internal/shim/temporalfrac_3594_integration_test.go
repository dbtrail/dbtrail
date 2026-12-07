//go:build integration

package shim

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parser"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/recovery"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// tfFamilies are the column families of the #3594 table: DATETIME(n),
// TIMESTAMP(n) and TIME(n) for every n MySQL takes.
var tfFamilies = []struct{ prefix, sqlType string }{
	{"dt", "DATETIME"}, {"ts", "TIMESTAMP"}, {"tm", "TIME"},
}

// tfColumns is the #3594 table's columns after id, in table order, with the
// MySQL type of each.
func tfColumns() (names, types []string) {
	for _, f := range tfFamilies {
		for n := range 7 {
			names = append(names, f.prefix+strconv.Itoa(n))
			types = append(types, strings.ToLower(f.sqlType))
		}
	}
	return append(names, "d"), append(types, "date")
}

// tfRow is one row written to every column of a family from one literal;
// MySQL rounds it to each column's digits.
type tfRow struct {
	id         int
	when, time string
	date       string
}

func (r tfRow) values() string {
	var out []string
	for _, f := range tfFamilies {
		lit := r.when
		if f.prefix == "tm" {
			lit = r.time
		}
		for range 7 {
			out = append(out, "'"+lit+"'")
		}
	}
	return fmt.Sprintf("(%d, %s, '%s')", r.id, strings.Join(out, ", "), r.date)
}

// readTF is every row of tf as MySQL's text protocol sends it, by id.
func readTF(t *testing.T, conn *sql.Conn, names []string) map[string]map[string]string {
	t.Helper()
	rows, err := conn.QueryContext(context.Background(), "SELECT id, "+strings.Join(names, ", ")+" FROM tf ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]map[string]string{}
	for rows.Next() {
		cells := make([]sql.NullString, len(names)+1)
		ptrs := make([]any, len(cells))
		for i := range cells {
			ptrs[i] = &cells[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		row := map[string]string{}
		for i, n := range names {
			row[n] = "NULL"
			if cells[i+1].Valid {
				row[n] = cells[i+1].String
			}
		}
		out[cells[0].String] = row
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// #3594: `_snapshot.<table> AS OF` printed a DATETIME(n) or TIMESTAMP(n)
// of a row it read from the baseline without its fractional seconds,
// where the source has them. Every cell of the table here, for every
// digit count 0 to 6 of DATETIME, TIMESTAMP and TIME, negative TIMEs and
// a DATE, must come out of the time-travel port as MySQL sends it: from a
// baseline row never touched since, from one updated after the baseline
// and from one inserted after it, on one row, on the whole table
// buffered, and streamed over a real connection, and on `_flashback`. The
// baseline is written from MySQL's own text, as mydumper writes it, and
// the changes after it are captured from the source's binary log as the
// stream captures them.
//
// Along the way it pins the two other surfaces of the same values that
// already keep the fraction: the reversal SQL of `recover`, and the row a
// single-row `reconstruct` folds from the baseline and the history.
func TestIntegrationSnapshotTemporalFractions_3594(t *testing.T) {
	ctx := context.Background()
	sourceDB, sourceName := testutil.CreateTestDB(t)
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	if err := indexer.EnsureSchema(indexDB); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	// A connection of its own that reads every value as the text MySQL
	// sends (no parseTime), which is what the time-travel port must send.
	dsn, err := drivermysql.ParseDSN(testutil.IntegrationDSN(sourceName))
	if err != nil {
		t.Fatal(err)
	}
	dsn.ParseTime = false
	textDB, err := sql.Open("mysql", dsn.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer textDB.Close()
	conn, err := textDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// TIMESTAMP text in UTC, which is how the stream renders it (#757) and
	// how mydumper dumps it.
	if _, err := conn.ExecContext(ctx, "SET time_zone = '+00:00'"); err != nil {
		t.Fatal(err)
	}
	exec := func(q string) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	names, types := tfColumns()
	var ddl []string
	for i, n := range names {
		decl := strings.ToUpper(types[i])
		if d := n[len(n)-1]; decl != "DATE" && d != '0' {
			decl += "(" + string(d) + ")"
		}
		if decl == "TIMESTAMP" || strings.HasPrefix(decl, "TIMESTAMP(") {
			decl += " NULL"
		}
		ddl = append(ddl, n+" "+decl)
	}
	exec("CREATE TABLE tf (id INT PRIMARY KEY, " + strings.Join(ddl, ", ") + ")")

	before := []tfRow{
		// Never touched after the baseline: what #3594 saw.
		{1, "2026-12-07 15:31:42.865116", "-12:34:56.789012", "2026-12-07"},
		// Updated after the baseline.
		{2, "2026-01-02 03:04:05.120000", "838:59:59", "2026-01-02"},
		// Whole seconds: n=0 must not gain ".000000", n=6 must keep it.
		{3, "2026-05-06 07:08:09", "-838:59:59", "2026-05-06"},
		// 0.12 seconds: DATETIME(3) is ".120", not ".12".
		{5, "2026-01-02 03:04:05.12", "-00:00:00.5", "1999-12-31"},
	}
	for _, r := range before {
		exec("INSERT INTO tf (id, " + strings.Join(names, ", ") + ") VALUES " + r.values())
	}
	if _, err := metadata.TakeSnapshot(sourceDB, indexDB, []string{sourceName}); err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}

	// The baseline: the table as MySQL prints it, written the way `bintrail
	// baseline` writes a mydumper dump.
	snapTime := time.Now().UTC().Truncate(time.Second)
	atBaseline := readTF(t, conn, names)
	cols := []baseline.Column{{Name: "id", MySQLType: "int", ParquetType: baseline.MysqlToParquetNode("int")}}
	for i, n := range names {
		cols = append(cols, baseline.Column{Name: n, MySQLType: types[i], ParquetType: baseline.MysqlToParquetNode(types[i])})
	}
	var baseRows [][]string
	for _, r := range before {
		row := []string{strconv.Itoa(r.id)}
		for _, n := range names {
			row = append(row, atBaseline[strconv.Itoa(r.id)][n])
		}
		baseRows = append(baseRows, row)
	}
	baselineDir := writeBaselineSnapshot(t, snapTime, sourceName, "tf", cols, baseRows)

	// The changes after it, captured from the binary log. The binlog's
	// timestamps are whole seconds, so they start a second after the
	// baseline's.
	file, pos, err := config.CurrentBinlogPosition(sourceDB)
	if err != nil {
		t.Skipf("skipping: cannot read binlog position: %v", err)
	}
	time.Sleep(1100 * time.Millisecond)
	var sets []string
	for _, n := range names {
		lit := "'2026-03-04 05:06:07.000000'"
		switch {
		case strings.HasPrefix(n, "tm"):
			lit = "'-00:00:00.000001'"
		case n == "d":
			lit = "'2026-03-04'"
		}
		sets = append(sets, n+" = "+lit)
	}
	exec("UPDATE tf SET " + strings.Join(sets, ", ") + " WHERE id = 2")
	exec("INSERT INTO tf (id, " + strings.Join(names, ", ") + ") VALUES " +
		tfRow{4, "1999-12-31 23:59:59.999999", "-00:00:00.000001", "1999-12-31"}.values())
	captureEvents(t, sourceName, file, pos, indexDB, 2)
	want := readTF(t, conn, names)
	time.Sleep(1100 * time.Millisecond)
	asOf := time.Now().UTC().Format("2006-01-02 15:04:05")

	cfg := Config{AllowGaps: true, NoArchive: true, IndexDBName: indexName, BaselineDir: baselineDir}
	h := NewHandlerWithConfig(indexDB, cfg, slog.Default())
	if err := h.UseDB(sourceName); err != nil {
		t.Fatal(err)
	}
	compare := func(label string, got map[string]map[string]string, ids ...string) {
		t.Helper()
		for _, id := range ids {
			if got[id] == nil {
				t.Errorf("%s: no row id=%s", label, id)
				continue
			}
			for _, n := range names {
				if got[id][n] != want[id][n] {
					t.Errorf("%s id=%s %s = %q, MySQL sends %q", label, id, n, got[id][n], want[id][n])
				}
			}
		}
	}
	handlerRows := func(stmt string) map[string]map[string]string {
		t.Helper()
		res, err := h.HandleQuery(stmt)
		if err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
		fields := fieldNames(res.Resultset.Fields)
		out := map[string]map[string]string{}
		for _, cells := range rowCells(t, res.Resultset) {
			row := map[string]string{}
			for i, c := range cells {
				row[fields[i]] = c
			}
			out[row["id"]] = row
		}
		return out
	}
	all := []string{"1", "2", "3", "4", "5"}
	full := "SELECT * FROM _snapshot.tf AS OF '" + asOf + "'"
	compare("full table, buffered", handlerRows(full+" LIMIT 100"), all...)
	for _, id := range all {
		compare("one row", handlerRows(full+" WHERE id = "+id), id)
	}

	// _flashback shares the printer: the rows the history holds (2 and 4),
	// where a whole-second TIME(n) is captured without its digits.
	flash := "SELECT * FROM _flashback.tf AS OF '" + asOf + "'"
	compare("_flashback, full table", handlerRows(flash+" LIMIT 100"), "2", "4")
	for _, id := range []string{"2", "4"} {
		compare("_flashback, one row", handlerRows(flash+" WHERE id = "+id), id)
	}

	addr := startShimServer(t, indexDB, cfg, sourceName)
	fields, rows, err := queryShim(t, addr, sourceName, full)
	if err != nil {
		t.Fatalf("streamed %s: %v", full, err)
	}
	streamed := map[string]map[string]string{}
	for _, r := range rows {
		row := map[string]string{}
		for i, c := range r {
			row[fields[i]] = c
		}
		streamed[row["id"]] = row
	}
	compare("full table, streamed", streamed, all...)

	// recover: the reversal of the UPDATE writes row 2 back as it was.
	resolver, err := metadata.NewResolver(indexDB, 0)
	if err != nil {
		t.Fatal(err)
	}
	var sqlOut strings.Builder
	if _, err := recovery.New(indexDB, resolver).GenerateSQL(ctx, query.Options{Schema: sourceName, Table: "tf", Limit: 100}, &sqlOut); err != nil {
		t.Fatalf("GenerateSQL: %v", err)
	}
	// A DATETIME or TIMESTAMP literal is MySQL's text exactly. A TIME the
	// capture holds without its zero fraction (go-mysql writes a TIME(n)
	// with no fractional part as "838:59:59"), which MySQL reads as the
	// same value.
	for _, n := range names {
		lit := "'" + atBaseline["2"][n] + "'"
		if strings.HasPrefix(n, "tm") {
			if whole, frac, ok := strings.Cut(atBaseline["2"][n], "."); ok && strings.Trim(frac, "0") == "" {
				lit = "'" + whole + "'"
			}
		}
		if !strings.Contains(sqlOut.String(), "`"+n+"` = "+lit) {
			t.Errorf("recover: reversal SQL does not hold %s's value before the UPDATE, %s:\n%s", n, lit, sqlOut.String())
		}
	}

	// reconstruct, one row from the baseline (the CLI's single-row path):
	// the table and JSON outputs print a time in Go's own forms, with its
	// fraction.
	asOfTime, err := time.Parse("2006-01-02 15:04:05", asOf)
	if err != nil {
		t.Fatal(err)
	}
	path, _, _, err := reconstruct.FindBaseline(ctx, baselineDir, sourceName, "tf", asOfTime)
	if err != nil {
		t.Fatalf("FindBaseline: %v", err)
	}
	tm, err := resolver.Resolve(sourceName, "tf")
	if err != nil {
		t.Fatal(err)
	}
	baseRow, err := reconstruct.ReadBaselineRow(ctx, path, map[string]string{"id": "1"}, tm.PKColumnMetas())
	if err != nil {
		t.Fatalf("ReadBaselineRow: %v", err)
	}
	state, err := reconstruct.ApplyAt(baseRow, nil, asOfTime)
	if err != nil {
		t.Fatal(err)
	}
	var table, js strings.Builder
	if err := reconstruct.WriteStateTable(state, &table); err != nil {
		t.Fatal(err)
	}
	if err := reconstruct.WriteStateJSON(state, &js); err != nil {
		t.Fatal(err)
	}
	t.Logf("reconstruct id=1 dt6, table: %q", lineOf(table.String(), "dt6 "))
	t.Logf("reconstruct id=1 dt6, JSON: %q", lineOf(js.String(), `"dt6"`))
	for _, out := range []string{table.String(), js.String()} {
		if !strings.Contains(out, "15:31:42.865116") {
			t.Errorf("reconstruct: id=1 dt6 lost its fraction:\n%s", out)
		}
	}
}

// lineOf is the first line of s holding sub, trimmed.
func lineOf(s, sub string) string {
	for l := range strings.SplitSeq(s, "\n") {
		if strings.Contains(l, sub) {
			return strings.TrimSpace(l)
		}
	}
	return ""
}

// captureEvents streams the source's binary log from file:pos, as the
// stream does, until rows events of want statements on schema are read,
// and indexes them.
func captureEvents(t *testing.T, schema, file string, pos uint32, indexDB *sql.DB, want int) {
	t.Helper()
	mc, err := drivermysql.ParseDSN(testutil.IntegrationDSN(schema))
	if err != nil {
		t.Fatal(err)
	}
	host, portStr, err := net.SplitHostPort(mc.Addr)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		t.Fatal(err)
	}
	syncer := replication.NewBinlogSyncer(replication.BinlogSyncerConfig{
		ServerID: 93594, Flavor: "mysql", Host: host, Port: uint16(port),
		User: mc.User, Password: mc.Passwd,
		// As the stream sets it (#757): TIMESTAMP text in UTC.
		TimestampStringLocation: time.UTC,
	})
	defer syncer.Close()
	streamer, err := syncer.StartSync(gomysql.Position{Name: file, Pos: pos})
	if err != nil {
		t.Skipf("skipping: StartSync: %v", err)
	}
	resolver, err := metadata.NewResolver(indexDB, 0)
	if err != nil {
		t.Fatal(err)
	}
	sp := parser.NewStreamParser(resolver, parser.Filters{Schemas: map[string]bool{schema: true}}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	events := make(chan parser.Event, 100)
	errCh := make(chan error, 1)
	go func() {
		defer close(events)
		errCh <- sp.Run(ctx, streamer, events)
	}()
	var got []parser.Event
	for ev := range events {
		if ev.Schema != schema || ev.Table != "tf" {
			continue
		}
		switch ev.EventType {
		case parser.EventInsert, parser.EventUpdate, parser.EventDelete:
			got = append(got, ev)
		}
		if len(got) == want {
			cancel()
		}
	}
	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("stream parser: %v", err)
	}
	if len(got) != want {
		t.Fatalf("captured %d rows events, want %d", len(got), want)
	}
	if _, err := indexer.New(indexDB, 100).InsertBatch(got); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
}
