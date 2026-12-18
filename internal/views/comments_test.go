package views

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

const testBintrailID = "11111111-2222-3333-4444-555555555555"

// writeTextTable writes a table file of (id, status) text rows at
// <root>/2026-04-30T03-00-00Z/<schema>/<table>.parquet, for a table whose
// name is the edge case under test.
func writeTextTable(t *testing.T, root, schema, table string) string {
	t.Helper()
	path := filepath.Join(root, "2026-04-30T03-00-00Z", schema, table+".parquet")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(path, []baseline.Column{{Name: "id", RawText: true}, {Name: "status", RawText: true}},
		baseline.WriterConfig{Compression: "none", RowGroupSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRow([]string{"1", "new"}, []bool{false, false}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// writeArchiveRows writes one archived partition holding the given events,
// each in archive.BinlogEventColumns order (a set null = NULL).
func writeArchiveRows(t *testing.T, root, id string, rows [][]string, nulls [][]bool) string {
	t.Helper()
	path := filepath.Join(root, "bintrail_id="+id, "event_date=2026-05-01", "event_hour=03", "events.parquet")
	w, err := baseline.NewWriter(path, archive.BinlogEventColumns, baseline.WriterConfig{Compression: "none", RowGroupSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range rows {
		if len(v) != len(archive.BinlogEventColumns) || len(nulls[i]) != len(v) {
			t.Fatalf("fixture row %d has %d values, %d nulls for %d columns", i, len(v), len(nulls[i]), len(archive.BinlogEventColumns))
		}
		if err := w.WriteRow(v, nulls[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(root, "bintrail_id="+id)
}

// familyRows is an INSERT, an UPDATE and a DELETE of one row of schema.table,
// as each source family stores them. The MySQL ones keep numbers as JSON
// numbers (a DECIMAL as a string), a binlog position and a commit_ts_us; the
// PostgreSQL ones keep every value as a JSON string, the commit LSN where the
// file name and GTID go, and no commit_ts_us. The MySQL key is composite
// (7|2); the PostgreSQL one single (7).
func familyRows(pg bool, schema, table string) ([][]string, [][]bool) {
	pk, v1, v2 := "7|2", `{"id":7,"line":2,"amount":"19.99"}`, `{"id":7,"line":2,"amount":"24.50"}`
	file, gtid, conn, commit := "binlog.000001", "", "42", "1777000000000000"
	if pg {
		pk, v1, v2 = "7", `{"id":"7","amount":"19.99"}`, `{"id":"7","amount":"24.50"}`
		file, gtid, conn, commit = "0/16B3748", "0/16B3748", "", ""
	}
	// event_id, binlog_file, start, end, ts, gtid, conn, schema, table, type,
	// pk, changed, before, after, schema_version, query_text, query_hash, commit
	rows := [][]string{
		{"1", file, "100", "200", "2026-05-01 03:00:00", gtid, conn, schema, table, "1", pk, "", "", v1, "1", "", "", commit},
		{"2", file, "200", "300", "2026-05-01 03:00:01", gtid, conn, schema, table, "2", pk, `["amount"]`, v1, v2, "1", "", "", commit},
		{"3", file, "300", "400", "2026-05-01 03:00:02", gtid, conn, schema, table, "3", pk, "", v2, "", "1", "", "", commit},
	}
	var nulls [][]bool
	for _, r := range rows {
		n := make([]bool, len(r))
		for i, c := range r {
			// The text columns that are empty are NULL; schema_version etc. are set.
			if c == "" {
				n[i] = true
			}
		}
		nulls = append(nulls, n)
	}
	return rows, nulls
}

// readComments returns every view comment and every column comment the
// session holds, as "database.schema.view" and "database.schema.view.column".
func readComments(t *testing.T, db *sql.DB) (viewsC, colsC map[string]string) {
	t.Helper()
	viewsC, colsC = map[string]string{}, map[string]string{}
	rows, err := db.Query(`SELECT database_name || '.' || schema_name || '.' || view_name, comment
		FROM duckdb_views() WHERE NOT internal AND comment IS NOT NULL`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var k, c string
		if err := rows.Scan(&k, &c); err != nil {
			t.Fatal(err)
		}
		viewsC[k] = c
	}
	rows.Close()
	rows, err = db.Query(`SELECT database_name || '.' || schema_name || '.' || table_name || '.' || column_name, comment
		FROM duckdb_columns() WHERE comment IS NOT NULL`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var k, c string
		if err := rows.Scan(&k, &c); err != nil {
			t.Fatal(err)
		}
		colsC[k] = c
	}
	rows.Close()
	return viewsC, colsC
}

// commentedEventColumns is every column of the events view that carries a
// comment.
var commentedEventColumns = []string{
	"event_timestamp", "schema_name", "table_name", "event_type_code", "event_type",
	"pk_values", "changed_columns", "row_before", "row_after", "commit_time",
}

// nameAndWhere takes the events view name and the WHERE out of a table
// view's comment, exactly as written there.
func nameAndWhere(t *testing.T, comment string) (name, where string) {
	t.Helper()
	i := strings.Index(comment, " are in the ")
	j := strings.Index(comment, " view: WHERE ")
	if i < 0 || j < i {
		t.Fatalf("no events name in %q", comment)
	}
	name = comment[i+len(" are in the ") : j]
	rest := comment[j+len(" view: "):]
	k := strings.Index(rest, "'.")
	if k < 0 {
		t.Fatalf("no end of the WHERE in %q", comment)
	}
	return name, rest[:k+1]
}

// The edge cases this feature was written against, each one a case below:
//   - a table name with a single quote, with a space and capitals, and a
//     schema with capitals: the view is named through quoteIdent and the
//     comment's own WHERE through a doubled-quote literal;
//   - a composite key: pk_values '7|2' reads back through the view, and is
//     joined in table order whatever order the key declares;
//   - a file with no events view (left out, or no archive): no comment names
//     a view that is not there, and the table comment says so;
//   - a file with an events view and no table view;
//   - an events view over the archives only, the index only, or both;
//   - a database name (three-part view, four-part column), and one equal to
//     a source schema, read with and without USE;
//   - a table DuckDB cannot hold a view for, beside a normal one;
//   - an excluded events column: no COMMENT on it, which would be an error;
//   - a COMMENT that fails: every view is still there.

// Both families, through DuckDB: the file loads, every view and every
// commented events column reads its comment back, and what the comments say
// about INSERT, UPDATE and DELETE rows holds on the rows.
func TestViewComments_readBackInDuckDB(t *testing.T) {
	for _, fam := range []struct {
		name   string
		schema string
		pg     bool
	}{
		{"mysql", "Shop", false},
		{"postgresql", "public", true},
	} {
		t.Run(fam.name, func(t *testing.T) {
			archiveRoot, baseRoot := t.TempDir(), t.TempDir()
			rows, nulls := familyRows(fam.pg, fam.schema, "O'rders")
			src := writeArchiveRows(t, archiveRoot, testBintrailID, rows, nulls)
			var tables []BaselineTable
			for _, name := range []string{"O'rders", "Order Items"} {
				tables = append(tables, BaselineTable{Schema: fam.schema, Table: name, Path: writeTextTable(t, baseRoot, fam.schema, name)})
			}
			if fam.pg {
				// A PostgreSQL table as the views are handed one: casts and
				// shape from its footer, and a table delta beside its file.
				base := writePGPairBase(t, baseRoot, "orders", [2]string{"1", "one"}, [2]string{"2", "two"})
				writePGPair(t, base, map[string]string{"2": ""})
				tables = append(tables, pgPairTable(base, "orders"))
			}
			for _, database := range []string{"", "prod_db"} {
				in := Input{
					GeneratedAt: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC), Version: "test",
					ArchiveSources: []string{src}, BaselineSource: baseRoot,
					BaselineSnapshot: time.Date(2026, 4, 30, 3, 0, 0, 0, time.UTC),
					Baselines:        tables, Database: database, Comments: true,
				}
				text := Generate(in)
				db := execViews(t, text)
				viewsC, colsC := readComments(t, db)
				cat := "memory"
				if database != "" {
					cat = database
				}
				ev := cat + ".main.events"
				if want := eventsViewComment(eventsArchives, true); viewsC[ev] != want {
					t.Errorf("[%s] events comment = %q, want %q", database, viewsC[ev], want)
				}
				for _, c := range commentedEventColumns {
					if colsC[ev+"."+c] != eventColumnComments[c] {
						t.Errorf("[%s] events.%s comment = %q, want %q", database, c, colsC[ev+"."+c], eventColumnComments[c])
					}
				}
				for _, tb := range tables {
					k := cat + "." + tb.Schema + "." + tb.Table
					if want := stateViewComment(tb, in.eventsCommentName(), eventsArchives); viewsC[k] != want {
						t.Errorf("[%s] %s comment = %q, want %q", database, k, viewsC[k], want)
					}
				}
				if want := len(tables) + 1; len(viewsC) != want {
					t.Errorf("[%s] %d view comments, want %d: %v", database, len(viewsC), want, viewsC)
				}

				// The comment's own advice runs as written: its view name
				// and its WHERE find the table's three changes.
				name, where := nameAndWhere(t, viewsC[cat+"."+fam.schema+".O'rders"])
				var n int
				if err := db.QueryRow(`SELECT count(*) FROM ` + name + ` ` + where).Scan(&n); err != nil || n != 3 {
					t.Fatalf("[%s] SELECT count(*) FROM %s %s = %d, %v", database, name, where, n, err)
				}

				// What the column comments claim, row by row.
				evRef := in.viewRef(eventsViewName)
				type got struct {
					code               int
					typ                string
					beforeNull         bool
					afterNull          bool
					changed            sql.NullString
					pk, tsType, ctType string
				}
				q := `SELECT event_type_code, event_type, row_before IS NULL, row_after IS NULL,
					json_extract_string(changed_columns, '$[0]'), pk_values, typeof(event_timestamp), typeof(commit_time)
					FROM ` + evRef + ` ` + where + ` ORDER BY event_type_code`
				rs, err := db.Query(q)
				if err != nil {
					t.Fatal(err)
				}
				var all []got
				for rs.Next() {
					var g got
					if err := rs.Scan(&g.code, &g.typ, &g.beforeNull, &g.afterNull, &g.changed, &g.pk, &g.tsType, &g.ctType); err != nil {
						t.Fatal(err)
					}
					all = append(all, g)
				}
				rs.Close()
				if len(all) != 3 {
					t.Fatalf("[%s] %d rows", database, len(all))
				}
				for i, want := range []struct {
					code              int
					typ               string
					beforeNull, after bool
					changed           string
				}{
					{1, "INSERT", true, false, ""},        // row_before NULL for an INSERT
					{2, "UPDATE", false, false, "amount"}, // changed_columns a JSON array of names
					{3, "DELETE", false, true, ""},        // row_after NULL for a DELETE
				} {
					g := all[i]
					if g.code != want.code || g.typ != want.typ || g.beforeNull != want.beforeNull || g.afterNull != want.after ||
						g.changed.String != want.changed || g.changed.Valid != (want.changed != "") || g.pk != rows[0][10] ||
						g.tsType != "TIMESTAMP WITH TIME ZONE" || g.ctType != "TIMESTAMP" {
						t.Errorf("[%s] row %d = %+v, want %+v", database, i, g, want)
					}
				}
				// row_before->>'column_name' returns text, cast as the comment says.
				var amount float64
				if err := db.QueryRow(`SELECT CAST(row_before->>'amount' AS DECIMAL(18,2)) FROM ` + evRef + ` ` + where + ` AND event_type = 'DELETE'`).Scan(&amount); err != nil || amount != 24.50 {
					t.Errorf("[%s] DELETE amount = %v, %v", database, amount, err)
				}
			}
		})
	}
}

// The three sentences that once overclaimed, pinned word for word: a
// rewording has to come through review, not slip in.
func TestViewComments_fixedSentencesExact(t *testing.T) {
	for _, c := range []struct{ got, want string }{
		{eventColumnComments["pk_values"], "Primary key of the changed row, as text. A key of several columns joins its values with '|', in the order the key columns appear in the table (not the order the key declares them), and a '|' or '\\' inside a value is preceded by '\\'. Compare it as text, for example pk_values = '42' or pk_values = '7|2'. Empty when no primary key was known for the table."},
		{eventsViewComment(eventsArchives, true), "History of row changes captured from the source database: one row per captured INSERT, UPDATE or DELETE of one row, named by schema_name, table_name and pk_values. The table views hold rows at one point in time and no history, so a row removed by a DELETE statement is found here: event_type = 'DELETE', with the row as it was in row_before. Rows removed by TRUNCATE, or by a foreign-key cascade on some sources, are not here. Read a value with row_before->>'column_name' or row_after->>'column_name', which return text. It holds archived changes only, so the most recent ones may be missing."},
		{eventsViewComment(eventsIndex, false), "History of row changes captured from the source database: one row per captured INSERT, UPDATE or DELETE of one row, named by schema_name, table_name and pk_values. A row removed by a DELETE statement is found here: event_type = 'DELETE', with the row as it was in row_before. Rows removed by TRUNCATE, or by a foreign-key cascade on some sources, are not here. Read a value with row_before->>'column_name' or row_after->>'column_name', which return text. It holds only the changes the index still keeps, so older ones may be missing."},
		{eventsViewComment(eventsBoth, true), "History of row changes captured from the source database: one row per captured INSERT, UPDATE or DELETE of one row, named by schema_name, table_name and pk_values. The table views hold rows at one point in time and no history, so a row removed by a DELETE statement is found here: event_type = 'DELETE', with the row as it was in row_before. Rows removed by TRUNCATE, or by a foreign-key cascade on some sources, are not here. Read a value with row_before->>'column_name' or row_after->>'column_name', which return text."},
		{stateViewComment(BaselineTable{Schema: "shop", Table: "o'rders"}, "events", eventsArchives), "Rows of the source table shop.o'rders at one point in time (the snapshot this file reads), not its history. A row deleted before that point is not here. Its changes, including rows removed by a DELETE statement, are in the events view: WHERE schema_name = 'shop' AND table_name = 'o''rders'. That view holds archived changes only, so the most recent ones may be missing."},
		{stateViewComment(BaselineTable{Schema: "shop", Table: "orders"}, "shop.main.events", eventsIndex), "Rows of the source table shop.orders at one point in time (the snapshot this file reads), not its history. A row deleted before that point is not here. Its changes, including rows removed by a DELETE statement, are in the shop.main.events view: WHERE schema_name = 'shop' AND table_name = 'orders'. That view holds only the changes the index still keeps, so older ones may be missing."},
		{stateViewComment(BaselineTable{Schema: "shop", Table: "orders"}, "events", eventsBoth), "Rows of the source table shop.orders at one point in time (the snapshot this file reads), not its history. A row deleted before that point is not here. Its changes, including rows removed by a DELETE statement, are in the events view: WHERE schema_name = 'shop' AND table_name = 'orders'."},
		{stateViewComment(BaselineTable{Schema: "shop", Table: "orders"}, "", eventsAbsent), "Rows of the source table shop.orders at one point in time (the snapshot this file reads), not its history. A row deleted before that point is not here. The change history is not in this file."},
	} {
		if c.got != c.want {
			t.Errorf("comment text changed:\n got: %s\nwant: %s", c.got, c.want)
		}
	}
}

// pk_values joins a composite key in TABLE order, not in the order the key
// declares: a table (a, b, c) with PRIMARY KEY (b, a) and a=7, b=2 gives
// '7|2'. Built through the functions the MySQL capture uses (the resolver's
// PKColumnMetas, which walks the columns by ordinal position, and
// event.BuildPKValues); the PostgreSQL capture reorders its catalog key the
// same way, pinned by pgcapture's TestDecode_CompositePKReorderedToOrdinal.
// The value is then found through the view as the comment says to compare it.
func TestViewComments_pkValuesTableOrder(t *testing.T) {
	tm := metadata.TableMeta{Columns: []metadata.ColumnMeta{
		{Name: "a", OrdinalPosition: 1, IsPK: true},
		{Name: "b", OrdinalPosition: 2, IsPK: true},
		{Name: "c", OrdinalPosition: 3},
	}}
	pk := event.BuildPKValues(tm.PKColumnMetas(), map[string]any{"b": 2, "a": 7, "c": "x"})
	if pk != "7|2" {
		t.Fatalf("pk_values = %q, want 7|2 (table order a, b)", pk)
	}
	if !strings.Contains(eventColumnComments["pk_values"], "in the order the key columns appear in the table") {
		t.Fatal("the pk_values comment does not say table order")
	}
	rows, nulls := familyRows(false, "shop", "t")
	for _, r := range rows {
		r[10] = pk
	}
	src := writeArchiveRows(t, t.TempDir(), testBintrailID, rows, nulls)
	db := execViews(t, Generate(Input{ArchiveSources: []string{src}, Comments: true}))
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM events WHERE pk_values = '7|2'`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("pk_values = '7|2' found %d, %v", n, err)
	}
}

// The events name a table comment gives runs as written, with no current
// database and after USE <database>, when the database has the name of a
// source schema: shop with shop.orders, and the CLI's wp with wp.wp_posts.
// db.events would read as schema db of the current database first, which
// after USE is the source schema, not the events view.
func TestViewComments_eventsNameUnambiguous(t *testing.T) {
	for _, c := range []struct{ db, schema, table string }{{"shop", "shop", "orders"}, {"wp", "wp", "wp_posts"}} {
		archiveRoot, baseRoot := t.TempDir(), t.TempDir()
		rows, nulls := familyRows(false, c.schema, c.table)
		src := writeArchiveRows(t, archiveRoot, testBintrailID, rows, nulls)
		text := Generate(Input{
			ArchiveSources: []string{src}, BaselineSource: baseRoot, Comments: true, Database: c.db,
			Baselines: []BaselineTable{{Schema: c.schema, Table: c.table, Path: writeTextTable(t, baseRoot, c.schema, c.table)}},
		})
		sdb, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		defer sdb.Close()
		conn, err := sdb.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := conn.ExecContext(context.Background(), text); err != nil {
			t.Fatalf("%s: load: %v\n%s", c.db, err, text)
		}
		var comment string
		if err := conn.QueryRowContext(context.Background(),
			`SELECT comment FROM duckdb_views() WHERE database_name = ? AND schema_name = ? AND view_name = ?`,
			c.db, c.schema, c.table).Scan(&comment); err != nil {
			t.Fatalf("%s: comment: %v", c.db, err)
		}
		name, where := nameAndWhere(t, comment)
		for _, use := range []string{"", "USE " + c.db} {
			if use != "" {
				if _, err := conn.ExecContext(context.Background(), use); err != nil {
					t.Fatal(err)
				}
			}
			var n int
			if err := conn.QueryRowContext(context.Background(), `SELECT count(*) FROM `+name+` `+where).Scan(&n); err != nil || n != 3 {
				t.Errorf("%s [%s]: SELECT count(*) FROM %s %s = %d, %v", c.db, use, name, where, n, err)
			}
		}
	}
}

// A table DuckDB cannot hold a view for is skipped, and no COMMENT names it:
// one would stop the script. The file loads and the other table is described.
func TestViewComments_skippedTable(t *testing.T) {
	baseRoot := t.TempDir()
	text := Generate(Input{
		BaselineSource: baseRoot, Comments: true,
		Baselines: []BaselineTable{
			{Schema: "information_schema", Table: "orders", Path: filepath.Join(baseRoot, "x", "information_schema", "orders.parquet")},
			{Schema: "shop", Table: "orders", Path: writeTextTable(t, baseRoot, "shop", "orders")},
		},
	})
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "COMMENT ON") && strings.Contains(line, "information_schema") {
			t.Errorf("a COMMENT names the skipped table: %s", line)
		}
	}
	if !strings.Contains(text, `COMMENT ON VIEW "shop"."orders" IS`) {
		t.Errorf("the normal table is not described:\n%s", text)
	}
	viewsC, _ := readComments(t, execViews(t, text))
	if len(viewsC) != 1 || viewsC["memory.shop.orders"] == "" {
		t.Errorf("view comments = %v", viewsC)
	}
}

// The snapshot views a caller executes carry no comments; the file a person
// loads does.
func TestViewComments_snapshotViewsToRun(t *testing.T) {
	root := t.TempDir()
	writeTextTable(t, root, "shop", "orders")
	dir := filepath.Join(root, "2026-04-30T03-00-00Z")
	run, ok, err := GenerateSnapshotViewsToRun(context.Background(), dir, dir)
	if err != nil || !ok {
		t.Fatalf("ToRun: %v, %v", ok, err)
	}
	file, ok, err := GenerateSnapshotViews(context.Background(), dir, dir)
	if err != nil || !ok {
		t.Fatalf("file: %v, %v", ok, err)
	}
	if strings.Contains(run, "COMMENT ON") || strings.Contains(run, "DuckDB comments") {
		t.Errorf("the executed views carry comments:\n%s", run)
	}
	if !strings.Contains(file, `COMMENT ON VIEW "shop"."orders"`) {
		t.Errorf("the file does not describe its view:\n%s", file)
	}
}

// Off by default: a render without Comments has no COMMENT and no header
// line about them, so the SQL panel and the port are untouched.
func TestViewComments_offByDefault(t *testing.T) {
	in := Input{
		ArchiveSources: []string{"/a/bintrail_id=x"}, BaselineSource: "/b",
		Baselines: []BaselineTable{{Schema: "shop", Table: "orders", Path: "/b/s/shop/orders.parquet"}},
	}
	out := Generate(in)
	if strings.Contains(out, "COMMENT ON") || strings.Contains(out, "DuckDB comments") {
		t.Fatalf("a render without Comments carries comments:\n%s", out)
	}
	in.Comments = true
	if got := GenerateViews(in); strings.Contains(got, "COMMENT ON") {
		t.Fatalf("GenerateViews carries comments:\n%s", got)
	}
}

// The statements come after the last view, and the header says they are there.
func TestViewComments_afterEveryView(t *testing.T) {
	in := Input{
		ArchiveSources: []string{"/a/bintrail_id=x"}, BaselineSource: "/b",
		Baselines: []BaselineTable{{Schema: "shop", Table: "orders", Path: "/b/s/shop/orders.parquet"}},
		Comments:  true,
	}
	out := Generate(in)
	lastView := strings.LastIndex(out, "CREATE OR REPLACE VIEW")
	firstComment := strings.Index(out, "COMMENT ON")
	if firstComment < 0 || lastView > firstComment {
		t.Fatalf("COMMENT at %d, last view at %d:\n%s", firstComment, lastView, out)
	}
	// Every view comment before the first column comment: a DuckDB that
	// refuses COMMENT ON COLUMN on a view stops there under -init, and the
	// view comments are then already in.
	if lastView, firstCol := strings.LastIndex(out, "COMMENT ON VIEW"), strings.Index(out, "COMMENT ON COLUMN"); firstCol < 0 || lastView > firstCol {
		t.Errorf("view comments at %d, first column comment at %d", lastView, firstCol)
	}
	if !strings.Contains(out, "-- The COMMENT statements at the end describe each view") {
		t.Errorf("the header does not mention the comments:\n%s", out)
	}
}

// A file with no events view: no comment on one, and the table comment says
// the history is elsewhere instead of naming a view the reader does not have.
// Left out on purpose and impossible (no archive) are both covered.
func TestViewComments_noEventsView(t *testing.T) {
	for name, in := range map[string]Input{
		"left out":   {ArchiveSources: []string{"/a/bintrail_id=x"}, OmitEvents: true},
		"no archive": {},
		"snapshot":   SnapshotScopedInput(time.Time{}, nil),
	} {
		in.BaselineSource = "/b"
		in.Baselines = []BaselineTable{{Schema: "shop", Table: "orders", Path: "/b/s/shop/orders.parquet"}}
		in.Comments = true
		out := Generate(in)
		if strings.Contains(out, `COMMENT ON VIEW "events"`) || strings.Contains(out, "COMMENT ON COLUMN") {
			t.Errorf("%s: comments on an events view the file does not define:\n%s", name, out)
		}
		if !strings.Contains(out, "The change history is not in this file.") {
			t.Errorf("%s: the table comment does not say the history is elsewhere:\n%s", name, out)
		}
	}
}

// An events view and no table view: the events comment does not point at
// table views the file does not have.
func TestViewComments_eventsOnly(t *testing.T) {
	out := Generate(Input{ArchiveSources: []string{"/a/bintrail_id=x"}, Comments: true})
	if !strings.Contains(out, `COMMENT ON VIEW "events"`) {
		t.Fatalf("no events comment:\n%s", out)
	}
	if strings.Contains(out, "The table views") {
		t.Errorf("the events comment names table views the file does not have:\n%s", out)
	}
	if !strings.Contains(out, "It holds archived changes only") {
		t.Errorf("an archives-only events view does not say so:\n%s", out)
	}
}

// A column the view leaves out carries no comment: COMMENT ON COLUMN over a
// missing column stops the script.
func TestViewComments_excludedColumn(t *testing.T) {
	out := Generate(Input{ArchiveSources: []string{"/a/bintrail_id=x"}, Comments: true,
		ExcludeEventColumns: []string{"ROW_BEFORE", "commit_ts_us"}})
	for _, c := range []string{`"row_before" IS`, `"commit_time" IS`} {
		if strings.Contains(out, c) {
			t.Errorf("comment on excluded column %s:\n%s", c, out)
		}
	}
	if !strings.Contains(out, `"row_after" IS`) {
		t.Errorf("row_after lost its comment:\n%s", out)
	}
}

// OnlyViews narrows the comments with the views.
func TestViewComments_onlyViews(t *testing.T) {
	in := Input{
		ArchiveSources: []string{"/a/bintrail_id=x"}, BaselineSource: "/b", Comments: true,
		Baselines: []BaselineTable{
			{Schema: "shop", Table: "orders", Path: "/b/s/shop/orders.parquet"},
			{Schema: "shop", Table: "items", Path: "/b/s/shop/items.parquet"},
		},
		OnlyViews: ViewSet{"shop.items": true},
	}
	out := Generate(in)
	if strings.Contains(out, `"orders" IS`) || strings.Contains(out, `"events" IS`) {
		t.Errorf("comments on views the render left out:\n%s", out)
	}
	if !strings.Contains(out, `COMMENT ON VIEW "shop"."items" IS`) {
		t.Errorf("no comment on the one view rendered:\n%s", out)
	}
}

// The text a reader of either family sees: plain ASCII, no source-specific
// words, no dash used as a pause.
func TestViewComments_neutralText(t *testing.T) {
	var texts []string
	for _, sc := range []eventsScope{eventsAbsent, eventsArchives, eventsIndex, eventsBoth} {
		texts = append(texts, eventsViewComment(sc, true), eventsViewComment(sc, false),
			stateViewComment(BaselineTable{Schema: "s", Table: "t"}, "events", sc),
			stateViewComment(BaselineTable{Schema: "s", Table: "t"}, "", sc))
	}
	for _, c := range eventColumnComments {
		texts = append(texts, c)
	}
	for _, s := range texts {
		low := strings.ToLower(s)
		for _, bad := range []string{"mysql", "mariadb", "binlog", "postgres", "gtid", "lsn", "bintrail", "--"} {
			if strings.Contains(low, bad) {
				t.Errorf("comment says %q: %s", bad, s)
			}
		}
		for _, r := range s {
			if r > 0x7e || r < 0x20 {
				t.Errorf("comment has %q: %s", r, s)
			}
		}
	}
	// Every output column the walk names has a text, and every text a column.
	var outs []string
	for _, o := range eventCommentColumns {
		outs = append(outs, o...)
	}
	if len(outs) != len(eventColumnComments) {
		t.Errorf("columns %v against texts %d", outs, len(eventColumnComments))
	}
	for _, o := range outs {
		if eventColumnComments[o] == "" {
			t.Errorf("no text for %s", o)
		}
	}
	if len(commentedEventColumns) != len(outs) {
		t.Errorf("test list out of date: %v vs %v", commentedEventColumns, outs)
	}
}

// A COMMENT that fails costs no view: with the first one aimed at a view that
// does not exist, the script stops there and every view is already created.
func TestViewComments_failingCommentCostsNoView(t *testing.T) {
	archiveRoot, baseRoot := t.TempDir(), t.TempDir()
	rows, nulls := familyRows(false, "shop", "orders")
	src := writeArchiveRows(t, archiveRoot, testBintrailID, rows, nulls)
	text := Generate(Input{
		ArchiveSources: []string{src}, BaselineSource: baseRoot, Comments: true,
		Baselines: []BaselineTable{{Schema: "shop", Table: "orders", Path: writeTextTable(t, baseRoot, "shop", "orders")}},
	})
	broken := strings.Replace(text, `COMMENT ON VIEW "events"`, `COMMENT ON VIEW "no_such_view"`, 1)
	if broken == text {
		t.Fatal("no events comment to break")
	}
	db, err := loadViews(t, broken)
	if err == nil {
		t.Fatal("the broken COMMENT did not fail")
	}
	for _, q := range []string{`SELECT count(*) FROM events`, `SELECT count(*) FROM shop.orders`} {
		var c int
		want := 1
		if strings.Contains(q, "events") {
			want = 3
		}
		if err := db.QueryRow(q).Scan(&c); err != nil || c != want {
			t.Errorf("%s after a failed COMMENT: %d, %v", q, c, err)
		}
	}
}

// With a leg over the index the events view is not archives-only, and its
// comment does not say it is.
func TestViewComments_liveLegWording(t *testing.T) {
	in := Input{ArchiveSources: []string{"/a/bintrail_id=x"}, Comments: true,
		LiveIndex: &LiveIndex{Host: "h", Port: 3306, Database: "d", User: "u"}}
	if out := Generate(in); !strings.Contains(out, `COMMENT ON VIEW "events"`) || strings.Contains(out, "archived changes only") || strings.Contains(out, "may be missing") {
		t.Errorf("events comment with both legs:\n%s", out)
	}
	in.ArchiveSources = nil
	if out := Generate(in); !strings.Contains(out, "the index still keeps, so older ones may be missing") {
		t.Errorf("index-only events comment does not say so:\n%s", out)
	}
	in.ArchiveSources = []string{"/a/bintrail_id=x"}
	in.LiveIndex = nil
	if out := Generate(in); !strings.Contains(out, "archived changes only") {
		t.Errorf("archives-only events comment does not say so:\n%s", out)
	}
}
