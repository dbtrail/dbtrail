package views

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/baseline"
)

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

// writeArchiveRow writes one archived partition holding one event, its values
// in archive.BinlogEventColumns order ("" with null set = NULL).
func writeArchiveRow(t *testing.T, root, id string, values []string, nulls []bool) string {
	t.Helper()
	if len(values) != len(archive.BinlogEventColumns) || len(nulls) != len(values) {
		t.Fatalf("fixture has %d values, %d nulls for %d columns", len(values), len(nulls), len(archive.BinlogEventColumns))
	}
	path := filepath.Join(root, "bintrail_id="+id, "event_date=2026-05-01", "event_hour=03", "events.parquet")
	w, err := baseline.NewWriter(path, archive.BinlogEventColumns, baseline.WriterConfig{Compression: "none", RowGroupSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRow(values, nulls); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(root, "bintrail_id="+id)
}

// A DELETE as each source family stores it. The MySQL one keeps numbers as
// JSON numbers and a binlog position; the PostgreSQL one keeps every value as
// a JSON string, the commit LSN where the file name and GTID go, and no
// commit_ts_us.
func mysqlDeleteRow() ([]string, []bool) {
	v := []string{
		"1", "binlog.000001", "100", "200", "2026-05-01 03:00:00", "",
		"42", "shop", "orders", "3", "7|2",
		"", `{"id":7,"line":2,"amount":"19.99"}`, "",
		"1", "", "", "1777000000000000",
	}
	n := make([]bool, len(v))
	n[5], n[11], n[13], n[15], n[16] = true, true, true, true, true
	return v, n
}

func pgDeleteRow() ([]string, []bool) {
	v := []string{
		"1", "0/16B3748", "23803720", "23803720", "2026-05-01 03:00:00", "0/16B3748",
		"", "public", "orders", "3", "7",
		"", `{"id":"7","amount":"19.99"}`, "",
		"1", "", "", "",
	}
	n := make([]bool, len(v))
	n[6], n[11], n[13], n[15], n[16], n[17] = true, true, true, true, true, true
	return v, n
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

// The edge cases this feature was written against, each one a case below:
//   - a table name with a single quote, with a space and capitals, and a
//     schema with capitals: the view is named through quoteIdent and the
//     comment's own WHERE through a doubled-quote literal;
//   - a composite key: pk_values '7|2' reads back through the view;
//   - a file with no events view (left out, or no archive): no comment names
//     a view that is not there, and the table comment says so;
//   - a file with an events view and no table view;
//   - a database name (three-part view, four-part column);
//   - an excluded events column: no COMMENT on it, which would be an error;
//   - a COMMENT that fails: every view is still there.

// Both families, through DuckDB: the file loads, and every view and every
// commented events column reads its comment back.
func TestViewComments_readBackInDuckDB(t *testing.T) {
	for _, fam := range []struct {
		name   string
		schema string
		row    func() ([]string, []bool)
		pg     bool
	}{
		{"mysql", "Shop", mysqlDeleteRow, false},
		{"postgresql", "public", pgDeleteRow, true},
	} {
		t.Run(fam.name, func(t *testing.T) {
			archiveRoot, baseRoot := t.TempDir(), t.TempDir()
			v, n := fam.row()
			src := writeArchiveRow(t, archiveRoot, "11111111-2222-3333-4444-555555555555", v, n)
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
				if !strings.HasPrefix(viewsC[ev], "History of row changes") {
					t.Errorf("[%s] events comment = %q\n%s", database, viewsC[ev], text)
				}
				for _, c := range commentedEventColumns {
					if colsC[ev+"."+c] != eventColumnComments[c] {
						t.Errorf("[%s] events.%s comment = %q, want %q", database, c, colsC[ev+"."+c], eventColumnComments[c])
					}
				}
				for _, tb := range tables {
					k := cat + "." + tb.Schema + "." + tb.Table
					if want := stateViewComment(tb, in.viewLabel(eventsViewName)); viewsC[k] != want {
						t.Errorf("[%s] %s comment = %q, want %q", database, k, viewsC[k], want)
					}
				}
				if want := len(tables) + 1; len(viewsC) != want {
					t.Errorf("[%s] %d view comments, want %d: %v", database, len(viewsC), want, viewsC)
				}

				// The comment's own advice runs: its WHERE, copied out of the
				// comment, finds the table's change, and the value read the
				// way the row_before comment says comes back as a number.
				quoted := viewsC[cat+"."+fam.schema+".O'rders"]
				where := quoted[strings.Index(quoted, "WHERE "):]
				where = strings.TrimSuffix(where, ".")
				// The fixture's change is to "orders"; point the WHERE there.
				where = strings.Replace(where, "'O''rders'", "'orders'", 1)
				where = strings.Replace(where, "'"+fam.schema+"'", "'"+map[bool]string{false: "shop", true: "public"}[fam.pg]+"'", 1)
				evRef := in.viewRef(eventsViewName)
				var amount float64
				var pk, typ, tsType string
				var code int
				if err := db.QueryRow(`SELECT CAST(row_before->>'amount' AS DECIMAL(18,2)), pk_values, event_type, event_type_code, typeof(event_timestamp) FROM `+evRef+` `+where).Scan(&amount, &pk, &typ, &code, &tsType); err != nil {
					t.Fatalf("[%s] the comment's WHERE (%s) did not run: %v", database, where, err)
				}
				// What the column comments claim: a DELETE is 'DELETE' and 3,
				// event_timestamp is a timestamp with time zone, and
				// commit_time one without.
				if amount != 19.99 || typ != "DELETE" || code != 3 || pk != v[10] || tsType != "TIMESTAMP WITH TIME ZONE" {
					t.Errorf("[%s] read %v, %q, %q, %d, %s", database, amount, pk, typ, code, tsType)
				}
				var ctType string
				if err := db.QueryRow(`SELECT typeof(commit_time) FROM ` + evRef + ` LIMIT 1`).Scan(&ctType); err != nil || ctType != "TIMESTAMP" {
					t.Errorf("[%s] commit_time is %s (%v), want TIMESTAMP", database, ctType, err)
				}
			}
		})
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
	texts := []string{eventsViewComment(true, true), eventsViewComment(false, false),
		stateViewComment(BaselineTable{Schema: "s", Table: "t"}, "events"),
		stateViewComment(BaselineTable{Schema: "s", Table: "t"}, "")}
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
	v, n := mysqlDeleteRow()
	src := writeArchiveRow(t, archiveRoot, "11111111-2222-3333-4444-555555555555", v, n)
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
		if err := db.QueryRow(q).Scan(&c); err != nil || c != 1 {
			t.Errorf("%s after a failed COMMENT: %d, %v", q, c, err)
		}
	}
}

// With a leg over the index the events view is not archives-only, and its
// comment does not say it is.
func TestViewComments_liveLegWording(t *testing.T) {
	in := Input{ArchiveSources: []string{"/a/bintrail_id=x"}, Comments: true,
		LiveIndex: &LiveIndex{Host: "h", Port: 3306, Database: "d", User: "u"}}
	if out := Generate(in); !strings.Contains(out, `COMMENT ON VIEW "events"`) || strings.Contains(out, "archived changes only") {
		t.Errorf("events comment with a live leg:\n%s", out)
	}
	in.LiveIndex = nil
	if out := Generate(in); !strings.Contains(out, "archived changes only") {
		t.Errorf("archives-only events comment does not say so:\n%s", out)
	}
}
