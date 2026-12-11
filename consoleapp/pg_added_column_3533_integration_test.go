//go:build integration

package consoleapp

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// Columns added to a PostgreSQL table after its copy was read, with writes
// after them (#3533): the scheduled update fills the columns in from the copy
// instead of refusing the table and reading the source again. The newest
// copy must be the source's, row for row, and must have been produced by an
// update, with no full read in its place.
func TestIntegrationPGAddedColumnFilledIn_3533(t *testing.T) {
	std := "id int PRIMARY KEY, status text, amount int"
	tbl := func(name string) pgQdTable { return pgQdTable{"public", name} }
	null, deflt, two, before := tbl("pgac_null"), tbl("pgac_default"), tbl("pgac_two"), tbl("pgac_before")
	tables := []pgQdTable{null, deflt, two, before}
	columns := map[string]string{}
	for _, q := range tables {
		columns[q.name()] = std
	}
	run := pgQdScenario(t, tables, columns, []string{
		// No default: the rows older than the ADD hold NULL.
		"ALTER TABLE " + null.sql() + " ADD COLUMN gift text",
		"UPDATE " + null.sql() + " SET gift = 'wrapped' WHERE id = 1",
		// A constant default: PostgreSQL keeps it for the older rows.
		"ALTER TABLE " + deflt.sql() + " ADD COLUMN qty int NOT NULL DEFAULT 5",
		"INSERT INTO " + deflt.sql() + " VALUES (3, 'c', 30, 7)",
		"UPDATE " + deflt.sql() + " SET status = 'B' WHERE id = 2",
		// Two columns, one with a default that has a space in it; the
		// default changed later does not touch the older rows.
		"ALTER TABLE " + two.sql() + " ADD COLUMN tag text DEFAULT 'a b'",
		"ALTER TABLE " + two.sql() + " ADD COLUMN n bigint",
		"ALTER TABLE " + two.sql() + " ALTER COLUMN tag SET DEFAULT 'zz'",
		"UPDATE " + two.sql() + " SET n = 9 WHERE id = 1",
		// A change before the ADD, then one after.
		"UPDATE " + before.sql() + " SET amount = 11 WHERE id = 1",
		"ALTER TABLE " + before.sql() + " ADD COLUMN note varchar(10) DEFAULT 'x'",
		"UPDATE " + before.sql() + " SET amount = 22 WHERE id = 2",
	}, true)

	if run.upd.State != "succeeded" || run.st.LastFallbackAt != "" || len(run.all) != 2 {
		t.Fatalf("the update did not publish the added columns itself: snapshots %v\n%s", run.all, run.said())
	}
	newest := filepath.Join(run.snapshots, run.all[1])
	for _, q := range tables {
		wantCols, wantRows := pgQdSourceRows(t, run.source, q)
		gotCols, same, gotRows := pgQdCopyRows(t, newest, q, wantCols)
		if !same {
			t.Errorf("%s: the newest copy has columns %v, the source has %v", q.name(), gotCols, wantCols)
		} else if !reflect.DeepEqual(gotRows, wantRows) {
			t.Errorf("%s: the newest copy holds %v, the source holds %v", q.name(), gotRows, wantRows)
		}
		meta, err := baseline.ReadParquetMetadata(filepath.Join(newest, q.schema, q.table+".parquet"))
		if err != nil {
			t.Fatal(err)
		}
		if meta.Producer == baseline.ProducerDump {
			t.Errorf("%s was read from the source again", q.name())
		}
		rel, _, err := baseline.ParsePGRelation(meta.PGRelation)
		if err != nil || len(rel.Columns) != len(wantCols) {
			t.Errorf("%s: the published shape has %d columns, the source %d (err %v)", q.name(), len(rel.Columns), len(wantCols), err)
		}
	}
	for _, c := range []string{"gift", "qty", "tag, n", "note"} {
		if !strings.Contains(run.logs, "filled in from it") || !strings.Contains(run.logs, c) {
			t.Errorf("no log line names the filled-in column(s) %s", c)
		}
	}
}

// A column whose ADD rewrote the table (a volatile default) is not filled in:
// the update refuses the table as before, saying why, and a full read takes
// its place.
func TestIntegrationPGAddedColumnRewriteRefused_3533(t *testing.T) {
	q := pgQdTable{"public", "pgac_volatile"}
	run := pgQdScenario(t, []pgQdTable{q}, map[string]string{q.name(): "id int PRIMARY KEY, status text, amount int"}, []string{
		"ALTER TABLE " + q.sql() + " ADD COLUMN r float8 DEFAULT random()",
		"UPDATE " + q.sql() + " SET amount = 11 WHERE id = 1",
	}, true)
	if run.upd.State != "failed" || len(run.upd.RefusedTables) != 1 || !strings.Contains(run.upd.RefusedTables[0].Reason, "rewritten") {
		t.Fatalf("an ADD that rewrote the table was not refused for it: %s", run.said())
	}
	newest := filepath.Join(run.snapshots, run.all[len(run.all)-1])
	wantCols, wantRows := pgQdSourceRows(t, run.source, q)
	gotCols, same, gotRows := pgQdCopyRows(t, newest, q, wantCols)
	if !same || !reflect.DeepEqual(gotRows, wantRows) {
		t.Fatalf("after the full read the copy holds %v %v, the source %v %v", gotCols, gotRows, wantCols, wantRows)
	}
}
