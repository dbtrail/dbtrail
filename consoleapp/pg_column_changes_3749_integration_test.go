//go:build integration

package consoleapp

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// pgCc3749Columns is the table every case of these tests starts from. The
// scenario's own rows give the first three columns.
const pgCc3749Columns = "id int PRIMARY KEY, status text, amount int, note varchar(10) DEFAULT 'n', price numeric(8,2) DEFAULT 1.50, small smallint DEFAULT 3"

// Columns dropped, renamed or widened on a PostgreSQL table after its copy
// was read, with writes after them (#3749): the scheduled update applies the
// change to the copy instead of refusing the table and reading the source
// again. The newest copy must be the source's, row for row and column for
// column, and must have been produced by an update, with no full read in its
// place.
func TestIntegrationPGColumnChangesApplied_3749(t *testing.T) {
	tbl := func(name string) pgQdTable { return pgQdTable{"public", name} }
	drop, rename, widen, toText, mix, twice := tbl("pgcc_drop"), tbl("pgcc_rename"), tbl("pgcc_widen"), tbl("pgcc_text"), tbl("pgcc_mix"), tbl("pgcc_twice")
	tables := []pgQdTable{drop, rename, widen, toText, mix, twice}
	columns := map[string]string{}
	for _, q := range tables {
		columns[q.name()] = pgCc3749Columns
	}
	run := pgQdScenario(t, tables, columns, []string{
		// A column dropped, with a change before it and one after.
		"UPDATE " + drop.sql() + " SET note = 'old' WHERE id = 1",
		"ALTER TABLE " + drop.sql() + " DROP COLUMN note",
		"UPDATE " + drop.sql() + " SET amount = 11 WHERE id = 2",
		// A column renamed: rows before it have the old name, after it the new.
		"UPDATE " + rename.sql() + " SET status = 'before' WHERE id = 1",
		"ALTER TABLE " + rename.sql() + " RENAME COLUMN status TO state",
		"INSERT INTO " + rename.sql() + " (id, state, amount) VALUES (3, 'c', 30)",
		"UPDATE " + rename.sql() + " SET state = 'after' WHERE id = 2",
		// Wider types: PostgreSQL rewrites the table for the integers.
		"UPDATE " + widen.sql() + " SET amount = 12 WHERE id = 1",
		"ALTER TABLE " + widen.sql() + " ALTER COLUMN amount TYPE bigint, ALTER COLUMN small TYPE int",
		"ALTER TABLE " + widen.sql() + " ALTER COLUMN note TYPE varchar(40)",
		"ALTER TABLE " + widen.sql() + " ALTER COLUMN price TYPE numeric(12,2)",
		"UPDATE " + widen.sql() + " SET amount = 5000000000, note = 'longer than ten characters', price = 1234567890.25, small = 70000 WHERE id = 2",
		// varchar to text and to varchar with no limit.
		"ALTER TABLE " + toText.sql() + " ALTER COLUMN note TYPE text",
		"UPDATE " + toText.sql() + " SET note = 'a text as long as it likes' WHERE id = 1",
		// The three together, a change between each.
		"ALTER TABLE " + mix.sql() + " DROP COLUMN price",
		"UPDATE " + mix.sql() + " SET amount = 13 WHERE id = 1",
		"ALTER TABLE " + mix.sql() + " RENAME COLUMN amount TO total",
		"DELETE FROM " + mix.sql() + " WHERE id = 2",
		"ALTER TABLE " + mix.sql() + " ALTER COLUMN small TYPE bigint",
		"INSERT INTO " + mix.sql() + " (id, status, total, note, small) VALUES (4, 'd', 40, 'x', 9000000000)",
		// Two columns dropped, one after the other, and a column renamed twice.
		"ALTER TABLE " + twice.sql() + " DROP COLUMN note",
		"UPDATE " + twice.sql() + " SET amount = 14 WHERE id = 1",
		"ALTER TABLE " + twice.sql() + " DROP COLUMN small",
		"ALTER TABLE " + twice.sql() + " RENAME COLUMN status TO s1",
		"ALTER TABLE " + twice.sql() + " RENAME COLUMN s1 TO s2",
		"UPDATE " + twice.sql() + " SET s2 = 'last' WHERE id = 2",
	}, true)

	if run.upd.State != "succeeded" || run.st.LastFallbackAt != "" || len(run.all) != 2 {
		t.Fatalf("the update did not publish the changed columns itself: snapshots %v\n%s", run.all, run.said())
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
			t.Fatalf("%s: the published shape has %d columns, the source %d (err %v)", q.name(), len(rel.Columns), len(wantCols), err)
		}
		for i, c := range rel.Columns {
			if c.Name != wantCols[i] {
				t.Errorf("%s: the published shape names column %d %s, the source %s", q.name(), i+1, c.Name, wantCols[i])
			}
		}
	}
	for _, said := range []string{"dropped note", "renamed status to state", "widened amount, note, price, small", "widened note", "dropped price; renamed amount to total; widened small", "dropped note, small; renamed status to s2"} {
		if !strings.Contains(run.logs, said) {
			t.Errorf("no log line says %q", said)
		}
	}
}

// Changes of columns that are not applied: the update refuses the table as
// before, saying why, and a full read takes its place.
func TestIntegrationPGColumnChangesRefused_3749(t *testing.T) {
	for _, tc := range []struct {
		name, why string
		alters    []string
	}{
		{"a type that prints values another way", "leaves every value's text as it was", []string{
			"ALTER TABLE %s ALTER COLUMN price TYPE numeric(12,4)",
			"UPDATE %s SET amount = 11 WHERE id = 1",
		}},
		{"no write after the ALTER", "is not placed inside the window", []string{
			"UPDATE %s SET amount = 11 WHERE id = 1",
			"ALTER TABLE %s DROP COLUMN note",
		}},
		{"a column dropped and added again", "", []string{
			"ALTER TABLE %s DROP COLUMN note",
			"ALTER TABLE %s ADD COLUMN note varchar(10)",
			"UPDATE %s SET amount = 11 WHERE id = 1",
		}},
		{"a widened key column", "is in the primary key", []string{
			"ALTER TABLE %s ALTER COLUMN id TYPE bigint",
			"UPDATE %s SET amount = 11 WHERE id = 1",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := pgQdTable{"public", "pgcc_refused"}
			alters := make([]string, len(tc.alters))
			for i, a := range tc.alters {
				alters[i] = strings.Replace(a, "%s", q.sql(), 1)
			}
			run := pgQdScenario(t, []pgQdTable{q}, map[string]string{q.name(): pgCc3749Columns}, alters, true)
			if run.upd.State != "failed" || len(run.upd.RefusedTables) != 1 || !strings.Contains(run.said(), tc.why) {
				t.Fatalf("the change was not refused for %q: %s", tc.why, run.said())
			}
			newest := filepath.Join(run.snapshots, run.all[len(run.all)-1])
			wantCols, wantRows := pgQdSourceRows(t, run.source, q)
			gotCols, same, gotRows := pgQdCopyRows(t, newest, q, wantCols)
			if !same || !reflect.DeepEqual(gotRows, wantRows) {
				t.Fatalf("after the full read the copy holds %v %v, the source %v %v", gotCols, gotRows, wantCols, wantRows)
			}
		})
	}
}
