package views

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// keptFixture3935 writes the kept rows of shop.orders under root: key 1
// (in the table again), key 3 deleted at noon and key 4 deleted the day
// before, all on 2026-04-29/30 UTC.
func keptFixture3935(t *testing.T, db *sql.DB, root string) {
	t.Helper()
	dir := baseline.KeptTableDir(root, "shop", "orders")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, baseline.KeptPKFileName), []byte("id\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	noon := time.Date(2026, 4, 30, 12, 0, 0, 0, time.UTC).Unix()
	dayBefore := time.Date(2026, 4, 29, 12, 0, 0, 0, time.UTC).Unix()
	q := fmt.Sprintf(`COPY (SELECT * FROM (VALUES
		(1::INTEGER, 'old', '1', %d::BIGINT, 1::BIGINT),
		(3::INTEGER, 'gone', '3', %d::BIGINT, 2::BIGINT),
		(4::INTEGER, 'long gone', '4', %d::BIGINT, 3::BIGINT)
	) AS t(id, status, %s, %s, %s)) TO '%s' (FORMAT parquet)`,
		noon, noon, dayBefore, baseline.KeptPKColumn, baseline.KeptDeletedAtColumn, baseline.KeptSeqColumn,
		filepath.Join(dir, "2026-04-30T13-00-00Z"+baseline.KeptFileSuffix))
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("write the kept rows fixture: %v", err)
	}
}

func sinceInput3935(t *testing.T, db *sql.DB) (Input, string) {
	t.Helper()
	root := t.TempDir()
	path := writeFixtureBaseline(t, root)
	keptFixture3935(t, db, root)
	in := Input{
		GeneratedAt:      time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC),
		Version:          "test",
		BaselineSource:   root,
		BaselineSnapshot: time.Date(2026, 4, 30, 3, 0, 0, 0, time.UTC),
		Baselines:        []BaselineTable{{Schema: "shop", Table: "orders", Path: path}},
	}
	if err := MarkKeptRows(context.Background(), in.Baselines, root, ""); err != nil {
		t.Fatal(err)
	}
	return in, root
}

func sinceRows3935(t *testing.T, db *sql.DB, since string) []string {
	t.Helper()
	rows, err := db.Query(fmt.Sprintf(`SELECT id, status FROM shop.orders_since('%s') ORDER BY id`, since))
	if err != nil {
		t.Fatalf("orders_since(%s): %v", since, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id int
		var status string
		if err := rows.Scan(&id, &status); err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%d:%s", id, status))
	}
	return out
}

// The macro is the table plus the rows deleted after the moment, one row per
// key, and the table's own row wins for a key that is in it now.
func TestSinceMacro_tablePlusRowsDeletedSince_3935(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	in, _ := sinceInput3935(t, db)
	if in.Baselines[0].KeptGlob == "" || strings.Join(in.Baselines[0].KeptPK, ",") != "id" {
		t.Fatalf("MarkKeptRows did not mark the table: %+v", in.Baselines[0])
	}
	text := Generate(in)
	if _, err := db.Exec(text); err != nil {
		t.Fatalf("DuckDB rejected the generated views:\n%v\n\n%s", err, text)
	}
	for _, c := range []struct{ since, want string }{
		{"2026-04-29 00:00:00+00", "1:new 2:paid 3:gone 4:long gone"},
		{"2026-04-30 00:00:00+00", "1:new 2:paid 3:gone"},
		{"2026-04-30 12:00:00+00", "1:new 2:paid"}, // deleted AT the moment is not "after" it
		{"2026-05-01 00:00:00+00", "1:new 2:paid"},
	} {
		if got := strings.Join(sinceRows3935(t, db, c.since), " "); got != c.want {
			t.Errorf("since %s: %s, want %s", c.since, got, c.want)
		}
	}
	// The macro's columns are the view's: nothing of the store's own.
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM (DESCRIBE SELECT * FROM shop.orders_since('2026-04-29'))
		WHERE column_name LIKE 'bintrail%'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("the macro shows %d of the store's columns (%v)", n, err)
	}
}

// A table with no kept rows gets no macro, and the file says nothing of it.
func TestSinceMacro_noneWithoutKeptRows_3935(t *testing.T) {
	root := t.TempDir()
	in := Input{
		GeneratedAt: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC), Version: "test",
		BaselineSource: root, BaselineSnapshot: time.Date(2026, 4, 30, 3, 0, 0, 0, time.UTC),
		Baselines: []BaselineTable{{Schema: "shop", Table: "orders", Path: writeFixtureBaseline(t, root)}},
	}
	if err := MarkKeptRows(context.Background(), in.Baselines, root, ""); err != nil {
		t.Fatal(err)
	}
	if text := Generate(in); strings.Contains(text, SinceMacroSuffix+"(") || strings.Contains(text, "MACRO") {
		t.Fatalf("a macro was written for a table with no kept rows:\n%s", text)
	}
}

// A hidden column is hidden in the kept rows too, and a hidden key column
// means no macro (the rows are matched by key), said in the file.
func TestSinceMacro_hiddenColumns_3935(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	in, _ := sinceInput3935(t, db)
	in.Baselines[0].HiddenColumns = []string{"status"}
	text := Generate(in)
	if _, err := db.Exec(text); err != nil {
		t.Fatalf("DuckDB rejected the generated views:\n%v\n\n%s", err, text)
	}
	rows, err := db.Query(`DESCRIBE SELECT * FROM shop.orders_since('2026-04-29')`)
	if err != nil {
		t.Fatal(err)
	}
	var cols []string
	for rows.Next() {
		var name string
		var rest [5]any
		if err := rows.Scan(&name, &rest[0], &rest[1], &rest[2], &rest[3], &rest[4]); err != nil {
			t.Fatal(err)
		}
		cols = append(cols, name)
	}
	rows.Close()
	if strings.Join(cols, ",") != "id" {
		t.Fatalf("columns with status hidden: %v, want only id", cols)
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM shop.orders_since('2026-04-29')`).Scan(&n); err != nil || n != 4 {
		t.Fatalf("rows = %d, %v; want 4", n, err)
	}

	in.Baselines[0].HiddenColumns = []string{"ID"}
	text = Generate(in)
	if strings.Contains(text, "CREATE OR REPLACE MACRO") || !strings.Contains(text, "orders_since: not defined") {
		t.Fatalf("a hidden key column must leave a note and no macro:\n%s", text)
	}
}

// A column added to the table after its last DELETE is in no kept row: those
// rows have NULL there, whether or not the column needs a cast.
func TestSinceMacro_columnAddedAfterTheDelete_3935(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	root := t.TempDir()
	keptFixture3935(t, db, root)
	path := filepath.Join(root, "orders.parquet")
	if _, err := db.Exec(`COPY (SELECT 2 AS id, 'paid' AS status, '1.50' AS fee, 'x' AS note) TO '` + path + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	in := Input{
		GeneratedAt: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC), Version: "test",
		BaselineSource: root, BaselineSnapshot: time.Date(2026, 4, 30, 3, 0, 0, 0, time.UTC),
		Baselines: []BaselineTable{{Schema: "shop", Table: "orders", Path: path, SchemaKnown: true,
			Columns: []string{"id", "status", "fee", "note"}, Decimals: []DecimalColumn{{Name: "fee", Precision: 10, Scale: 2}}}},
	}
	if err := MarkKeptFiles(context.Background(), in.Baselines, root); err != nil {
		t.Fatal(err)
	}
	text := Generate(in)
	if _, err := db.Exec(text); err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	var got string
	if err := db.QueryRow(`SELECT string_agg(concat_ws(':', id, coalesce(fee::VARCHAR, 'null'), coalesce(note, 'null')), ' ' ORDER BY id)
		FROM shop.orders_since('2026-04-30 00:00:00+00')`).Scan(&got); err != nil {
		t.Fatalf("%v\n%s", err, text)
	}
	if got != "1:null:null 2:1.50:x 3:null:null" {
		t.Fatalf("got %q", got)
	}
}

// Over a tail (fresh mode) the macro reads what changed after the snapshot
// and applies no delete of it: the deleted row shows as the snapshot has it,
// since it is among no kept rows yet.
func TestSinceMacro_overATail_3935(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	in, _ := sinceInput3935(t, db)
	seg := filepath.Join(t.TempDir(), "1-shop.orders.parquet")
	if _, err := db.Exec(fmt.Sprintf(`COPY (SELECT id::INTEGER AS id, status, id::VARCHAR AS "%s", op AS "%s" FROM (VALUES
		(1, 'changed', 'u'), (2, NULL, 'd'), (4, 'back', 'u'), (5, 'fresh', 'u'), (6, NULL, 'd')) v(id, status, op)) TO '%s' (FORMAT parquet)`,
		baseline.TableDeltaPKColumn, baseline.TableDeltaOpColumn, seg)); err != nil {
		t.Fatal(err)
	}
	in.Baselines[0].Tail = &TableTail{Paths: []string{seg}, PK: []string{"id"}}
	run := func(want string) {
		t.Helper()
		text := Generate(in)
		if _, err := db.Exec(text); err != nil {
			t.Fatalf("DuckDB rejected the generated views:\n%v\n\n%s", err, text)
		}
		if got := strings.Join(sinceRows3935(t, db, "2026-04-29 00:00:00+00"), " "); got != want {
			t.Errorf("got %s, want %s\n%s", got, want, text)
		}
	}
	run("1:changed 2:paid 3:gone 4:back 5:fresh")
	in.Baselines[0].KeptGlob, in.Baselines[0].KeptPK, in.Baselines[0].KeptColumns, in.Baselines[0].KeptNone = "", nil, nil, true
	run("1:changed 2:paid 4:back 5:fresh")
}
