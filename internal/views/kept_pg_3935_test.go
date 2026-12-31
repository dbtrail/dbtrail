package views

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// A PostgreSQL table's kept rows are text, and its macro gives every column
// the type and the value its view does, over a file that stores its columns
// as text or typed, with and without a tail: the rows are the ones the view
// had when none was deleted.
func TestSinceMacro_postgres_3935(t *testing.T) {
	all := typedRows()
	live, gone := all[:5], append(all[5:], all[0]) // key 1 is back in the table
	for _, typed := range []bool{false, true} {
		for _, withTail := range []bool{false, true} {
			t.Run(fmt.Sprintf("typed %v tail %v", typed, withTail), func(t *testing.T) {
				var tail *TableTail
				if withTail {
					tail = &TableTail{Paths: []string{typedTail(t, all[2])}, PK: []string{"id", "k"}}
				}
				wantRoot := t.TempDir()
				whole := typedTable(t, writeTypedBase(t, wantRoot, typed, all))
				whole.Tail = tail
				db := execViews(t, pgPairGenerate(wantRoot, FollowNone, whole))
				wantShape := viewShape(t, db)
				want, err := viewRows(db)
				if err != nil {
					t.Fatal(err)
				}

				root := t.TempDir()
				tbl := typedTable(t, writeTypedBase(t, root, typed, live))
				tbl.Tail = tail
				writeKeptPG3935(t, root, gone)
				tables := []BaselineTable{tbl}
				if err := MarkKeptRows(context.Background(), tables, root, ""); err != nil {
					t.Fatal(err)
				}
				text := pgPairGenerate(root, FollowNone, tables[0])
				db = execViews(t, text)
				// The macro under the view's name, for the helpers above.
				for _, q := range []string{"CREATE TABLE r AS SELECT * FROM public.orders_since('2026-01-01')", "DROP VIEW public.orders", "CREATE VIEW public.orders AS SELECT * FROM r"} {
					if _, err := db.Exec(q); err != nil {
						t.Fatalf("%s: %v\n%s", q, err, text)
					}
				}
				if got := viewShape(t, db); !reflect.DeepEqual(got, wantShape) {
					t.Errorf("the macro's columns are %v, the view's %v", got, wantShape)
				}
				got, err := viewRows(db)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("the macro's rows\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
				}
			})
		}
	}
}

// writeKeptPG3935 writes rows as deleted on 2026-04-29.
func writeKeptPG3935(t *testing.T, root string, rows [][]string) {
	t.Helper()
	dir := baseline.KeptTableDir(root, "public", "orders")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, baseline.KeptPKFileName), []byte("id\nk\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var cols []baseline.Column
	for _, c := range typedColNames() {
		cols = append(cols, baseline.Column{Name: c, RawText: true})
	}
	cols, err := baseline.KeptColumns(cols)
	if err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(filepath.Join(dir, "2026-04-30T00-00-00Z"+baseline.KeptFileSuffix), cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	at := fmt.Sprint(time.Date(2026, 4, 29, 12, 0, 0, 0, time.UTC).Unix())
	for i, r := range rows {
		vals, nulls := splitNulls(r)
		if err := w.WriteRow(append(vals, pgdelta.KeyOf(r[:2]), at, fmt.Sprint(i)), append(nulls, false, false, false)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}
