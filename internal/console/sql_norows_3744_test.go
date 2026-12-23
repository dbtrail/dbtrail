package console

import (
	"database/sql"
	"net/http"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3744, the wiring: the views the console generates for a statement read a
// table whose one pair holds no row as the table's file alone, and read the
// pair beside it again once it holds one. The script is the one the worker
// would run, and it is run here for the count the issue is about.
func TestSQLAPI_pairWithoutRowsIsReadAsTheTableFileAlone(t *testing.T) {
	const union = "UNION ALL"
	f := newSQLFixture(t, &fakeSQLRunner{}, false)
	base := f.schemaDir + "/orders.parquet"
	cols, err := baseline.ParseSchemaText("CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n")
	if err != nil {
		t.Fatal(err)
	}
	pair := func(rows ...[2]string) {
		t.Helper()
		err := baseline.WriteTableDeltaPair(base, 0, cols, nil, nil, func(emit func([]string, []bool) error) error {
			for _, r := range rows {
				if err := emit([]string{r[0], r[1], r[0], baseline.TableDeltaOpUpsert}, []bool{false, false, false, false}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	count := func() (script string, n int) {
		t.Helper()
		if w := f.post(t, `{"sql":"SELECT COUNT(*) FROM shop.orders"}`); w.Code != http.StatusOK {
			t.Fatalf("code=%d body=%s", w.Code, w.Body.String())
		}
		script = f.runner.jobs[len(f.runner.jobs)-1].ViewsSQL
		ddb, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		defer ddb.Close()
		if _, err := ddb.Exec(script); err != nil {
			t.Fatalf("DuckDB rejected the views: %v\n%s", err, script)
		}
		if err := ddb.QueryRow(`SELECT COUNT(*) FROM shop.orders`).Scan(&n); err != nil {
			t.Fatalf("%v\n%s", err, script)
		}
		return script, n
	}

	// The base holds two rows. The empty pair a full snapshot leaves.
	pair()
	empty, n := count()
	if n != 2 {
		t.Errorf("an empty pair: count = %d, want 2", n)
	}
	// The same pair rewritten with one new row.
	pair([2]string{"3", "new"})
	one, n := count()
	if n != 3 {
		t.Errorf("a pair with one row: count = %d, want 3", n)
	}
	// The script holds other views; the table's is the only one that
	// differs between the two.
	if got, want := strings.Count(empty, union), strings.Count(one, union)-1; got != want {
		t.Errorf("the views over an empty pair hold %d unions, want %d (one fewer than over a pair with a row)\n%s", got, want, empty)
	}
}

// TestSameShape_ignoresTheNoRowsMark: the mark is about one copy's files, as
// DeltaNoDead is. Two copies of a table that differ in it alone have one
// shape, or a statement would not be answered from the copy before while the
// newest is being written.
func TestSameShape_ignoresTheNoRowsMark(t *testing.T) {
	a := views.BaselineTable{Schema: "shop", Table: "orders", SchemaKnown: true, Delta: true, DeltaNoDead: true, DeltaNoRows: true}
	b := views.BaselineTable{Schema: "shop", Table: "orders", SchemaKnown: true, Delta: true}
	if !sameShape(a, b) {
		t.Fatal("two copies that differ only in what their pairs hold are of two shapes")
	}
}
