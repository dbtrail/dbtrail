package sqlsandbox

import (
	"context"
	"database/sql"
	"reflect"
	"testing"
)

// A "since" macro names its table, so the caller installs that table's views
// alone; any other table function still leaves the caller unsure.
func TestCollectRefs_since_3935(t *testing.T) {
	orders := TableRef{Schema: "shop", Name: "orders"}
	refs := parseForRefs(t, "SELECT count(*) FROM shop.orders_since('2026-01-01') o JOIN shop.items i ON i.id = o.id")
	if refs.Unsure || !reflect.DeepEqual(refs.Tables, []TableRef{{Schema: "shop", Name: "items"}, orders}) ||
		!reflect.DeepEqual(refs.Since, []SinceRef{{Table: orders, Moment: "2026-01-01"}}) {
		t.Fatalf("refs = %+v", refs)
	}
	refs = parseForRefs(t, "SELECT * FROM orders_since(now() - INTERVAL 30 DAY) WHERE id IN (SELECT id FROM shop.items)")
	if refs.Unsure || len(refs.Tables) != 2 || !reflect.DeepEqual(refs.Since, []SinceRef{{Table: TableRef{Name: "orders"}}}) {
		t.Fatalf("refs = %+v", refs)
	}
	if refs = parseForRefs(t, "SELECT * FROM range(3)"); !refs.Unsure || refs.Since != nil {
		t.Fatalf("refs = %+v", refs)
	}
}

// The worker lets a table function through by this ending alone, which is
// safe while DuckDB has none of its own that ends so.
func TestSinceSuffix_isNoneOfDuckDBs_3935(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM duckdb_functions() WHERE function_type IN ('table', 'table_macro') AND lower(function_name) LIKE '%\_since' ESCAPE '\'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("%d table functions of DuckDB end in %s (%v)", n, SinceSuffix, err)
	}
}

// A column read from a "since" call is the table's own, so it prints with the
// table's fractional seconds; one read under other names is nobody's.
func TestCollectRefs_sinceColumnsAreTheTables_3935(t *testing.T) {
	orders := TableRef{Schema: "shop", Name: "orders"}
	for _, sql := range []string{
		"SELECT max(created) FROM shop.orders_since('2026-01-01')",
		"SELECT o.created FROM shop.orders_since('2026-01-01') o",
		"SELECT orders_since.created FROM shop.orders_since('2026-01-01')",
	} {
		refs := parseForRefs(t, sql)
		if len(refs.Selected) != 1 || len(refs.Selected[0].Columns) != 1 ||
			!reflect.DeepEqual(refs.Selected[0].Columns[0].Tables, []TableRef{orders}) {
			t.Errorf("%s: %+v", sql, refs.Selected)
		}
	}
	if refs := parseForRefs(t, "SELECT * FROM shop.orders_since('2026-01-01')"); len(refs.Selected) != 1 ||
		refs.Selected[0].Star == nil || *refs.Selected[0].Star != orders {
		t.Errorf("star: %+v", refs.Selected)
	}
	for _, sql := range []string{"SELECT a FROM shop.orders_since('2026-01-01') o(a, b)", "SELECT range FROM range(3)"} {
		if refs := parseForRefs(t, sql); len(refs.Selected) != 1 || !refs.Selected[0].Unread {
			t.Errorf("%s: %+v", sql, refs.Selected)
		}
	}
}
