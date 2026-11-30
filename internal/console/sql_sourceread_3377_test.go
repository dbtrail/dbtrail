package console

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3377: a statement the copy answers with no plan of the source's is let
// through only when every name it reads lands, as the copy resolves it, on
// a state view, and the source lets the forwarding account read the table
// behind each one. The copy here has the change history (events, in main),
// a captured table that is itself called events, and two tables whose names
// differ only in case (one read under its renamed view).
func TestSQLSourceReadRefusal(t *testing.T) {
	in := views.Input{
		ArchiveSources: []string{"/copy/archive/bintrail_id=0c0ffee0-0000-4000-8000-000000003377"},
		Baselines: []views.BaselineTable{
			{Schema: "shop", Table: "orders", Path: "/copy/s/shop/orders.parquet"},
			{Schema: "shop", Table: "Orders", Path: "/copy/s/shop/Orders.parquet"},
			{Schema: "shop", Table: "events", Path: "/copy/s/shop/events.parquet"},
			{Schema: "shop", Table: "secret", Path: "/copy/s/shop/secret.parquet"},
			{Schema: "crm", Table: "people", Path: "/copy/s/crm/people.parquet"},
		},
	}
	twin := ""
	for _, n := range in.ViewNames() {
		if n.Schema == "shop" && n.View != "orders" && strings.HasPrefix(strings.ToLower(n.View), "orders") {
			twin = n.View
		}
	}
	if twin == "" {
		t.Fatalf("no renamed twin for shop.Orders among %v", in.ViewNames())
	}
	if !in.RendersEventsView() {
		t.Fatal("the fixture renders no events view")
	}
	ref := func(parts ...string) sqlsandbox.TableRef {
		switch len(parts) {
		case 1:
			return sqlsandbox.TableRef{Name: parts[0]}
		case 2:
			return sqlsandbox.TableRef{Schema: parts[0], Name: parts[1]}
		}
		return sqlsandbox.TableRef{Catalog: parts[0], Schema: parts[1], Name: parts[2]}
	}
	refs := func(rs ...sqlsandbox.TableRef) sqlsandbox.Refs { return sqlsandbox.Refs{Tables: rs} }
	cases := []struct {
		name   string
		schema string // the connection's USE
		refs   sqlsandbox.Refs
		asked  []string // the tables the source is asked about, when let through
		want   string   // a piece of the refusal
	}{
		{"qualified", "", refs(ref("shop", "orders")), []string{"shop.orders"}, ""},
		{"qualified, another case", "", refs(ref("SHOP", "ORDERS")), []string{"shop.orders"}, ""},
		{"bare in the schema in use", "shop", refs(ref("orders"), ref("crm", "people")), []string{"shop.orders", "crm.people"}, ""},
		{"the schema in use, another case", "SHOP", refs(ref("secret")), []string{"shop.secret"}, ""},
		{"the renamed twin is the table behind it", "shop", refs(ref(twin)), []string{"shop.Orders"}, ""},
		{"the captured table events, qualified", "", refs(ref("shop", "events")), []string{"shop.events"}, ""},
		{"the captured table events, bare in its schema", "shop", refs(ref("events")), []string{"shop.events"}, ""},
		{"the default catalog", "", refs(ref("memory", "shop", "orders")), []string{"shop.orders"}, ""},
		// What lands elsewhere than the table checked.
		{"bare with no schema in use", "", refs(ref("orders")), nil, "it reads orders"},
		{"bare events with no schema in use: main.events, the history", "", refs(ref("events")), nil, "it reads events"},
		{"USE information_schema: bare events is main.events", "information_schema", refs(ref("events")), nil, "it reads events"},
		{"a schema the copy does not have", "nope", refs(ref("orders")), nil, "it reads orders"},
		{"a bare name the schema in use does not hold", "crm", refs(ref("orders")), nil, "it reads orders"},
		{"USE main: bare events is the history", "main", refs(ref("events")), nil, "it reads events"},
		{"main.events", "", refs(ref("main", "events")), nil, "it reads events"},
		{"memory.events (a catalog, then main)", "", refs(ref("memory", "events")), nil, "it reads events"},
		{"a DuckDB catalog view", "shop", refs(ref("duckdb_tables")), nil, "it reads duckdb_tables"},
		{"information_schema.tables", "", refs(ref("information_schema", "tables")), nil, "it reads tables"},
		{"another catalog", "", refs(ref("attached", "shop", "orders")), nil, "it reads orders"},
		{"one good, one not", "shop", refs(ref("orders"), ref("main", "events")), nil, "it reads events"},
		{"may read what it does not name", "shop", sqlsandbox.Refs{Tables: []sqlsandbox.TableRef{ref("orders")}, Unsure: true}, nil, "may read what it does not name"},
		{"names nothing", "shop", sqlsandbox.Refs{}, nil, "may read what it does not name"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var asked []string
			ok := func(_ context.Context, tables []sqlsandbox.TableRef) error {
				for _, tb := range tables {
					asked = append(asked, tb.Schema+"."+tb.Name)
				}
				return nil
			}
			got := sqlSourceReadRefusal(t.Context(), in, c.schema, c.refs, ok)
			if c.want == "" {
				slices.Sort(asked)
				want := slices.Clone(c.asked)
				slices.Sort(want)
				if got != "" || !slices.Equal(asked, want) {
					t.Errorf("refusal %q, asked %v; want none, asked %v", got, asked, want)
				}
				return
			}
			if !strings.Contains(got, c.want) || asked != nil {
				t.Errorf("refusal %q (asked %v), want one with %q and no table asked about", got, asked, c.want)
			}
		})
	}
	// A refusal of the source refuses the statement.
	denied := func(context.Context, []sqlsandbox.TableRef) error { return errors.New("SELECT command denied") }
	if got := sqlSourceReadRefusal(t.Context(), in, "", refs(ref("shop", "secret")), denied); !strings.Contains(got, "the source does not let it be read: SELECT command denied") {
		t.Errorf("a refused table: %q", got)
	}
}
