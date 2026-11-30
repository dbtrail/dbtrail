package console

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3377: a statement the copy answers with no plan of the source's is let
// through only when every name it reads is a table of the copy and the
// source lets the forwarding account read each one.
func TestSQLSourceReadRefusal(t *testing.T) {
	named := []views.BaselineTable{{Schema: "shop", Table: "orders"}, {Schema: "shop", Table: "Lines"}}
	var asked []sqlsandbox.TableRef
	ok := func(_ context.Context, tables []sqlsandbox.TableRef) error { asked = tables; return nil }
	denied := func(context.Context, []sqlsandbox.TableRef) error { return errors.New("SELECT command denied") }
	cases := []struct {
		name    string
		refs    sqlsandbox.Refs
		named   []views.BaselineTable
		canRead func(context.Context, []sqlsandbox.TableRef) error
		want    string // a piece of the refusal, "" for none
	}{
		{"every table of the copy, readable", sqlsandbox.Refs{Tables: []sqlsandbox.TableRef{{Name: "orders"}, {Schema: "SHOP", Name: "lines"}}}, named, ok, ""},
		{"the source refuses one", sqlsandbox.Refs{Tables: []sqlsandbox.TableRef{{Name: "orders"}}}, named[:1], denied, "the source does not let it be read: SELECT command denied"},
		{"may read what it does not name", sqlsandbox.Refs{Tables: []sqlsandbox.TableRef{{Name: "orders"}}, Unsure: true}, named, ok, "may read what it does not name"},
		{"names no table", sqlsandbox.Refs{}, nil, ok, "may read what it does not name"},
		{"the events table", sqlsandbox.Refs{Tables: []sqlsandbox.TableRef{{Name: "orders"}, {Name: "events"}}}, named[:1], ok, "it reads events"},
		{"another schema's table of that name", sqlsandbox.Refs{Tables: []sqlsandbox.TableRef{{Schema: "other", Name: "orders"}}}, named[:1], ok, "it reads orders"},
		{"another catalog", sqlsandbox.Refs{Tables: []sqlsandbox.TableRef{{Catalog: "attached", Schema: "shop", Name: "orders"}}}, named[:1], ok, "it reads orders"},
		{"the default catalog", sqlsandbox.Refs{Tables: []sqlsandbox.TableRef{{Catalog: "memory", Schema: "shop", Name: "orders"}}}, named[:1], ok, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			asked = nil
			got := sqlSourceReadRefusal(t.Context(), c.refs, c.named, c.canRead)
			switch {
			case c.want == "" && got != "":
				t.Errorf("refused: %s", got)
			case c.want != "" && !strings.Contains(got, c.want):
				t.Errorf("refusal %q, want one with %q", got, c.want)
			}
			if c.want == "" && len(asked) != len(c.named) {
				t.Errorf("asked about %v, want every table read: %v", asked, c.named)
			}
		})
	}
}
