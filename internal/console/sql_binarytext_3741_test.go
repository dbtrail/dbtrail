package console

import (
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// #3741: a routed statement that turns a binary column into text is refused,
// an expensive one included, and one over a table with no such column is not.
func TestSQLBinaryTextRefusalFor(t *testing.T) {
	table := func(name string, binary, bit []string) views.BaselineTable {
		return views.BaselineTable{Schema: "shop", Table: name, Path: "/c/shop/" + name + ".parquet", SchemaKnown: true,
			Columns: []string{"id", "b", "bt"}, Binary: binary, Bit: bit}
	}
	in := views.Input{Baselines: []views.BaselineTable{table("bins", []string{"b", "bt"}, []string{"bt"}), table("words", nil, nil)}}
	only := func(name string) views.Input {
		out := in
		out.OnlyViews = sqlWantedViews(in, sqlsandbox.Refs{Tables: []sqlsandbox.TableRef{{Schema: "shop", Name: name}}})
		return out
	}
	ref := func(name string) []sqlsandbox.ColumnRef { return []sqlsandbox.ColumnRef{{Name: name}} }
	for _, c := range []struct {
		stmt, table string
		use         sqlsandbox.BinaryUse
		want        string
	}{
		{"SELECT CONCAT(b, 'x') FROM shop.bins", "bins", sqlsandbox.BinaryUse{Texted: ref("b")}, "the binary column b"},
		{"SELECT CONCAT(b, 'x') FROM shop.words", "words", sqlsandbox.BinaryUse{Texted: ref("b")}, ""},
		{"SELECT CONCAT(id, 'x') FROM shop.bins", "bins", sqlsandbox.BinaryUse{Texted: ref("id")}, ""},
		{"SELECT CONCAT(UNHEX(id), 'x') FROM shop.words", "words", sqlsandbox.BinaryUse{TextedBytes: true}, "the result of UNHEX"},
		{"SELECT HEX(bt) FROM shop.bins", "bins", sqlsandbox.BinaryUse{Hexed: ref("bt")}, "HEX takes the BIT column bt"},
		{"SELECT HEX(b) FROM shop.bins", "bins", sqlsandbox.BinaryUse{Hexed: ref("b")}, ""},
	} {
		refs, types := sqlsandbox.Refs{Binary: c.use}, readrouter.ShapeOf(c.stmt)
		for side, got := range map[string]string{
			"strict": sqlStrictRefusalFor(in, only(c.table), refs, c.stmt, types),
			"heavy":  sqlStrictHeavyRefusalFor(in, only(c.table), refs, c.stmt, types),
		} {
			if (got == "") != (c.want == "") || !strings.Contains(got, c.want) {
				t.Errorf("%s, %s: %q, want %q in it", c.stmt, side, got, c.want)
			}
		}
	}
}
