package console

import (
	"slices"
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
	side := func(name string) sqlsandbox.ComparedSide {
		return sqlsandbox.ComparedSide{Columns: ref(name), Column: name}
	}
	compared := func(sides ...sqlsandbox.ComparedSide) sqlsandbox.BinaryUse {
		return sqlsandbox.BinaryUse{Compared: []sqlsandbox.Comparison{{Sides: sides}}}
	}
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
		// #3802: the BIT column compared with a string, with another column,
		// with itself, and a comparison of other columns.
		{"SELECT bt = 'a' FROM shop.bins", "bins", compared(side("bt"), sqlsandbox.ComparedSide{}), "the BIT column bt is compared"},
		{"SELECT bt = b FROM shop.bins", "bins", compared(side("bt"), side("b")), "the BIT column bt is compared"},
		{"SELECT bt = bt FROM shop.bins", "bins", compared(side("bt"), side("bt")), ""},
		{"SELECT b = id FROM shop.bins", "bins", compared(side("b"), side("id")), ""},
		{"SELECT bt = 'a' FROM shop.words", "words", compared(side("bt"), sqlsandbox.ComparedSide{}), ""},
		// #3816: the BIT column returned through a call, another column
		// returned so, and a sorted DISTINCT with a star.
		{"SELECT MAX(bt) FROM shop.bins", "bins", sqlsandbox.BinaryUse{Returned: ref("bt")}, "the value of the BIT column bt is returned"},
		{"SELECT MAX(b) FROM shop.bins", "bins", sqlsandbox.BinaryUse{Returned: ref("b")}, ""},
		{"SELECT MAX(bt) FROM shop.words", "words", sqlsandbox.BinaryUse{Returned: ref("bt")}, ""},
		{"SELECT DISTINCT * FROM shop.bins ORDER BY id", "bins", sqlsandbox.BinaryUse{ReturnedStar: true}, "the value of the BIT column bt is returned"},
		{"SELECT DISTINCT * FROM shop.words ORDER BY id", "words", sqlsandbox.BinaryUse{ReturnedStar: true}, ""},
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

// #3802: a BIT column is one column when no other column of the tables the
// statement reads has its name, in any case; none is when a table's column
// names are not known.
func TestSQLSingleBitColumns(t *testing.T) {
	table := func(name string, columns, bit []string) views.BaselineTable {
		return views.BaselineTable{Schema: "shop", Table: name, Path: "/c/shop/" + name + ".parquet", SchemaKnown: true,
			Columns: columns, Bit: bit}
	}
	for _, c := range []struct {
		tables []views.BaselineTable
		want   []string
	}{
		{[]views.BaselineTable{table("a", []string{"id", "bt", "flag"}, []string{"bt", "flag"})}, []string{"bt", "flag"}},
		{[]views.BaselineTable{table("a", []string{"id", "bt", "flag"}, []string{"bt", "flag"}),
			table("b", []string{"id", "Flag"}, []string{"Flag"}), table("c", []string{"BT"}, nil)}, nil},
		{[]views.BaselineTable{table("a", []string{"id", "bt"}, []string{"bt"}), table("b", []string{"id", "n"}, nil)}, []string{"bt"}},
		{[]views.BaselineTable{table("a", []string{"id", "bt"}, []string{"bt"}), table("b", nil, nil)}, nil},
	} {
		if got := sqlSingleBitColumns(views.Input{Baselines: c.tables}); !slices.Equal(got, c.want) {
			t.Errorf("%v: %q, want %q", c.tables, got, c.want)
		}
	}
}
