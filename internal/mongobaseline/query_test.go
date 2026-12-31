package mongobaseline

import (
	"slices"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/mongocolumns"
)

func TestTables(t *testing.T) {
	str := mongocolumns.Type{Kind: mongocolumns.String}
	obj := func(f ...mongocolumns.Field) mongocolumns.Type {
		return mongocolumns.Type{Kind: mongocolumns.Struct, Fields: f}
	}
	list := func(e mongocolumns.Type) mongocolumns.Type {
		return mongocolumns.Type{Kind: mongocolumns.List, Elem: &e}
	}
	c := &Copy{Collections: map[string]*Collection{
		"s.a": {DB: "s", Name: "a", Base: "s/a.parquet", Fields: []mongocolumns.Field{
			{Name: "who", Type: obj(mongocolumns.Field{Name: "City", Type: str}, mongocolumns.Field{Name: "tags", Type: list(str)})},
			{Name: "who.city", Type: str}, // has the name of the nested one
			{Name: "l", Type: list(obj(mongocolumns.Field{Name: "_pos", Type: str}, mongocolumns.Field{Name: "x", Type: obj(mongocolumns.Field{Name: "y", Type: str})}))},
			{Name: "taken", Type: list(str)},
		}},
		"s.a.taken": {DB: "s", Name: "a.taken", Base: "s/a.taken.parquet"},
		"s.gone":    {DB: "s", Name: "gone", Stale: "x"},
	}}
	var got []string
	for _, v := range c.Tables() {
		var cols []string
		for _, col := range v.Columns {
			cols = append(cols, col.Name)
		}
		got = append(got, v.Name+": "+strings.Join(cols, " "))
	}
	want := []string{
		"a: _pk who.tags who.city l taken _rest",
		"a.who.tags: _pk _pos value",
		"a.l: _pk _pos x.y",
		"a.taken: _pk _rest",
	}
	if !slices.Equal(got, want) {
		t.Errorf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
