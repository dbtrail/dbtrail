package mongobaseline

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/dbtrail/dbtrail/internal/mongocolumns"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// Query runs one read-only statement on the copy. Each database is a schema and
// each collection a table of it (see Tables); schema is the one for names
// without it.
func (c *Copy) Query(ctx context.Context, r *sqlsandbox.Runner, schema, statement string, l sqlsandbox.Limits, sess sqlsandbox.Session) (sqlsandbox.Result, error) {
	var refused error
	res, err := r.Run(ctx, sqlsandbox.Job{
		CopyDirs: []string{c.dir},
		SQL:      statement,
		Schema:   schema,
		Limits:   l,
		Session:  sess,
		// The files under the views hold documents that were changed since.
		NoFileReaders: true,
		ViewsFor: func(refs sqlsandbox.Refs) (string, error) {
			var s string
			s, refused = c.views(refs, schema)
			return s, refused
		},
	})
	if refused != nil { // without the worker's words around it
		return res, refused
	}
	return res, err
}

// Table is a collection as SQL sees it, or a list of its documents.
type Table struct {
	Schema, Name string
	Columns      []TableColumn
	// Key are the columns that tell a row from the others.
	Key []string

	query, broken string
}

// TableColumn is a column a report can choose. The nested objects themselves are
// not among them: a statement can name them all the same.
type TableColumn struct {
	Name, Type string
	List       bool // a list, or a list of them: most report tools cannot read one
}

const (
	posColumn   = "_pos"
	valueColumn = "value"
)

// Tables are the tables that can be read now: one for each collection, with each
// field inside a nested object as a column too ("customer.city"), and one for
// each list of its documents ("orders.items"), with a row for each element. A tool
// that builds its own statements knows neither dots nor unnest.
func (c *Copy) Tables() []Table {
	var out []Table
	for _, t := range c.tables() {
		if t.broken == "" {
			out = append(out, t)
		}
	}
	return out
}

func (c *Copy) tables() []Table {
	keys := make([]string, 0, len(c.Collections))
	folded := map[string]int{}
	for k := range c.Collections {
		keys = append(keys, k)
		folded[strings.ToLower(k)]++
	}
	sort.Strings(keys)
	var out []Table
	for _, k := range keys {
		t := c.Collections[k]
		v := Table{Schema: t.DB, Name: t.Name, Key: []string{mongocolumns.KeyColumn}, broken: c.Unusable(t)}
		if v.broken != "" {
			v.broken = "the copy of " + k + " cannot be read: " + v.broken
		}
		if t.Base == "" && len(t.Changes) == 0 && v.broken == "" {
			v.broken = k + " has no documents in the copy: the collection was dropped, or has had none"
		}
		if folded[strings.ToLower(k)] > 1 {
			v.broken = "the copy of " + k + " cannot be read: SQL does not tell upper from lower case in a name, and there is another collection with this one"
		}
		var w viewColumns
		w.add(mongocolumns.KeyColumn, "VARCHAR", "d."+quoteName(mongocolumns.KeyColumn))
		w.reserve(t.Fields)
		w.reserve([]mongocolumns.Field{{Name: mongocolumns.RestColumn}})
		w.fields("", "d", t.Fields)
		w.hide(t.Fields, "d")
		w.add(mongocolumns.RestColumn, "VARCHAR", "d."+quoteName(mongocolumns.RestColumn))
		v.Columns, v.query = w.cols, "SELECT "+strings.Join(w.exprs, ", ")+" FROM ("+c.Select(t)+") AS d"
		out = append(out, v)
		for _, l := range w.lists {
			name := t.Name + "." + l.name
			if folded[strings.ToLower(t.DB+"."+name)] > 0 { // a collection has the name
				continue
			}
			folded[strings.ToLower(t.DB+"."+name)]++
			var e viewColumns
			e.add(mongocolumns.KeyColumn, "VARCHAR", "e."+quoteName(mongocolumns.KeyColumn))
			e.add(posColumn, "BIGINT", "e."+posColumn)
			if l.elem.Kind == mongocolumns.Struct {
				e.reserve(l.elem.Fields)
				e.fields("", "e."+valueColumn, l.elem.Fields)
				e.hide(l.elem.Fields, "e."+valueColumn)
			} else {
				e.add(valueColumn, l.elem.DDL(), "e."+valueColumn)
				e.cols[len(e.cols)-1].List = l.elem.Kind == mongocolumns.List
			}
			out = append(out, Table{Schema: t.DB, Name: name, Columns: e.cols, Key: []string{mongocolumns.KeyColumn, posColumn}, broken: v.broken,
				query: "SELECT " + strings.Join(e.exprs, ", ") + " FROM (SELECT d." + quoteName(mongocolumns.KeyColumn) +
					", generate_subscripts(" + l.expr + ", 1) AS " + posColumn + ", unnest(" + l.expr + ") AS " + valueColumn +
					" FROM (" + c.Select(t) + ") AS d) AS e"})
		}
	}
	return out
}

// viewColumns are the columns of a view, each name once whatever its case.
type viewColumns struct {
	cols  []TableColumn
	exprs []string
	lists []listField
	seen  map[string]bool // true: to be added, by the field that has the name
}

type listField struct {
	name, expr string
	elem       mongocolumns.Type
}

// reserve keeps the names of the fields that are not nested for themselves.
func (w *viewColumns) reserve(fields []mongocolumns.Field) {
	for _, f := range fields {
		if _, ok := w.seen[strings.ToLower(f.Name)]; !ok {
			w.seen[strings.ToLower(f.Name)] = true
		}
	}
}

func (w *viewColumns) add(name, typ, expr string) {
	if w.seen == nil {
		w.seen = map[string]bool{}
	}
	w.seen[strings.ToLower(name)] = false
	w.cols = append(w.cols, TableColumn{Name: name, Type: typ})
	w.exprs = append(w.exprs, expr+" AS "+quoteName(name))
}

func (w *viewColumns) fields(prefix, from string, fields []mongocolumns.Field) {
	for _, f := range fields {
		name, expr := prefix+f.Name, from+"."+quoteName(f.Name)
		if f.Type.Kind == mongocolumns.Struct {
			w.fields(name+".", expr, f.Type.Fields)
			continue
		}
		// A nested field gives way to one that has the whole name.
		if free, taken := w.seen[strings.ToLower(name)]; taken && !(free && prefix == "") {
			continue
		}
		w.add(name, f.Type.DDL(), expr)
		if f.Type.Kind == mongocolumns.List {
			w.cols[len(w.cols)-1].List = true
			w.lists = append(w.lists, listField{name, expr, *f.Type.Elem})
		}
	}
}

// hide adds the nested objects, for customer.city without quotes.
func (w *viewColumns) hide(fields []mongocolumns.Field, from string) {
	for _, f := range fields {
		if f.Type.Kind == mongocolumns.Struct && w.seen[strings.ToLower(f.Name)] {
			w.seen[strings.ToLower(f.Name)] = false
			w.exprs = append(w.exprs, from+"."+quoteName(f.Name)+" AS "+quoteName(f.Name))
		}
	}
}

// views is the script that makes the tables a statement names. One that cannot
// be read is an error when it is named, and is left out of a listing.
func (c *Copy) views(refs sqlsandbox.Refs, schema string) (string, error) {
	tables := c.tables()
	named, all := map[int]bool{}, refs.Unsure
	for _, ref := range refs.Tables {
		db, found := ref.Schema, false
		if db == "" {
			db = schema
		}
		for i, t := range tables {
			if strings.EqualFold(ref.Name, t.Name) && (db == "" || strings.EqualFold(db, t.Schema)) {
				named[i], found = true, true
			}
		}
		all = all || !found // information_schema, which lists them
	}
	var b strings.Builder
	var broken []error
	for i, t := range tables {
		switch {
		case t.broken != "":
			if named[i] {
				broken = append(broken, errors.New(t.broken))
			}
		case named[i] || all:
			fmt.Fprintf(&b, "CREATE SCHEMA IF NOT EXISTS %s;\nCREATE VIEW %s.%s AS %s;\n", quoteName(t.Schema), quoteName(t.Schema), quoteName(t.Name), t.query)
		}
	}
	return b.String(), errors.Join(broken...)
}
