package pgshim

import (
	_ "embed"
	"fmt"
	"slices"
	"strings"
)

// The catalog statements of SQLAlchemy 2 (#3958), which its inspector writes
// with its own expression language: one long SELECT per question ("the
// columns of these tables", "their primary keys"), over every table asked
// about at once, with the conditions that choose the tables on the outer
// WHERE. pandas (read_sql_table, to_sql), Alembic and whatever else reflects
// a table through it send the same ones.
//
// The forms are the ones captured (catalog_sqlalchemy2.sql). A statement is
// one of them when, its values and the conditions of its outer WHERE taken
// out, the rest is the form's text; the conditions are then read one by one,
// and one that is not known refuses the statement. The answers are those of
// catalog.go: the copy's tables, their columns and their primary keys, and
// no index, constraint, comment, domain or enumerated type beside them.

//go:embed catalog_sqlalchemy2.sql
var saStatements string

// saSelects are the captured forms by their text without values and
// conditions (saRead.form).
var saSelects = map[string]*saSelect{}

// saSelect is one captured form.
type saSelect struct {
	st *catalogStmt
	// slots are the values of the form's own text, in order, nil for one
	// that varies.
	slots [][]string
}

// saRow is one row of an answer, by column name.
type saRow map[string]any

// saKinds are what answers each kind of form of catalog_sqlalchemy2.sql.
var saKinds = map[string]func(v *catalogView, q saRead) ([]saRow, *pgErr){
	"schemas":          saSchemas,
	"tables":           saTables,
	"columns":          saColumns,
	"constraints":      saConstraints,
	"access method":    saAccessMethod,
	"indexes":          saNone,
	"operator classes": saNone,
	"types":            saNone,
}

var saColumnTypes = map[string]uint32{
	"oid": oidOID, "name": oidName, "text": oidText, "bool": oidBool, "char": oidChar, "json": oidJSON, "int2": oidInt2,
	"int2vector": oidInt4Vector, "text[]": oidTextArray, "name[]": oidNameArray, "bool[]": 1000, "int8[]": 1016,
}

func init() {
	for i, block := range strings.Split(saStatements, "\n====\n") {
		if i == 0 {
			continue // the file's header
		}
		head, text, _ := strings.Cut(strings.TrimPrefix(block, "-- "), "\n")
		parts := strings.Split(head, "; ")
		answer := saKinds[parts[0]]
		if answer == nil || len(parts) != 3 {
			panic("catalog_sqlalchemy2.sql: " + head)
		}
		q := readSA(catalogCanon(text))
		st := &catalogStmt{name: "SQLAlchemy 2 " + parts[0], text: text}
		for _, c := range strings.Fields(parts[2]) {
			name, typ, _ := strings.Cut(c, ":")
			oid, ok := saColumnTypes[typ]
			if !ok {
				panic("catalog_sqlalchemy2.sql: " + c)
			}
			st.cols = append(st.cols, catCol{name, oid})
		}
		st.rows = func(v *catalogView, m []string) ([][]any, *pgErr) {
			rows, perr := answer(v, readSA(m[0]))
			if perr != nil {
				return nil, perr
			}
			out := make([][]any, len(rows))
			for i, r := range rows {
				for _, c := range st.cols {
					out[i] = append(out[i], r[c.name])
				}
			}
			return out, nil
		}
		slots := q.slots[:q.condFrom:q.condFrom]
		slots = append(slots, q.slots[q.condTo:]...)
		for i := range slots {
			if q.varies(i) {
				slots[i] = nil
			}
		}
		saSelects[q.form] = &saSelect{st: st, slots: slots}
	}
}

// matchSQLAlchemy2 finds the captured form a statement in canonical form is,
// and hands its text to what answers it.
func matchSQLAlchemy2(canon string) (*catalogStmt, []string) {
	if !strings.HasPrefix(canon, "select pg_catalog.pg_") && !strings.HasPrefix(canon, "select attr.conrelid") {
		return nil, nil
	}
	q := readSA(canon)
	sel := saSelects[q.form]
	if sel == nil {
		return nil, nil
	}
	own := append(q.slots[:q.condFrom:q.condFrom], q.slots[q.condTo:]...)
	for i, want := range sel.slots {
		// A Describe reads the statement before its values are bound, with
		// probeArgument in the place of each.
		same := func(got, want string) bool { return got == want || got == unquote(probeArgument) }
		if want != nil && !slices.EqualFunc(own[i], want, same) {
			return nil, nil
		}
	}
	return sel.st, []string{canon}
}

// saRead is a statement with its values taken out.
type saRead struct {
	// form is the statement's text with a ? for each value, or list of
	// values, and without the conditions of its outer WHERE.
	form string
	// slots are what each ? stood for.
	slots [][]string
	// conds are the conditions of the outer WHERE, with a ? for each value;
	// their values are slots[condFrom:condTo].
	conds            string
	condFrom, condTo int
}

// varies says whether the i-th value of the form's own text is one that
// changes from one statement to the next: the tables' OIDs, and which
// constraints are asked for.
func (q saRead) varies(i int) bool {
	at := 0
	for ; i >= 0; i-- {
		at += strings.IndexByte(q.form[at:], '?') + 1
	}
	before := q.form[:at-1]
	return strings.HasSuffix(before, "conrelid in (") || strings.HasSuffix(before, "indrelid in (") ||
		strings.HasPrefix(q.form, "select attr.conrelid") && strings.HasSuffix(before, "contype = ")
}

// readSA reads a statement in canonical form (catalogCanon). Blanks beside a
// bracket and the type a driver writes after a parameter ('x'::VARCHAR, and
// ::VARCHAR(64) COLLATE "C" before SQLAlchemy 2.0.12) are not part of the
// form; the captured texts lose theirs alike.
func readSA(canon string) saRead {
	var q saRead
	var b strings.Builder
	depth, where, tail := 0, -1, -1
	last := func(s string) bool { return strings.HasSuffix(b.String(), s) }
	value := func(x string) {
		// A list is one value: IN (1, 2, 3), ARRAY['r', 'p'].
		if last("in (?,") || last("array[?,") {
			s := b.String()
			b.Reset()
			b.WriteString(s[:len(s)-1])
			q.slots[len(q.slots)-1] = append(q.slots[len(q.slots)-1], x)
			return
		}
		b.WriteByte('?')
		q.slots = append(q.slots, []string{x})
	}
	word := func(c byte) bool {
		return c == '_' || c == '.' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 0x80
	}
	for i := 0; i < len(canon); {
		c := canon[i]
		switch {
		case c == '\'' || c == '"':
			j := i + 1
			for j < len(canon) {
				if canon[j] == c {
					if j+1 < len(canon) && canon[j+1] == c {
						j += 2
						continue
					}
					break
				}
				j++
			}
			j = min(j+1, len(canon))
			if c == '\'' {
				value(unquote(canon[i:j]))
			} else {
				b.WriteString(canon[i:j])
			}
			i = j
		case c == ':' && strings.HasPrefix(canon[i:], "::"):
			j := i + 2
			for j < len(canon) && word(canon[j]) {
				j++
			}
			if k := strings.IndexByte(canon[j:], ')'); j < len(canon) && canon[j] == '(' && k > 0 {
				j += k + 1
			}
			j += len(canon[j:]) - len(strings.TrimPrefix(canon[j:], ` collate "C"`))
			if last(" ") {
				s := b.String()
				b.Reset()
				b.WriteString(s[:len(s)-1])
			}
			i = j
		case c == ' ':
			next := byte(' ')
			if i+1 < len(canon) {
				next = canon[i+1]
			}
			if !last(" ") && !last("[") && !last("(") && !last(",") && next != ']' && next != ')' && next != ',' {
				if depth == 0 && where < 0 && strings.HasPrefix(canon[i:], " where ") {
					where, q.condFrom = b.Len(), len(q.slots)
				}
				if depth == 0 && tail < 0 && (strings.HasPrefix(canon[i:], " order by ") || strings.HasPrefix(canon[i:], " group by ")) {
					tail, q.condTo = b.Len(), len(q.slots)
				}
				b.WriteByte(' ')
			}
			i++
		case word(c):
			j := i
			for j < len(canon) && word(canon[j]) {
				j++
			}
			w := canon[i:j]
			if w == "true" || w == "false" || strings.Trim(w, "0123456789") == "" {
				value(w)
			} else {
				b.WriteString(w)
			}
			i = j
		default:
			switch c {
			case '(', '[':
				depth++
			case ')', ']':
				depth--
			}
			b.WriteByte(c)
			i++
		}
	}
	text := b.String()
	if tail < 0 {
		tail, q.condTo = len(text), len(q.slots)
	}
	if where < 0 || where > tail {
		where, q.condFrom = tail, q.condTo
	}
	q.form = text[:where] + text[tail:]
	q.conds = strings.TrimPrefix(text[where:tail], " where ")
	return q
}

// saFilter is what the conditions of a statement keep.
type saFilter struct {
	relFilter
	// none: only temporary tables, which the copy has none of.
	none   bool
	in     map[string]bool // the tables' names, nil for any
	schema *string
}

func (f saFilter) keep(v *catalogView, r *catalogRel) bool {
	return !f.none && f.relFilter.keep(v, r) && (f.in == nil || f.in[r.name]) && (f.schema == nil || *f.schema == r.schema)
}

// filter reads the conditions of a statement's outer WHERE.
func (q saRead) filter() (saFilter, *pgErr) {
	var f saFilter
	slots := q.slots[q.condFrom:q.condTo]
	if q.conds == "" {
		return f, nil
	}
	for _, c := range splitAnd(q.conds) {
		var vals []string
		if strings.Contains(c, "?") {
			vals, slots = slots[0], slots[1:]
		}
		switch c {
		case "pg_catalog.pg_table_is_visible(pg_catalog.pg_class.oid)":
			f.visibleOnly = true
		case "pg_catalog.pg_class.relkind = any (array[?])", "pg_catalog.pg_class.relkind = ?":
			f.kinds = map[byte]bool{}
			for _, k := range vals {
				if len(k) == 1 {
					f.kinds[k[0]] = true
				}
			}
		case "pg_catalog.pg_class.relpersistence != ?", "pg_catalog.pg_class.relpersistence = ?":
			if vals[0] != "t" {
				return f, catalogRefusal
			}
			f.none = !strings.Contains(c, "!")
		case "pg_catalog.pg_class.relname = ?", "pg_catalog.pg_class.relname in (?)":
			f.in = map[string]bool{}
			for _, n := range vals {
				f.in[n] = true
			}
		case "pg_catalog.pg_namespace.nspname = ?":
			f.schema = &vals[0]
		case "pg_catalog.pg_namespace.nspname != ?":
			if vals[0] != "pg_catalog" {
				return f, catalogRefusal
			}
		default:
			return f, catalogRefusal
		}
	}
	return f, nil
}

func saSchemas(v *catalogView, q saRead) ([]saRow, *pgErr) {
	// Every schema whose name does not begin with pg_, written two ways.
	switch got := fmt.Sprint(q.conds, q.slots); got {
	case "pg_catalog.pg_namespace.nspname not like ?[[pg_%]]", "(pg_catalog.pg_namespace.nspname not like ? || ? escape ?)[[pg/_] [%] [/]]":
	default:
		return nil, catalogRefusal
	}
	var out []saRow
	for _, sc := range v.schemas {
		out = append(out, saRow{"nspname": sc})
	}
	return out, nil
}

// saTables answers the statements that return one row for each table: its
// name or OID, and what it has besides, which on the copy is nothing (a
// comment, a foreign key, a check, a storage option).
func saTables(v *catalogView, q saRead) ([]saRow, *pgErr) {
	f, perr := q.filter()
	if perr != nil {
		return nil, perr
	}
	var out []saRow
	for i := range v.rels {
		if r := &v.rels[i]; f.keep(v, r) {
			out = append(out, saRow{
				"oid": r.oid, "relname": r.name,
				"description": nil,                                // the table's comment, or a constraint's
				"conname":     nil, "anon_1": nil, "nspname": nil, // the constraint, its definition, the table it points to
				"reloptions": nil, "relhasoids": nil, "access_method_name": nil, "tablespace_name": nil, "parent_table_names": nil, "pg_get_viewdef_1": nil,
			})
		}
	}
	return out, nil
}

func saColumns(v *catalogView, q saRead) ([]saRow, *pgErr) {
	f, perr := q.filter()
	if perr != nil {
		return nil, perr
	}
	var out []saRow
	for i := range v.rels {
		r := &v.rels[i]
		if r.kind != 'r' || !f.keep(v, r) {
			continue
		}
		for _, c := range r.table.Columns {
			t, info, _ := typeOf(c)
			out = append(out, saRow{"name": c.Name, "format_type": formatType(t, info), "default": nullIfEmpty(c.Default), "not_null": c.NotNull,
				"table_name": r.name, "comment": nil, "generated": "", "identity_options": nil, "collation": nil})
		}
	}
	return out, nil
}

// saConstraints answers the primary keys, or the unique constraints, of the
// tables whose OIDs the statement lists: the copy records the first and has
// none of the second.
func saConstraints(v *catalogView, q saRead) ([]saRow, *pgErr) {
	var kind string
	var oids []string
	for i, vals := range q.slots {
		if !q.varies(i) {
			continue
		}
		if len(vals) == 1 && (vals[0] == "p" || vals[0] == "u") {
			kind = vals[0]
			continue
		}
		// The list is written twice, the same.
		if oids != nil && strings.Join(oids, ",") != strings.Join(vals, ",") {
			return nil, catalogRefusal
		}
		oids = vals
	}
	switch kind {
	case "p":
	case "u":
		return nil, nil
	default:
		return nil, catalogRefusal
	}
	var out []saRow
	for _, oid := range oids {
		r := v.relByOID(oid)
		if r == nil || r.kind != 'r' || len(r.table.PrimaryKey) == 0 {
			continue
		}
		out = append(out, saRow{"conrelid": r.oid, "cols": arrayText(r.table.PrimaryKey), "conname": pkeyName(r.table), "description": nil, "extra": nil,
			"indnkeyatts": len(r.table.PrimaryKey), "indnullsnotdistinct": false})
	}
	return out, nil
}

// saAccessMethod answers the OID of the index method btree, asked for to
// tell the indexes that use another.
func saAccessMethod(_ *catalogView, q saRead) ([]saRow, *pgErr) {
	if q.conds != "pg_catalog.pg_am.amname = ?" || len(q.slots) != 1 {
		return nil, catalogRefusal
	}
	var out []saRow
	for _, n := range q.slots[0] {
		if n == "btree" {
			out = append(out, saRow{"oid": uint32(403), "amname": n})
		}
	}
	return out, nil
}

// saNone answers with no row what the copy has none of: an index besides
// the primary keys' (the statement leaves those out), an operator class that
// is not its type's default, a domain or an enumerated type.
func saNone(*catalogView, saRead) ([]saRow, *pgErr) { return nil, nil }

// arrayText is an array of names as PostgreSQL writes it as text.
func arrayText(elems []string) string {
	out := make([]string, len(elems))
	for i, e := range elems {
		out[i] = `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(e) + `"`
	}
	return "{" + strings.Join(out, ",") + "}"
}
