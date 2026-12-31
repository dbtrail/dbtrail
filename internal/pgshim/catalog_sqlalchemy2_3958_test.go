package pgshim

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
)

// The statements SQLAlchemy 2 sends (testdata/catalog_3958.sql): each is
// recognized, with its values and as a Describe reads it before they are
// bound, and answered with one value for each of its columns.

func capturedSQLAlchemy2(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile("testdata/catalog_3958.sql")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for i, block := range strings.Split(string(b), "\n====\n") {
		if _, q, ok := strings.Cut(block, "\n"); ok && i > 0 {
			out = append(out, q)
		}
	}
	if len(out) < 40 {
		t.Fatalf("only %d captured statements", len(out))
	}
	return out
}

func TestSQLAlchemy2_everyCapturedStatementIsAnswered(t *testing.T) {
	param := regexp.MustCompile(`(?:'[^']*'|\b\d+) ::`)
	v := testCatalogView()
	params := 0
	for _, q := range capturedSQLAlchemy2(t) {
		st, m := matchCatalog(catalogCanon(q))
		if st == nil {
			t.Errorf("not recognized:\n%s", catalogCanon(q))
			continue
		}
		rows, perr := st.rows(v, m)
		if perr != nil {
			t.Errorf("%s refused: %s\n%s", st.name, perr.msg, catalogCanon(q))
		}
		for _, r := range rows {
			if len(r) != len(st.cols) {
				t.Errorf("%s: %d values for %d columns", st.name, len(r), len(st.cols))
			}
		}
		if probe := param.ReplaceAllString(q, probeArgument+" ::"); probe != q {
			params++
			if d, _ := matchCatalog(catalogCanon(probe)); d != st {
				t.Errorf("%s: another answer to its Describe:\n%s", st.name, catalogCanon(probe))
			}
		}
	}
	if params < 20 {
		t.Errorf("only %d statements with parameters", params)
	}
}

// saAnswer is what the first form of a kind that has this column answers,
// with the outer WHERE and the values given.
func saAnswer(t *testing.T, text string) string {
	t.Helper()
	st, m := matchCatalog(catalogCanon(text))
	if st == nil {
		return "not recognized"
	}
	rows, perr := st.rows(testCatalogView(), m)
	if perr != nil {
		return "refused"
	}
	return fmt.Sprint(rows)
}

func saForm(t *testing.T, release, kind string) string {
	t.Helper()
	for _, block := range strings.Split(saStatements, "\n====\n") {
		head, text, _ := strings.Cut(block, "\n")
		if strings.HasPrefix(head, "-- "+kind) && strings.Contains(head, release) {
			return text
		}
	}
	t.Fatalf("no %s of %s", kind, release)
	return ""
}

func TestSQLAlchemy2_answers(t *testing.T) {
	const names = `SELECT pg_catalog.pg_class.relname FROM pg_catalog.pg_class JOIN pg_catalog.pg_namespace ON pg_catalog.pg_namespace.oid = pg_catalog.pg_class.relnamespace WHERE `
	const tables = names + `pg_catalog.pg_class.relkind = ANY (ARRAY['r', 'p']) AND `
	const visible = `pg_catalog.pg_table_is_visible(pg_catalog.pg_class.oid) AND pg_catalog.pg_namespace.nspname != 'pg_catalog'`
	cols := saForm(t, "to 2.1.10", "columns")
	cols = cols[:strings.LastIndex(cols, " WHERE ")] + ` WHERE pg_catalog.pg_class.relkind = ANY (ARRAY['r', 'p']) AND pg_catalog.pg_namespace.nspname = 'sales' ORDER BY pg_catalog.pg_class.relname, pg_catalog.pg_attribute.attnum`
	keys := saForm(t, "to 2.1.10", "constraints")
	keys = strings.ReplaceAll(keys, "IN (16385)", "IN (16385, 16390, 99)")
	for _, c := range []struct{ q, want string }{
		{tables + `pg_catalog.pg_class.relpersistence != 't' AND ` + visible, "[[orders]]"},
		{tables + `pg_catalog.pg_class.relpersistence = 't' AND ` + visible, "[]"},
		{tables + `pg_catalog.pg_namespace.nspname = 'sales'`, "[[items]]"},
		{names + `pg_catalog.pg_class.relkind = ANY (ARRAY['v']) AND ` + visible, "[]"},
		{tables + `pg_catalog.pg_class.relname IN ('items', 'orders') AND ` + visible, "[[orders]]"},
		{tables + `pg_catalog.pg_class.relname = 'nope' AND ` + visible, "[]"},
		// A condition that is not known, or a value that changes what a
		// known one means, is refused, not left out.
		{tables + `pg_catalog.pg_class.relhasrules AND ` + visible, "refused"},
		{tables + `pg_catalog.pg_namespace.nspname != 'public'`, "refused"},
		{tables + `pg_catalog.pg_class.relpersistence != 'p'`, "refused"},
		{`SELECT pg_catalog.pg_class.relname, pg_catalog.pg_class.reltuples FROM pg_catalog.pg_class`, "not recognized"},
		{cols, "[[sku text <nil> true items <nil>  <nil> <nil>] [line integer <nil> true items <nil>  <nil> <nil>]]"},
		{keys, `[[16385 {"id"} orders_pkey <nil> 1 false] [16390 {"sku","line"} items_pkey <nil> 2 false]]`},
		// The unique constraints: none, and not the primary keys.
		{strings.ReplaceAll(keys, "contype = 'p'", "contype = 'u'"), "[]"},
		{strings.ReplaceAll(keys, "contype = 'p'", "contype = 'x'"), "refused"},
		// A value of the form's own text is part of the form.
		{strings.ReplaceAll(cols, "attidentity = 'a'", "attidentity = 'd'"), "not recognized"},
	} {
		if got := saAnswer(t, c.q); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}

func TestSQLAlchemy2_everyColumnIsAnswered(t *testing.T) {
	v := testCatalogView()
	for _, sel := range saSelects {
		q := readSA(catalogCanon(sel.st.text))
		// Any table: the forms were captured asking for tables this
		// catalog does not have.
		if strings.Contains(q.conds, "pg_class.relkind") {
			q.conds, q.condFrom, q.condTo = "", 0, 0
		}
		rows, perr := saKinds[strings.TrimPrefix(sel.st.name, "SQLAlchemy 2 ")](v, q)
		if perr != nil {
			t.Errorf("%s: %s", sel.st.name, perr.msg)
		}
		for _, r := range rows {
			for _, c := range sel.st.cols {
				if _, ok := r[c.name]; !ok {
					t.Errorf("%s: no answer for its column %s", sel.st.name, c.name)
				}
			}
		}
	}
}

func TestArrayText(t *testing.T) {
	if got := arrayText([]string{"a", `b"c\`, "d,e", "NULL"}); got != `{"a","b\"c\\","d,e","NULL"}` {
		t.Errorf("%s", got)
	}
	if got := arrayText(nil); got != "{}" {
		t.Errorf("%s", got)
	}
}
