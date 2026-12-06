package pgshim

import (
	"strings"
	"testing"
)

// On a connection with no source, the main ORDER BY of a trimmed char(n) is
// refused (the copy's order of text would be the only answer), and so is a
// key that stands for it without naming it: a name the select list gives it,
// or a position.

func trimmedOrderCatalog() []CatalogTable {
	col := func(name, typ string, oid uint32) CatalogColumn {
		return CatalogColumn{Name: name, Type: typ, SourceType: oid, SourceTypeMod: -1}
	}
	code := CatalogColumn{Name: "code", Type: "VARCHAR", SourceType: oidBpchar, SourceTypeMod: 3 + 4, TrimmedOnCopy: true}
	return []CatalogTable{
		{Schema: "public", Name: "t", Columns: []CatalogColumn{col("id", "INTEGER", oidInt4), code, col("label", "VARCHAR", oidText)}},
		{Schema: "public", Name: "p", Columns: []CatalogColumn{col("id", "INTEGER", oidInt4), col("name", "VARCHAR", oidText)}},
	}
}

// trimmedOrderScreens is what a connection with no source says of q, and what
// trimmedUse says of it where the main sort is the copy's (a connection that
// can forward), as the port reads it.
func trimmedOrderScreens(t *testing.T, q string) (noSource, withSource string) {
	t.Helper()
	tables := trimmedOrderCatalog()
	text := RewriteForCopy(q)
	toks, why := lexSQL(text)
	if why != "" {
		t.Fatalf("%s: %s", q, why)
	}
	types := screenTypes(tables, tablesRead(text, tables))
	return paddedForNoSource(toks, types), trimmedUse(toks, types, true)
}

func TestTrimmedOrder_byANameOrAPosition(t *testing.T) {
	for _, q := range []string{
		`SELECT id, code FROM t ORDER BY code`,
		`SELECT id, code AS x FROM t ORDER BY x, id`,
		`SELECT id, code x FROM t ORDER BY x`,
		`SELECT id, CODE AS X FROM t ORDER BY x`,
		`select id, code as x from t order by X`,
		`SELECT id, t.code AS x FROM t ORDER BY x DESC NULLS LAST`,
		`SELECT id, code AS "x" FROM t ORDER BY "x"`,
		`SELECT id, substr(code, 1, 2) AS x FROM t ORDER BY x`,
		`SELECT id, code AS x FROM t ORDER BY id, x`,
		`SELECT id, code AS x FROM t ORDER BY x LIMIT 2`,
		`SELECT DISTINCT id, code AS x FROM t ORDER BY x`,
		`SELECT DISTINCT ON (id) id, code AS x FROM t ORDER BY id, x`,
		`SELECT id, code FROM t ORDER BY 2`,
		`SELECT id, code FROM t ORDER BY 2 DESC, 1`,
		`SELECT * FROM t ORDER BY 2`,
		`SELECT *, id FROM t ORDER BY 2`,
		`SELECT x.* FROM t x ORDER BY 2`,
		`SELECT * FROM public.t ORDER BY 2`,
		`SELECT id, code FROM t ORDER BY 5`,
		`SELECT id, code FROM t WHERE code = 'a' ORDER BY 2`,
		// In parentheses, a key sorts as it does without them.
		`SELECT id, code AS x FROM t ORDER BY (x)`,
		`SELECT id, code AS x FROM t ORDER BY ((x)) DESC`,
		`SELECT id, code FROM t ORDER BY (2)`,
		`SELECT * FROM t ORDER BY (2) NULLS FIRST`,
		// The column first, after DISTINCT or DISTINCT ON (...).
		`SELECT DISTINCT code AS x, id FROM t ORDER BY x`,
		`SELECT DISTINCT ON (id) code AS x, id FROM t ORDER BY id, x`,
		// USING puts its column first: the third is t.code.
		`SELECT * FROM t JOIN t u USING (label) ORDER BY 3`,
		`SELECT substr(code, 1, 2) FROM t ORDER BY substr`,
		// A * over a subquery that holds the column, or a * of its own.
		`SELECT * FROM (SELECT id, code FROM t) s ORDER BY 2`,
		// A * that brings none, and the column after it.
		`SELECT p.*, x.code FROM p, t x ORDER BY 3`,
		`SELECT 0 FROM t ORDER BY 0`,
		`SELECT id, code FROM t ORDER BY 1.5`,
	} {
		noSource, withSource := trimmedOrderScreens(t, q)
		if !strings.Contains(noSource, "order of text") {
			t.Errorf("%s: %q, want it refused for the copy's order of text on a connection with no source", q, noSource)
		}
		if strings.Contains(withSource, "order of text") {
			t.Errorf("%s: %q, where the main sort is the copy's", q, withSource)
		}
	}
	// The column's own name keeps the refusal it always had.
	if noSource, _ := trimmedOrderScreens(t, `SELECT id, code FROM t ORDER BY code`); !strings.HasPrefix(noSource, `the char(n) column "code" in ORDER BY, on a connection`) {
		t.Errorf("ORDER BY the column itself: %q, want the refusal it always had", noSource)
	}
	// Refused before this rule reads them, by the one on a * outside a plain
	// select list.
	for _, q := range []string{
		`SELECT * FROM (SELECT * FROM t) s ORDER BY 2`,
		`SELECT * FROM (SELECT id, label FROM t) s, t x ORDER BY 2`,
		// The column cast: refused as a cast, its name the column's.
		`SELECT code::text FROM t ORDER BY code`,
		// The column renamed by a WITH's list of column names, sorted under
		// the new name.
		`WITH s(y) AS (SELECT code FROM t) SELECT y FROM s ORDER BY y`,
		// A name of the select list inside an expression of an ORDER BY,
		// which PostgreSQL refuses (42703), on any table.
		`SELECT id, code AS x FROM t ORDER BY x COLLATE "C"`,
		`SELECT id, code AS x FROM t ORDER BY x || ''`,
		`SELECT id, name AS x FROM p ORDER BY lower(x)`,
		`SELECT id, name AS x, row_number() OVER (ORDER BY x) AS n FROM p`,
		`SELECT id, name AS x, row_number() OVER (PARTITION BY id ORDER BY id, x DESC) AS n FROM p`,
		`SELECT name AS x, string_agg(name, ',' ORDER BY x) AS l FROM p GROUP BY name`,
		`SELECT name AS x, row_number() OVER (ORDER BY x ROWS UNBOUNDED PRECEDING) AS n FROM p`,
	} {
		if noSource, _ := trimmedOrderScreens(t, q); noSource == "" {
			t.Errorf("%s: left to the copy", q)
		}
	}
	// MATERIALIZED between AS and the body.
	for _, q := range []string{
		`WITH s(y) AS MATERIALIZED (SELECT code FROM t) SELECT y FROM s ORDER BY y`,
		`WITH s(y) AS NOT MATERIALIZED (SELECT code FROM t) SELECT y FROM s ORDER BY y`,
	} {
		if noSource, _ := trimmedOrderScreens(t, q); !strings.Contains(noSource, "list of column names") {
			t.Errorf("%s: %q, want it refused for the WITH's list", q, noSource)
		}
	}
	// A WITH's list renames the column on a connection that can forward too.
	if _, withSource := trimmedOrderScreens(t, `WITH s(y) AS (SELECT code FROM t) SELECT y FROM s ORDER BY y`); !strings.Contains(withSource, "list of column names") {
		t.Errorf("a WITH's list, where the main sort is the copy's: %q", withSource)
	}
	for _, q := range []string{
		`SELECT id, code AS x FROM t ORDER BY id`,
		`SELECT id, code FROM t ORDER BY 1`,
		`SELECT id AS x, code FROM t ORDER BY x`,
		`SELECT id x, code FROM t ORDER BY x`,
		`SELECT count(*) n, code FROM t GROUP BY code ORDER BY n`,
		`SELECT code, count(*) AS n FROM t GROUP BY code ORDER BY n`,
		`SELECT code, count(*) FROM t GROUP BY code ORDER BY 2`,
		`SELECT id, code AS x FROM t WHERE code = 'a' ORDER BY id`,
		`SELECT id, label FROM t ORDER BY label`,
		`SELECT id, code, row_number() OVER (ORDER BY id) AS n FROM t ORDER BY n`,
		`SELECT id, code AS x FROM t ORDER BY id + 1`,
		`SELECT name FROM p ORDER BY 1`,
		// A * over one subquery whose list holds no such column, as
		// TestIntegrationPGRouterCharStar answers on the copy.
		`SELECT * FROM (SELECT id, label FROM t) s ORDER BY 2`,
		`SELECT s.* FROM (SELECT id, label FROM t) AS s ORDER BY 2, 1`,
		`SELECT p.*, x.label FROM p, t x ORDER BY 3`,
		// A name of a subquery's column, sorted (Q09's decile).
		`SELECT decile, count(*) AS n FROM (SELECT id AS decile, code FROM t) s GROUP BY decile ORDER BY decile`,
		`SELECT * FROM p ORDER BY 2`,
		// A * over the table: its columns in their order, the second the
		// char(n).
		`SELECT * FROM t ORDER BY 1`,
		`SELECT * FROM t ORDER BY 3`,
		`SELECT x.* FROM t x ORDER BY 1`,
		`SELECT * FROM t AS x ORDER BY (1) DESC`,
		// A value that is not the column's text.
		`SELECT count(code) AS n, id FROM t GROUP BY id ORDER BY n, id`,
		`SELECT code IS NULL AS z, id FROM t ORDER BY z, id`,
		`SELECT count(DISTINCT code) FROM t ORDER BY 1`,
		// A subquery sorts by its own list's names; a window or a call by a
		// column.
		`SELECT * FROM (SELECT id AS x FROM p ORDER BY x) s`,
		`SELECT string_agg(name, ',' ORDER BY id) AS x FROM p`,
		`SELECT id AS x, row_number() OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) AS n FROM p ORDER BY x`,
	} {
		if noSource, _ := trimmedOrderScreens(t, q); noSource != "" {
			t.Errorf("%s: %q, want it left to the copy", q, noSource)
		}
	}
}

// A table name two schemas share: which one a * of it reads is not known by
// the name alone, so neither is the order of its columns; written with its
// schema, it is.
func TestTrimmedOrder_aNameTwoSchemasShare(t *testing.T) {
	tables := append(trimmedOrderCatalog(), CatalogTable{Schema: "other", Name: "t", Columns: []CatalogColumn{
		{Name: "label", Type: "VARCHAR", SourceType: oidText, SourceTypeMod: -1},
		{Name: "id", Type: "INTEGER", SourceType: oidInt4, SourceTypeMod: -1},
	}})
	screen := func(q string) string {
		text := RewriteForCopy(q)
		toks, why := lexSQL(text)
		if why != "" {
			t.Fatalf("%s: %s", q, why)
		}
		return paddedForNoSource(toks, screenTypes(tables, tablesRead(text, tables)))
	}
	if veto := screen(`SELECT * FROM t ORDER BY 2`); !strings.Contains(veto, "order of text") {
		t.Errorf("a * of a name two schemas share, by position: %q, want it refused", veto)
	}
	if veto := screen(`SELECT * FROM public.t ORDER BY 1`); veto != "" {
		t.Errorf("a * of public.t, by its first column: %q, want it left to the copy", veto)
	}
}

// Which * brings no trimmed char(n), read by itself: the screen refuses some
// of these by another rule first.
func TestTrimmedOrder_aCleanStar(t *testing.T) {
	tables := trimmedOrderCatalog()
	for _, tc := range []struct {
		q     string
		clean bool
	}{
		{`SELECT * FROM p ORDER BY 2`, true},
		{`SELECT * FROM t ORDER BY 2`, false},
		{`SELECT * FROM (SELECT id, label FROM t) s ORDER BY 2`, true},
		{`SELECT * FROM (SELECT id, label FROM t) AS s ORDER BY 2`, true},
		{`SELECT * FROM (SELECT id, code FROM t) s ORDER BY 2`, false},
		{`SELECT * FROM (SELECT x.* FROM t x) s ORDER BY 2`, false},
		{`SELECT * FROM (SELECT id, label FROM t) s JOIN t x ON x.id = s.id ORDER BY 4`, false},
		{`SELECT * FROM (SELECT id, label FROM t) s, t x ORDER BY 4`, false},
	} {
		toks, why := lexSQL(RewriteForCopy(tc.q))
		if why != "" {
			t.Fatalf("%s: %s", tc.q, why)
		}
		depth := make([]int, len(toks))
		d := 0
		for i, tok := range toks {
			if tok.kind == rtOp && (tok.text == ")" || tok.text == "]") {
				d--
			}
			depth[i] = d
			if tok.kind == rtOp && (tok.text == "(" || tok.text == "[") {
				d++
			}
		}
		star := -1
		for i := range toks {
			if isOpTok(toks, i, "*") {
				star = i
				break
			}
		}
		types := screenTypes(tables, tablesRead(RewriteForCopy(tc.q), tables))
		if got := trimmedStarClean(toks, star, types, depth); got != tc.clean {
			t.Errorf("%s: clean %v, want %v", tc.q, got, tc.clean)
		}
	}
}
