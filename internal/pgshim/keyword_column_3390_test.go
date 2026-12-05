package pgshim

import (
	"strings"
	"testing"
)

// A word of PostgreSQL's syntax is not a use of a column spelled the same
// (#3390): with a bytea column named by, ORDER BY id does not use it, and
// stays on the copy. A real reference to the column (bare where PostgreSQL
// reads a name, after a dot, or quoted) is still a use.

func keywordColumnCatalog() []CatalogTable {
	col := func(name, typ string, oid uint32) CatalogColumn {
		return CatalogColumn{Name: name, Type: typ, SourceType: oid, SourceTypeMod: -1}
	}
	blob := func(name string) CatalogColumn { return col(name, "BLOB", oidBytea) }
	return []CatalogTable{{Schema: "public", Name: "v", Columns: []CatalogColumn{
		col("id", "INTEGER", oidInt4), col("d", "DATE", oidDate),
		blob("by"), blob("year"), blob("order"), blob("asc"), blob("first"), blob("nulls"), blob("partition"),
	}}}
}

// keywordColumnScreens is what each of the three ways a statement is read
// says of q, as the port reads it (the text rewritten for the copy): the
// whole screen of a connection that can forward, the rule alone, and the
// screen of a connection with no source.
func keywordColumnScreens(t *testing.T, q string) (forward, alone, noSource string) {
	t.Helper()
	tables := keywordColumnCatalog()
	forward = CopyScreenFor(q, tables)
	text := RewriteForCopy(q)
	toks, why := lexSQL(text)
	if why != "" {
		t.Fatalf("%s: %s", q, why)
	}
	types := screenTypes(tables, tablesRead(text, tables))
	return forward, userTypeUse(toks, types), paddedForNoSource(toks, types)
}

func TestKeywordNotColumn_leftToTheCopy(t *testing.T) {
	for _, q := range []string{
		// The issue's statements.
		`SELECT id FROM v ORDER BY id`,
		`SELECT extract(year FROM d) FROM v`,
		`SELECT id FROM v ORDER BY id ASC NULLS FIRST`,
		`SELECT id FROM v ORDER BY id DESC NULLS LAST`,
		// Any case.
		`select id from v order by id asc nulls first`,
		`SELECT id FROM v ORDER By id Asc Nulls First`,
		`SELECT EXTRACT(YEAR FROM d) FROM v`,
		`SELECT id, count(*) FROM v GROUP BY id ORDER BY id`,
		// A position in ORDER BY, where no such column is shown.
		`SELECT id FROM v ORDER BY 1`,
		// An alias spelled like the column.
		`SELECT id AS by FROM v`,
		`SELECT id AS "by" FROM v ORDER BY id`,
		`SELECT id AS year FROM v ORDER BY id`,
		// A column shown under a name spelled like a keyword, the keyword
		// written again.
		`SELECT year AS by FROM v ORDER BY id`,
		// The words inside a comment or a string.
		`SELECT id FROM v /* WHERE by = 'x' ORDER BY year */ ORDER BY id`,
		"SELECT id FROM v -- WHERE first = 'x'\nORDER BY id",
		`SELECT id, 'order by year first' FROM v ORDER BY id`,
		// The column shown, whole, in a plain select list.
		`SELECT by FROM v`,
		`SELECT year, first FROM v`,
	} {
		forward, alone, noSource := keywordColumnScreens(t, q)
		if forward != "" || alone != "" || noSource != "" {
			t.Errorf("%s: refused on the copy, want it answered there\n  forwarding: %q\n  the rule:   %q\n  no source:  %q", q, forward, alone, noSource)
		}
	}
}

// What only the rule reads: the screen of a connection that can forward
// sends these to the source for reasons of their own (a window, a second
// statement, FETCH), which this issue is not about.
func TestKeywordNotColumn_theRuleAlone(t *testing.T) {
	alone := func(q string) string {
		t.Helper()
		_, a, _ := keywordColumnScreens(t, q)
		return a
	}
	for _, q := range []string{
		`SELECT row_number() OVER (PARTITION BY id ORDER BY id) FROM v`,
		`SELECT id FROM v ORDER BY id FETCH FIRST 3 ROWS ONLY`,
		`SELECT id FROM v ORDER BY id; SELECT extract(year FROM d) FROM v ORDER BY id DESC NULLS FIRST`,
	} {
		if veto := alone(q); veto != "" {
			t.Errorf("%s: %s", q, veto)
		}
	}
	for _, q := range []string{
		`SELECT row_number() OVER (PARTITION BY by) FROM v`,
		`SELECT row_number() OVER (ORDER BY first) FROM v`,
		`SELECT id FROM v ORDER BY id; SELECT id FROM v WHERE by = '\x00'`,
	} {
		if veto := alone(q); veto == "" {
			t.Errorf("%s: left to the copy", q)
		}
	}
}

func TestKeywordNotColumn_realUseRefused(t *testing.T) {
	for _, q := range []string{
		// Quoted, qualified, or bare where PostgreSQL reads a name.
		`SELECT id FROM v WHERE "by" = '\x00'`,
		`SELECT id FROM v WHERE v.by = '\x00'`,
		`SELECT id FROM v WHERE by = '\x00'`,
		`SELECT id FROM v WHERE "BY" = '\x00'`,
		`SELECT id FROM v WHERE first = '\x00'`,
		`SELECT id FROM v WHERE year = '\x00'`,
		`SELECT year FROM v WHERE year = '\x00'`,
		`SELECT CAST(by AS text) FROM v`,
		`SELECT extract(year FROM d) FROM v WHERE year = '\x00'`,
		`SELECT extract(year FROM year) FROM v`,
		`SELECT extract(year) FROM v`,
		// Sorted or grouped by the column itself.
		`SELECT id FROM v ORDER BY by`,
		`SELECT id FROM v ORDER BY BY`,
		`SELECT id FROM v ORDER By By`,
		`SELECT id FROM v ORDER BY "by"`,
		`SELECT id FROM v ORDER BY v.by`,
		`SELECT by, count(*) FROM v GROUP BY by`,
		`SELECT id FROM v ORDER BY first`,
		`SELECT id FROM v ORDER BY id NULLS FIRST, first`,
		`SELECT id FROM v ORDER BY nulls NULLS FIRST`,
		`SELECT id FROM v ORDER BY partition`,
		// A reserved word is a column only after a dot, or quoted.
		`SELECT id FROM v ORDER BY v.asc`,
		`SELECT id FROM v ORDER BY v.order`,
		`SELECT id FROM v ORDER BY "order"`,
		`SELECT id FROM v ORDER BY "asc" DESC`,
		// An alias spelled like the column, written again: which one it is
		// is not told.
		`SELECT id AS by FROM v ORDER BY by`,
		// A column named partition, given the name by in a subquery.
		`SELECT s.by FROM (SELECT partition by FROM v) s WHERE s.by = '\x00'`,
		`SELECT DISTINCT partition by FROM v`,
		// A position in ORDER BY with the column shown.
		`SELECT by FROM v ORDER BY 1`,
	} {
		forward, alone, noSource := keywordColumnScreens(t, q)
		if forward == "" || alone == "" || noSource == "" {
			t.Errorf("%s: left to the copy\n  forwarding: %q\n  the rule:   %q\n  no source:  %q", q, forward, alone, noSource)
			continue
		}
		if !strings.Contains(alone, "does not compare as PostgreSQL does") {
			t.Errorf("%s: refused by the rule for %q, want the column's type", q, alone)
		}
	}
}

// A column named partition before by, where no window opens, is used (#3390):
// on a table that holds no column named by, only partition can make the
// statement the source's.
func TestKeywordNotColumn_partitionOutsideAWindow(t *testing.T) {
	col := func(name, typ string, oid uint32) CatalogColumn {
		return CatalogColumn{Name: name, Type: typ, SourceType: oid, SourceTypeMod: -1}
	}
	tables := []CatalogTable{{Schema: "public", Name: "v", Columns: []CatalogColumn{
		col("id", "INTEGER", oidInt4), col("partition", "BLOB", oidBytea),
	}}}
	for _, q := range []string{
		`SELECT id, 'a' < partition by FROM v`,
		`SELECT DISTINCT partition by FROM v`,
	} {
		text := RewriteForCopy(q)
		toks, why := lexSQL(text)
		if why != "" {
			t.Fatalf("%s: %s", q, why)
		}
		types := screenTypes(tables, tablesRead(text, tables))
		forward, alone, noSource := CopyScreenFor(q, tables), userTypeUse(toks, types), paddedForNoSource(toks, types)
		if forward == "" || !strings.Contains(alone, "does not compare as PostgreSQL does") || !strings.Contains(noSource, "does not compare as PostgreSQL does") {
			t.Errorf("%s: want the column's type\n  forwarding: %q\n  the rule:   %q\n  no source:  %q", q, forward, alone, noSource)
		}
	}
	// In a window it is the syntax's.
	toks, _ := lexSQL(RewriteForCopy(`SELECT row_number() OVER (PARTITION BY id) FROM v`))
	if veto := userTypeUse(toks, screenTypes(tables, nil)); veto != "" {
		t.Errorf("PARTITION BY in a window: %s", veto)
	}
}
