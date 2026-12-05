package pgshim

import (
	"strings"
	"testing"
)

// A word of PostgreSQL's syntax is no use of a char(n) column spelled the same
// (as #3390 for the columns of user_types.go): with a char(5) column named by,
// ORDER BY id does not use it. Both ways the screen reads a char(n): one the
// copy's view trims (trimmed.go) and one it holds padded or whose type the
// snapshot does not record (padded.go).

func charKeywordCatalog(trimmed bool) []CatalogTable {
	char := func(name string, n int32) CatalogColumn {
		return CatalogColumn{Name: name, Type: "VARCHAR", SourceType: oidBpchar, SourceTypeMod: n + 4, TrimmedOnCopy: trimmed}
	}
	cols := []CatalogColumn{
		{Name: "id", Type: "INTEGER", SourceType: oidInt4, SourceTypeMod: -1},
		{Name: "d", Type: "DATE", SourceType: oidDate, SourceTypeMod: -1},
		char("by", 5), char("year", 4), char("order", 3), char("first", 2), char("partition", 2),
	}
	if !trimmed {
		// A bpchar with no length, and a text column whose type the
		// snapshot does not record.
		cols = append(cols,
			CatalogColumn{Name: "nulls", Type: "VARCHAR", SourceType: oidBpchar, SourceTypeMod: -1},
			CatalogColumn{Name: "asc", Type: "VARCHAR"})
	}
	return []CatalogTable{{Schema: "public", Name: "v", Columns: cols}, {Schema: "public", Name: "w", Columns: []CatalogColumn{
		{Name: "id", Type: "INTEGER", SourceType: oidInt4, SourceTypeMod: -1},
		{Name: "partition", Type: "INTEGER", SourceType: oidInt4, SourceTypeMod: -1},
		char("by", 5),
	}}}
}

// charKeywordScreens is what a connection that can forward and one with no
// source say of q, as the port reads it.
func charKeywordScreens(t *testing.T, q string, trimmed bool) (forward, noSource string) {
	t.Helper()
	tables := charKeywordCatalog(trimmed)
	text := RewriteForCopy(q)
	toks, why := lexSQL(text)
	if why != "" {
		t.Fatalf("%s: %s", q, why)
	}
	return CopyScreenFor(q, tables), paddedForNoSource(toks, screenTypes(tables, tablesRead(text, tables)))
}

func TestCharKeywordNotColumn(t *testing.T) {
	for _, trimmed := range []bool{true, false} {
		for _, q := range []string{
			`SELECT id FROM v ORDER BY id`,
			`SELECT id FROM v ORDER BY id DESC NULLS FIRST`,
			`select id from v order by id asc nulls last`,
			`SELECT extract(year FROM d) FROM v`,
			`SELECT id, count(*) FROM v GROUP BY id ORDER BY id`,
			`SELECT id FROM v /* WHERE by = 'x' */ ORDER BY id`,
		} {
			if forward, noSource := charKeywordScreens(t, q, trimmed); forward != "" || noSource != "" {
				t.Errorf("trimmed %v: %s: refused on the copy\n  forwarding: %q\n  no source:  %q", trimmed, q, forward, noSource)
			}
		}
		for _, q := range []string{
			`SELECT id FROM v WHERE by = 'ab '`,
			`SELECT id FROM v WHERE "by" = 'ab '`,
			`SELECT id FROM v WHERE v.by = 'ab '`,
			`SELECT length(year) FROM v`,
			`SELECT extract(year FROM year) FROM v`,
			`SELECT first || 'x' FROM v`,
			`SELECT id FROM v WHERE "order" LIKE 'a_'`,
			`SELECT id FROM v WHERE v.order LIKE 'a_'`,
			`SELECT id, 'a' < partition by FROM v`,
			// A name given to another value, spelled like the column, counts
			// as the column, as it always did: a key of GROUP BY or ORDER BY
			// written with it is ambiguous on PostgreSQL.
			`SELECT id AS year FROM v`,
			`SELECT id AS "by" FROM v`,
			`SELECT b.id AS by, count(*) FROM w b, v a WHERE a.id = b.id GROUP BY by`,
			`SELECT b.partition by, count(*) FROM w b, v a WHERE a.id = b.id GROUP BY by`,
			// After a dot, order, group and fetch are columns, and the word
			// after them the name given to it.
			`SELECT v.order by, count(*) FROM v GROUP BY by, v.order`,
			`SELECT v.group by, count(*) FROM v GROUP BY by, v.group`,
			`SELECT v.fetch first, count(*) FROM v GROUP BY first, v.fetch`,
		} {
			forward, noSource := charKeywordScreens(t, q, trimmed)
			if forward == "" || noSource == "" {
				t.Errorf("trimmed %v: %s: left to the copy\n  forwarding: %q\n  no source:  %q", trimmed, q, forward, noSource)
			} else if !strings.Contains(noSource, "char(n)") && !strings.Contains(noSource, "bpchar") {
				t.Errorf("trimmed %v: %s: refused for %q, want the char(n) column", trimmed, q, noSource)
			}
		}
	}
	// A bpchar with no length and a column of no recorded type, by their
	// names where PostgreSQL reads a name.
	for _, q := range []string{`SELECT id FROM v ORDER BY nulls`, `SELECT id FROM v ORDER BY v.asc`, `SELECT id FROM v WHERE "asc" = 'a'`} {
		if forward, noSource := charKeywordScreens(t, q, false); forward == "" || noSource == "" {
			t.Errorf("%s: left to the copy\n  forwarding: %q\n  no source:  %q", q, forward, noSource)
		}
	}
}

// Each column of user_types.go is refused with its own reason, never with a
// char(n)'s padding.
func TestUserTypeReasons(t *testing.T) {
	const oidInet, oidJSONB, enum = 869, 3802, 90102
	col := func(name, typ string, oid uint32) CatalogColumn {
		return CatalogColumn{Name: name, Type: typ, SourceType: oid, SourceTypeMod: -1}
	}
	collated := col("ci", "VARCHAR", oidText)
	collated.Collation = CollationNondeterministic
	tables := []CatalogTable{{Schema: "public", Name: "r", Columns: []CatalogColumn{
		col("id", "INTEGER", oidInt4), col("e", "VARCHAR", enum), col("b", "BLOB", oidBytea),
		col("o", "UINTEGER", oidOID), col("a", "VARCHAR", oidInet), col("j", "VARCHAR", oidJSONB), collated,
		col("js", "VARCHAR", oidJSON), col("xm", "VARCHAR", oidXML),
	}}}
	for _, tc := range []struct{ stmt, reason string }{
		{`SELECT id FROM r ORDER BY e`, "an enum in the order of its labels"},
		{`SELECT id FROM r WHERE b = '\x6162'`, `('\x6162' is two bytes), the copy by its own escapes ('\x6162' is three)`},
		{`SELECT id FROM r WHERE o = '0010'`, "PostgreSQL does not find '0010' equal to 10, the copy does"},
		{`SELECT id FROM r WHERE a = '10.0.0.1/32'`, "a built-in type the copy holds as text"},
		{`SELECT DISTINCT j FROM r`, "a built-in type the copy holds as text"},
		{`SELECT id FROM r WHERE js = '{}'`, "PostgreSQL has no equality for its type"},
		{`SELECT id FROM r ORDER BY xm`, "PostgreSQL has no equality for its type"},
		{`SELECT id FROM r WHERE ci = 'AB'`, "collation is not deterministic"},
		{`SELECT DISTINCT * FROM r`, "* of a table with such a column"},
		{`SELECT x.id FROM r NATURAL JOIN r x`, "a column the copy does not compare as PostgreSQL does"},
	} {
		toks, why := lexSQL(RewriteForCopy(tc.stmt))
		if why != "" {
			t.Fatalf("%s: %s", tc.stmt, why)
		}
		veto := userTypeUse(toks, screenTypes(tables, nil))
		t.Logf("%s -> %s", tc.stmt, veto)
		if !strings.Contains(veto, tc.reason) {
			t.Errorf("%s: %q, want %q", tc.stmt, veto, tc.reason)
		}
		for _, wrong := range []string{"bpchar", "trailing blank", "char(n)", "padding"} {
			if strings.Contains(veto, wrong) {
				t.Errorf("%s: the refusal speaks of %q: %q", tc.stmt, wrong, veto)
			}
		}
	}
	// A column of that name in two tables, of two types: both reasons.
	two := append(tables, CatalogTable{Schema: "public", Name: "s", Columns: []CatalogColumn{col("e", "BLOB", oidBytea)}})
	toks, _ := lexSQL(`SELECT 1 FROM r, s WHERE r.e = s.e`)
	if veto := userTypeUse(toks, screenTypes(two, nil)); !strings.Contains(veto, "an enum") || !strings.Contains(veto, "a bytea") {
		t.Errorf("a name of two types: %q, want both reasons", veto)
	}
}
