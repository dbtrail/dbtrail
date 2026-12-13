package pgshim

import (
	"strings"
	"testing"
)

// A string written like a date but not in a form both sides read alike
// ('26-03-02': the year 2026 on PostgreSQL against a timestamp or a date,
// 26 on the copy) was judged only against a bare column. Compared with an
// expression, a parenthesis, a cast, or through IS [NOT] DISTINCT FROM, it
// reached the copy, which answered other rows (measured in pgcompare).

func TestCopyScreen_looseDateBeyondABareColumn(t *testing.T) {
	const o = "pgcmp_orders"
	toSource := []string{
		`SELECT id FROM ` + o + ` WHERE placed_at IS NOT DISTINCT FROM '26-03-02 10:00:00'`,
		`SELECT id FROM ` + o + ` WHERE placed_at IS DISTINCT FROM '26-03-02 10:00:00'`,
		`SELECT id FROM ` + o + ` WHERE '26-03-02 10:00:00' IS DISTINCT FROM placed_at`,
		`SELECT id FROM ` + o + ` WHERE "placed_at" IS NOT DISTINCT FROM '2026-03-02 10:00:00.1234567'`,
		`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) IS NOT DISTINCT FROM '26-03-02'`,
		`SELECT id FROM ` + o + ` WHERE (placed_at) IS DISTINCT FROM ('26-03-02 10:00:00')`,
		`SELECT id FROM ` + o + ` WHERE (placed_at) = '26-03-02 10:00:00'`,
		`SELECT id FROM ` + o + ` WHERE placed_at = ('26-03-02 10:00:00')`,
		`SELECT id FROM ` + o + ` WHERE ('26-03-02 10:00:00') = placed_at`,
		`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) = '26-03-02'`,
		`SELECT id FROM ` + o + ` WHERE placed_at::date = '26-03-02'`,
		`SELECT id FROM ` + o + ` WHERE placed_at::date = '2026/03/02'`,
		`SELECT id FROM ` + o + ` WHERE (placed_at) BETWEEN '26-03-01' AND '26-03-05'`,
		`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) IN ('26-03-02', '2026-03-03')`,
		`SELECT id FROM ` + o + ` WHERE coalesce(placed_at, seen_at) <> '24:00:00'`,
		// A cast on the right: note is text, note::date is not.
		`SELECT id FROM ` + o + ` WHERE '26-03-02' = note::date`,
		`SELECT id FROM ` + o + ` WHERE '26-03-02' IS NOT DISTINCT FROM note::date`,
		// Bounds and items in parentheses, as deep as they go.
		`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN ('26-03-01') AND ('26-03-05')`,
		`SELECT id FROM ` + o + ` WHERE (placed_at) BETWEEN ('26-03-01') AND '2026-03-05'`,
		`SELECT id FROM ` + o + ` WHERE placed_at = (('26-03-02 10:00:00'))`,
		`SELECT id FROM ` + o + ` WHERE ((('26-03-02 10:00:00'))) = placed_at`,
		`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) IN ('2026-03-01', ('26-03-02'))`,
		`SELECT id FROM ` + o + ` WHERE placed_at = (('2026-03-02 10:00:00+02'))`,
		// NOT BETWEEN and NOT IN with an expression on the left.
		`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) NOT BETWEEN '26-03-01' AND '2026-03-05'`,
		`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) NOT IN ('26-03-02')`,
	}
	for _, q := range toSource {
		if got := CopyScreen(q, routeTypes); !strings.Contains(got, looseTypedVeto) && !strings.Contains(got, zonedCompareVeto) {
			t.Errorf("%s:\n  got %q, want the source for %q", q, got, looseTypedVeto)
		}
	}
	// A text column named date, as a table loaded from a CSV may have: the
	// type of a cast is never that column.
	csv := map[string][]string{"id": {"INTEGER"}, "placed_at": {"TIMESTAMP"}, "date": {"VARCHAR"}, "note": {"VARCHAR"}}
	for _, q := range []string{
		`SELECT id FROM t WHERE placed_at::date = '26-03-02'`,
		`SELECT id FROM t WHERE placed_at::date BETWEEN '26-03-01' AND '2026-03-05'`,
		`SELECT id FROM t WHERE placed_at::date IN ('26-03-02')`,
		`SELECT id FROM t WHERE placed_at::date IS DISTINCT FROM '26-03-02'`,
	} {
		if got := CopyScreen(q, csv); !strings.Contains(got, looseTypedVeto) {
			t.Errorf("%s:\n  got %q, want the source for %q", q, got, looseTypedVeto)
		}
	}
	if got := CopyScreen(`SELECT id FROM t WHERE date = '26-03-02'`, csv); got != "" {
		t.Errorf("the text column named date against a date-like string: sent to the source for %q", got)
	}
	// A name the statement gives a date, that is a text column's name too.
	for _, q := range []string{
		`WITH c AS (SELECT id, note::date AS note FROM ` + o + `) SELECT id FROM c WHERE c.note = '26-03-02'`,
		`WITH c AS (SELECT id, CAST(note AS date) AS note FROM ` + o + `) SELECT id FROM c WHERE c.note = '26-03-02'`,
		`SELECT id FROM (SELECT id, note::date AS note FROM ` + o + `) s WHERE s.note = '26-03-02'`,
	} {
		if got := CopyScreen(q, routeTypes); got == "" {
			t.Errorf("%s:\n  sent to the copy, want the source", q)
		}
	}
	if got := CopyScreen(`WITH c AS (SELECT id, date::date AS date FROM t) SELECT id FROM c WHERE c.date = '26-03-02'`, csv); got == "" {
		t.Errorf("a text column named date, given a date by the statement: sent to the copy, want the source")
	}
	// A time with a time zone in parentheses: every string against it is
	// the source's, as against the bare column.
	tz := map[string][]string{"id": {"INTEGER"}, "startz": {"TIME WITH TIME ZONE"}, "note": {"VARCHAR"}}
	for _, q := range []string{
		`SELECT id FROM t WHERE (startz) = '10:00:00'`,
		`SELECT id FROM t WHERE '10:00:00' = ((startz))`,
		`SELECT id FROM t WHERE (startz) IN ('10:00:00')`,
		`SELECT id FROM t WHERE (startz) IS DISTINCT FROM '10:00:00'`,
	} {
		if got := CopyScreen(q, tz); !strings.Contains(got, looseTypedVeto) {
			t.Errorf("%s:\n  got %q, want the source for %q", q, got, looseTypedVeto)
		}
	}
	// A text column in parentheses is still text; a call is not a column.
	if got := CopyScreen(`SELECT id FROM t WHERE (note) = '26-03-02'`, tz); got != "" {
		t.Errorf("a text column in parentheses: sent to the source for %q", got)
	}
	if got := CopyScreen(`SELECT id FROM t WHERE date_trunc('day', note) = '26-03-02'`, tz); got == "" {
		t.Errorf("a call against a loose date: sent to the copy, want the source")
	}
	copyOK := []string{
		// The form both sides read alike, against an expression.
		`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) = '2026-03-02'`,
		`SELECT id FROM ` + o + ` WHERE placed_at IS NOT DISTINCT FROM '2026-03-02 10:00:00'`,
		`SELECT id FROM ` + o + ` WHERE (placed_at) = '2026-03-02 10:00:00'`,
		`SELECT id FROM ` + o + ` WHERE placed_at = ('2026-03-02T10:00:00Z')`,
		`SELECT id FROM ` + o + ` WHERE placed_at::date = '2026-03-02'`,
		// A date against a moment: PostgreSQL reads the date out of the
		// string, and the copy answers the same (measured in pgcompare).
		`SELECT id FROM ` + o + ` WHERE placed_at::date = '2026-03-02 10:00:00'`,
		`SELECT id FROM ` + o + ` WHERE CAST(placed_at AS date) = '2026-03-02 10:00'`,
		`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN (('2026-03-01')) AND '2026-03-05 10:00:00'`,
		// Text against a date-like string is a comparison of text.
		`SELECT id FROM ` + o + ` WHERE note = '26-03-02'`,
		`SELECT id FROM ` + o + ` WHERE status IN ('1-2', '24:00')`,
		`SELECT id FROM ` + o + ` WHERE status NOT IN ('1-2', ('24:00'))`,
		// A decimal point is a number, not a date.
		`SELECT id FROM ` + o + ` WHERE amount = '1.5'`,
	}
	for _, q := range copyOK {
		if got := CopyScreen(q, routeTypes); got != "" {
			t.Errorf("%s:\n  sent to the source for %q, want the copy", q, got)
		}
		// Without its types too, or it never reaches the plan.
		if toks, lexWhy := lexSQL(RewriteForCopy(q)); lexWhy != "" {
			t.Errorf("%s: not read: %s", q, lexWhy)
		} else if why := screenUntyped(toks); why != "" {
			t.Errorf("%s: vetoed without its types (%s)", q, why)
		}
	}
}
