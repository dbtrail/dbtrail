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
	}
	for _, q := range toSource {
		if got := CopyScreen(q, routeTypes); !strings.Contains(got, looseTypedVeto) && !strings.Contains(got, zonedCompareVeto) {
			t.Errorf("%s:\n  got %q, want the source for %q", q, got, looseTypedVeto)
		}
	}
	copyOK := []string{
		// The form both sides read alike, against an expression.
		`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) = '2026-03-02'`,
		`SELECT id FROM ` + o + ` WHERE placed_at IS NOT DISTINCT FROM '2026-03-02 10:00:00'`,
		`SELECT id FROM ` + o + ` WHERE (placed_at) = '2026-03-02 10:00:00'`,
		`SELECT id FROM ` + o + ` WHERE placed_at = ('2026-03-02T10:00:00Z')`,
		// Text against a date-like string is a comparison of text.
		`SELECT id FROM ` + o + ` WHERE note = '26-03-02'`,
		`SELECT id FROM ` + o + ` WHERE status IN ('1-2', '24:00')`,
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
