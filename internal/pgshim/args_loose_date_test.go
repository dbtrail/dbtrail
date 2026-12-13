package pgshim

import (
	"strings"
	"testing"
)

func TestLooseArguments(t *testing.T) {
	const o = "pgcmp_orders"
	text := func(s string) arg { return arg{kind: argText, text: s} }
	typed := func(cast, s string) arg { return arg{kind: argTyped, text: s, cast: cast} }
	cases := []struct {
		query string
		args  []arg
		types map[string][]string
		loose bool
	}{
		// Bound as text or unknown: judged where it stands.
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{text("25-03-30")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE placed_at >= $1`, []arg{text("25-03-30 10:00:00")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) = $1`, []arg{text("25-03-30")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE placed_at IS NOT DISTINCT FROM $1`, []arg{text("25-03-30")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE seen_at BETWEEN $1 AND $2`, []arg{text("2025-03-01"), text("2025-3-5")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{text("2025-03-30 10:00:00+02")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{text("25-03-30")}, nil, true},
		// In the form both sides read alike, or not a date at all.
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{text("2025-03-30")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{text("2025-03-30T10:00:00Z")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE note = $1`, []arg{text("25-03-30")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE status = $1 AND placed_at > $2`, []arg{text("1-2"), text("2025-03-30")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE amount = $1`, []arg{text("1.5")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{{null: true, kind: argText}}, routeTypes, false},
		// $1 is text beside $2, a date: only $2 is judged as a date.
		{`SELECT id FROM ` + o + ` WHERE note = $1 AND placed_at = $2`, []arg{text("25-03-30"), text("2025-03-30")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE note = $1 AND placed_at = $2`, []arg{text("2025-03-30"), text("25-03-30")}, routeTypes, true},
		// $10 is not $1; $01 and $001 are, as PostgreSQL reads them.
		{`SELECT id FROM ` + o + ` WHERE note = $1 OR placed_at = $10`, []arg{text("25-03-30")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE placed_at >= $01`, []arg{text("25-03-30")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE note = $10 OR placed_at = $001`, []arg{text("25-03-30")}, routeTypes, true},
		// Not a date's form at all, against a date, a time or a timestamp:
		// PostgreSQL reads it by the column's type, the copy as it stands.
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{text("20250330")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{text("March 30, 2025")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE placed_at > $1`, []arg{text("today")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE starts = $1`, []arg{text("1030")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{text("{25-03-30}")}, routeTypes, true},
		// Text and numbers bound as text, where they are compared as such.
		{`SELECT id FROM ` + o + ` WHERE amount = $1`, []arg{text("12.5")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE note = $1 AND status IN ($2, $3)`, []arg{text("O'Brien"), text("today"), text("20250330")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE qty > $1`, []arg{text("7")}, routeTypes, false},
		// Column types not read: only a loose date's form is refused.
		{`SELECT id FROM ` + o + ` WHERE placed_at > $1`, []arg{text("today")}, nil, false},
		// Bound with its own type: cast to it, read as that type reads it.
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{typed("TIMESTAMP", "25-03-30")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{typed("TIMESTAMP", "2025-03-30 10:00:00+02")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE seen_at = $1`, []arg{typed("TIMESTAMPTZ", "2025-03-30 10:00:00-05")}, routeTypes, true},
		{`SELECT name FROM pgcmp_customers WHERE signup = $1`, []arg{typed("DATE", "2025-03-30 10:00:00")}, routeTypes, true},
		{`SELECT name FROM pgcmp_customers WHERE signup = $1`, []arg{typed("DATE", "2025-3-30")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE starts = $1`, []arg{typed("TIME", "24:00:00")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE placed_at = $1`, []arg{typed("TIMESTAMP", "2025-03-30 10:00:00.123456")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE seen_at = $1`, []arg{typed("TIMESTAMPTZ", "2025-03-30 10:00:00+00")}, routeTypes, false},
		{`SELECT name FROM pgcmp_customers WHERE signup = $1`, []arg{typed("DATE", "2025-03-30")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE starts = $1`, []arg{typed("TIME", "10:00:00")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE span = $1`, []arg{typed("INTERVAL", "1-2")}, routeTypes, false},
	}
	for _, c := range cases {
		got := looseArguments(c.query, c.args, c.types)
		if (got != "") != c.loose {
			t.Errorf("%s %v: got %q, want loose %v", c.query, c.args, got, c.loose)
		}
		if got != "" && !strings.HasPrefix(got, "$") {
			t.Errorf("%s: %q does not name the argument", c.query, got)
		}
	}
}
