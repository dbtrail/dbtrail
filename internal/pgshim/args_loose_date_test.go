package pgshim

import (
	"strconv"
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
		// A strict form of another type: a moment against a date, a date
		// against a time, a time against a timestamp. Judged as the literal.
		{`SELECT name FROM pgcmp_customers WHERE signup = $1`, []arg{text("2025-03-30 10:00:00")}, routeTypes, true},
		{`SELECT name FROM pgcmp_customers WHERE signup >= $1`, []arg{text("2025-03-30T10:00:00Z")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE starts = $1`, []arg{text("2025-03-30")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE placed_at > $1`, []arg{text("10:00")}, routeTypes, true},
		{`SELECT name FROM pgcmp_customers WHERE signup = $1`, []arg{text("2025-03-30")}, routeTypes, false},
		// Text and numbers bound as text, where they are compared as such.
		{`SELECT id FROM ` + o + ` WHERE amount = $1`, []arg{text("12.5")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE note = $1 AND status IN ($2, $3)`, []arg{text("O'Brien"), text("today"), text("20250330")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE qty > $1`, []arg{text("7")}, routeTypes, false},
		// Refused with its $n already, for lower() (a server whose copy
		// answers alone runs it all the same), or not read, for its
		// dollar-quoted string: a loose date's form is refused.
		{`SELECT lower(note) FROM ` + o + ` WHERE placed_at >= $1`, []arg{text("25-03-30")}, routeTypes, true},
		{`SELECT lower(note) FROM ` + o + ` WHERE placed_at >= $1`, []arg{text("2025-03-30")}, routeTypes, false},
		{`SELECT id FROM ` + o + ` WHERE note <> $$x$$ AND placed_at >= $1`, []arg{text("25-03-30")}, routeTypes, true},
		{`SELECT id FROM ` + o + ` WHERE note <> $$x$$ AND placed_at >= $1`, []arg{text("2025-03-30")}, routeTypes, false},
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
	// The floor's premise: these are refused, or not read, with their $n.
	for _, q := range []string{`SELECT lower(note) FROM ` + o + ` WHERE placed_at >= $1`, `SELECT id FROM ` + o + ` WHERE note <> $$x$$ AND placed_at >= $1`} {
		if CopyScreen(q, routeTypes) == "" {
			t.Errorf("%s: not refused with its $n, so it does not test the floor", q)
		}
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

	// Screened together in one pass: past maxNarrowedArguments the refused
	// arguments are not looked for one by one, and refused together.
	in := func(n int) (string, []arg) {
		marks := make([]string, n)
		args := make([]arg, n)
		for i := range n {
			marks[i] = "$" + strconv.Itoa(i+1)
			args[i] = text("2025-03-30")
		}
		return `SELECT id FROM ` + o + ` WHERE placed_at IN (` + strings.Join(marks, ", ") + `)`, args
	}
	q, args := in(maxNarrowedArguments)
	args[maxNarrowedArguments-1] = text("25-03-30")
	if got, want := looseArguments(q, args, routeTypes), "$"+strconv.Itoa(maxNarrowedArguments)+", "; !strings.HasPrefix(got, want) {
		t.Errorf("%d arguments, the last loose: got %q, want it named (%q...)", maxNarrowedArguments, got, want)
	}
	q, args = in(maxNarrowedArguments + 1)
	args[maxNarrowedArguments] = text("25-03-30")
	if got := looseArguments(q, args, routeTypes); !strings.HasPrefix(got, "the arguments together, ") {
		t.Errorf("%d arguments, the last loose: got %q, want them refused together", maxNarrowedArguments+1, got)
	}
	q, args = in(1000)
	if got := looseArguments(q, args, routeTypes); got != "" {
		t.Errorf("1000 strict arguments: got %q, want the copy", got)
	}
}

// A refusal for a date or a time is loose_argument, decided again at the
// next execution; any other refusal an argument brings is a veto.
func TestArgumentReason(t *testing.T) {
	for why, want := range map[string]string{
		"$1, " + looseArgumentVeto:                    ReasonLooseArgument,
		"$2, " + looseTypedVeto:                       ReasonLooseArgument,
		"the arguments together, " + zonedTypedVeto:   ReasonLooseArgument,
		"$1, " + zonedCompareVeto:                     ReasonLooseArgument,
		"$1, text sorted by ORDER BY (the source...)": ReasonVeto,
		"$3, " + substringVeto:                        ReasonVeto,
	} {
		if got := argumentReason(why); got != want {
			t.Errorf("%q: got %q, want %q", why, got, want)
		}
	}
}
