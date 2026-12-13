package pgshim

import (
	"strings"
	"testing"
)

// Metabase groups a timestamp by month, quarter or year with date_trunc of
// the column written with its schema and table, all quoted:
// DATE_TRUNC('month', "public"."orders"."created_at"). Quoted in small
// letters each name is the same as unquoted, so the copy answers it as it
// answers date_trunc('month', o.created_at). A week and a quarter start on
// the same day on both sides.

func TestCopyScreen_metabaseDateTrunc(t *testing.T) {
	const o = "pgcmp_orders"
	q := func(col string) string { return `"public"."` + o + `"."` + col + `"` }
	byField := func(field, col string) string {
		return `SELECT DATE_TRUNC('` + field + `', ` + q(col) + `) AS "` + col + `", SUM(` + q("qty") + `) AS "sum" FROM "public"."` + o +
			`" GROUP BY DATE_TRUNC('` + field + `', ` + q(col) + `) ORDER BY DATE_TRUNC('` + field + `', ` + q(col) + `) ASC`
	}
	copyOK := []string{
		byField("month", "seen_at"), byField("month", "placed_at"),
		byField("year", "seen_at"), byField("quarter", "seen_at"), byField("week", "placed_at"), byField("day", "seen_at"),
		`SELECT date_trunc('month', "placed_at") AS m, count(*) FROM ` + o + ` GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('month', "` + o + `"."placed_at") AS m, count(*) FROM ` + o + ` GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('MONTH', seen_at) AS m, count(*) FROM ` + o + ` GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('Quarter', o.seen_at) AS m, count(*) FROM ` + o + ` o GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('week', seen_at) AS w, count(*) FROM ` + o + ` GROUP BY 1 ORDER BY 1`,
	}
	for _, s := range copyOK {
		if why := CopyScreen(s, routeTypes); why != "" {
			t.Errorf("%s:\n  sent to the source for %q, want the copy", s, why)
		}
		// Without its types too, or it never reaches the plan.
		if toks, lexWhy := lexSQL(RewriteForCopy(s)); lexWhy != "" {
			t.Errorf("%s: not read: %s", s, lexWhy)
		} else if why := screenUntyped(toks); why != "" {
			t.Errorf("%s: vetoed without its types (%s)", s, why)
		}
	}
	toSource := map[string]string{
		// A field below the day, or one PostgreSQL and the copy cut apart.
		byField("hour", "seen_at"):       "date_trunc",
		byField("minute", "placed_at"):   "date_trunc",
		byField("decade", "seen_at"):     "date_trunc",
		byField("millennium", "seen_at"): "date_trunc",
		byField("isoyear", "seen_at"):    "date_trunc",
		// A date: PostgreSQL answers a timestamp with time zone.
		`SELECT DATE_TRUNC('month', "public"."pgcmp_customers"."signup") AS "signup" FROM "public"."pgcmp_customers"`: "date_trunc",
		// Not a timestamp column.
		`SELECT DATE_TRUNC('month', ` + q("qty") + `) FROM "public"."` + o + `"`:  "date_trunc",
		`SELECT DATE_TRUNC('month', ` + q("note") + `) FROM "public"."` + o + `"`: "date_trunc",
		// A name with capitals is another name on PostgreSQL.
		`SELECT DATE_TRUNC('month', "public"."` + o + `"."Placed_at") FROM "public"."` + o + `"`: "",
		// Metabase's week from Sunday: an expression, not a column.
		`SELECT DATE_TRUNC('week', (` + q("seen_at") + ` + INTERVAL '1 day')) + INTERVAL '-1 day' AS "seen_at" FROM "public"."` + o + `"`: "",
		// A third argument, a zone.
		`SELECT DATE_TRUNC('month', ` + q("seen_at") + `, 'UTC') FROM "public"."` + o + `"`: "date_trunc",
		// The field as a parameter, or quoted as a name.
		`SELECT DATE_TRUNC($1, ` + q("seen_at") + `) FROM "public"."` + o + `"`:      "date_trunc",
		`SELECT DATE_TRUNC("month", ` + q("seen_at") + `) FROM "public"."` + o + `"`: "date_trunc",
		// A quoted name left open between dots.
		`SELECT DATE_TRUNC('month', "public"."` + o + `".) FROM "public"."` + o + `"`: "",
		`SELECT DATE_TRUNC('month', "public".."seen_at") FROM "public"."` + o + `"`:   "",
	}
	for s, why := range toSource {
		got := CopyScreen(s, routeTypes)
		if got == "" || !strings.Contains(got, why) {
			t.Errorf("%s:\n  got %q, want the source for %q", s, got, why)
		}
	}
}
