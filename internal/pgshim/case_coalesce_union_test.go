package pgshim

import (
	"strings"
	"testing"
)

// A loose date ('26-03-02': the year 2026 on PostgreSQL against a timestamp,
// the year 26 on the copy) given the type of a timestamp by a CASE (its
// subject, its values or its results), by coalesce, nullif or lag's
// default, or by the column beside it in another branch of a UNION:
// measured DIFFERENT in pgcompare, and answered by the copy.

func TestCopyScreen_looseDateInCaseCoalesceUnion(t *testing.T) {
	const o = "pgcmp_orders"
	toSource := []string{
		`SELECT id, CASE placed_at WHEN '26-03-02 10:00:00' THEN 1 END AS m FROM ` + o,
		`SELECT id, CASE x.placed_at WHEN ('26-03-02') THEN 1 ELSE 0 END FROM ` + o + ` x`,
		`SELECT id, CASE "placed_at" WHEN '2026-03-02 10:00:00' THEN 2 WHEN '26-03-02' THEN 1 END FROM ` + o,
		`SELECT id, CASE date_trunc('day', placed_at) WHEN '26-03-02' THEN 1 END FROM ` + o,
		`SELECT id, CASE status WHEN 'new' THEN CASE placed_at WHEN '26-03-02' THEN 1 END END FROM ` + o,
		`SELECT id, coalesce(placed_at, '26-03-02') FROM ` + o,
		`SELECT id, coalesce('26-03-02', placed_at) FROM ` + o,
		`SELECT id, coalesce(x.placed_at, (('26-03-02'))) FROM ` + o + ` x`,
		`SELECT id, coalesce(seen_at, placed_at, '26-03-02 10:00') FROM ` + o,
		`SELECT id, nullif(placed_at, '26-03-02 10:00:00') FROM ` + o,
		`SELECT placed_at FROM ` + o + ` UNION SELECT '26-03-02' ORDER BY 1`,
		`SELECT placed_at FROM ` + o + ` UNION ALL SELECT '26-03-02 10:00'`,
		`SELECT placed_at FROM ` + o + ` EXCEPT SELECT '2026-3-2'`,
		`SELECT placed_at FROM ` + o + ` INTERSECT SELECT '24:00:00'`,
		// The results of a CASE are typed together, as coalesce types its
		// arguments: a searched CASE and a simple one.
		`SELECT id, CASE WHEN status = 'new' THEN placed_at ELSE '26-03-02' END FROM ` + o,
		`SELECT id, CASE status WHEN 'new' THEN placed_at ELSE '26-03-02' END FROM ` + o,
		`SELECT id, CASE WHEN status = 'new' THEN '26-03-02 10:00' WHEN status = 'old' THEN x.placed_at END FROM ` + o + ` x`,
		// A column named end or case, after its table, is no keyword: the
		// ELSE is still this CASE's.
		`SELECT id, CASE WHEN b.id > 1 THEN b.end ELSE '26-03-02' END FROM ` + o + ` b`,
		`SELECT id, CASE WHEN b.case > 1 THEN placed_at ELSE '26-03-02' END FROM ` + o + ` b`,
		// Beside a value that is not a string, NULL or a text column, the
		// string takes that value's type: the source's.
		`SELECT id, CASE WHEN status = 'new' THEN NULL::timestamp ELSE '26-03-02' END FROM ` + o,
		`SELECT CASE WHEN count(*) > 1 THEN max(placed_at) ELSE '26-03-02' END FROM ` + o,
		`SELECT id, CASE WHEN status = 'new' THEN $1 ELSE '26-03-02' END FROM ` + o,
		`SELECT id, CASE WHEN status = 'new' THEN placed_at + interval '1 day' ELSE '26-03-02' END FROM ` + o,
		`SELECT id, CASE WHEN status = 'new' THEN date_trunc('day', placed_at) ELSE '26-03-02' END FROM ` + o,
		// A simple CASE compares both ways: the subject a loose date, a
		// WHEN value the column.
		`SELECT id, CASE '26-03-02' WHEN placed_at THEN 1 END FROM ` + o,
		// lag's default takes its value's type.
		`SELECT id, lag(placed_at, 1, '26-03-02') OVER (ORDER BY id) FROM ` + o,
		// Not a date's form at all, beside a column of a known type.
		`SELECT id, coalesce(placed_at, '20260302') FROM ` + o,
		`SELECT id, nullif(placed_at, 'today') FROM ` + o,
	}
	for _, q := range toSource {
		if got := CopyScreen(q, routeTypes); !strings.Contains(got, looseTypedVeto) {
			t.Errorf("%s:\n  got %q, want the source for %q", q, got, looseTypedVeto)
		}
	}
	// A loose literal in parentheses, cast: judged as the literal written
	// against :: or inside CAST is (measured DIFFERENT in pgcompare).
	for q, why := range map[string]string{
		`SELECT ('26-03-02')::date AS d FROM ` + o:                                         looseTypedVeto,
		`SELECT id FROM ` + o + ` WHERE placed_at::date = CAST(('26-03-02') AS date)`:      looseTypedVeto,
		`SELECT id FROM ` + o + ` WHERE placed_at::date = ((('26-03-02')))::date`:          looseTypedVeto,
		`SELECT (('2026-03-02 10:00:00+02'))::timestamp AS t`:                              zonedTypedVeto,
		`SELECT id FROM ` + o + ` WHERE placed_at::date = CAST(('2026-03-02+02') AS date)`: zonedTypedVeto,
	} {
		if got := CopyScreen(q, routeTypes); !strings.Contains(got, why) {
			t.Errorf("%s:\n  got %q, want the source for %q", q, got, why)
		}
	}
	copyOK := []string{
		// Strings beside strings or a text column, and a nested CASE of a
		// timestamp: typed alike on both sides.
		`SELECT id, CASE WHEN status = 'new' THEN 'yes' ELSE CASE WHEN qty > 5 THEN 'maybe' ELSE 'no' END END FROM ` + o,
		`SELECT id, coalesce(note, CASE WHEN qty > 5 THEN 'x' END) FROM ` + o,
		`SELECT id, CASE WHEN status = 'new' THEN placed_at ELSE CASE WHEN qty > 5 THEN placed_at END END FROM ` + o,
		`SELECT date_part('year', placed_at) AS y FROM ` + o,
		`SELECT extract(year FROM placed_at) AS y FROM ` + o,
		`SELECT id, CASE placed_at WHEN '2026-03-02 10:00:00' THEN 1 END AS m FROM ` + o,
		`SELECT id, CASE note WHEN '26-03-02' THEN 1 END FROM ` + o,
		`SELECT id, CASE WHEN placed_at > '2026-03-02' THEN 1 ELSE 0 END FROM ` + o,
		`SELECT id, coalesce(placed_at, '2026-03-02') FROM ` + o,
		`SELECT id, coalesce(note, '26-03-02') FROM ` + o,
		`SELECT id, nullif(status, '1-2') FROM ` + o,
		`SELECT placed_at FROM ` + o + ` UNION SELECT '2026-03-02' ORDER BY 1`,
		`SELECT ('2026-03-02')::date AS d FROM ` + o,
		`SELECT id FROM ` + o + ` WHERE placed_at::date = CAST(('2026-03-02') AS date)`,
		// Results that are strings or NULL only: text on both sides.
		`SELECT id, CASE WHEN status = 'new' THEN 'a' ELSE '26-03-02' END FROM ` + o,
		`SELECT id, CASE WHEN status = 'new' THEN NULL ELSE '26-03-02' END FROM ` + o,
		`SELECT id, CASE WHEN status = 'new' THEN placed_at ELSE '2026-03-02' END FROM ` + o,
		`SELECT id, coalesce(note, '20260302') FROM ` + o,
		`SELECT id, lag(placed_at, 1, '2026-03-02 00:00:00') OVER (ORDER BY id) FROM ` + o,
		// A call's parentheses are not a literal's: trim's result is cast.
		`SELECT trim(' 2026-03-02')::date AS d FROM ` + o,
	}
	for _, q := range copyOK {
		if got := CopyScreen(q, routeTypes); got != "" {
			t.Errorf("%s:\n  sent to the source for %q, want the copy", q, got)
		}
		if toks, lexWhy := lexSQL(RewriteForCopy(q)); lexWhy != "" {
			t.Errorf("%s: not read: %s", q, lexWhy)
		} else if why := screenUntyped(toks); why != "" {
			t.Errorf("%s: vetoed without its types (%s)", q, why)
		}
	}
}
