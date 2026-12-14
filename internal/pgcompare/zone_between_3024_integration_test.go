//go:build integration

package pgcompare

import "github.com/dbtrail/dbtrail/internal/sqlcompare"

// zoneAndBetween are the statements of #3024, measured on PostgreSQL 16 and
// on the copy: a time zone written in a literal whose type holds none
// (timestamp, date, time), both bounds of a BETWEEN, and an operator that
// ends in + or -.
//
// PostgreSQL does not read the zone: TIMESTAMP '2026-03-02 10:00:00+02' is
// 10:00, in a session in UTC and in one in America/Bogota. The copy's engine
// (DuckDB 1.5.6) does the same with an offset glued to the seconds, refuses
// a zone's name and a time written without its seconds, and takes an offset
// PostgreSQL refuses (+16). The port's screen sends every one of them to the
// source (pgshim zonedTyped): checkRouting holds it to the lines below that
// are not EQUAL, and the EQUAL ones say what an engine that began to apply
// the offset would change.
func zoneAndBetween() []expectation {
	o, c := itOrders, itCustomers
	eq := func(stmt string) expectation { return expectation{stmt: stmt, verdict: sqlcompare.Equal} }
	refused := func(says, stmt string) expectation {
		return expectation{stmt: stmt, verdict: sqlcompare.NotOnCopy, says: says, why: "#3024: the copy refuses this spelling of a time zone"}
	}
	loose := func(stmt string) expectation {
		return expectation{stmt: stmt, verdict: sqlcompare.Different, kind: "rows", why: "a loose date: the year 2026 on PostgreSQL, 26 on the copy"}
	}
	srcErr := func(stmt string) expectation {
		return expectation{stmt: stmt, verdict: sqlcompare.SourceError, why: "PostgreSQL refuses it, and so does the copy: the port falls to the source"}
	}
	looseAs := func(kind, stmt string) expectation {
		return expectation{stmt: stmt, verdict: sqlcompare.Different, kind: kind, why: "a loose date given a timestamp's type: the year 2026 on PostgreSQL, 26 on the copy"}
	}
	return []expectation{
		// No zone: both bounds of a BETWEEN, strings and typed literals.
		eq(`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN '2026-03-02 10:00:00' AND '2026-03-03 10:00:00'`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN TIMESTAMP '2026-03-02 10:00:00' AND TIMESTAMP '2026-03-03 10:00:00'`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at NOT BETWEEN TIMESTAMP '2026-01-01 00:00:00' AND TIMESTAMP '2026-03-03 10:00:00'`),
		eq(`SELECT id FROM ` + o + ` WHERE qty NOT BETWEEN 3 AND 10`),
		eq(`SELECT name FROM ` + c + ` WHERE signup BETWEEN DATE '2025-12-01' AND DATE '2026-01-15'`),
		eq(`SELECT name FROM ` + c + ` WHERE signup BETWEEN '2025-12-01' AND '2026-01-15'`),
		// A typed literal with an offset: order 8 was placed at 10:00, and
		// is the answer to the first on both sides, to the second on neither.
		eq(`SELECT id FROM ` + o + ` WHERE placed_at = TIMESTAMP '2026-03-02 10:00:00+02'`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at = TIMESTAMP '2026-03-02 12:00:00+02'`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at = TIMESTAMP '2026-03-02 10:00:00Z'`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at = TIMESTAMP '2026-03-02T10:00:00+02:00'`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at = '2026-03-02 10:00:00+02'::timestamp`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at = CAST('2026-03-02 10:00:00+02' AS timestamp)`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at = '2026-03-02 10:00:00+02'`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at IN ('2026-03-02 10:00:00+02', '2026-03-03 12:00:00+02')`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at IN (TIMESTAMP '2026-03-02 10:00:00+02')`),
		eq(`SELECT TIMESTAMP '2026-03-02 10:00:00+02' AS t, TIMESTAMP '2026-03-02 23:30:00.25-05:30' AS u`),
		eq(`SELECT TIME '10:00:00+02' AS t`),
		eq(`SELECT name FROM ` + c + ` WHERE signup = DATE '2026-01-15 23:30:00-05'`),
		eq(`SELECT name FROM ` + c + ` WHERE signup = CAST('2026-01-15 23:30:00-05' AS date)`),
		eq(`SELECT name FROM ` + c + ` WHERE signup = '2026-01-15 23:30:00-05'::date`),
		eq(`SELECT name FROM ` + c + ` WHERE signup = '2026-01-15 23:30:00-05'`),
		eq(`SELECT DATE '2026-01-15 23:30:00-05' AS d, DATE '2026-01-15 01:30:00+05' AS e`),
		// A spelling the copy refuses: the source answers.
		refused("invalid timestamp field format", `SELECT id FROM `+o+` WHERE placed_at = TIMESTAMP '2026-03-02 10:00+02'`),
		refused("not UTC", `SELECT id FROM `+o+` WHERE placed_at = TIMESTAMP '2026-03-02 10:00:00 Europe/Paris'`),
		refused("not UTC", `SELECT id FROM `+o+` WHERE placed_at = TIMESTAMP '2026-03-02 10:00:00 +02'`),
		// An offset PostgreSQL refuses (time zone displacement out of range)
		// and the copy takes.
		{stmt: `SELECT id FROM ` + o + ` WHERE placed_at = TIMESTAMP '2026-03-02 10:00:00+16'`, verdict: sqlcompare.SourceError},
		// A zone in a bound of a BETWEEN.
		eq(`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN '2026-03-02 10:00:00' AND '2026-03-03 10:00:00+02'`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN '2026-03-02 12:00:00+02' AND '2026-03-03 10:00:00'`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at NOT BETWEEN '2026-01-01 00:00:00' AND '2026-03-03 10:00:00+02'`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN TIMESTAMP '2026-03-02 10:00:00' AND TIMESTAMP '2026-03-03 10:00:00+02'`),
		eq(`SELECT id FROM ` + o + ` WHERE (placed_at BETWEEN '2026-03-02 10:00:00' AND '2026-03-03 10:00:00+02') AND qty BETWEEN 1 AND 100`),
		eq(`SELECT name FROM ` + c + ` WHERE signup BETWEEN '2025-12-01' AND '2026-01-15 23:30:00-05'`),
		eq(`SELECT id FROM ` + o + ` WHERE seen_at BETWEEN '2026-03-02 10:00:00+00' AND '2026-03-03 12:00:00+02'`),
		refused("not UTC", `SELECT id FROM `+o+` WHERE placed_at BETWEEN '2026-03-02 10:00:00' AND '2026-03-03 10:00:00 Europe/Paris'`),
		{stmt: `SELECT id FROM ` + o + ` WHERE placed_at BETWEEN '2026-03-02 10:00:00' AND '2026-03-03 10:00:00+16'`, verdict: sqlcompare.SourceError},
		// Text in the upper bound is compared by the source's collation (b
		// sorts before Carla there, after it byte by byte), and PostgreSQL
		// refuses a number between a number and text.
		{stmt: `SELECT name FROM ` + c + ` WHERE 'b' BETWEEN 'a' AND name`, verdict: sqlcompare.Different, kind: "rows", why: "#3024: text in the upper bound of a BETWEEN, compared by collation"},
		{stmt: `SELECT id FROM ` + o + ` WHERE qty BETWEEN 1 AND note`, verdict: sqlcompare.SourceError},
		{stmt: `SELECT id FROM ` + o + ` WHERE 5 BETWEEN 1 AND note`, verdict: sqlcompare.SourceError},
		// An operator that ends in + or - is cut before it, by PostgreSQL's
		// scanner and by the copy's: =- is = and -, and !=- is one operator
		// neither has.
		eq(`SELECT id FROM ` + o + ` WHERE qty =-5`),
		eq(`SELECT id, qty+-1, qty*-2 FROM ` + o + ` WHERE qty <>-5 AND qty >=-5`),
		{stmt: `SELECT id FROM ` + o + ` WHERE qty !=-5`, verdict: sqlcompare.SourceError},
		// Grafana's $__timeFilter: RFC 3339 bounds in UTC. The screen sends
		// these to the copy (pgshim utcLiteral), so checkRouting holds each
		// to EQUAL. Order 8, placed at 2026-03-02 10:00, sits on a bound.
		eq(`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN '2026-03-02T10:00:00Z' AND '2026-03-03T10:00:00Z' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN '2026-03-01T00:00:00.000Z' AND '2026-03-02T10:00:00.000Z' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at >= '2026-03-02T10:00:00Z' AND placed_at < '2026-03-02T10:00:00.000001Z' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at = '2026-03-02 10:00:00+00' OR placed_at = '2026-03-02T10:00:00-00:00' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at = '2026-03-02T10:00:00+0000' OR placed_at = '2026-03-02 10:00:00+00:00' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE '2026-03-02T10:00:00Z' = "public"."` + o + `"."placed_at" ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` o WHERE '2026-03-02 10:00:00Z' = "o"."placed_at" ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE "placed_at" BETWEEN '2026-01-01T00:00:00Z' AND '2026-03-02T10:00:00Z' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE seen_at BETWEEN '2026-01-01T00:00:00Z' AND '2026-12-31T23:59:59.999999Z' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE "public"."` + o + `"."seen_at" >= '2026-03-02T00:00:00+0000' ORDER BY id`),
		eq(`SELECT date_trunc('day', placed_at) AS "time", count(*) FROM ` + o + ` WHERE placed_at BETWEEN '2026-01-01T00:00:00Z' AND '2026-12-31T00:00:00Z' GROUP BY 1 ORDER BY 1`),
		// A time with a time zone against a string: alike on these rows, and
		// still the source's (pgshim looseAgainst), since a few rows do not
		// measure every form of its strings.
		eq(`SELECT id FROM ` + itTimes + ` WHERE startz = '10:00:00+00' ORDER BY id`),
		eq(`SELECT id FROM ` + itTimes + ` WHERE startz = '12:00:00+02' ORDER BY id`),
		eq(`SELECT id FROM ` + itTimes + ` WHERE startz <> '12:00:00+00' ORDER BY id`),
		eq(`SELECT id FROM ` + itTimes + ` WHERE startz IN ('10:00:00+00', '08:30:00-05:30') ORDER BY id`),
		eq(`SELECT id FROM ` + itTimes + ` WHERE startz < '12:00:00+00' ORDER BY id`),
		eq(`SELECT id FROM ` + itTimes + ` WHERE startz = '10:00:00' ORDER BY id`),
		eq(`SELECT id FROM ` + itTimes + ` WHERE latez = '24:00:00+00' ORDER BY id`),
		// A loose date beyond a bare column: PostgreSQL reads '26-03-02' as
		// the year 2026, the copy as the year 26. The screen sends these to
		// the source (pgshim looseDate); checkRouting holds it to that.
		loose(`SELECT id FROM ` + o + ` WHERE placed_at IS NOT DISTINCT FROM '26-03-02 10:00:00' ORDER BY id`),
		loose(`SELECT id FROM ` + o + ` WHERE placed_at IS DISTINCT FROM '26-03-02 10:00:00' ORDER BY id`),
		loose(`SELECT id FROM ` + o + ` WHERE (placed_at) = '26-03-02 10:00:00' ORDER BY id`),
		loose(`SELECT id FROM ` + o + ` WHERE placed_at = ('26-03-02 10:00:00') ORDER BY id`),
		loose(`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) = '26-03-02' ORDER BY id`),
		loose(`SELECT id FROM ` + o + ` WHERE placed_at::date = '26-03-02' ORDER BY id`),
		// The form both sides read alike: the copy's.
		eq(`SELECT id FROM ` + o + ` WHERE placed_at IS NOT DISTINCT FROM '2026-03-02 10:00:00' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE (placed_at) = '2026-03-02 10:00:00' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE date_trunc('day', placed_at) = '2026-03-02' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at::date = '2026-03-02 10:00:00' ORDER BY id`),
		eq(`SELECT id FROM ` + o + ` WHERE CAST(placed_at AS date) = '2026-03-02 10:00' ORDER BY id`),
		// A loose date given a timestamp's type by a simple CASE, coalesce,
		// nullif or a UNION: the source's (pgshim caseLoose, coalesce, setOp).
		looseAs("null", `SELECT id, CASE placed_at WHEN '26-03-02 10:00:00' THEN 1 END AS m FROM `+o+` ORDER BY id`),
		looseAs("text", `SELECT id, coalesce(placed_at, '26-03-02') FROM `+o+` ORDER BY id`),
		looseAs("null", `SELECT id, nullif(placed_at, '26-03-02 10:00:00') FROM `+o+` ORDER BY id`),
		looseAs("text", `SELECT placed_at FROM `+o+` UNION SELECT '26-03-02' ORDER BY 1`),
		// A CASE's results typed together, a simple CASE read both ways, and
		// lag's default: the source's.
		looseAs("text", `SELECT id, CASE WHEN status = 'new' THEN placed_at ELSE '26-03-02' END FROM `+o+` ORDER BY id`),
		looseAs("text", `SELECT id, CASE status WHEN 'new' THEN placed_at ELSE '26-03-02' END FROM `+o+` ORDER BY id`),
		{stmt: `SELECT id, CASE '26-03-02 10:00:00' WHEN placed_at THEN 1 END AS m FROM ` + o + ` ORDER BY id`, verdict: sqlcompare.SourceError,
			why: "a loose date as a simple CASE's subject, compared with a timestamp: PostgreSQL refuses it, the copy answered"},
		looseAs("text", `SELECT id, lag(placed_at, 1, '26-03-02') OVER (ORDER BY id) FROM `+o+` ORDER BY id`),
		// Beside strings or NULL only, a loose date is text on both sides:
		// the copy's.
		{stmt: `SELECT id, CASE WHEN status = 'new' THEN 'a' ELSE '26-03-02' END FROM ` + o + ` ORDER BY id`, verdict: sqlcompare.Equal, stay: true},
		{stmt: `SELECT id, CASE WHEN status = 'new' THEN NULL ELSE '26-03-02' END FROM ` + o + ` ORDER BY id`, verdict: sqlcompare.Equal, stay: true},
		// PostgreSQL refuses a CASE, coalesce or nullif of strings only
		// beside a timestamp, and date_part or extract of a string; so does
		// the copy (checkRouting runs each), and the port falls to the source.
		srcErr(`SELECT id, CASE WHEN status = 'new' THEN placed_at ELSE CASE WHEN qty > 5 THEN '26-03-02' END END FROM ` + o + ` ORDER BY id`),
		srcErr(`SELECT id, coalesce(placed_at, CASE WHEN qty > 5 THEN '26-03-02' END) FROM ` + o + ` ORDER BY id`),
		srcErr(`SELECT id, coalesce(placed_at, nullif('26-03-02', '')) FROM ` + o + ` ORDER BY id`),
		srcErr(`SELECT date_part('year', '26-03-02') AS y FROM ` + o + ` WHERE id = 1`),
		srcErr(`SELECT extract(year FROM '26-03-02') AS y FROM ` + o + ` WHERE id = 1`),
		// A string beside arithmetic on a timestamp: the copy does not
		// choose a function for it, so it never answered otherwise.
		{stmt: `SELECT id, placed_at - '26-03-02' AS d FROM ` + o + ` ORDER BY id`, verdict: sqlcompare.NotOnCopy, says: "Could not choose a best candidate function",
			why: "a string beside arithmetic on a timestamp: the copy does not choose a function for it"},
		// Not a date's form at all beside a timestamp: the copy fails to
		// read it, so it never answered otherwise.
		{stmt: `SELECT id, coalesce(placed_at, '20260302') FROM ` + o + ` ORDER BY id`, verdict: sqlcompare.NotOnCopy, says: "invalid timestamp field format",
			why: "a string not in a date's form beside a timestamp: the copy does not read it as one"},
		// A loose literal in parentheses, cast: the source's.
		looseAs("rows", `SELECT ('26-03-02')::date AS d FROM `+o+` WHERE id = 1`),
		looseAs("rows", `SELECT id FROM `+o+` WHERE placed_at::date = CAST(('26-03-02') AS date) ORDER BY id`),
		// A date against a moment in UTC: alike on both sides.
		eq(`SELECT name FROM ` + c + ` WHERE (signup) = '2026-01-15 10:00:00Z' ORDER BY name`),
		eq(`SELECT id FROM ` + o + ` WHERE placed_at::date = '2026-03-02T10:00:00Z' ORDER BY id`),
		loose(`SELECT id FROM ` + o + ` WHERE placed_at BETWEEN ('26-03-01') AND ('26-03-05') ORDER BY id`),
	}
}
