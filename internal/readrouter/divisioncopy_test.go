package readrouter

import (
	"strings"
	"testing"
)

// wrapDivisions writes each division it can read as one of the copy's
// macros, chosen by where the quotient stands (measured on MySQL 8.0.46):
// printed as a whole select-list column, or grouped or sorted by, it is
// MySQL's printed quotient (_bintrail_div_shown); the whole first argument
// of ROUND with a whole number of decimals written is ROUND's
// (_bintrail_div_round); in arithmetic, a comparison, SUM, MIN, MAX, ABS,
// COALESCE, IFNULL, NULLIF, GREATEST or LEAST, or a select-list column of a
// subquery, it is MySQL's inner quotient (_bintrail_div). Every other
// division is left as written, and the routing port keeps the statement on
// MySQL for it (VetoOpts).
func TestWrapDivisions(t *testing.T) {
	cases := []struct{ in, want, why string }{
		// Printed.
		{"SELECT k / 7 FROM t", "SELECT _bintrail_div_shown(k, 7) FROM t", "the issue's"},
		{"SELECT k/7 FROM t", "SELECT _bintrail_div_shown(k, 7) FROM t", "no spaces"},
		{"select K / 7 from T", "select _bintrail_div_shown(K, 7) from T", "lower and upper case"},
		{"SELECT k\n/\n7 FROM t", "SELECT _bintrail_div_shown(k, 7) FROM t", "over lines"},
		{"SELECT k / 7 AS r FROM t", "SELECT _bintrail_div_shown(k, 7) AS r FROM t", "an alias"},
		{"SELECT k / 7 r, a FROM t", "SELECT _bintrail_div_shown(k, 7) r, a FROM t", "an alias without AS"},
		{"SELECT a, k / 7 FROM t", "SELECT a, _bintrail_div_shown(k, 7) FROM t", "the second column"},
		{"SELECT (k / 7) FROM t", "SELECT (_bintrail_div_shown(k, 7)) FROM t", "in parentheses"},
		{"SELECT DISTINCT k / 7 FROM t", "SELECT DISTINCT _bintrail_div_shown(k, 7) FROM t", "SELECT DISTINCT removes duplicates by the printed one"},
		{"SELECT -k / 7 FROM t", "SELECT _bintrail_div_shown(-k, 7) FROM t", "a sign before the dividend: (-k) / 7"},
		{"SELECT k / -7 FROM t", "SELECT _bintrail_div_shown(k, -7) FROM t", "a sign before the divisor"},
		{"SELECT t.k / `x`.`y` FROM t", "SELECT _bintrail_div_shown(t.k, `x`.`y`) FROM t", "qualified and quoted names"},
		{"SELECT 1.0 * COUNT(*) / NULLIF(SUM(CASE WHEN a = 1 THEN 1 ELSE 0 END), 0) FROM t",
			"SELECT _bintrail_div_shown(1.0 * COUNT(*), NULLIF(SUM(CASE WHEN a = 1 THEN 1 ELSE 0 END), 0)) FROM t", "the dividend is the product before the slash"},
		{"SELECT SUM(k) / COUNT(*) FROM t", "SELECT _bintrail_div_shown(SUM(k), COUNT(*)) FROM t", "SUM over COUNT"},
		{"SELECT k / (a + b) FROM t", "SELECT _bintrail_div_shown(k, (a + b)) FROM t", "a divisor in parentheses"},
		{"SELECT k / 7", "SELECT _bintrail_div_shown(k, 7)", "no FROM"},
		{"SELECT k / 7 FROM t UNION SELECT k / 3 FROM u", "SELECT _bintrail_div_shown(k, 7) FROM t UNION SELECT _bintrail_div_shown(k, 3) FROM u", "a UNION removes duplicates by the printed one"},
		{"SELECT a, k / 7 AS q FROM t GROUP BY a, q", "SELECT a, _bintrail_div_shown(k, 7) AS q FROM t GROUP BY a, q", "grouped by its alias: by the printed one"},
		{"SELECT a FROM t GROUP BY k / 7", "SELECT a FROM t GROUP BY _bintrail_div_shown(k, 7)", "grouped by: the printed one"},
		{"SELECT a FROM t ORDER BY k / 7, a", "SELECT a FROM t ORDER BY _bintrail_div_shown(k, 7), a", "sorted by: the printed one"},
		{"SELECT a FROM t ORDER BY a, k / 7 DESC", "SELECT a FROM t ORDER BY a, _bintrail_div_shown(k, 7) DESC", "sorted by, second"},

		// ROUND.
		{"SELECT ROUND(k / 7, 2) FROM t", "SELECT _bintrail_div_round(k, 7, 2) FROM t", "ROUND"},
		{"SELECT round ( k / 7 , 2 ) AS r FROM t", "SELECT _bintrail_div_round(k, 7, 2) AS r FROM t", "ROUND, spaces"},
		{"SELECT ROUND(k / 7) FROM t", "SELECT _bintrail_div_round(k, 7, 0) FROM t", "ROUND with no decimals"},
		{"SELECT ROUND(100.0 * SUM(CASE WHEN a <> b THEN 1 ELSE 0 END) / COUNT(*), 3) AS p FROM t",
			"SELECT _bintrail_div_round(100.0 * SUM(CASE WHEN a <> b THEN 1 ELSE 0 END), COUNT(*), 3) AS p FROM t", "Q04's"},
		{"SELECT ROUND(1.0 * l / o, 2) FROM (SELECT SUM(x) AS l, COUNT(*) AS o FROM t) b",
			"SELECT _bintrail_div_round(1.0 * l, o, 2) FROM (SELECT SUM(x) AS l, COUNT(*) AS o FROM t) b", "Q13's: a derived table's columns"},
		{"SELECT a FROM t ORDER BY ROUND(k / 7, 2)", "SELECT a FROM t ORDER BY _bintrail_div_round(k, 7, 2)", "ROUND in ORDER BY"},
		{"SELECT ROUND(k / 7 * 100, 2) FROM t", "SELECT ROUND(_bintrail_div(k, 7) * 100, 2) FROM t", "ROUND of arithmetic: the inner one (and RoundVeto's to decide)"},

		// The inner quotient.
		{"SELECT k / 7 * 100 FROM t", "SELECT _bintrail_div(k, 7) * 100 FROM t", "arithmetic"},
		{"SELECT 1 - k / 7 FROM t", "SELECT 1 - _bintrail_div(k, 7) FROM t", "a minus before: binary"},
		{"SELECT a - -k / 7 FROM t", "SELECT a - _bintrail_div(-k, 7) FROM t", "a binary and a unary minus"},
		{"SELECT a * -k / 7 FROM t", "SELECT _bintrail_div_shown(a * -k, 7) FROM t", "a product with a sign"},
		{"SELECT k / 7 / 3 FROM t", "SELECT _bintrail_div(_bintrail_div(k, 7), 3) FROM t", "a quotient divided again: left to right, the outer one inner too"},
		{"SELECT k / (a / b) FROM t", "SELECT _bintrail_div_shown(k, (_bintrail_div(a, b))) FROM t", "a quotient divisor: printed by the dividend's scale, inner decimals from both"},
		{"SELECT CASE WHEN a THEN 1 ELSE 2 END, k / 7 FROM t", "SELECT CASE WHEN a THEN 1 ELSE 2 END, _bintrail_div_shown(k, 7) FROM t", "a CASE column before"},
		{"SELECT DISTINCT SUM(k / 3) FROM t GROUP BY a", "", "an inner quotient under a DISTINCT"},
		{"SELECT a FROM t WHERE a IN (1, k / 7)", "SELECT a FROM t WHERE a IN (1, _bintrail_div(k, 7))", "an IN list"},
		{"SELECT k / 7 > 1 FROM t", "SELECT _bintrail_div(k, 7) > 1 FROM t", "compared in the select list"},
		{"SELECT a % b / 7 FROM t", "SELECT _bintrail_div_shown(a % b, 7) FROM t", "% binds as / does"},
		{"SELECT a FROM t WHERE k / 3 > 1", "SELECT a FROM t WHERE _bintrail_div(k, 3) > 1", "WHERE"},
		{"SELECT a FROM t WHERE 1 < k / 3 AND b = 2", "SELECT a FROM t WHERE 1 < _bintrail_div(k, 3) AND b = 2", "WHERE, on the right"},
		{"SELECT a FROM t WHERE k / 3 BETWEEN 1 AND 2", "SELECT a FROM t WHERE _bintrail_div(k, 3) BETWEEN 1 AND 2", "BETWEEN"},
		{"SELECT a FROM t WHERE k / 3 IN (1, 2)", "SELECT a FROM t WHERE _bintrail_div(k, 3) IN (1, 2)", "IN"},
		{"SELECT a, SUM(k) FROM t GROUP BY a HAVING SUM(k) / COUNT(*) > 2", "SELECT a, SUM(k) FROM t GROUP BY a HAVING _bintrail_div(SUM(k), COUNT(*)) > 2", "HAVING"},
		{"SELECT CASE WHEN k / 3 > 1 THEN 1 ELSE 0 END FROM t", "SELECT CASE WHEN _bintrail_div(k, 3) > 1 THEN 1 ELSE 0 END FROM t", "a CASE's condition"},
		{"SELECT SUM(k / 3), MAX(k / 3), ABS(k / 3) FROM t", "SELECT SUM(_bintrail_div(k, 3)), MAX(_bintrail_div(k, 3)), ABS(_bintrail_div(k, 3)) FROM t", "SUM, MAX, ABS"},
		{"SELECT COALESCE(k / 3, 0), IFNULL(k / 3, 0), NULLIF(k / 3, 0) FROM t", "SELECT COALESCE(_bintrail_div(k, 3), 0), IFNULL(_bintrail_div(k, 3), 0), NULLIF(_bintrail_div(k, 3), 0) FROM t", "COALESCE, IFNULL, NULLIF"},
		{"SELECT q FROM (SELECT k / 7 AS q FROM t) d", "SELECT q FROM (SELECT _bintrail_div(k, 7) AS q FROM t) d", "a derived table hands on the inner one"},
		{"SELECT a, (SELECT k / 7 FROM u LIMIT 1) FROM t", "SELECT a, (SELECT _bintrail_div(k, 7) FROM u LIMIT 1) FROM t", "a scalar subquery hands on the inner one"},
		{"WITH c AS (SELECT k / 7 AS q FROM t) SELECT q FROM c", "WITH c AS (SELECT _bintrail_div(k, 7) AS q FROM t) SELECT q FROM c", "a WITH hands on the inner one"},
		{"SELECT a, k / 7 AS q FROM t HAVING q > 0.5", "SELECT a, _bintrail_div(k, 7) AS q FROM t HAVING q > 0.5", "HAVING its alias compares the inner one"},
		{"SELECT a FROM t ORDER BY k / 7 * 2", "SELECT a FROM t ORDER BY _bintrail_div(k, 7) * 2", "sorted by arithmetic: the inner one, ties aside"},

		// Left as written.
		{"SELECT FLOOR(k / 7), CEIL(k / 3), CEILING(k / 3) FROM t", "", "FLOOR and CEIL of a quotient are a BIGINT on MySQL"},
		{"SELECT FLOOR(k / 7 * 100) FROM t", "", "FLOOR of arithmetic"},
		{"SELECT CONCAT(k / 7), LENGTH(k / 7), CAST(k / 7 AS CHAR) FROM t", "", "text of the printed quotient"},
		{"SELECT CASE WHEN a THEN k / 7 ELSE 0 END FROM t", "", "a CASE's value"},
		{"SELECT IF(a, k / 7, 0) FROM t", "", "IF's value"},
		{"SELECT k / ? FROM t", "", "a placeholder"},
		{"SELECT ? / k FROM t", "", "a placeholder dividend"},
		{"SELECT k / NULL FROM t", "", "NULL written"},
		{"SELECT k / TRUE FROM t", "", "TRUE written"},
		{"SELECT k / 'x' FROM t", "", "a string"},
		{"SELECT 7 DIV 2 / 3 FROM t", "", "DIV before"},
		{"SELECT 7 / 2 MOD 3 FROM t", "", "MOD after: also left to right, but not read"},
		{"SELECT k / 2 ^ 1 FROM t", "", "^ binds tighter"},
		{"SELECT k / 1.5e-3 FROM t", "", "an exponent with a sign"},
		{"SELECT a FROM t WHERE k / 3 = ANY (SELECT 1)", "SELECT a FROM t WHERE _bintrail_div(k, 3) = ANY (SELECT 1)", "a comparison with ANY: the inner one"},
		{"SELECT a FROM t JOIN u ON t.k / 3 = u.k", "", "a join's ON: MySQL joins by the printed one"},
		{"SELECT a FROM t JOIN u ON t.id = u.id AND t.k / 3 = u.k", "", "a join's ON, after AND"},
		{"SELECT a FROM t JOIN u ON u.k = t.k / 3", "", "a join's ON, on the right of ="},
		{"SELECT COUNT(DISTINCT k / 7) FROM t", "", "COUNT(DISTINCT)"},
		{"SELECT COUNT(*) OVER (PARTITION BY k / 7) FROM t", "", "PARTITION BY"},
		{"SELECT a FROM t GROUP BY k / 7 / 3", "", "grouped by a quotient of a quotient"},
		{"SELECT a, k / 7 * 2 AS q FROM t GROUP BY q", "", "grouped by an inner quotient's alias"},
		{"SELECT a, k / 7 * 2 FROM t GROUP BY 2", "", "grouped by an inner quotient's position"},
		{"SELECT q, COUNT(*) FROM (SELECT k / 7 AS q FROM t) d GROUP BY q", "", "grouped by a derived table's inner quotient"},
		{"SELECT DISTINCT k / 7 * 2 FROM t", "", "DISTINCT over an inner quotient"},
		{"SELECT k / 7 * 2 FROM t UNION SELECT 1", "", "a UNION over an inner quotient"},
		{"SELECT a FROM t LIMIT 10 / 2", "", "LIMIT"},
		{"SELECT `a/b`, 'c/d' FROM t", "SELECT `a/b`, 'c/d' FROM t", "no division: a quoted name and a string"},
		{"SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(ts) / 3600) * 3600) FROM t", "SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(ts) / 3600) * 3600) FROM t", "inside FROM_UNIXTIME: UnixTimeVeto's"},
		{"SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(ts) / 3600) * 3600) AS h, ROUND(a / b, 2) FROM t GROUP BY 1",
			"SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(ts) / 3600) * 3600) AS h, _bintrail_div_round(a, b, 2) FROM t GROUP BY 1", "Q04's bucket beside a ROUND: ROUND's value is MySQL's, grouped or not"},
		{"", "", "empty"},
		{"SELECT 1", "SELECT 1", "no division"},
		{"SELECT k / 7 FROM t WHERE a = 'it''s / here'", "SELECT _bintrail_div_shown(k, 7) FROM t WHERE a = 'it''s / here'", "a slash in a string"},
		{"SELECT k /* a / b */ / 7 FROM t", "SELECT _bintrail_div_shown(k /* a / b */, 7) FROM t", "a comment between, kept"},
		{"SELECT db.round(k / 7, 2) FROM t", "", "a stored function called round"},
		{"SELECT `round`(k / 7, 2) FROM t", "", "a quoted name called round"},
		{"SELECT ROUND(k / 7, -1) FROM t", "", "ROUND to tens"},
		{"SELECT ROUND(k / 7, 5) FROM t", "", "ROUND past 4 decimals: MySQL stops at the printed ones, MariaDB does not"},
		{"SELECT ROUND(k / 7, 04) FROM t", "SELECT _bintrail_div_round(k, 7, 4) FROM t", "ROUND to 4, written with a zero"},
		{"SELECT ROUND(k / 7, a) FROM t", "", "ROUND to a column's decimals"},
		{"SELECT ROUND(k / 7 / 3, 6) FROM t", "SELECT ROUND(_bintrail_div(k, 7) / 3, 6) FROM t", "ROUND of a quotient of a quotient past 4 decimals: the outer one left"},
		{"SELECT ROUND(k / 7 / 3, 2) FROM t", "SELECT _bintrail_div_round(_bintrail_div(k, 7), 3, 2) FROM t", "ROUND of a quotient of a quotient to 4 decimals or fewer"},
		{"SELECT k / 7 FROM t WHERE x = INTERVAL 1 DAY / 2", "SELECT _bintrail_div_shown(k, 7) FROM t WHERE x = INTERVAL 1 DAY / 2", "INTERVAL: that one left"},
	}
	for _, c := range cases {
		want := c.want
		if want == "" {
			want = c.in
		}
		if got := wrapDivisions(c.in); got != want {
			t.Errorf("%s: wrapDivisions(%q)\n  = %q\n want %q", c.why, c.in, got, want)
		}
	}
}

// Under MySQLDivision the copy's text holds every division wrapDivisions
// wrote and no other, and VetoOpts keeps a statement on MySQL exactly when
// one / is left as written.
func TestVetoOpts_divisionLeft(t *testing.T) {
	o := CopyOptions{MySQLDivision: true, MySQLAvg: true}
	for stmt, vetoed := range map[string]bool{
		"SELECT k / 7 FROM t":                                                  false,
		"SELECT ROUND(SUM(a) / COUNT(*), 2) FROM t":                            false,
		"SELECT FLOOR(k / 7) FROM t":                                           true,
		"SELECT k / ? FROM t":                                                  true,
		"SELECT k / 7, FLOOR(k / 7) FROM t":                                    true,
		"SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(ts) / 3600) * 3600) FROM t": false,
	} {
		got := VetoOpts(stmt, o)
		if (got == vetoDivision) != vetoed {
			t.Errorf("VetoOpts(%q) = %q, want vetoed for the division %v", stmt, got, vetoed)
		}
		text, why := ForCopyOpts(stmt, o)
		if why != "" {
			t.Errorf("ForCopyOpts(%q) refused: %s", stmt, why)
		}
		if DivisionLeft(text) != vetoed {
			t.Errorf("DivisionLeft(%q) = %v, want %v", text, !vetoed, vetoed)
		}
	}
	// Without the option every / stays on MySQL, as before.
	if got := VetoOpts("SELECT k / 7 FROM t", CopyOptions{MySQLAvg: true}); got != vetoDivision {
		t.Errorf("without MySQLDivision: %q", got)
	}
	// And the text is the same as before.
	if text, _ := ForCopyOpts("SELECT k / 7 FROM t", CopyOptions{}); text != "SELECT k / 7 FROM t" {
		t.Errorf("without MySQLDivision the text changed: %q", text)
	}
	// An expensive statement is still let past a / left as written.
	if got := HardVetoOpts("SELECT FLOOR(k / 7) FROM t", o); got != "" {
		t.Errorf("HardVetoOpts = %q, want the / relaxed", got)
	}
}

// A ROUND whose whole first argument is a division the rewrite writes as
// _bintrail_div_round is ROUND's own decimals on both sides, whatever the
// division's columns are: the macro refuses a side that is not a whole number
// or a DECIMAL. So RoundVeto lets it through with a subquery too (Q13).
func TestRoundVeto_ofAQuotient(t *testing.T) {
	for stmt, ok := range map[string]bool{
		"SELECT ROUND(1.0 * l / o, 2) FROM (SELECT SUM(x) AS l, COUNT(*) AS o FROM t) b": true,
		"SELECT ROUND(SUM(dbl) / COUNT(*), 2) FROM t":                                    true,
		"SELECT ROUND(k / 7 * 100, 2) FROM t":                                            false,
		"SELECT ROUND(k / 7, a) FROM t":                                                  false,
		"SELECT a FROM t ORDER BY ROUND(k / 7, 2)":                                       false,
		"SELECT ROUND(k / 7, 2), ROUND(dbl, 2) FROM t":                                   false,
	} {
		if got := RoundVeto(Shape(stmt), []string{"k", "x"}, []string{"dbl", "a"}); (got == "") != ok {
			t.Errorf("RoundVeto(%q) = %q, want let through %v", stmt, got, ok)
		}
	}
}

// The text of each call the rewrite writes is the statement's own text for
// each side, comments and strings in it included.
func TestWrapDivisions_keepsTheSidesText(t *testing.T) {
	in := "SELECT ROUND(SUM(CASE WHEN s = 'a/b' THEN 1 ELSE 0 END) / COUNT(*), 2) FROM t"
	got := wrapDivisions(in)
	if !strings.Contains(got, "_bintrail_div_round(SUM(CASE WHEN s = 'a/b' THEN 1 ELSE 0 END), COUNT(*), 2)") {
		t.Errorf("got %q", got)
	}
}
