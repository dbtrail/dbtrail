package readrouter

import (
	"regexp"
	"strings"
	"testing"
)

// avgRoutedOpts are the options the routing port runs with (shim copyOpts).
var avgRoutedOpts = CopyOptions{MySQLClockKeywords: true, MySQLDateFunctions: true, MySQLDateSub: true, MySQLDateAdd: true, MySQLTimestampDiff: true, MySQLAvg: true}

// #2920: under routing AVG(x) and AVG(DISTINCT x) are sent to the copy as its
// exact average of whole numbers. Every call is written, or the statement is
// refused; the port without routing (no MySQLAvg) sends AVG as written.
func TestForCopyOpts_avg_2920(t *testing.T) {
	written := map[string]string{
		"SELECT AVG(k) FROM t":                        "SELECT _bintrail_avg(k) FROM t",
		"SELECT avg (k) FROM t":                       "SELECT _bintrail_avg(k) FROM t",
		"SELECT Avg(\nk\n) FROM t":                    "SELECT _bintrail_avg(k\n) FROM t",
		"SELECT AVG(`k`) FROM `t`":                    `SELECT _bintrail_avg("k") FROM "t"`,
		"SELECT AVG(DISTINCT k) FROM t":               "SELECT _bintrail_avg_distinct(k) FROM t",
		"SELECT AVG(distinct(k)) FROM t":              "SELECT _bintrail_avg_distinct((k)) FROM t",
		"SELECT AVG(DISTINCT t.k), AVG(t.b) a FROM t": "SELECT _bintrail_avg_distinct(t.k), _bintrail_avg(t.b) a FROM t",
		"SELECT g, AVG(k) FROM t GROUP BY g":          "SELECT g, _bintrail_avg(k) FROM t GROUP BY g",
		"SELECT AVG(k) FROM t WHERE s = 'AVG(k)'":     "SELECT _bintrail_avg(k) FROM t WHERE s = 'AVG(k)'",
		"SELECT AVG(k) /* AVG(x) */ FROM t":           "SELECT _bintrail_avg(k) /* AVG(x) */ FROM t",
		"SELECT avg, avg_k FROM t":                    "SELECT avg, avg_k FROM t",
		"SELECT myavg(k), average(k) FROM t":          "SELECT myavg(k), average(k) FROM t",
		"SELECT AVG(DISTINCTROW k) FROM t":            "SELECT _bintrail_avg_exact(DISTINCTROW k) FROM t", // MySQL's error; the copy's too
		"SELECT AVG(distinct_k) FROM t":               "SELECT _bintrail_avg(distinct_k) FROM t",
		"SELECT ROUND(AVG(k), 2) FROM t":              "SELECT ROUND(_bintrail_avg_round(k, 2), 2) FROM t", // RoundVeto keeps it on MySQL unless it is expensive (#3515)
	}
	for stmt, want := range written {
		got, why := ForCopyOpts(stmt, avgRoutedOpts)
		if why != "" || got != want {
			t.Errorf("ForCopyOpts(%q) = %q, %q; want %q", stmt, got, why, want)
		}
		// Without the option the copy gets AVG as written.
		if plain, _ := ForCopyOpts(stmt, CopyOptions{}); strings.Contains(plain, "_bintrail_avg") {
			t.Errorf("ForCopyOpts(%q) without MySQLAvg = %q, want AVG as written", stmt, plain)
		}
	}
	refused := []string{
		"SELECT AVG/**/(k) FROM t",          // a comment before the parenthesis is not read
		"SELECT t.avg(k) FROM t",            // a stored function on MySQL
		"SELECT `db`.avg(k) FROM t",         //
		"SELECT AVG(",                       // a prepared statement's piece cut at a placeholder
		"SELECT AVG(k, b) FROM t",           // two arguments: MySQL's error
		"SELECT AVG() FROM t",               //
		"SELECT AVG(k) + AVG/**/(b) FROM t", // one written, one not
	}
	for _, stmt := range refused {
		if got, why := ForCopyOpts(stmt, avgRoutedOpts); why != VetoAvgLeft {
			t.Errorf("ForCopyOpts(%q) = %q, %q; want refused %q", stmt, got, why, VetoAvgLeft)
		}
	}
}

// Under routing an AVG no longer stops at the veto list when every call is
// written as the macro: what it is given is AvgVeto's, once the types are
// known. MEDIAN still stops there, and so does an AVG left unwritten.
func TestVetoOpts_avg_2920(t *testing.T) {
	pass := []string{
		"SELECT AVG(k) FROM t",
		"SELECT avg (k) FROM t",
		"SELECT g, AVG(DISTINCT k) FROM t GROUP BY g ORDER BY g",
		"SELECT AVG(`k`) AS `a` FROM `t`",
	}
	for _, stmt := range pass {
		if got := VetoOpts(stmt, avgRoutedOpts); got != "" {
			t.Errorf("VetoOpts(%q) = %q, want none (AvgVeto decides)", stmt, got)
		}
		if got := Veto(stmt); got != vetoAvg {
			t.Errorf("Veto(%q) without the options = %q, want %q", stmt, got, vetoAvg)
		}
	}
	kept := map[string]string{
		"SELECT AVG/**/(k) FROM t":                VetoAvgLeft,
		"SELECT t.avg(k) FROM t":                  VetoAvgLeft,
		"SELECT MEDIAN(k) OVER () FROM t":         vetoMedian,
		"SELECT AVG(k), MEDIAN(k) OVER () FROM t": vetoMedian,
		"SELECT AVG(k) / 2 FROM t":                vetoDivision,
		"SELECT _bintrail_avg(k) FROM t":          vetoCopyMacro,
		"SELECT _bintrail_avg_of(k, 1) FROM t":    vetoCopyMacro,
	}
	for stmt, want := range kept {
		if got := VetoOpts(stmt, avgRoutedOpts); got != want {
			t.Errorf("VetoOpts(%q) = %q, want %q", stmt, got, want)
		}
	}
}

// AvgVeto (#2920): the copy answers an AVG only of a bare whole-number
// column, as a whole column of the select list, named nowhere after it.
func TestAvgVeto_2920(t *testing.T) {
	whole := []string{"k", "b", "u", "ti", "bo", "Ä"}
	other := []string{"dc", "dbl", "f", "s", "dt", "id2"}
	answered := []string{
		"SELECT AVG(k) FROM t",
		"SELECT AVG(k), AVG(b), AVG(u), AVG(ti), AVG(bo) FROM t",
		"SELECT g, AVG(k) FROM t GROUP BY g",
		"SELECT g, COUNT(*), AVG(k) FROM t GROUP BY g ORDER BY g",
		"SELECT g AS bucket, COUNT(*), AVG(k) FROM t GROUP BY bucket ORDER BY bucket", // the issue's shape, over a column
		"SELECT g, AVG(k) FROM t GROUP BY g ORDER BY 1",
		"SELECT g, AVG(k) FROM t GROUP BY 1 ORDER BY 1 DESC",
		"SELECT COUNT(*), AVG(k) FROM t ORDER BY 1", // COUNT(*) is one item, not a star
		"SELECT g * 2, AVG(k) FROM t GROUP BY g",
		"SELECT *, AVG(k) FROM t GROUP BY id ORDER BY id", // a star and no position
		"SELECT g, AVG(k) AS a FROM t GROUP BY g ORDER BY g LIMIT 2",
		"SELECT AVG(k) a FROM t",
		"SELECT AVG(k) AS `my avg` FROM t",
		"SELECT AVG(DISTINCT k) FROM t",
		"SELECT AVG(DISTINCT(k)) FROM t",
		"SELECT AVG(t.k), AVG(db.t.k) FROM db.t",
		"SELECT AVG(`k`) FROM t",
		"SELECT AVG((k)) FROM t",
		"SELECT AVG( k ) FROM t",
		"SELECT avg (k) FROM t",
		"SELECT AVG(K) FROM t", // MySQL folds a column's name
		"SELECT AVG(ä) FROM t",
		"SELECT AVG(k) FROM t WHERE k > 0 AND s = 'AVG(dbl)'",
		"SELECT AVG(k) FROM t;",
		"SELECT AVG(k) FROM t HAVING COUNT(*) > 1",
		"SELECT avg, AVG(k) FROM t",
		"SELECT COUNT(DISTINCT g), AVG(k) FROM t",
		"SELECT SQL_NO_CACHE g, AVG(k) FROM t GROUP BY g",
		"SELECT g FROM t", // no AVG
	}
	for _, s := range answered {
		if got := AvgVeto(Shape(s), whole, other); got != "" {
			t.Errorf("AvgVeto(%q) = %q, want none", s, got)
		}
	}
	kept := []string{
		// Not a whole-number column.
		"SELECT AVG(dbl) FROM t",
		"SELECT AVG(f) FROM t",
		"SELECT AVG(s) FROM t",
		"SELECT AVG(dt) FROM t",
		"SELECT AVG(nowhere) FROM t",
		"SELECT AVG(id2) FROM t",
		"SELECT AVG(LENGTH(s)) FROM t", // the issue's: an expression the router does not type
		"SELECT g AS bucket, COUNT(*), AVG(LENGTH(s)) FROM t GROUP BY bucket ORDER BY bucket",
		"SELECT AVG(k + 1) FROM t",
		"SELECT AVG(-k) FROM t",
		"SELECT AVG(1) FROM t",
		"SELECT AVG(?) FROM t",
		"SELECT AVG(ALL k) FROM t",
		"SELECT AVG(DISTINCTROW k) FROM t",
		"SELECT AVG(k), AVG(dbl) FROM t",
		"SELECT AVG(k) FROM t", // below, with k a DOUBLE in another table
		// Used other than as a whole column of the select list.
		"SELECT AVG(k) * 3 FROM t",
		"SELECT AVG(k) + 0 FROM t",
		"SELECT -AVG(k) FROM t",
		"SELECT AVG(k) > 2.3333 FROM t",
		"SELECT AVG(k) = 2.3333 FROM t",
		"SELECT ROUND(AVG(k), 1) FROM t",
		"SELECT CASE WHEN AVG(k) > 1 THEN 1 END FROM t",
		"SELECT COALESCE(AVG(k), 0) FROM t",
		"SELECT (AVG(k)) FROM t",
		"SELECT AVG(k) OVER () FROM t",
		"SELECT AVG(k) OVER w FROM t WINDOW w AS ()",
		"SELECT AVG(k) over FROM t",
		"SELECT DISTINCT AVG(k) FROM t",
		"SELECT DISTINCT g, AVG(k) FROM t GROUP BY g",
		"SELECT AVG(k) AS '' FROM t",
		"SELECT AVG(k) 'a' FROM t",
		`SELECT AVG(k) AS "a" FROM t`, // a string on MySQL, its name not read
		`SELECT AVG("k") FROM t`,      // the average of a string on MySQL
		"SELECT DISTINCTROW g, AVG(k) FROM t GROUP BY g",
		"SELECT SQL_NO_CACHE DISTINCT g, AVG(k) FROM t GROUP BY g",
		"SELECT g FROM t GROUP BY g HAVING AVG(k) > 1",
		"SELECT g, AVG(k) a FROM t GROUP BY g HAVING a > 2.3333",
		"SELECT g, AVG(k) a FROM t GROUP BY g ORDER BY a",
		"SELECT g, AVG(k) AS `A` FROM t GROUP BY g ORDER BY `a` DESC",
		"SELECT g, AVG(k) FROM t GROUP BY g ORDER BY 2",
		"SELECT g, AVG(k) FROM t GROUP BY g ORDER BY 2 DESC, 1",
		"SELECT g, AVG(k) FROM t GROUP BY g ORDER BY (2)",
		"SELECT g, AVG(k) FROM t GROUP BY g ORDER BY `AVG(k)`",
		"SELECT g FROM t ORDER BY AVG(k)",
		"SELECT g FROM t WHERE AVG(k) > 1",
		// A name the statement may define itself, or a set operation.
		"SELECT AVG(k) FROM (SELECT dbl AS k FROM t) x",
		"WITH x AS (SELECT dbl AS k FROM t) SELECT AVG(k) FROM x",
		"SELECT AVG(k) FROM t WHERE k IN (SELECT k FROM t)",
		"SELECT g, AVG(k) FROM t GROUP BY g WITH ROLLUP",
		"SELECT AVG(k) FROM t UNION SELECT AVG(b) FROM t",
		"(SELECT AVG(k) FROM t)",
		// A stored function on MySQL, or an AVG MySQL does not read as one.
		"SELECT t.avg(k) FROM t",
		`SELECT "db".avg(k) FROM t`,
		"SELECT AVG(k FROM t",
	}
	for _, s := range kept {
		o := other
		if s == "SELECT AVG(k) FROM t" {
			o = append(append([]string(nil), other...), "k")
		}
		if got := AvgVeto(Shape(s), whole, o); got == "" {
			t.Errorf("AvgVeto(%q) = none, want a reason", s)
		}
	}
	// No column known: every AVG over a column stays on MySQL.
	if got := AvgVeto(Shape("SELECT AVG(k) FROM t"), nil, nil); got != VetoAvgArgument {
		t.Errorf("AvgVeto with no columns known = %q, want %q", got, VetoAvgArgument)
	}
	if got := ShapeOf("SELECT AVG(k) FROM t").AvgVeto(whole, other); got != "" {
		t.Errorf("StatementShape.AvgVeto = %q, want none", got)
	}
}

// AvgVeto reads the statement in one pass whatever its length.
func TestAvgVeto_long_2920(t *testing.T) {
	stmt := "SELECT " + strings.Repeat("AVG(k), ", 20000) + "AVG(k) FROM t ORDER BY " + strings.Repeat("1, ", 20000) + "1"
	if got := AvgVeto(Shape(stmt), []string{"k"}, nil); got != VetoAvgPlace {
		t.Errorf("AvgVeto(20001 AVGs ordered by the first) = %q, want %q", got, VetoAvgPlace)
	}
}

// A * or t.* in the select list stands for many columns, so a column
// position in ORDER BY or GROUP BY may name the AVG although it counts one
// item for the star (#2920 review): SELECT *, AVG(k) FROM ev ORDER BY 13.
func TestAvgVeto_star_2920(t *testing.T) {
	whole := []string{"k"}
	kept := []string{
		"SELECT *, AVG(k) FROM ev GROUP BY id ORDER BY 13",
		"SELECT *, AVG(k) FROM ev GROUP BY id ORDER BY 1",
		"SELECT g.*, AVG(t.k) FROM g JOIN t ON t.gid = g.id GROUP BY g.id ORDER BY 3",
		"SELECT g.*, AVG(t.k) FROM g JOIN t ON t.gid = g.id GROUP BY 1 ORDER BY g.id",
		"SELECT SQL_NO_CACHE *, AVG(k) FROM ev GROUP BY id ORDER BY 13 DESC",
		"SELECT AVG(k), * FROM ev GROUP BY id ORDER BY 2",
		"SELECT `db`.`g`.*, AVG(k) FROM db.g GROUP BY id ORDER BY 3",
	}
	for _, s := range kept {
		if got := AvgVeto(Shape(s), whole, nil); got != VetoAvgStar && got != VetoAvgPlace {
			t.Errorf("AvgVeto(%q) = %q, want %q", s, got, VetoAvgStar)
		}
	}
	// The star alone, with no position, is answered; so is a position with no star.
	for _, s := range []string{"SELECT *, AVG(k) FROM ev GROUP BY id ORDER BY id", "SELECT id, AVG(k) FROM ev GROUP BY id ORDER BY 1"} {
		if got := AvgVeto(Shape(s), whole, nil); got != "" {
			t.Errorf("AvgVeto(%q) = %q, want none", s, got)
		}
	}
	// The star's own reason, where only the star makes the position unsafe.
	if got := AvgVeto(Shape("SELECT *, AVG(k) FROM ev GROUP BY id ORDER BY 13"), whole, nil); got != VetoAvgStar {
		t.Errorf("star and a position: %q, want %q", got, VetoAvgStar)
	}
}

// Each cause has its own reason.
func TestAvgVeto_reasons_2920(t *testing.T) {
	whole, other := []string{"k"}, []string{"dc"}
	want := map[string]string{
		"SELECT AVG(dc) FROM t":                             VetoAvgArgument,
		"SELECT AVG(LENGTH(s)) FROM t":                      VetoAvgArgument,
		"SELECT AVG(k) * 3 FROM t":                          VetoAvgPlace,
		"SELECT g FROM t GROUP BY g HAVING AVG(k) > 1":      VetoAvgPlace,
		"SELECT g, AVG(k) FROM t GROUP BY g ORDER BY 2":     VetoAvgPlace,
		"SELECT DISTINCT g, AVG(k) FROM t GROUP BY g":       VetoAvgPlace,
		"SELECT AVG(k) FROM t WHERE k IN (SELECT k FROM t)": VetoAvgShape,
		"SELECT AVG(k) FROM t UNION SELECT AVG(k) FROM t":   VetoAvgShape,
		"SELECT t.avg(k) FROM t":                            VetoAvgShape,
	}
	for s, w := range want {
		if got := AvgVeto(Shape(s), whole, other); got != w {
			t.Errorf("AvgVeto(%q) = %q, want %q", s, got, w)
		}
	}
	seen := map[string]bool{}
	for _, r := range []string{VetoAvgArgument, VetoAvgPlace, VetoAvgShape, VetoAvgStar} {
		if seen[r] {
			t.Errorf("two causes share the reason %q", r)
		}
		seen[r] = true
	}
}

// A backtick-quoted `avg`(k) is an unknown function on MySQL (an error); the
// copy would read "avg"(k) as its own average, a DOUBLE. The veto on a quoted
// name before a parenthesis keeps it on MySQL, with or without the routing
// option; this pins that it covers AVG and MEDIAN.
func TestVetoOpts_quotedAvg_2920(t *testing.T) {
	for _, stmt := range []string{"SELECT `avg`(k) FROM t", "SELECT `AVG` (k) FROM t", "SELECT `median`(k) OVER () FROM t", "SELECT 1 + `avg`(k) FROM t"} {
		for _, o := range []CopyOptions{avgRoutedOpts, {}} {
			if got := VetoOpts(stmt, o); got != vetoNameCall {
				t.Errorf("VetoOpts(%q, MySQLAvg=%v) = %q, want %q", stmt, o.MySQLAvg, got, vetoNameCall)
			}
		}
	}
	// A column named avg, not called, is not a call.
	if got := VetoOpts("SELECT `avg` FROM t", avgRoutedOpts); got != "" {
		t.Errorf("a column named avg: %q, want none", got)
	}
}

// #3388: which macro an AVG is written as: _bintrail_avg over a column,
// _bintrail_avg_exact over an expression the copy types as MySQL does, and
// _bintrail_avg_int, of whole numbers alone, wherever it may not. Names are
// followed through subqueries and WITHs.
func TestAvgSources_3388(t *testing.T) {
	for _, g := range []struct {
		macro string
		stmts []string
	}{
		{"_bintrail_avg", []string{
			"SELECT AVG(dc) FROM t",
			"SELECT AVG(t.`dc`) FROM t",
			"SELECT AVG((dc)) FROM t",
			"SELECT cat, ROUND(AVG(precio), 2) AS precio FROM t GROUP BY cat",
			"SELECT cat, AVG(precio) AS precio FROM t GROUP BY cat ORDER BY cat",
			"SELECT AVG(precio) precio, AVG(`precio`) AS `p` FROM t",
			"SELECT a / precio, AVG(precio) FROM t",
			"SELECT k / 2, AVG(precio) FROM t",
			"SELECT k / 2 AS precio, AVG(precio) FROM t",
			"SELECT AVG(precio), k / 2 AS precio FROM t WHERE k > ?",
			"WITH w AS (SELECT cat, AVG(precio) AS precio FROM t GROUP BY cat) SELECT cat, precio FROM w",
			"SELECT AVG(total) FROM (SELECT total FROM t) x",
			"SELECT AVG(precio) FROM (SELECT k / precio, precio FROM t) x",
			"SELECT AVG(v) FROM (SELECT f AS v FROM t) x",
			"SELECT AVG(price) FROM (SELECT price, FLOOR(price / 10) * 10 AS price_from FROM t) x GROUP BY price_from",
			"SELECT ROUND(100.0 * SUM(a) / COUNT(*), 2), AVG(dc) FROM t",
			"SELECT AVG(dc) FROM t WHERE (k) IN (SELECT k FROM u) AND (a) OR (b)",
			"SELECT SUM(SUM(a)) OVER (), AVG(dc) FROM t",
		}},
		{"_bintrail_avg_distinct", []string{"SELECT AVG(DISTINCT dc) FROM t", "SELECT AVG(DISTINCT(dc)) AS dc FROM t"}},
		{"_bintrail_avg_exact_distinct", []string{"SELECT AVG(DISTINCT a * b) FROM t"}},
		{"_bintrail_avg_exact", []string{
			"SELECT AVG(a * b) FROM t",
			"SELECT AVG(a * (1 - b) + 1.50) FROM t",
			"SELECT AVG(-dc) FROM t",
			"SELECT AVG(f * 2) FROM t",
			"SELECT AVG(COALESCE(dc, 0)) FROM t",
			"SELECT AVG(ifnull( t.`dc` , 0 )) FROM t",
			"SELECT AVG(a * COALESCE(dc, 0)) FROM t",
			"SELECT AVG(CASE WHEN a THEN COALESCE(dc, 0) END) FROM t",
			"SELECT AVG(CASE WHEN s = 'x' THEN dc END) FROM t",
			"SELECT AVG(CASE WHEN a / b > 1 THEN dc ELSE 0 END) FROM t",
			"SELECT AVG(CASE WHEN a THEN d6 WHEN b THEN 2 ELSE 1 END) FROM t",
			"SELECT AVG(CASE s WHEN 'x' THEN dc WHEN 'y' THEN dc ELSE NULL END) FROM t",
			"SELECT AVG(CASE WHEN a THEN CASE WHEN b THEN dc ELSE 0 END ELSE 1 END) FROM t",
			"SELECT AVG(total) FROM (SELECT SUM(dc) AS total FROM t GROUP BY g) x",
			"SELECT AVG(total) FROM (SELECT SUM(dc) total, g / 3 AS q FROM t GROUP BY g) x",
			"SELECT AVG(r) FROM (SELECT v AS r FROM (SELECT f * 2 AS v FROM t) x) y",
			"WITH w AS (SELECT g, SUM(a * b) AS total, COUNT(*) AS n FROM t GROUP BY g), v AS (SELECT w.*, NTILE(4) OVER (ORDER BY total) AS q FROM w) SELECT q, ROUND(AVG(total), 2) AS total FROM v GROUP BY q",
			"WITH f AS (SELECT c, CASE WHEN EXISTS (SELECT 1 FROM o) THEN 0 ELSE 1 END AS churned FROM t) SELECT AVG(CASE WHEN f.churned = 1 THEN c.balance END) FROM f JOIN c ON c.c = f.c",
			"SELECT k * 2 AS q FROM t GROUP BY k ORDER BY AVG(q)",
		}},
		{"_bintrail_avg_int", []string{
			"SELECT AVG(k / 2) FROM t",
			"SELECT AVG(CAST(dc AS DECIMAL)) FROM t",
			"SELECT AVG(ROUND(dc, 1)) FROM t",
			"SELECT AVG(COALESCE(dc, 1)) FROM t",
			"SELECT AVG(COALESCE(dc, d6)) FROM t",
			"SELECT AVG(COALESCE(dc * 2, 0)) FROM t",
			"SELECT AVG(db.COALESCE(dc, 0)) FROM t",
			"SELECT AVG(NULLIF(dc, 0)) FROM t",
			"SELECT AVG(IF(a, dc, 0)) FROM t",
			"SELECT AVG(dc % 3) FROM t",
			"SELECT AVG(MOD(dc, 3)) FROM t",
			"SELECT AVG('1.5') FROM t",
			"SELECT AVG(CASE WHEN a THEN dc ELSE '0' END) FROM t",
			"SELECT AVG(CASE WHEN a THEN dc ELSE d6 END) FROM t",
			"SELECT AVG(CASE WHEN a THEN dc ELSE 0.000001 END) FROM t",
			"SELECT AVG(CASE WHEN a THEN dc) FROM t",
			"SELECT AVG(CASE WHEN a THEN CASE WHEN b THEN dc ELSE d6 END ELSE 1 END) FROM t",
			"SELECT k / 2 AS q FROM t GROUP BY k HAVING AVG(q) > 1",
			"SELECT k / 2 AS q FROM t GROUP BY k ORDER BY AVG(q)",
			"SELECT AVG(q) FROM (SELECT k / 2 AS q FROM t) x",
			"SELECT AVG(q) AS q FROM (SELECT k / 2 AS q FROM t) x",
			"SELECT AVG(Q) FROM (SELECT k / 2 q FROM t) x",
			"SELECT AVG(q) FROM (SELECT (k / 2)q FROM t) x",
			"SELECT AVG(x.`q`) FROM (SELECT k / 2 AS `q` FROM t) x",
			"SELECT AVG(q) FROM (SELECT k / 2 AS 'q' FROM t) x",
			"SELECT AVG(q) FROM (SELECT 1 AS a, (k / 2) AS q) x",
			"SELECT AVG(q) FROM (SELECT k, k / 2 AS q LIMIT 1) x",
			"SELECT AVG(r) FROM (SELECT q AS r FROM (SELECT k / 2 AS q FROM t) x) y",
			"SELECT AVG(r) FROM (SELECT q + 1 AS r FROM (SELECT k / 2 AS q FROM t) x) y",
			"SELECT AVG(r + 1) FROM (SELECT SUM(q) AS r FROM (SELECT k / 2 AS q FROM t) x) y",
			"WITH w AS (SELECT AVG(dc) AS v FROM t GROUP BY g) SELECT AVG(v) FROM w",
			"WITH w(v) AS (SELECT k / 2 FROM t) SELECT AVG(v) FROM w",
			"WITH w (a, `v`) AS (TABLE a) SELECT AVG(v) FROM w",
			"SELECT AVG(v) FROM (SELECT k / 2 FROM t) x(v)",
			"SELECT AVG(v) FROM (SELECT k / 2 FROM t) AS x (v)",
			"SELECT AVG(v) FROM ((SELECT k / 2 FROM t)) AS x(v)",
			"SELECT AVG(v) FROM (WITH w AS (SELECT k / 2 FROM t) SELECT * FROM w) AS x(v)",
			"SELECT AVG(v) FROM (TABLE a) x(v)",
			"SELECT AVG(v) FROM (SELECT dc AS v FROM t UNION ALL SELECT d6 FROM t) x",
			"SELECT AVG(v) FROM (SELECT SUM(dc) OVER () AS v FROM t) x",
			"SELECT AVG(v) FROM (SELECT (SELECT k / 2) AS v FROM t) x",
			"SELECT AVG((SELECT dc)) FROM t",
			"SELECT AVG(`a(b`) FROM t",
		}},
	} {
		for _, s := range g.stmts {
			got, why := ForCopyOpts(s, avgRoutedOpts)
			if why != "" {
				t.Errorf("%q refused: %s", s, why)
				continue
			}
			// The last AVG of the statement, or its only one.
			all := avgMacroName.FindAllString(got, -1)
			name := all[0]
			if strings.HasPrefix(s, "WITH w AS (SELECT AVG(dc)") {
				name = all[len(all)-1]
			}
			// The family, whether ROUND stands around it (#3515) or not.
			if name = strings.Replace(name, "_round", "", 1); name != g.macro {
				t.Errorf("%q is written %q, want %s", s, got, g.macro)
			}
		}
	}
}

// avgMacroName is a call of the copy's average, rounded (#3515) or not.
var avgMacroName = regexp.MustCompile(`_bintrail_avg(?:_exact|_int)?(?:_round)?(?:_distinct)?\b`)

// #3388: an AVG of arithmetic on dates is kept on MySQL whatever the plan.
func TestAvgDateVeto_3388(t *testing.T) {
	dates := []string{"f1", "F2", "ts"}
	for _, s := range []string{
		"SELECT AVG(f2 - f1) FROM t",
		"SELECT AVG(DISTINCT t.f2 - t.`f1`) FROM t",
		"SELECT AVG(k * (f2 - f1)) FROM t",
		"SELECT AVG(f2 - '2026-01-01') FROM t",
		"SELECT AVG(MAX(f1) - MIN(f1)) FROM t",
		"SELECT AVG(CASE WHEN k > 1 THEN f2 - f1 ELSE 0 END) FROM t",
		"SELECT AVG(ABS(DATE(ts) - f1)) FROM t",
		"SELECT AVG(d) FROM (SELECT f2 - f1 AS d FROM t) x",
		"SELECT AVG(d + 1) FROM (SELECT MAX(f1) - MIN(f1) AS d FROM t GROUP BY g) x",
		"SELECT AVG(b - a) FROM (SELECT MAX(f1) AS b, MIN(f1) a FROM t GROUP BY g) x",
		"SELECT AVG(r) FROM (SELECT SUM(b - a) AS r FROM (SELECT f1 AS a, f2 AS b FROM t) x) y",
		"WITH w AS (SELECT f1 AS a, f2 AS b FROM t) SELECT AVG(w.b - w.a) FROM w",
		"SELECT AVG(v) FROM (SELECT f2 - f1 FROM t) x(v)",
		"SELECT AVG(v) FROM (SELECT f2 - f1 AS v FROM t UNION ALL SELECT 1) x",
		"SELECT AVG(b - a) FROM (SELECT * FROM t) x(a, b)",
		"SELECT g FROM t GROUP BY g HAVING AVG(f2 - f1) > 3",
	} {
		if AvgDateVeto(Shape(s), dates) == "" {
			t.Errorf("AvgDateVeto(%q) = none, want a veto", s)
		}
	}
	for _, s := range []string{
		"SELECT f2 - f1 FROM t",
		"SELECT f2 - f1 AS k, AVG(k) FROM t",
		"SELECT AVG(k - 1) FROM t WHERE f1 > '2026-01-01'",
		"SELECT AVG(CASE WHEN f2 > f1 THEN dc END) FROM t",
		"SELECT f1, AVG(k + j) FROM t GROUP BY f1",
		"WITH w AS (SELECT g, SUM(a - b) AS total, MAX(f1) AS last FROM t WHERE f1 >= '2026-01-01' AND f1 < '2026-02-01' GROUP BY g) SELECT AVG(total) FROM w",
		"SELECT AVG(k) FROM (SELECT k, f1 FROM t UNION ALL SELECT k, f1 FROM u) x",
		"SELECT AVG(n) FROM (SELECT COUNT(f1) AS n FROM t GROUP BY g) x",
	} {
		if why := AvgDateVeto(Shape(s), dates); why != "" {
			t.Errorf("AvgDateVeto(%q) = %q, want none", s, why)
		}
	}
	if why := AvgDateVeto(Shape("SELECT AVG(f2 - f1) FROM t"), nil); why != "" {
		t.Errorf("with no date column: %q", why)
	}
}
