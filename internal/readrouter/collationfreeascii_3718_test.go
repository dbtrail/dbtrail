package readrouter

import "testing"

// #3718: under a connection that compares like utf8mb4_general_ci (probe
// 11001) the copy also answers a statement whose literals are all ASCII,
// except an ordering between two of the connection's own texts. Measured on
// MySQL 8.0.46 and 8.4.13, utf8mb4_general_ci and utf8mb3_general_ci against
// utf8mb4_0900_ai_ci: equality and LIKE between ASCII literals agree;
// ordering does not.
func TestCollationFreeASCII_3718(t *testing.T) {
	free := []string{
		// The issue's case: the drivers' default collation with an ordinary
		// report.
		"SELECT status, COUNT(*) FROM orders WHERE status = 'paid' GROUP BY status",
		"SELECT id FROM t WHERE s = 'PAID'",
		"SELECT id FROM t WHERE s IN ('a', 'b')",
		"SELECT id FROM t WHERE s LIKE 'A%'",
		"SELECT id FROM t WHERE 'paid' LIKE 'p%'", // LIKE between literals: measured alike
		"SELECT id FROM t WHERE s != 'x'",
		"SELECT id FROM t WHERE s <> 'x'",
		"SELECT id FROM t WHERE s <=> 'x'", // null-safe equality
		"SELECT 'a' = 'A'",                 // equality between literals: measured alike
		// Ordering with an anchor: a column, a number, or a value call.
		"SELECT id FROM t WHERE d >= '2026-01-01'",
		"SELECT id FROM t WHERE '2026-01-01' <= d",
		"SELECT id FROM t WHERE d BETWEEN '2026-01-01' AND '2026-02-01'",
		"SELECT id FROM t WHERE d NOT BETWEEN '2026-01-01' AND '2026-02-01'",
		"SELECT id FROM t WHERE n > '100'",
		"SELECT 'a' < 5", // a number anchors: the comparison is numeric
		"SELECT id FROM t WHERE '2026-01-01' < NOW()",
		"SELECT id FROM t WHERE d > CURDATE() - INTERVAL '1' DAY",
		"SELECT MAX(d) FROM t HAVING MAX(d) > '2026-01-01'",
		"SELECT MIN(s) FROM t HAVING MIN(s) < 'z'",
		"SELECT MIN(t.s), MAX(`s`) FROM t HAVING MIN(t.s) < 'z'",
		// A CASE whose branches are columns keeps their collation, even with
		// a literal elsewhere in the statement.
		"SELECT CASE WHEN n > 1 THEN a ELSE b END FROM t WHERE s = 'paid'",
		"SELECT SUM(CASE WHEN status = 'paid' THEN amount ELSE 0 END) FROM orders", // a WHEN is a condition, not the returned value
		"SELECT CASE WHEN s = 'paid' THEN a ELSE b END FROM t",                     // the literal is in the condition
		"SELECT id, 'paid' AS label FROM t",                                        // an alias no ordering reads
		"SELECT status AS s, COUNT(*) AS n FROM t WHERE s = 'paid' GROUP BY s",     // an alias of a column or a call is fine
		"SELECT status AS day, COUNT(*) FROM t WHERE day = 'paid' GROUP BY day",    // a unit name as a column's alias
		"SELECT MAX(d) AS newest FROM t HAVING MAX(d) > '2026-01-01'",
		"SELECT x FROM (SELECT id AS x FROM t WHERE d > '2026-01-01') q ORDER BY x", // a derived table of base columns
		"SELECT id FROM t WHERE d BETWEEN '2026-01-01' AND  '2026-02-01'",           // extra spaces after AND
		"SELECT id FROM t WHERE d BETWEEN '2026-01-01' AND\n\t'2026-02-01'",         // a newline and indentation
		"SELECT id FROM t WHERE d BETWEEN '2026-01-01' AND\v'2026-02-01'",           // a vertical tab
		"SELECT INTERVAL '1' DAY FROM t",                                            // a unit is not an alias
		"SELECT id FROM t WHERE s REGEXP '^A'",
		"SELECT id FROM t WHERE s NOT RLIKE 'x'",
		// Literals are constant: ordering or grouping one decides nothing.
		"SELECT id FROM t ORDER BY 'a'",
		"SELECT DISTINCT 'a' FROM t",
		// Literal shapes that stay ASCII.
		"SELECT id FROM t WHERE s = ''",
		"SELECT id FROM t WHERE s = 'it''s'",
		"SELECT id FROM t WHERE s = 'a b'",
		"SELECT id FROM t WHERE s = '2026-01-01 10:00:00'",
		"SELECT id FROM t WHERE s = _utf8mb4'paid'",  // an introducer: not the connection's collation
		"SELECT id FROM t WHERE s = N'paid'",         // national text: the written text is the value
		"SELECT id FROM t WHERE s = 'paid' -- señal", // a comment is not a literal
		"SELECT `señal` FROM t WHERE s = 'x'",        // a backtick name is not a literal
		"SELECT id FROM t WHERE s = 'a\\nb'",         // the backslash is another rung's veto (literalVeto)
		"SELECT id FROM t WHERE s = 'a' AND g < 'b'", // each comparison anchored
	}
	for _, stmt := range free {
		if !CollationFreeASCII(stmt) {
			t.Errorf("CollationFreeASCII(%q) = false, want true", stmt)
		}
	}
	notFree := []string{
		// A byte outside ASCII in any literal.
		"SELECT id FROM t WHERE s = 'señal'",
		"SELECT id FROM t WHERE s = 'ß'",
		"SELECT id FROM t WHERE s = 'paid' AND g = 'ñ'",
		"SELECT id FROM t WHERE s = '\U0001F600'",
		// Ordering between two of the connection's own texts: measured to
		// differ between general_ci and 0900_ai_ci.
		"SELECT 'a' < 'B'",
		"SELECT 'a' <= 'B'",
		"SELECT 'a' > 'B'",
		"SELECT 'a' >= 'B'",
		"SELECT '10' < '9'",
		"SELECT 'a'<'B'",
		"SELECT id FROM t WHERE s = 'paid' AND 'a' < 'B'",
		"SELECT 'a' BETWEEN 'b' AND 'c'",            // a literal subject
		"SELECT 'a' NOT BETWEEN g AND g",            // a literal subject, NOT included
		"SELECT 'a' REGEXP 'A'",                     // REGEXP between literals
		"SELECT 'a' RLIKE g",                        // a literal subject
		"SELECT id FROM t WHERE (SELECT 'a') < 'b'", // a subquery is no anchor
		"SELECT id FROM t WHERE (s) < 'b'",          // a grouped expression is no anchor
		"SELECT id FROM t WHERE @x < 'b'",           // a user variable takes the connection's collation
		"SELECT id FROM t WHERE 'a' < @x",
		"SELECT id FROM t WHERE s < ANY (SELECT g FROM u)", // ANY (...) is not a listed call: refused today too
		"SELECT id FROM t WHERE 'a' < ANY (SELECT g FROM u)",
		// A literal in disguise: MIN/MAX return their argument with its
		// collation, so only a column or a number argument anchors.
		"SELECT '10:47' < MAX('1045')",
		"SELECT MAX('10:47') < '1045'",
		"SELECT MIN('a') < MAX('b')",
		"SELECT MAX(DISTINCT d) < '2026-01-01'", // not read: refused
		"SELECT MAX(d + 1) < '2026-01-01'",      // an expression, not a column
		// A CASE holding a literal is the connection's text changing by row:
		// comparing it, ordering it or aggregating it follows the connection.
		"SELECT '10:47' < CASE WHEN 1 = 1 THEN '1045' ELSE '0' END",
		"SELECT CASE WHEN 1 = 1 THEN '10:47' ELSE '0' END < '1045'",
		"SELECT CASE WHEN id = 1 THEN '10:47' ELSE '1045' END AS v FROM t ORDER BY v",
		"SELECT MAX(CASE WHEN id = 1 THEN '10:47' ELSE '1045' END) FROM t",
		"SELECT MAX(CASE WHEN id = 1 THEN '10:47' ELSE '1045' END) < '0' FROM t",
		"SELECT CASE WHEN n > 1 THEN a ELSE CASE WHEN n > 2 THEN 'x' ELSE b END END FROM t", // a nested CASE with a literal
		"SELECT CASE WHEN n > 1 THEN a ELSE b END FROM t WHERE 'a' < 'B'",                   // and an unsafe comparison outside it
		// A literal with an introducer is not a name: it anchors nothing.
		"SELECT N'10:47' < N'1045'",
		"SELECT _utf8mb4'10:47' < _utf8mb4'1045'",
		"SELECT '10:47' < N'1045'",
		"SELECT '10:47' < _utf8mb4'1045'",
		// An alias of a literal, or a column derived from one, is the literal
		// under another name: not a column, and it anchors nothing.
		"SELECT '10:47' AS x, COUNT(*) FROM t GROUP BY x HAVING x < '1045'",
		"SELECT '10:47' x FROM t GROUP BY x HAVING x < '1045'", // an alias without AS
		"SELECT x FROM (SELECT '10:47' AS x FROM t) AS q WHERE x < '1045'",
		"SELECT MAX(x) FROM (SELECT '1045' AS x FROM t) q HAVING MAX(x) < '10:47'",
		// Aliases: Unicode names, unit names, and expressions holding a
		// literal (a parenthesis, a call, a scalar subquery) are not columns.
		"SELECT '10:47' ñ, COUNT(*) FROM t GROUP BY ñ HAVING ñ < '1045'",
		"SELECT '10:47' AS ñ FROM t GROUP BY ñ HAVING ñ < '1045'",
		"SELECT '10:47' AS day, COUNT(*) FROM t GROUP BY day HAVING day < '1045'",
		"SELECT '10:47' AS month FROM t GROUP BY month HAVING month < '1045'",
		"SELECT ('10:47') AS x, COUNT(*) FROM t GROUP BY x HAVING x < '1045'",
		"SELECT MAX('10:47') AS x FROM t HAVING x < '1045'",
		"SELECT (SELECT '10:47') AS x FROM t HAVING x < '1045'",
		// Only derivedLiteralColumn catches this one: the literal inside the
		// derived table has no alias, and the column is referenced by its
		// implicit name in backticks.
		"SELECT `10:47` FROM (SELECT '10:47' FROM t) q WHERE `10:47` < '1045'",
		// A parenthesis that is not a value call is never read, even with a
		// column on the other side: its coercibility is not the column's to
		// overrule.
		"SELECT (SELECT 'a') < col FROM t",
		"SELECT col < (SELECT d FROM u) FROM t",
		"SELECT (SELECT a FROM u) < (SELECT b FROM v)",
		"SELECT d FROM t WHERE d BETWEEN '2026-01-01' AND (SELECT MAX(d2) FROM u)",
		"SELECT s FROM t WHERE s REGEXP (SELECT p FROM u)",
		// CollationFree's own refusals, unchanged.
		"SELECT id FROM t WHERE s = ?",
		"SELECT id FROM t WHERE b = 0x41",
		"SELECT id FROM t WHERE b = 0b1",
		"SELECT id FROM t WHERE b = X'C3A9'", // written in ASCII, valued in bytes
		"SELECT id FROM t WHERE b = B'101'",
		"SELECT \"x\" FROM t",
		"SELECT CONCAT(s, 'x') FROM t",
		"SELECT id FROM t WHERE s = 'a' UNION SELECT 1",
	}
	for _, stmt := range notFree {
		if CollationFreeASCII(stmt) {
			t.Errorf("CollationFreeASCII(%q) = true, want false", stmt)
		}
	}
}

// MySQL reads 0x09-0x0D as white space too, including between a function and
// its parenthesis (callOpen): the separator must not change the verdict.
func TestCollationFreeASCII_callSeparators_3718(t *testing.T) {
	for _, sep := range []string{"", " ", "\t", "\n", "\r", "\v", "\f"} {
		if CollationFreeASCII("SELECT '10:47' < MAX" + sep + "('1045')") {
			t.Errorf("MAX%q('1045'): accepted, want refused (a literal in disguise)", sep)
		}
		if !CollationFreeASCII("SELECT MAX" + sep + "(d) FROM t HAVING MAX" + sep + "(d) > '2026-01-01'") {
			t.Errorf("MAX%q(d): refused, want accepted (a column argument)", sep)
		}
		if CollationFreeASCII("SELECT MIN" + sep + "('a') < 'b'") {
			t.Errorf("MIN%q('a'): accepted, want refused", sep)
		}
	}
}

// The scanner flag reads literals only: comments and backtick names outside
// ASCII do not set it, and a backslash-escaped high byte does.
func TestScanNonASCIILiteral_3718(t *testing.T) {
	for _, tc := range []struct {
		stmt string
		want bool
	}{
		{"SELECT 'abc'", false},
		{"SELECT ''", false},
		{"SELECT 'ñ'", true},
		{"SELECT \"ñ\"", true},
		{"SELECT 'a' -- ñ", false},
		{"SELECT 'a' /* ñ */", false},
		{"SELECT `ñ` FROM t", false},
		{"SELECT '\\" + string(rune(0xC3)) + "'", true}, // backslash, then a high byte
		{"SELECT '\U0001F600'", true},
		{"SELECT 'it''s'", false},
	} {
		if got := scan(tc.stmt).nonASCIILiteral; got != tc.want {
			t.Errorf("scan(%q).nonASCIILiteral = %v, want %v", tc.stmt, got, tc.want)
		}
	}
}

// Every statement CollationFree accepts must stay accepted by the ASCII
// variant's own machinery when it has no literals: the two share the calls
// list and the ordering rungs.
func TestCollationFreeASCII_matchesCollationFreeWithoutLiterals_3718(t *testing.T) {
	for _, stmt := range []string{
		"SELECT side, dt FROM ev ORDER BY k",
		"SELECT MIN(side), k, COUNT(*) FROM ev GROUP BY k ORDER BY k",
		"SELECT id, CASE WHEN n > 5 THEN s ELSE g END AS x FROM t ORDER BY x, id",
		"SELECT id FROM t WHERE d > CURDATE() - INTERVAL 30 DAY",
		"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id)",
		"SELECT x FROM (SELECT id AS x FROM t) q ORDER BY x",
		"SELECT `count(x)` FROM t",
		"SELECT id FROM t /* 'a' CONCAT(x) */",
		"SELECT SUM(n) OVER (PARTITION BY k) FROM t",
		"SELECT id FROM t WHERE n IN (1, 2) AND (k > 3 OR k < 1)",
	} {
		if !CollationFree(stmt) {
			t.Fatalf("precondition: CollationFree(%q) = false", stmt)
		}
		if !CollationFreeASCII(stmt) {
			t.Errorf("CollationFreeASCII(%q) = false, want true (no literals)", stmt)
		}
	}
}
