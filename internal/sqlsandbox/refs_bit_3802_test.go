package sqlsandbox

import "testing"

// #3802: which statements compare a BIT column with something that is not
// that same column, from the parse. bt and flag are BIT columns, bt the only
// column so named and flag one of two tables'; b, t and n are not BIT.
func TestComparesBit(t *testing.T) {
	for _, tc := range []struct {
		sql string
		// want is the column found, "-" for none.
		want string
	}{
		// With a string, a number, a parameter, a call.
		{"SELECT bt = 'a' FROM t", "bt"},
		{"SELECT 'a' = BT FROM t", "bt"},
		{"SELECT id FROM t WHERE t.bt <> 'a'", "bt"},
		{"SELECT id FROM t WHERE bt < 97", "bt"},
		{"SELECT id FROM t WHERE bt = ?", "bt"},
		{"SELECT bt IN ('a') FROM t", "bt"},
		{"SELECT bt NOT IN ('a', 'b') FROM t", "bt"},
		{"SELECT bt BETWEEN 'a' AND 'b' FROM t", "bt"},
		{"SELECT bt IS DISTINCT FROM 'a' FROM t", "bt"},
		{"SELECT CASE bt WHEN 'a' THEN 1 END FROM t", "bt"},
		{"SELECT IF(bt = 'a', 1, 0) FROM t", "bt"},
		{"SELECT NULLIF(bt, 'a') FROM t", "bt"},
		{"SELECT bt = UNHEX('0061') FROM t", "bt"},
		{"SELECT bt = CAST(bt AS BINARY) FROM t", "bt"},
		{"SELECT bt = COALESCE(bt, 'a') FROM t", "bt"},
		{"SELECT (bt, id) = ('a', 4) FROM t", "bt"},
		{"SELECT (bt, id) IN (('a', 4), ('b', 5)) FROM t", "bt"},
		{"SELECT (id, bt) = (SELECT 4, 'a') FROM t", "bt"},
		{"SELECT id FROM t GROUP BY bt HAVING MAX(bt) = 'a'", "bt"},
		// With another column, a BIT one too.
		{"SELECT bt = b FROM t", "bt"},
		{"SELECT b < bt FROM t", "bt"},
		{"SELECT bt BETWEEN b AND bt FROM t", "bt"},
		{"SELECT bt = flag FROM t", "bt"},
		{"SELECT x.id FROM t x JOIN u y ON x.bt = y.b", "bt"},
		{"SELECT x.id FROM t x JOIN u y ON x.flag = y.flag", "flag"},
		{"SELECT x.id FROM t x JOIN u y USING (flag)", "flag"},
		// With a subquery's rows.
		{"SELECT bt = (SELECT MAX(b) FROM t) FROM t", "bt"},
		{"SELECT bt IN (SELECT b FROM t) FROM t", "bt"},
		{"SELECT bt = ANY (SELECT b FROM t) FROM t", "bt"},
		{"SELECT bt > ALL (SELECT b FROM t) FROM t", "bt"},
		{"SELECT (id, bt) IN (SELECT id, b FROM t) FROM t", "bt"},
		{"SELECT bt IN (SELECT * FROM u) FROM t", "bt"},
		{"SELECT bt IN (SELECT bt FROM t UNION SELECT bt FROM t) FROM t", "bt"},
		// Under another name.
		{"SELECT x = 'a' FROM (SELECT bt AS x FROM t) q", "bt"},
		{"SELECT x = y FROM (SELECT bt AS x, 'a' AS y FROM t) q", "bt"},
		{"SELECT bt = y FROM (SELECT bt, b AS y FROM t) q", "bt"},
		{"SELECT x.id FROM t x JOIN (SELECT id, b AS bt FROM t) y USING (bt)", "bt"},
		{"SELECT x.id FROM t x JOIN (SELECT id, b AS bt FROM t) y ON x.bt = y.bt", "bt"},
		{"WITH q(x) AS (SELECT bt FROM t) SELECT x = 'a' FROM q", "bt"},
		{"SELECT c = 'a' FROM (SELECT * FROM t) q(c)", "bt"},
		{"SELECT bt = 'a' FROM (SELECT bt FROM t UNION ALL SELECT bt FROM t) q", "bt"},
		// In one column of a set operation.
		{"SELECT bt FROM t UNION SELECT 'a' FROM t", "bt"},
		{"SELECT id, bt FROM t UNION ALL SELECT id, b FROM t", "bt"},
		{"SELECT b FROM t EXCEPT SELECT bt FROM t", "bt"},
		{"SELECT bt FROM t UNION ALL SELECT bt FROM t UNION ALL SELECT b FROM t", "bt"},
		{"SELECT id, bt FROM t UNION ALL SELECT bt FROM t", "bt"},
		{"SELECT * FROM t UNION ALL SELECT * FROM t", "bt"},
		{"WITH RECURSIVE r AS (SELECT bt FROM t UNION ALL SELECT b FROM t) SELECT * FROM r", "bt"},
		// The column with itself, and nothing compared with it.
		{"SELECT bt = bt, bt < BT, bt IN (bt), bt BETWEEN bt AND bt FROM t", "-"},
		{"SELECT x.id FROM t x JOIN t y ON x.bt = y.bt", "-"},
		{"SELECT x.id FROM t x JOIN t y USING (bt)", "-"},
		{"SELECT bt = (SELECT MAX(bt) FROM t) FROM t", "-"},
		{"SELECT bt IN (SELECT bt FROM t) FROM t", "-"},
		{"SELECT (id, bt) IN (SELECT id, bt FROM t) FROM t", "-"},
		{"SELECT bt IS NULL, bt = NULL, bt IN (NULL) FROM t", "-"},
		{"SELECT bt, MIN(bt), COUNT(DISTINCT bt) FROM t WHERE id = 4 AND b = 'x' GROUP BY bt ORDER BY bt", "-"},
		{"SELECT HEX(bt) = '61', LENGTH(bt) = 2, bt + 0 = 97 FROM t", "-"},
		{"SELECT id, bt FROM t WHERE n = 1 UNION SELECT id, bt FROM t WHERE n = 2", "-"},
		{"SELECT x = 'a' FROM (SELECT b AS x, bt FROM t) q", "-"},
		{"WITH q(x, y) AS (SELECT b, n FROM t) SELECT x = 'a', bt = bt FROM q, t", "-"},
	} {
		refs := parseForRefs(t, tc.sql)
		got, ok := refs.ComparesBit([]string{"bt", "flag", "flag"}, []string{"bt"})
		if !ok {
			got = "-"
		}
		if got != tc.want {
			t.Errorf("%s: compares %q, want %q (%+v)", tc.sql, got, tc.want, refs.Binary.Compared)
		}
		// No BIT column among the tables: nothing to find.
		if got, ok := refs.ComparesBit(nil, nil); ok {
			t.Errorf("%s: compares %q with no BIT column", tc.sql, got)
		}
	}
}
