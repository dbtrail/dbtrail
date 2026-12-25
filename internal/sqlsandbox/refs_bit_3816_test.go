package sqlsandbox

import "testing"

// #3816: which statements return the value of a BIT column through
// something that is not the column itself, or from a SELECT DISTINCT with
// an ORDER BY, from the parse. bt and flag are BIT columns; b, t and n are
// not.
func TestReturnsBit(t *testing.T) {
	for _, tc := range []struct {
		sql string
		// want is the column found, "-" for none.
		want string
	}{
		// MIN and MAX, with and without a GROUP BY.
		{"SELECT MIN(bt), MAX(bt) FROM t", "bt"},
		{"SELECT max(BT) FROM t", "bt"},
		{"SELECT MIN(DISTINCT bt) FROM t", "bt"},
		{"SELECT n, MAX(t.bt) FROM t GROUP BY n", "bt"},
		{"SELECT MAX(flag) AS m FROM t", "flag"},
		// A window function.
		{"SELECT MAX(bt) OVER () FROM t", "bt"},
		{"SELECT MIN(bt) OVER (PARTITION BY n) FROM t", "bt"},
		{"SELECT LAG(bt) OVER (ORDER BY id), id FROM t", "bt"},
		{"SELECT LEAD(n, 1, bt) OVER (ORDER BY id) FROM t", "bt"},
		{"SELECT FIRST_VALUE(bt) OVER (ORDER BY id) FROM t", "bt"},
		// What returns one of its arguments.
		{"SELECT COALESCE(bt) FROM t", "bt"},
		{"SELECT COALESCE(bt, bt) FROM t", "bt"},
		{"SELECT IFNULL(bt, NULL) FROM t", "bt"},
		{"SELECT IF(id > 1, bt, NULL) FROM t", "bt"},
		{"SELECT CASE WHEN id > 1 THEN bt END FROM t", "bt"},
		{"SELECT CASE WHEN id > 1 THEN n ELSE bt END FROM t", "bt"},
		{"SELECT ANY_VALUE(bt) FROM t GROUP BY n", "bt"},
		{"SELECT COALESCE(MAX(bt), MIN(bt)) FROM t", "bt"},
		// A scalar subquery in a select item.
		{"SELECT (SELECT MAX(bt) FROM t) FROM t", "bt"},
		{"SELECT id, (SELECT bt FROM t i WHERE i.id = o.id) FROM t o", "bt"},
		// In a query of the FROM or of the WITH, and under another name.
		{"SELECT x FROM (SELECT MAX(bt) AS x FROM t) q", "bt"},
		{"SELECT MAX(x) FROM (SELECT bt AS x FROM t) q", "bt"},
		{"SELECT MAX(y) FROM (SELECT x AS y FROM (SELECT bt AS x FROM t) q) r", "bt"},
		{"WITH q AS (SELECT COALESCE(bt, bt) AS m FROM t) SELECT m FROM q", "bt"},
		{"WITH q(x) AS (SELECT bt FROM t) SELECT MAX(x) FROM q", "bt"},
		{"SELECT MAX(c) FROM (SELECT * FROM t) q(c)", "bt"},
		{"SELECT id FROM t x JOIN (SELECT MAX(bt) AS m FROM t) y ON x.id = 1", "bt"},
		// In a part of a set operation.
		{"SELECT MAX(bt) FROM t UNION ALL SELECT MIN(bt) FROM t", "bt"},
		// A SELECT DISTINCT with an ORDER BY returns the column itself as a
		// number.
		{"SELECT DISTINCT bt FROM t ORDER BY bt", "bt"},
		{"SELECT DISTINCT n, bt FROM t ORDER BY n", "bt"},
		{"SELECT DISTINCT bt FROM t ORDER BY 1 DESC LIMIT 2", "bt"},
		{"SELECT DISTINCT * FROM t ORDER BY id", "bt"},
		{"SELECT DISTINCT x FROM (SELECT bt AS x FROM t) q ORDER BY x", "bt"},
		{"SELECT x FROM (SELECT DISTINCT bt AS x FROM t ORDER BY x LIMIT 3) q", "bt"},
		// The column itself, and a value that is not returned.
		{"SELECT bt FROM t", "-"},
		{"SELECT id, t.bt AS x FROM t ORDER BY bt", "-"},
		{"SELECT * FROM t", "-"},
		{"SELECT DISTINCT bt FROM t", "-"},
		{"SELECT DISTINCT n FROM t ORDER BY n", "-"},
		{"SELECT bt FROM t GROUP BY bt ORDER BY bt", "-"},
		{"SELECT bt FROM t UNION SELECT bt FROM t ORDER BY bt", "-"},
		{"SELECT x FROM (SELECT bt AS x FROM t) q ORDER BY x", "-"},
		{"SELECT id FROM t WHERE bt = (SELECT MAX(bt) FROM t)", "-"},
		{"SELECT id FROM t WHERE bt IN (SELECT MAX(bt) FROM t GROUP BY n)", "-"},
		{"SELECT id FROM t WHERE EXISTS (SELECT MAX(bt) FROM t)", "-"},
		{"SELECT n FROM t GROUP BY n HAVING MAX(bt) = MAX(bt)", "-"},
		{"SELECT n FROM t ORDER BY COALESCE(bt, bt)", "-"},
		{"SELECT COUNT(bt), COUNT(DISTINCT bt), SUM(bt), bt + 0, MD5(bt), LENGTH(bt), bt IS NULL FROM t", "-"},
		{"SELECT MIN(b), MAX(t), COALESCE(n, b), LAG(b) OVER (ORDER BY id) FROM t", "-"},
		{"SELECT MAX(x) FROM (SELECT b AS x, bt FROM t) q", "-"},
	} {
		refs := parseForRefs(t, tc.sql)
		got, ok := refs.ReturnsBit([]string{"bt", "flag"})
		if !ok {
			got = "-"
		}
		if got != tc.want {
			t.Errorf("%s: returns %q, want %q (%+v)", tc.sql, got, tc.want, refs.Binary)
		}
		// No BIT column among the tables: nothing to find.
		if got, ok := refs.ReturnsBit(nil); ok {
			t.Errorf("%s: returns %q with no BIT column", tc.sql, got)
		}
	}
}
