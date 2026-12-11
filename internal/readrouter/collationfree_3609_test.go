package readrouter

import "testing"

// #3609: DATE() returns a DATE, not text, so the connection's collation does
// not decide how it compares, sorts or groups. A report grouped by day under
// utf8mb4_general_ci (go-sql-driver's and PyMySQL's default) was sent to
// MySQL for it, and the copy answers it the same.
func TestCollationFree_date_3609(t *testing.T) {
	free := []string{
		"SELECT DATE(created_at) AS d, status, COUNT(*) AS orders, SUM(amount) AS revenue FROM orders GROUP BY d, status ORDER BY d, status",
		"SELECT date(dt), COUNT(*) FROM t GROUP BY 1",
		"SELECT DATE (dt) FROM t",          // a space before the parenthesis
		"SELECT MIN(DATE(dt)), MAX(DATE(dt)) FROM t",
		"SELECT id FROM t WHERE DATE(dt) = DATE(dt2)",
		"SELECT id, date FROM t ORDER BY date", // a column named date
	}
	for _, stmt := range free {
		if !CollationFree(stmt) {
			t.Errorf("CollationFree(%q) = false, want true", stmt)
		}
	}
	notFree := []string{
		"SELECT DATE(dt) FROM t WHERE dt > '2026-01-01'", // a literal
		"SELECT DATE('2026-01-01')",
		"SELECT DATE(dt) FROM t WHERE s = ?",
		"SELECT DATE_FORMAT(dt, '%Y-%m') FROM t",
		"SELECT CONCAT(DATE(dt)) AS x FROM t ORDER BY x", // text made from it
		"SELECT DATE_ADD(dt, INTERVAL 1 DAY) FROM t",    // not on the list
		"SELECT xdate(dt) FROM t",                       // another function
		"SELECT t.date(dt) FROM t",                      // a stored function
		"SELECT DATE(dt) FROM t UNION SELECT DATE(dt) FROM u",
	}
	for _, stmt := range notFree {
		if CollationFree(stmt) {
			t.Errorf("CollationFree(%q) = true, want false", stmt)
		}
	}
}
