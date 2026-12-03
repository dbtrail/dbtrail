package shim

import (
	"reflect"
	"strings"
	"testing"
)

// mysqlColumnNames against what MySQL itself heads each column with,
// measured on MySQL 8.0.46 and 8.4.13 (the same on both) through
// go-sql-driver's Columns(). In want, "" is a column whose name the copy
// keeps (an alias, a bare column, a lone string, an ending this reading
// cannot tell from an alias); the comment says what MySQL heads it with.
// nil: no column is renamed.
func TestMySQLColumnNames_asMeasuredOnMySQL(t *testing.T) {
	for _, c := range []struct {
		stmt string
		want []string
	}{
		// The Quick Start's statement (#3451).
		{"SELECT status, count(*) FROM orders GROUP BY status", []string{"", "count(*)"}},
		// Case as written.
		{"SELECT COUNT(*) FROM orders", []string{"COUNT(*)"}},
		{"select count(*) from orders", []string{"count(*)"}},
		{"SELECT count( * ) FROM orders", []string{"count( * )"}},
		{"SELECT count(1), sum(x), avg(x), SUM(X), MAX(d), MIN(status) FROM orders",
			[]string{"count(1)", "sum(x)", "avg(x)", "SUM(X)", "MAX(d)", "MIN(status)"}},
		// Inner spaces kept, outer ones left out.
		{"SELECT n+1, n + 1, n  +  1 FROM orders", []string{"n+1", "n + 1", "n  +  1"}},
		{"SELECT   count(*)   , n FROM orders", []string{"count(*)", ""}}, // n
		{"SELECT\tcount(*)\tFROM orders", []string{"count(*)"}},
		{"SELECT n\t+1 FROM orders", []string{"n\t+1"}},
		// Several lines.
		{"SELECT sum(x)\n  + 1 FROM orders", []string{"sum(x)\n  + 1"}},
		{"SELECT\ncount(*)\nFROM orders", []string{"count(*)"}},
		{"SELECT COUNT(*)\nFROM orders", []string{"COUNT(*)"}},
		{"SELECT count(*), sum(x) FROM orders\r\n", []string{"count(*)", "sum(x)"}},
		// Comments: around the item left out, inside it kept.
		{"SELECT count(*) /* c */ , count(/* in */ *), /* pre */ sum(x) FROM orders", []string{"count(*)", "count(/* in */ *)", "sum(x)"}},
		{"SELECT /*+ NO_INDEX_MERGE(orders) */ count(*) FROM orders", []string{"count(*)"}},
		{"SELECT count(*) -- trailing\n FROM orders", []string{"count(*)"}},
		{"SELECT sum(x)# hash\n+1 FROM orders", []string{"sum(x)# hash\n+1"}},
		{"SELECT n -- c\n+1 FROM orders", []string{"n -- c\n+1"}},
		{"SELECT n/*c*/+1 FROM orders", []string{"n/*c*/+1"}},
		// A quote inside a comment opens nothing.
		{"SELECT n+-- it's\n1 FROM orders", []string{"n+-- it's\n1"}},
		// A version comment is run by MySQL: count(*)  + 1.
		{"SELECT count(*) /*!80000 + 1 */ FROM orders", nil},
		// Aliases: n n2 n3 n4 n5 n6, the copy's names.
		{"SELECT count(*) AS n, count(*) n2, count(*) 'n3', count(*) `n4`, count(*) \"n5\", count(*)n6 FROM orders", []string{"", "", "", "", "", ""}},
		{"SELECT n x, n `y`, n 'z', n  AS  m FROM orders", []string{"", "", "", ""}},
		{"SELECT d + INTERVAL 1 DAY x FROM orders", []string{""}}, // x
		// END is no reserved word: an alias, after a CASE or not (end, end).
		{"SELECT n end FROM orders", []string{""}},
		{"SELECT CASE WHEN n>1 THEN 1 END end FROM orders", []string{""}},
		// Bare columns: STATUS Status status, as written.
		{"SELECT STATUS, orders.Status, `status` FROM orders", []string{"", "", ""}},
		// (n) is n; ((n+1)) as written.
		{"SELECT (n), ((n+1)) FROM orders", []string{"", "((n+1))"}},
		// (orders.n) n, ((n)) n, (1) 1, ('abc') abc; (n)+(x) as written.
		{"SELECT (orders.n), ((n)), (1), ('abc'), (n)+(x) FROM orders", []string{"", "", "", "", "(n)+(x)"}},
		// Values: abc 1 1.50 -1 NULL TRUE 0x41 a; strings by their value.
		{"SELECT 'abc', 1, 1.50, -1, NULL, TRUE, 0x41, 'a' 'b'", []string{"", "1", "1.50", "-1", "NULL", "TRUE", "", ""}},
		{"SELECT 'a,b', \"x\", 'it''s', _utf8mb4'q', N'z'", []string{"", "", "", "", ""}},
		{"SELECT 1e3, X'41', x'41', 0b1 FROM orders", []string{"1e3", "", "", ""}},
		// A lone NULL is NULL in any case; true and false as written, and so
		// is a null inside an expression.
		{"SELECT null, true, false, Null, True, NULL, TRUE, FALSE", []string{"NULL", "true", "false", "NULL", "True", "NULL", "TRUE", "FALSE"}},
		{"SELECT n IS null, n <=> null, n = true FROM orders", []string{"n IS null", "n <=> null", "n = true"}},
		{"SELECT 'x'+0 FROM orders", []string{"'x'+0"}},
		// 0x41 is one token: n+0x41 as written.
		{"SELECT n+0x41 FROM orders", []string{"n+0x41"}},
		// Operators, words and symbols.
		{"SELECT x IS NULL, CASE WHEN x>1 THEN 'a' ELSE 'b' END, x DIV 2, NOT x, d + INTERVAL 1 DAY FROM orders",
			[]string{"x IS NULL", "CASE WHEN x>1 THEN 'a' ELSE 'b' END", "x DIV 2", "NOT x", "d + INTERVAL 1 DAY"}},
		{"SELECT x IS UNKNOWN, CASE n WHEN 1 THEN 'a' END, n IS NOT TRUE, IF(n>1,1,0) FROM orders",
			[]string{"x IS UNKNOWN", "CASE n WHEN 1 THEN 'a' END", "n IS NOT TRUE", "IF(n>1,1,0)"}},
		{"SELECT n + CASE WHEN n>1 THEN 1 ELSE 0 END FROM orders", []string{"n + CASE WHEN n>1 THEN 1 ELSE 0 END"}},
		{"SELECT -n, +n, ~n, status COLLATE utf8mb4_bin, - n FROM orders", []string{"-n", "", "~n", "status COLLATE utf8mb4_bin", "- n"}}, // +n is n
		{"SELECT status = 'a', n BETWEEN 1 AND 2, n IN (1,2), status LIKE 'a%' FROM orders",
			[]string{"status = 'a'", "n BETWEEN 1 AND 2", "n IN (1,2)", "status LIKE 'a%'"}},
		{"SELECT sum(x) / count(*), sum(x) % 2, n<>1, n<=>NULL, !n, n->'$', n^1, n|1, n&1, n<<1 FROM orders",
			[]string{"sum(x) / count(*)", "sum(x) % 2", "n<>1", "n<=>NULL", "!n", "n->'$'", "n^1", "n|1", "n&1", "n<<1"}},
		{"SELECT doc->'$.a', doc->>'$.a' FROM orders", []string{"doc->'$.a'", "doc->>'$.a'"}},
		{"SELECT `n`+1, orders.n+1 FROM orders", []string{"`n`+1", "orders.n+1"}},
		{"SELECT CAST(n AS CHAR), CONVERT(n, CHAR), n IS NOT NULL FROM orders", []string{"CAST(n AS CHAR)", "CONVERT(n, CHAR)", "n IS NOT NULL"}},
		{"SELECT d - INTERVAL 1 DAY, DATE_FORMAT(d,'%Y') FROM orders", []string{"d - INTERVAL 1 DAY", "DATE_FORMAT(d,'%Y')"}},
		{"SELECT concat(status,'ñ') FROM orders", []string{"concat(status,'ñ')"}},
		// Subqueries and windows.
		{"SELECT (SELECT count(*) FROM orders), concat('a,b', status) FROM orders", []string{"(SELECT count(*) FROM orders)", "concat('a,b', status)"}},
		{"SELECT count(*) OVER (PARTITION BY status) FROM orders", []string{"count(*) OVER (PARTITION BY status)"}},
		{"SELECT count(*) OVER w FROM orders WINDOW w AS (PARTITION BY status)", []string{""}}, // count(*) OVER w
		{"SELECT count(*) FROM orders WHERE n IN (SELECT n FROM orders)", []string{"count(*)"}},
		{"SELECT x FROM (SELECT count(*) AS x FROM orders) t", []string{""}},
		// Where the list is.
		{"SELECT count(*) FROM orders UNION SELECT sum(x) FROM orders", []string{"count(*)"}},
		{"WITH c AS (SELECT 1 AS a) SELECT a+1 FROM c", []string{"a+1"}},
		{"(SELECT n+1 FROM orders)", []string{"n+1"}},
		{"SELECT DISTINCT n+1 FROM orders", []string{"n+1"}},
		{"SELECT SQL_NO_CACHE n+1 FROM orders", []string{"n+1"}},
		{"SELECT HIGH_PRIORITY STRAIGHT_JOIN n+1 FROM orders", []string{"n+1"}},
		{"SELECT ALL n+1 FROM orders", []string{"n+1"}},
		{"SELECT 1+1 FROM dual", []string{"1+1"}},
		{"SELECT 1+1", []string{"1+1"}},
		{"SELECT 1+1;", []string{"1+1"}},
		{"(SELECT 1+1)", []string{"1+1"}},
		{"SELECT n+orders.n, n*`orders`.`x` FROM orders", []string{"n+orders.n", "n*`orders`.`x`"}},
		{"SELECT count(*) FROM orders;", []string{"count(*)"}},
		{"SELECT n+1, count(*) FROM orders GROUP BY n+1 ORDER BY n+1 LIMIT 1", []string{"n+1", "count(*)"}},
		// As prepared: ?+1 count(*) ?.
		{"SELECT ?+1, count(*), ? FROM orders", []string{"?+1", "count(*)", "?"}},
	} {
		got := mysqlColumnNames(c.stmt, len(c.want))
		if c.want == nil {
			got = mysqlColumnNames(c.stmt, 1)
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%q:\n got %q\nwant %q", c.stmt, got, c.want)
		}
	}
}

// Names MySQL cuts: 256 bytes, short of a character that would not fit
// whole (measured: 256 bytes of n+n+..., 255 of concat(status,'ñññ...')).
func TestMySQLColumnNames_longNameIsCutAsMySQLCutsIt(t *testing.T) {
	long := strings.Repeat("n+", 150) + "1"
	got := mysqlColumnNames("SELECT "+long+" FROM orders", 1)
	if len(got) != 1 || got[0] != long[:256] {
		t.Errorf("ASCII: got %q (%d bytes), want the first 256 bytes", got, len(got[0]))
	}
	wide := "concat(status,'" + strings.Repeat("ñ", 130) + "')"
	got = mysqlColumnNames("SELECT "+wide+" FROM orders", 1)
	if len(got) != 1 || got[0] != wide[:255] {
		t.Errorf("two-byte letters: got %d bytes, want the first 255", len(got[0]))
	}
}

// Nothing is renamed where the list does not line up with the answer, or
// the statement is not read with certainty.
func TestMySQLColumnNames_nothingWhenNotSure(t *testing.T) {
	for _, c := range []struct {
		stmt string
		n    int
	}{
		{"", 1},
		{"   ", 1},
		{"SELECT", 1},
		{"SELECT FROM orders", 1},
		{"SELECT count(*), FROM orders", 2},
		{"SELECT *, count(*) FROM orders", 2},
		{"SELECT o.*, count(*) FROM orders o", 2},
		{"SELECT count(*) FROM orders", 2}, // another number of columns
		{"SHOW TABLES", 1},
		{"DESCRIBE orders", 1},
		{"TABLE orders", 1},
		{"VALUES ROW(1+1)", 1},
		{"INSERT INTO t SELECT n+1 FROM orders", 1},
		// A backslash in a string: MySQL reads 'a\', n+1 FROM orders' as one
		// string and heads the columns "a', n+1 FROM orders" and 2.
		{"SELECT 'a\\', n+1 FROM orders', 2", 2},
		// MySQL: the string a' n+1 -- , then 2. Read without the escape:
		// 'a\' n+1, then 2.
		{"SELECT 'a\\' n+1 -- '\n, 2 FROM orders", 2},
		{"SELECT 'open, n+1 FROM orders", 2},      // unterminated
		{"SELECT n+1 /* open FROM orders", 1},     // unterminated comment
		{"SELECT n+1 /* a /* b */ FROM t", 1},     // nested comment
		{"SELECT n+1 -- c\r+1 FROM orders", 1},    // a carriage return in a line comment
		{"SELECT {fn now()}, n+1 FROM orders", 2}, // ODBC escape
		{"SELECT 1+1 EXCEPT SELECT 2", 1},
		// The copy's own SQL, which <server>@copy takes: the copy's names.
		{"SELECT * EXCLUDE (id, x, n) FROM orders", 1},
		{"SELECT n+1, o.* REPLACE (n+1 AS n) FROM orders o", 2},
		{"SELECT COLUMNS('status') FROM orders", 1},
		{"SELECT n+1, columns('s.*') FROM orders", 2},
		{"SELECT DISTINCT ON (status) n+1, status FROM orders", 2},
		{"SELECT total: sum(x) FROM orders", 1},
		{"SELECT n::VARCHAR, n+1 FROM orders", 2},
		{"SELECT n+1 FROM orders\xff", 1}, // not UTF-8
	} {
		if got := mysqlColumnNames(c.stmt, c.n); got != nil {
			t.Errorf("%q (%d columns): %q, want nil", c.stmt, c.n, got)
		}
	}
}

// The same expression twice: both columns get MySQL's name.
func TestMySQLColumnNames_twoColumnsOfOneName(t *testing.T) {
	if got, want := mysqlColumnNames("SELECT count(*), count(*) FROM orders", 2), []string{"count(*)", "count(*)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

// INTERVAL(n, 1, 2) is MySQL's function, and the word after it an alias.
func TestMySQLColumnNames_intervalFunctionKeepsItsAlias(t *testing.T) {
	if got := mysqlColumnNames("SELECT INTERVAL(n, 1, 2) x FROM orders", 1); !reflect.DeepEqual(got, []string{""}) {
		t.Errorf("got %q, want the copy's name kept", got)
	}
}
