//go:build integration

package consoleapp

// bitCompared is #3802 against a real source and a real copy, over the
// table of binaryToText: a statement that compares the BIT column with
// anything but that same column is answered by the source, and one that
// compares it with itself by the copy, with the source's rows. MySQL reads a
// BIT as a number in a comparison, and a string beside it as one too ('a' is
// 0, so b'0' = 'a' holds); the copy holds the BIT as bytes and compares
// bytes. Each statement of the first list gave other rows on the copy
// before, measured on MySQL 8.4.13, but the last: beside a BLOB in a UNION
// MySQL returns the BIT's bytes, as the copy does, and the statement is kept
// from the copy because the rule does not tell what is beside the BIT.
//
// ask is binaryToText's, and mariadb says the source is a MariaDB.
// bitReturned is the other difference of a BIT column, #3816.
func bitCompared(ask func(e, side string), mariadb bool) {
	for _, e := range []string{
		// With a string.
		"bt = 'a'", "'a' = bt", "bt <> 'a'", "bt = '97'", "bt IN ('a')", "bt NOT IN ('a')", "bt BETWEEN 'a' AND 'b'",
		"CASE bt WHEN 'a' THEN 1 ELSE 0 END", "IF(bt = 'a', 1, 0)", "NULLIF(bt, 'a')", "(bt, id) = ('a', 4)", "(bt, id) IN (('a', 4))",
		// With a binary or a text column, and with bytes.
		"bt = b", "bt = v", "bt = f", "bt = t", "bt = g", "bt < b", "bt >= v", "bt BETWEEN b AND v", "NULLIF(bt, b)",
		"bt = UNHEX('0061')", "bt = CAST(bt AS BINARY)",
		// With a subquery's rows.
		"bt = (SELECT MAX(v) FROM bins)", "bt IN (SELECT v FROM bins)", "bt = ANY (SELECT b FROM bins)",
		// Where it picks the rows.
		"SELECT side, id FROM bins WHERE bt = 'a'",
		"SELECT side, id FROM bins WHERE bt = b",
		"SELECT x.side, x.id, y.id FROM bins x JOIN bins y ON x.bt = y.b",
		"SELECT x.side, x.id, y.id FROM bins x JOIN (SELECT id, b AS bt FROM bins) y USING (bt)",
		"SELECT MIN(side), COUNT(*) FROM bins GROUP BY bt HAVING bt = 'a'",
		// Under another name.
		"SELECT side, id, x = 'a' FROM (SELECT side, id, bt AS x FROM bins) q",
		"SELECT side, id, x = y FROM (SELECT side, id, bt AS x, 'a' AS y FROM bins) q",
		"SELECT side, id, bt = y FROM (SELECT side, id, bt, b AS y FROM bins) q",
		"WITH q(side, id, x) AS (SELECT side, id, bt FROM bins) SELECT side, id, x = 'a' FROM q",
		"SELECT side, id, bt = 'a' FROM (SELECT side, id, bt FROM bins UNION ALL SELECT side, id, bt FROM bins) q",
		// In one column of a set operation: beside a string MySQL writes
		// the BIT as the digits of its number.
		"SELECT side, bt FROM bins UNION SELECT side, 'a' FROM bins",
		"SELECT side, bt FROM bins UNION ALL SELECT side, b FROM bins",
	} {
		ask(e, "live")
	}
	// The column with itself, and where nothing is compared with it: the
	// bytes the copy holds order and match as the numbers do.
	for _, e := range []string{
		"bt = bt", "bt < bt", "bt IN (bt)", "bt BETWEEN bt AND bt", "bt IS NULL", "bt = NULL", "id = 4 AND bt IS NOT NULL",
		"bt = (SELECT MAX(bt) FROM bins)", "bt IN (SELECT bt FROM bins)",
		"SELECT x.side, x.id, y.id FROM bins x JOIN bins y ON x.bt = y.bt",
		"SELECT x.side, x.id, y.id FROM bins x JOIN bins y USING (bt)",
		"SELECT MIN(side), bt FROM bins GROUP BY bt",
		"SELECT MIN(side), COUNT(DISTINCT bt) FROM bins",
		"SELECT DISTINCT side, bt FROM bins",
		"SELECT side, id, bt FROM bins ORDER BY bt, id",
		"SELECT side, bt FROM bins UNION SELECT side, bt FROM bins",
	} {
		ask(e, "copy")
	}
	bitReturned(ask, mariadb)
}

// bitReturned is #3816 over the same table: a statement that returns the
// value of the BIT column through something that is not the column itself,
// or from a SELECT DISTINCT with an ORDER BY, is answered by the source.
// Each server returns the number in some of them and the bytes in others,
// and the copy always the bytes. Measured through the port, each of these
// gave the bytes where the source gave the number:
//
//   - on MariaDB 11.4.14: MIN and MAX with no GROUP BY (with one, the
//     bytes), COALESCE, IFNULL, IF, CASE, and a scalar subquery;
//   - on MySQL 8.4.13: MAX, FIRST_VALUE and LAG as window functions;
//   - on both: SELECT DISTINCT with an ORDER BY.
//
// The rest are kept from the copy because the parse does not tell which
// plan the source takes.
func bitReturned(ask func(e, side string), mariadb bool) {
	for _, e := range []string{
		"SELECT MIN(side), MIN(bt), MAX(bt) FROM bins",
		"SELECT MIN(side), MIN(DISTINCT bt) FROM bins",
		"SELECT side, MIN(bt), MAX(bt) FROM bins GROUP BY side",
		"SELECT side, id, MIN(bt) OVER () FROM bins",
		"SELECT side, id, MAX(bt) OVER (PARTITION BY side) FROM bins",
		"SELECT side, id, FIRST_VALUE(bt) OVER (ORDER BY id) FROM bins",
		"SELECT side, id, LAG(bt) OVER (ORDER BY id) FROM bins",
		"COALESCE(bt)", "COALESCE(bt, bt)", "IFNULL(bt, bt)", "IFNULL(bt, NULL)", "IF(id > 1, bt, bt)", "IF(id > 1, bt, NULL)",
		"CASE WHEN id > 1 THEN bt END", "CASE WHEN id > 1 THEN bt ELSE bt END",
		"(SELECT MAX(bt) FROM bins)", "(SELECT bt FROM bins i WHERE i.id = bins.id)",
		// Under another name, and in a query of the FROM or of the WITH.
		"SELECT MIN(side), MAX(x) FROM (SELECT side, bt AS x FROM bins) q",
		"SELECT s, x FROM (SELECT MIN(side) s, MAX(bt) AS x FROM bins) q",
		"WITH q(s, x) AS (SELECT side, bt FROM bins) SELECT MIN(s), MAX(x) FROM q",
		"SELECT MIN(side), MAX(bt) FROM bins UNION ALL SELECT MIN(side), MIN(bt) FROM bins",
		// A sorted DISTINCT.
		"SELECT DISTINCT side, bt FROM bins ORDER BY bt",
		"SELECT DISTINCT side, bt FROM bins ORDER BY side, bt",
		"SELECT DISTINCT side, x FROM (SELECT side, bt AS x FROM bins) q ORDER BY x",
	} {
		ask(e, "live")
	}
	if !mariadb {
		// MariaDB has no ANY_VALUE.
		ask("SELECT side, ANY_VALUE(bt) FROM bins GROUP BY side", "live")
	}
	// The MIN and the MAX that are compared or counted and not returned,
	// and those of another binary column, whose bytes both sides return.
	for _, e := range []string{
		"SELECT side, id FROM bins WHERE bt = (SELECT MAX(bt) FROM bins)",
		"SELECT side FROM bins GROUP BY side HAVING MAX(bt) = MAX(bt)",
		"SELECT MIN(side), MAX(f), MIN(v) FROM bins",
		"SELECT side, id, LAG(b) OVER (ORDER BY id) FROM bins",
		"SELECT side, x FROM (SELECT side, bt AS x FROM bins) q ORDER BY x",
		"SELECT side, bt FROM bins GROUP BY side, bt ORDER BY bt",
	} {
		ask(e, "copy")
	}
}
