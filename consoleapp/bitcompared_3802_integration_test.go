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
	if !mariadb {
		// MariaDB returns the MIN and the MAX of a BIT as a number, and the
		// copy its bytes: another difference than this one, and not this
		// test's to hold.
		ask("SELECT MIN(side), MIN(bt), MAX(bt) FROM bins", "copy")
	}
}
