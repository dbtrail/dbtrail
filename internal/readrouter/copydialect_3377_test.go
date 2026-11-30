package readrouter

import "testing"

// #3377: what a statement holds that only the copy's SQL reads, so that the
// error MySQL gives it can say so.
func TestCopyDialectCall(t *testing.T) {
	cases := []struct {
		name, stmt, want string
	}{
		{"empty", "", ""},
		{"only white space", " \n\t ", ""},
		{"MySQL text", "SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(d) / 1800) * 1800) FROM t", ""},
		{"tplytics Q04 for the copy", "SELECT time_bucket(to_seconds(1800), o.o_entry_d, TIMESTAMP '1970-01-01') AS period_start FROM orders o GROUP BY 1", "time_bucket"},
		{"upper case, as written", "SELECT TIME_BUCKET(INTERVAL 30 MINUTE, d) FROM t", "TIME_BUCKET"},
		{"white space before the parenthesis", "SELECT date_trunc ('day', d) FROM t", "date_trunc"},
		{"over several lines", "SELECT\n  strftime(\n    d,\n    '%Y'\n  )\nFROM t", "strftime"},
		{"inside a subquery", "SELECT p, SUM(n) OVER (ORDER BY p) FROM (SELECT time_bucket(INTERVAL 1 HOUR, d) AS p, count(*) AS n FROM t GROUP BY 1) x", "time_bucket"},
		{"the first one", "SELECT string_agg(a, ','), epoch(d) FROM t", "string_agg"},
		{"in a string", "SELECT 'time_bucket(1, d)' FROM t", ""},
		{"in a double-quoted string", `SELECT "date_trunc(x)" FROM t`, ""},
		{"in a block comment", "SELECT /* time_bucket(1, d) */ d FROM t", ""},
		{"in a line comment", "SELECT d -- time_bucket(1, d)\nFROM t", ""},
		{"in a hash comment", "SELECT d # strftime(d, '%Y')\nFROM t", ""},
		{"a function of the client's own", "SELECT mydb.time_bucket(1, d) FROM t", ""},
		{"a backtick-quoted name", "SELECT `time_bucket`(1, d) FROM t", ""},
		{"a column of that name", "SELECT epoch, date_part FROM t WHERE epoch > 1", ""},
		{"a column next to a dot", "SELECT t.epoch FROM t", ""},
		{"same prefix as a copy function", "SELECT time_buckets(1), strftimex(d) FROM t", ""},
		{"same suffix", "SELECT my_epoch(d) FROM t", ""},
		{"MySQL's own date functions", "SELECT DATE_FORMAT(d, '%Y'), DATEDIFF(a, b), DATE(d), EXTRACT(YEAR FROM d) FROM t", ""},
		{"the copy's cast", "SELECT d::DATE FROM t", "::"},
		{"a :: inside a string", "SELECT 'a::b' FROM t", ""},
		{"MySQL's := assignment", "SELECT @a := 1", ""},
		{"a colon in a time literal", "SELECT TIME '10:00:00'", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := CopyDialectCall(c.stmt); got != c.want {
				t.Errorf("CopyDialectCall(%q) = %q, want %q", c.stmt, got, c.want)
			}
		})
	}
}

// Every name of the list is one CopyDialectCall finds as a call: a name added
// to the list that the scan misses would be a hint nobody gets.
func TestCopyDialectCall_everyListedFunction(t *testing.T) {
	names := CopyOnlyFunctions()
	if len(names) < 10 {
		t.Fatalf("only %d names listed", len(names))
	}
	for _, name := range names {
		if got := CopyDialectCall("SELECT " + name + "(x) FROM t"); got != name {
			t.Errorf("%s: got %q", name, got)
		}
	}
}
