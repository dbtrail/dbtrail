package sqlsandbox

import (
	"reflect"
	"testing"
)

// #2849: the select list read item by item, for the fractional seconds MySQL
// declares a date and time result with. A column is resolved to the base
// tables of its select's FROM it can belong to; what the walk cannot tell
// the digits of is Unread, never a guess.
func TestCollectSelected(t *testing.T) {
	ev := TableRef{Name: "ev"}
	ev2 := TableRef{Name: "ev2"}
	shopEv := TableRef{Schema: "shop", Name: "ev"}
	col := func(name string, tables ...TableRef) SelectedColumn {
		return SelectedColumn{Name: name, Tables: tables}
	}
	cols := func(c ...SelectedColumn) []SelectedColumn { return c }
	unread := SelectedItem{Unread: true}
	seconds := func(of ...SelectedColumn) SelectedItem { return SelectedItem{Seconds: of} }
	const hour = "SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt) / 3600) * 3600) AS period_start, COUNT(*) AS n FROM ev GROUP BY 1"
	cases := []struct {
		sql  string
		want []SelectedItem
	}{
		{"SELECT dt, e.dt3 AS x, MIN(dt), max(e.dt3), MAX(dt) OVER (), ANY_VALUE(dt) FROM ev e", []SelectedItem{
			{Columns: cols(col("dt", ev)), Itself: true}, {Columns: cols(col("dt3", ev)), Itself: true},
			{Columns: cols(col("dt", ev)), Itself: true}, {Columns: cols(col("dt3", ev)), Itself: true},
			{Columns: cols(col("dt", ev)), Itself: true}, {Columns: cols(col("dt", ev)), Itself: true}}},
		{"SELECT E.DT, shop.ev.dt, ev.dt3 FROM shop.ev e", []SelectedItem{
			{Columns: cols(col("DT", shopEv)), Itself: true}, unread, unread}},
		{"SELECT shop.ev.dt, ev.dt3 FROM shop.ev", []SelectedItem{
			{Columns: cols(col("dt", shopEv)), Itself: true}, {Columns: cols(col("dt3", shopEv)), Itself: true}}},
		{"SELECT a.dt, b.dt3, dt FROM ev a JOIN ev2 b ON a.id = b.id", []SelectedItem{
			{Columns: cols(col("dt", ev)), Itself: true}, {Columns: cols(col("dt3", ev2)), Itself: true},
			{Columns: cols(col("dt", ev, ev2)), Itself: true}}},
		// Date steps: the date's own digits, 6 for microseconds, and a day
		// or more said apart (a DATE stays a DATE on MySQL).
		{"SELECT _bintrail_date_add(dt3, INTERVAL 1 DAY), dt + INTERVAL 1 MICROSECOND, INTERVAL 2 HOUR + d, " +
			"_bintrail_date_sub(ts, INTERVAL '2' WEEK), dt - INTERVAL 90 MINUTE, date_add(dt, INTERVAL 1 SECOND), " +
			"_bintrail_date_sub(ts, INTERVAL 1 QUARTER), _bintrail_date_sub(dt, INTERVAL '-1' MONTH) FROM ev", []SelectedItem{
			{Columns: cols(col("dt3", ev)), DayStep: true}, {Columns: cols(col("dt", ev)), Digits: 6},
			{Columns: cols(col("d", ev))}, {Columns: cols(col("ts", ev)), DayStep: true},
			{Columns: cols(col("dt", ev))}, {Columns: cols(col("dt", ev))},
			{Columns: cols(col("ts", ev)), DayStep: true}, {Columns: cols(col("dt", ev)), DayStep: true}}},
		// A step by a column, a number added to a date, DuckDB's date_sub
		// (a count of units): not read.
		{"SELECT dt + INTERVAL (k) DAY, dt + k, date_sub('day', dt, dt3), k + 1 FROM ev", []SelectedItem{unread, unread, unread, unread}},
		{"SELECT now(), utc_timestamp(), now(3), from_unixtime(k), from_unixtime(floor(unix_timestamp(dt) / 3600) * 3600) FROM ev", []SelectedItem{
			{Clock: true}, {Clock: true}, unread, {FromUnixTime: true}, {FromUnixTime: true}}},
		{"SELECT now()", []SelectedItem{{Clock: true}}},
		{"SELECT COALESCE(dt, dt3), IFNULL(dt, NULL), GREATEST(dt, dt3), CASE WHEN k > 1 THEN dt ELSE dt3 END, IF(k > 1, dt, dt3), NULLIF(dt, dt3) FROM ev", []SelectedItem{
			{Columns: cols(col("dt", ev), col("dt3", ev))}, {Columns: cols(col("dt", ev))}, {Columns: cols(col("dt", ev), col("dt3", ev))},
			{Columns: cols(col("dt", ev), col("dt3", ev))}, {Columns: cols(col("dt", ev), col("dt3", ev))}, {Columns: cols(col("dt", ev))}}},
		// A cast, a literal, a subquery, a qualifier no FROM item has, a
		// constant beside a column.
		{"SELECT CAST(dt AS TIMESTAMP), TIMESTAMP '2026-01-01 00:00:00.5', (SELECT max(dt) FROM ev), z.dt, COALESCE(dt, '2026-01-01') FROM ev",
			[]SelectedItem{unread, unread, unread, unread, unread}},
		// A derived table or a WITH: the name is theirs, not a table's.
		{"SELECT x FROM (SELECT dt AS x FROM ev) s", []SelectedItem{unread}},
		{"SELECT s.x, ev.dt FROM (SELECT dt AS x FROM ev) s, ev", []SelectedItem{unread, {Columns: cols(col("dt", ev)), Itself: true}}},
		{"WITH w AS (SELECT dt FROM ev) SELECT dt FROM w", []SelectedItem{unread}},
		// A derived table's FROM_UNIXTIME of whole seconds: the columns it is
		// taken of, through the derived table's own FROM.
		{"SELECT period_start, b.PERIOD_START, MIN(period_start), COALESCE(period_start, NULL) FROM (" + hour + ") b", []SelectedItem{
			seconds(col("dt", ev)), seconds(col("dt", ev)), seconds(col("dt", ev)), seconds(col("dt", ev))}},
		{"SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(a.dt3)) AS x FROM ev a JOIN ev2 b ON a.id = b.id) s", []SelectedItem{seconds(col("dt3", ev))}},
		{"SELECT x FROM (SELECT FROM_UNIXTIME(CEILING(UNIX_TIMESTAMP(dt) / 60)) AS x FROM ev a JOIN ev2 b ON a.id = b.id) s", []SelectedItem{seconds(col("dt", ev, ev2))}},
		{"SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt) * 2) AS X FROM ev LIMIT 5) s", []SelectedItem{seconds(col("dt", ev))}},
		{"SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) s UNION ALL SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt3)) AS x FROM ev2) s",
			[]SelectedItem{seconds(col("dt", ev), col("dt3", ev2))}},
		{"SELECT COALESCE(x, NOW()) FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) s",
			[]SelectedItem{{Clock: true, Seconds: cols(col("dt", ev))}}},
		{"SELECT x FROM (SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt) / 19999) * 19999) AS x FROM ev) s", []SelectedItem{seconds(col("dt", ev))}},
		// One written over the derived table is told apart: FromUnixTime.
		{"SELECT COALESCE(x, FROM_UNIXTIME(k)), FROM_UNIXTIME(k) FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x, k FROM ev) s",
			[]SelectedItem{{FromUnixTime: true, Seconds: cols(col("dt", ev))}, {FromUnixTime: true}}},
		// An argument that may not be whole on MySQL, or not exact on the copy.
		{"SELECT a, b, c, d, e, f, g, h, i FROM (SELECT FROM_UNIXTIME(k) AS a, FROM_UNIXTIME(UNIX_TIMESTAMP(dt) / 60) AS b, " +
			"FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt) / 60.5) * 60) AS c, FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt) / 60) * 60.0) AS d, " +
			"FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt) / k) * 60) AS e, FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt) / 20000)) AS f, " +
			"FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt) * 7 / 60)) AS g, FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(dt) / 0)) AS h, " +
			"FROM_UNIXTIME(UNIX_TIMESTAMP('2026-01-01 00:00:00')) AS i FROM ev) s",
			[]SelectedItem{unread, unread, unread, unread, unread, unread, unread, unread, unread}},
		{"SELECT x, y, z, w FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt), '%Y') AS x, FROM_UNIXTIME(UNIX_TIMESTAMP()) AS y, " +
			"FROM_UNIXTIME(UNIX_TIMESTAMP(dt) + 1) AS z, shop.from_unixtime(unix_timestamp(dt)) AS w FROM ev) s",
			[]SelectedItem{unread, unread, unread, unread}},
		// Which item the name is is not certain, or it is no FROM_UNIXTIME.
		{"SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x, dt3 AS X FROM ev) s", []SelectedItem{unread}},
		{"SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x, e.* FROM ev e) s", []SelectedItem{unread}},
		{"SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS y FROM ev) s", []SelectedItem{unread}},
		{"SELECT y FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) s(y)", []SelectedItem{unread}},
		{"SELECT x FROM (SELECT dt3 AS y, FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) s(x, y)", []SelectedItem{unread}},
		{"SELECT x FROM (SELECT MIN(UNIX_TIMESTAMP(dt)) AS x FROM ev) s", []SelectedItem{unread}},
		{"SELECT z.x, o.s.x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) s", []SelectedItem{unread, unread}},
		{"SELECT x, s.x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) s, ev2", []SelectedItem{unread, unread}},
		{"SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev UNION ALL SELECT dt3 FROM ev2) s", []SelectedItem{unread}},
		{"SELECT x FROM (SELECT COALESCE(FROM_UNIXTIME(UNIX_TIMESTAMP(dt)), dt3) AS x, MAX(FROM_UNIXTIME(UNIX_TIMESTAMP(dt))) AS y FROM ev) s", []SelectedItem{unread}},
		{"SELECT x FROM (SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) t) s", []SelectedItem{unread}},
		{"SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM (SELECT dt3 AS dt FROM ev) t) s", []SelectedItem{unread}},
		{"SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(x)) AS y, dt AS x FROM ev) s", []SelectedItem{unread}},
		{"SELECT x FROM (VALUES (1)) s(x)", []SelectedItem{unread}},
		{"SELECT * FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) s", []SelectedItem{unread}},
		// A WITH's column, a WITH under the name of a table, a WITH inside.
		{"WITH w AS (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) SELECT x FROM w", []SelectedItem{unread}},
		{"WITH RECURSIVE w AS (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev UNION ALL SELECT x FROM w) SELECT x FROM w", []SelectedItem{unread}},
		{"WITH ev AS (SELECT dt3 AS dt FROM shop.ev) SELECT x FROM (SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) s", []SelectedItem{unread}},
		{"SELECT x FROM (WITH ev AS (SELECT dt3 AS dt FROM shop.ev) SELECT FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) AS x FROM ev) s", []SelectedItem{unread}},
		// A WITH before a set operation is seen by both sides, also under the
		// name of a real table.
		{"WITH ev AS (SELECT dt3 AS dt FROM shop.ev) SELECT dt FROM ev UNION ALL SELECT dt FROM ev", []SelectedItem{unread}},
		// A step by a fraction: a DECIMAL constant, not a whole number.
		{"SELECT dt + INTERVAL '1.5' SECOND FROM ev", []SelectedItem{unread}},
		// Stars: one base table's columns, or not read.
		{"SELECT * FROM ev", []SelectedItem{{Star: &ev}}},
		{"SELECT e.*, dt FROM ev e", []SelectedItem{{Star: &ev}, {Columns: cols(col("dt", ev)), Itself: true}}},
		{"SELECT * FROM ev a JOIN ev2 b ON a.id = b.id", []SelectedItem{unread}},
		{"SELECT b.* FROM ev a JOIN ev2 b ON a.id = b.id", []SelectedItem{{Star: &ev2}}},
		{"SELECT * EXCLUDE (dt) FROM ev", []SelectedItem{unread}},
		{"SELECT COLUMNS('d.*') FROM ev", []SelectedItem{unread}},
		// A set operation: each side's column, as MySQL types the result
		// from both.
		{"SELECT dt FROM ev UNION ALL SELECT dt3 FROM ev2", []SelectedItem{{Columns: cols(col("dt", ev), col("dt3", ev2))}}},
		{"SELECT * FROM ev UNION ALL SELECT * FROM ev2", []SelectedItem{unread}},
		{"SELECT dt, k FROM ev UNION SELECT dt FROM ev", nil},
	}
	for _, c := range cases {
		got := parseForRefs(t, c.sql).Selected
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s:\n  got  %+v\n  want %+v", c.sql, got, c.want)
		}
	}
}
