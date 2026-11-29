package sqlsandbox

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// The copy's division (divMacros) is MySQL's: every expected text below was
// read from MySQL 8.0.46 over the same numbers, the inner quotient through
// q * 1.000000000000000000000000 (which prints the inner decimals).
func TestDivMacros(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	cases := []struct {
		name, expr, want, typ string
	}{
		{"two thirds, printed", "_bintrail_div_shown(2, 3)", "0.6667", "DECIMAL(38,4)"},
		{"two thirds, inner", "_bintrail_div(2, 3)", "0.666666666", "DECIMAL(38,9)"},
		{"negative, inner, cut toward zero", "_bintrail_div(-2, 3)", "-0.666666666", "DECIMAL(38,9)"},
		{"negative, printed", "_bintrail_div_shown(-2, 3)", "-0.6667", "DECIMAL(38,4)"},
		{"negative divisor", "_bintrail_div_shown(2, -3)", "-0.6667", "DECIMAL(38,4)"},
		{"scale 1: inner 9", "_bintrail_div(1.0, 3)", "0.333333333", "DECIMAL(38,9)"},
		{"scale 1, printed", "_bintrail_div_shown(1.0, 3)", "0.33333", "DECIMAL(38,5)"},
		{"scale 5: inner 9", "_bintrail_div(1.00000, 3)", "0.333333333", "DECIMAL(38,9)"},
		{"scale 5, printed: as inner", "_bintrail_div_shown(2.00000, 3)", "0.666666666", "DECIMAL(38,9)"},
		{"scale 6: inner 18", "_bintrail_div(1.000000, 3)", "0.333333333333333333", "DECIMAL(38,18)"},
		{"scale 6, printed", "_bintrail_div_shown(2.000000, 3)", "0.6666666667", "DECIMAL(38,10)"},
		{"divisor scale 6: inner 18", "_bintrail_div(1, 3.000000)", "0.333333333333333333", "DECIMAL(38,18)"},
		{"divisor scale 6, printed", "_bintrail_div_shown(1, 3.000000)", "0.3333", "DECIMAL(38,4)"},
		{"scales 2 and 3: inner 18", "_bintrail_div(1.00, 3.000)", "0.333333333333333333", "DECIMAL(38,18)"},
		{"scales 2 and 3, printed", "_bintrail_div_shown(1.00, 3.000)", "0.333333", "DECIMAL(38,6)"},
		{"a quotient divided again, inner", "_bintrail_div(_bintrail_div(2, 3), 7)", "0.095238095142857142", "DECIMAL(38,18)"},
		{"seven halves", "_bintrail_div_shown(7, 2)", "3.5000", "DECIMAL(38,4)"},
		{"zero over five", "_bintrail_div_shown(0, 5)", "0.0000", "DECIMAL(38,4)"},
		{"by zero", "_bintrail_div_shown(7, 0)", "<nil>", "DECIMAL(38,4)"},
		{"by a DECIMAL zero", "_bintrail_div_shown(1, 0.0)", "<nil>", "DECIMAL(38,4)"},
		{"NULL over two", "_bintrail_div_shown(CAST(NULL AS INTEGER), 2)", "<nil>", "DECIMAL(38,4)"},
		{"twenty digits", "_bintrail_div_shown(99999999999999999999, 3)", "33333333333333333333.0000", "DECIMAL(38,4)"},
		{"too small to print", "_bintrail_div_shown(1, 7000000000)", "0.0000", "DECIMAL(38,4)"},
		{"eighteen digits", "_bintrail_div_shown(123456789012345678, 7)", "17636684144620811.1429", "DECIMAL(38,4)"},
		{"scale 4", "_bintrail_div_shown(1234.5678, 3)", "411.52260000", "DECIMAL(38,8)"},
		{"scale 9", "_bintrail_div_shown(1.123456789, 3)", "0.3744855963333", "DECIMAL(38,13)"},
		{"ROUND to 2", "_bintrail_div_round(2, 3, 2)", "0.67", "DECIMAL(38,2)"},
		{"ROUND to more than printed", "_bintrail_div_round(2, 3, 6)", "0.6667", "DECIMAL(38,4)"},
		{"ROUND to the inner decimals", "_bintrail_div_round(2, 3, 9)", "0.6667", "DECIMAL(38,4)"},
		{"ROUND a half", "_bintrail_div_round(5, 8, 2)", "0.63", "DECIMAL(38,2)"},
		{"ROUND a negative half", "_bintrail_div_round(-5, 8, 2)", "-0.63", "DECIMAL(38,2)"},
		{"ROUND just under a half", "_bintrail_div_round(12344999, 100000000, 6)", "0.1234", "DECIMAL(38,4)"},
		{"ROUND a half at the printed scale", "_bintrail_div_round(12345000, 100000000, 6)", "0.1235", "DECIMAL(38,4)"},
		{"ROUND to 0", "_bintrail_div_round(2, 3, 0)", "1", "DECIMAL(38,0)"},
		{"BIGINT", "_bintrail_div_shown(CAST(9223372036854775807 AS BIGINT), 3)", "3074457345618258602.3333", "DECIMAL(38,4)"},
		{"UNSIGNED", "_bintrail_div_shown(CAST(18446744073709551615 AS UBIGINT), 7)", "2635249153387078802.1429", "DECIMAL(38,4)"},
	}
	var items []string
	for i, c := range cases {
		items = append(items, fmt.Sprintf("%s AS c%d", c.expr, i))
	}
	job := f.job("SELECT " + strings.Join(items, ", "))
	job.Session = Session{MySQLClock: true}
	res, err := r.Run(context.Background(), job)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || len(res.Rows[0]) != len(cases) {
		t.Fatalf("rows = %v", res.Rows)
	}
	for i, c := range cases {
		if got := fmt.Sprint(res.Rows[0][i]); got != c.want {
			t.Errorf("%s: %s = %s, want %s", c.name, c.expr, got, c.want)
		}
		if res.Columns[i].Type != c.typ {
			t.Errorf("%s: %s is a %s, want %s", c.name, c.expr, res.Columns[i].Type, c.typ)
		}
	}
}

// Over a column, an aggregate and a derived table's column, the macros
// answer; over a side that is not a whole number or a DECIMAL, the copy
// refuses the statement while it prepares it, with no row to divide.
func TestDivMacros_overColumnsAndRefusals(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	run := func(stmt string) (Result, error) {
		job := f.job(stmt)
		job.Session = Session{MySQLClock: true}
		return r.Run(context.Background(), job)
	}
	for _, c := range []struct{ stmt, want string }{
		{"SELECT _bintrail_div_shown(id, 3) FROM shop.orders ORDER BY id", "[[0.3333] [0.6667]]"},
		{"SELECT _bintrail_div_round(1.0 * count(*), nullif(sum(CASE WHEN id = 1 THEN 1 ELSE 0 END), 0), 2) FROM shop.orders", "[[2.00]]"},
		{"SELECT _bintrail_div_round(100.0 * o, n, 2) FROM (SELECT sum(id) AS o, count(*) AS n FROM shop.orders) b", "[[150.00]]"},
		{"SELECT _bintrail_div_shown(id, 3) FROM shop.orders WHERE id > 5", "[]"},
		{"SELECT id FROM shop.orders WHERE _bintrail_div(id, 3) > 0.5 ORDER BY id", "[[2]]"},
	} {
		res, err := run(c.stmt)
		if err != nil {
			t.Errorf("%s: %v", c.stmt, err)
			continue
		}
		if got := fmt.Sprint(res.Rows); got != c.want {
			t.Errorf("%s = %s, want %s", c.stmt, got, c.want)
		}
	}
	for _, stmt := range []string{
		"SELECT _bintrail_div_shown(1.5e0, 2)",
		"SELECT _bintrail_div_shown(2, 1.5e0)",
		"SELECT _bintrail_div_shown(CAST(1 AS FLOAT), 2)",
		"SELECT _bintrail_div_shown(status, 2) FROM shop.orders",
		"SELECT _bintrail_div_shown(DATE '2026-01-01', 2)",
		"SELECT _bintrail_div_round(x, 2, 2) FROM (SELECT CAST(id AS DOUBLE) AS x FROM shop.orders) b WHERE false",
		"SELECT id FROM shop.orders WHERE _bintrail_div(CAST(id AS DOUBLE), 3) > 0.5 AND false",
		"SELECT _bintrail_div_shown(1.0000000000, 3.0000000000)",
	} {
		if res, err := run(stmt); err == nil {
			t.Errorf("%s: answered %v, want refused", stmt, res.Rows)
		} else {
			t.Logf("%s: %v", stmt, err)
		}
	}
}

func TestDivMacros_probeNullType(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	for _, stmt := range []string{
		"SELECT typeof(_bintrail_div_shown(7, 0)), typeof(_bintrail_div(7, 0)), _bintrail_div_shown(7, 0)",
		"SELECT _bintrail_div_shown(id, 0), typeof(_bintrail_div_shown(id, 0)) FROM shop.orders",
		"SELECT _bintrail_div_shown(id, z) FROM (SELECT id, 0 AS z FROM shop.orders) t",
		"SELECT _bintrail_div(id, 0), _bintrail_div(id, 0) * 2, _bintrail_div_round(id, 0, 2), _bintrail_div(7, 0), _bintrail_div_round(7, 0, 2) FROM shop.orders",
		"SELECT sum(_bintrail_div(id, 0)), max(_bintrail_div(id, 0)), coalesce(_bintrail_div(id, 0), 0), sum(_bintrail_div(id, 3)) FROM shop.orders",
		"SELECT _bintrail_div_shown(id, CAST(NULL AS INTEGER)), _bintrail_div_shown(CAST(NULL AS INTEGER), id) FROM shop.orders",
		"SELECT _bintrail_div_shown(1.0 * count(*), nullif(sum(CASE WHEN id > 5 THEN 1 ELSE 0 END), 0)) FROM shop.orders",
	} {
		job := f.job(stmt)
		job.Session = Session{MySQLClock: true}
		res, err := r.Run(context.Background(), job)
		t.Logf("%s\n  cols=%v rows=%v err=%v", stmt, res.Columns, res.Rows, err)
	}
}
