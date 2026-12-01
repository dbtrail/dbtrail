package sqlsandbox

import (
	"context"
	"fmt"
	"os"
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
		{"two thirds, inner", "_bintrail_div(2, 3)", "0.666666666000000000", "DECIMAL(38,18)"},
		{"negative, inner, cut toward zero", "_bintrail_div(-2, 3)", "-0.666666666000000000", "DECIMAL(38,18)"},
		{"negative, printed", "_bintrail_div_shown(-2, 3)", "-0.6667", "DECIMAL(38,4)"},
		{"negative divisor", "_bintrail_div_shown(2, -3)", "-0.6667", "DECIMAL(38,4)"},
		{"scale 1: inner 9", "_bintrail_div(1.0, 3)", "0.333333333000000000", "DECIMAL(38,18)"},
		{"scale 1, printed", "_bintrail_div_shown(1.0, 3)", "0.33333", "DECIMAL(38,5)"},
		{"scale 5: inner 9", "_bintrail_div(1.00000, 3)", "0.333333333000000000", "DECIMAL(38,18)"},
		{"scale 5, printed: as inner", "_bintrail_div_shown(2.00000, 3)", "0.666666666", "DECIMAL(38,9)"},
		{"scale 6: inner 18", "_bintrail_div(1.000000, 3)", "0.333333333333333333", "DECIMAL(38,18)"},
		{"scale 6, printed", "_bintrail_div_shown(2.000000, 3)", "0.6666666667", "DECIMAL(38,10)"},
		{"divisor scale 6: inner 18", "_bintrail_div(1, 3.000000)", "0.333333333333333333", "DECIMAL(38,18)"},
		{"divisor scale 6, printed", "_bintrail_div_shown(1, 3.000000)", "0.3333", "DECIMAL(38,4)"},
		{"scales 2 and 3: inner 18", "_bintrail_div(1.00, 3.000)", "0.333333333333333333", "DECIMAL(38,18)"},
		{"scales 2 and 3, printed", "_bintrail_div_shown(1.00, 3.000)", "0.333333", "DECIMAL(38,6)"},
		{"seven halves", "_bintrail_div_shown(7, 2)", "3.5000", "DECIMAL(38,4)"},
		{"zero over five", "_bintrail_div_shown(0, 5)", "0.0000", "DECIMAL(38,4)"},
		{"by zero", "_bintrail_div_shown(7, 0)", "<nil>", "DECIMAL(38,4)"},
		{"by a DECIMAL zero", "_bintrail_div_shown(1, 0.0)", "<nil>", "DECIMAL(38,4)"},
		{"twenty digits", "_bintrail_div_shown(99999999999999999999, 3)", "33333333333333333333.0000", "DECIMAL(38,4)"},
		{"too small to print", "_bintrail_div_shown(1, 7000000000)", "0.0000", "DECIMAL(38,4)"},
		{"eighteen digits", "_bintrail_div_shown(123456789012345678, 7)", "17636684144620811.1429", "DECIMAL(38,4)"},
		{"scale 4", "_bintrail_div_shown(1234.5678, 3)", "411.52260000", "DECIMAL(38,8)"},
		{"scale 14: inner 18", "_bintrail_div_shown(CAST(1 AS DECIMAL(20,14)), 3)", "0.333333333333333333", "DECIMAL(38,18)"},
		{"scales 7 and 7: inner 18", "_bintrail_div_shown(CAST(1 AS DECIMAL(12,7)), CAST(3 AS DECIMAL(12,7)))", "0.33333333333", "DECIMAL(38,11)"},
		{"scales 5 and 1: inner 18", "_bintrail_div(CAST(1 AS DECIMAL(9,5)), CAST(3 AS DECIMAL(5,1)))", "0.333333333333333333", "DECIMAL(38,18)"},
		{"divisor scale 14: inner 18", "_bintrail_div(1, CAST(3 AS DECIMAL(20,14)))", "0.333333333333333333", "DECIMAL(38,18)"},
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
	res, err := run("SELECT _bintrail_div_shown(id, 0), _bintrail_div(id, 0), _bintrail_div_round(7, 0, 2), _bintrail_div_shown(id, nullif(id, id)) FROM shop.orders")
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"DECIMAL(38,4)", "DECIMAL(38,18)", "DECIMAL(38,2)", "DECIMAL(38,4)"} {
		if res.Columns[i].Type != want {
			t.Errorf("column %d (a divisor of zero or NULL) is a %s, want %s: a NULL keeps the quotient's type", i, res.Columns[i].Type, want)
		}
	}
	for _, c := range []struct{ stmt, want string }{
		{"SELECT _bintrail_div_shown(id, 3) FROM shop.orders ORDER BY id", "[[0.3333] [0.6667]]"},
		{"SELECT _bintrail_div_round(1.0 * count(*), nullif(sum(CASE WHEN id = 1 THEN 1 ELSE 0 END), 0), 2) FROM shop.orders", "[[2.00]]"},
		{"SELECT _bintrail_div_round(100.0 * o, n, 2) FROM (SELECT sum(id) AS o, count(*) AS n FROM shop.orders) b", "[[150.00]]"},
		{"SELECT _bintrail_div_shown(id, 3) FROM shop.orders WHERE id > 5", "[]"},
		{"SELECT id FROM shop.orders WHERE _bintrail_div(id, 3) > 0.5 ORDER BY id", "[[2]]"},
		{"SELECT _bintrail_div_shown(nullif(id, id), 2), _bintrail_div_shown(id, nullif(id, id)) FROM shop.orders WHERE id = 1", "[[<nil> <nil>]]"},
		{"SELECT _bintrail_div_shown(id, 0), _bintrail_div(id, 0) * 2, _bintrail_div_round(id, 0, 2) FROM shop.orders WHERE id = 1", "[[<nil> <nil> <nil>]]"},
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
	for _, c := range []struct{ stmt, want string }{
		{"SELECT _bintrail_div_shown(1.5e0, 2)", DivisionRefusalApprox},
		{"SELECT _bintrail_div_shown(2, 1.5e0)", DivisionRefusalApprox},
		{"SELECT _bintrail_div_shown(CAST(1 AS FLOAT), 2)", DivisionRefusalApprox},
		{"SELECT _bintrail_div_round(x, 2, 2) FROM (SELECT CAST(id AS DOUBLE) AS x FROM shop.orders) b WHERE false", DivisionRefusalApprox},
		{"SELECT id FROM shop.orders WHERE _bintrail_div(CAST(id AS DOUBLE), 3) > 0.5 AND false", DivisionRefusalApprox},
		{"SELECT _bintrail_div_shown(status, 2) FROM shop.orders", DivisionRefusalType},
		{"SELECT _bintrail_div_shown(2, status) FROM shop.orders WHERE false", DivisionRefusalType},
		{"SELECT _bintrail_div_shown(DATE '2026-01-01', 2)", DivisionRefusalType},
		{"SELECT _bintrail_div_shown(true, 2)", DivisionRefusalType},
		{"SELECT _bintrail_div(id, status) > 1 FROM shop.orders", DivisionRefusalType},
		{"SELECT _bintrail_div_shown(1.0000000000, 3.0000000000)", DivisionRefusalDigits},
		{"SELECT _bintrail_div_shown(CAST(1 AS DECIMAL(20,10)), CAST(3 AS DECIMAL(5,1)))", DivisionRefusalDigits},
		{"SELECT _bintrail_div_shown(CAST(1 AS DECIMAL(5,1)), CAST(3 AS DECIMAL(20,10)))", DivisionRefusalDigits},
		{"SELECT _bintrail_div_shown(CAST(1 AS DECIMAL(12,8)), CAST(3 AS DECIMAL(12,7)))", DivisionRefusalDigits},
		{"SELECT _bintrail_div_shown(CAST(1234567890123456789 AS BIGINT), CAST(3 AS DECIMAL(10,2)))", DivisionRefusalDigits},
		{"SELECT _bintrail_div_shown(CAST(1 AS DECIMAL(20,15)), 3) WHERE false", DivisionRefusalDigits},
		{"SELECT _bintrail_div_shown(CAST(123456789012345678901 AS DECIMAL(21,0)), 3)", DivisionRefusalDigits},
		// Past 128 bits once worked out: a refusal of its own, at the row.
		{"SELECT _bintrail_div_shown(x, CAST(3.000000 AS DECIMAL(12,6))) FROM (VALUES (CAST(9223372036854775807 AS BIGINT))) v(x)", DivisionRefusalDigits},
	} {
		res, err := run(c.stmt)
		if err == nil {
			t.Errorf("%s: answered %v, want refused", c.stmt, res.Rows)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: refused with %v, want %q", c.stmt, err, c.want)
		}
	}
}

// The macros are defined only for a statement that calls one (#3406). The
// probe names them in two pieces, or it would be a statement that does.
func TestDivMacros_onlyWhenCalled_3406(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	defined := func(piece string) string {
		return "(SELECT count(DISTINCT function_name) > 0 FROM duckdb_functions() WHERE function_name LIKE '%trail\\_" + piece + "%' ESCAPE '\\')"
	}
	probe := defined("div") + " AS d, " + defined("avg") + " AS a"
	for _, c := range []struct {
		name, stmt, want string
		clock            bool
	}{
		{"neither", "SELECT " + probe, "[[false false]]", true},
		{"a division as the engine's own", "SELECT " + probe + ", 1 / 4 AS q", "[[false false 0.25]]", true},
		{"the division", "SELECT " + probe + ", _bintrail_div_shown(1, 4) AS q", "[[true false 0.2500]]", true},
		{"the inner quotient", "SELECT " + probe + " FROM shop.orders WHERE _bintrail_div(id, 3) > 0.5", "[[true false]]", true},
		{"AVG alone, which uses one", "SELECT " + probe + ", _bintrail_avg(id) AS q FROM shop.orders", "[[true true 1.5000]]", true},
		{"AVG of DISTINCT alone", "SELECT " + probe + ", _bintrail_avg_distinct(id) AS q FROM shop.orders", "[[true true 1.5000]]", true},
		{"a client that does not write MySQL", "SELECT " + probe, "[[false false]]", false},
	} {
		job := f.job(c.stmt)
		job.Session = Session{MySQLClock: c.clock}
		res, err := r.Run(context.Background(), job)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if got := fmt.Sprint(res.Rows); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
}

// What defining the macros costs a statement the worker runs.
func BenchmarkWorker_divMacros_3406(b *testing.B) {
	f := newCopyFixture(b)
	for _, bc := range []struct{ name, stmt string }{
		{"no division", "SELECT id FROM shop.orders WHERE id = 1"},
		{"a division", "SELECT _bintrail_div_shown(id, 3) FROM shop.orders WHERE id = 1"},
	} {
		b.Run(bc.name, func(b *testing.B) {
			for range b.N {
				res := runJob(wireJob{CopyDirs: []string{f.archiveRoot, f.baselineRoot}, ViewsSQL: f.views, SQL: bc.stmt, MySQLClock: true,
					Threads: 1, MemoryLimit: "256MB", MaxRows: 10, MaxResultBytes: 1 << 20}, nil, os.Stderr)
				if res.Error != nil {
					b.Fatal(res.Error.Message)
				}
			}
		})
	}
}
