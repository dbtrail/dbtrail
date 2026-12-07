package sqlsandbox

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// #3515: ROUND(AVG(x), r), which the routing port writes
// ROUND(_bintrail_avg_round(x, r), r), is MySQL's: MySQL rounds the exact
// quotient, not the AVG it prints. Of 39,999 rows of 1.00 and one of 200.99
// MySQL prints AVG as 1.005000 and ROUND(AVG, 2) as 1.00 (measured on MySQL
// 8.0.46 and 8.4.13); the AVG macro rounded twice would give 1.01. The type is
// the AVG's DECIMAL with r decimals, or the AVG's own decimals when r is not
// fewer, and a DOUBLE over a DOUBLE.
func TestAvgRoundMacros_3515(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	// 1.00499975 and its negative: 39,999 rows of 1.00 and one of 200.99.
	const near = "SELECT CAST(CASE WHEN i = 40000 THEN 200.99 ELSE 1.00 END AS DECIMAL(10,2)) AS x FROM range(1, 40001) r(i)"
	const nearNeg = "SELECT -x AS x FROM (" + near + ") n"
	// A thousand tiny values: the sum and the count of a DECIMAL(20,14), r
	// far below them, where 2 * n * 10^(14 + 18) would not fit 128 bits.
	const tiny = "SELECT CAST(0.00000000000001 AS DECIMAL(20,14)) AS x FROM range(1, 1001) r(i)"
	values := func(vals, typ string) string {
		items := strings.Split(vals, ", ")
		for i, v := range items {
			items[i] = "(CAST(" + v + " AS " + typ + "))"
		}
		return "SELECT * FROM (VALUES " + strings.Join(items, ", ") + ") v(x)"
	}
	cases := []struct {
		name, from, call string
		r                int
		want, wantTyp    string
	}{
		{"an average that ends in 0", values("255.20, 255.40", "DECIMAL(10,2)"), "_bintrail_avg_round", 2, "255.30", "DECIMAL(38,2)"},
		{"no decimals", values("255.20, 255.40", "DECIMAL(10,2)"), "_bintrail_avg_round", 0, "255", "DECIMAL(38,0)"},
		{"one decimal", values("255.20, 255.40", "DECIMAL(10,2)"), "_bintrail_avg_round", 1, "255.3", "DECIMAL(38,1)"},
		{"as many decimals as the AVG", values("255.20, 255.40", "DECIMAL(10,2)"), "_bintrail_avg_round", 6, "255.300000", "DECIMAL(38,6)"},
		{"more decimals than the AVG", values("255.20, 255.40", "DECIMAL(10,2)"), "_bintrail_avg_round", 30, "255.300000", "DECIMAL(38,6)"},
		{"to tens", values("255.20, 255.40", "DECIMAL(10,2)"), "_bintrail_avg_round", -1, "260", "DECIMAL(38,0)"},
		{"to hundreds", values("255.20, 255.40", "DECIMAL(10,2)"), "_bintrail_avg_round", -2, "300", "DECIMAL(38,0)"},
		{"to thousands", values("255.20, 255.40", "DECIMAL(10,2)"), "_bintrail_avg_round", -3, "0", "DECIMAL(38,0)"},
		{"a half above zero", values("1.00, 1.01", "DECIMAL(10,2)"), "_bintrail_avg_round", 2, "1.01", "DECIMAL(38,2)"},
		{"a half below zero, away from it", values("-1.00, -1.01", "DECIMAL(10,2)"), "_bintrail_avg_round", 2, "-1.01", "DECIMAL(38,2)"},
		{"under a half at 2, a half at 6", near, "_bintrail_avg_round", 2, "1.00", "DECIMAL(38,2)"},
		{"the same at 5", near, "_bintrail_avg_round", 5, "1.00500", "DECIMAL(38,5)"},
		{"the AVG as printed at 6", near, "_bintrail_avg_round", 6, "1.005000", "DECIMAL(38,6)"},
		{"to a whole number", near, "_bintrail_avg_round", 0, "1", "DECIMAL(38,0)"},
		{"below zero at 2", nearNeg, "_bintrail_avg_round", 2, "-1.00", "DECIMAL(38,2)"},
		{"below zero at 6", nearNeg, "_bintrail_avg_round", 6, "-1.005000", "DECIMAL(38,6)"},
		{"far below the decimals", tiny, "_bintrail_avg_round", -18, "0", "DECIMAL(38,0)"},
		{"tiny at 14", tiny, "_bintrail_avg_round", 14, "0.00000000000001", "DECIMAL(38,14)"},
		{"NULLs only", values("NULL, NULL", "DECIMAL(10,2)"), "_bintrail_avg_round", 2, "<nil>", "DECIMAL(38,2)"},
		{"no row", values("1.00", "DECIMAL(10,2)") + " WHERE x > 5", "_bintrail_avg_round", 2, "<nil>", "DECIMAL(38,2)"},
		{"cut at 5 decimals, rounded at 8", values("1.00001, 1.00001, 1.00003", "DECIMAL(12,5)"), "_bintrail_avg_round", 8, "1.00001667", "DECIMAL(38,8)"},
		{"cut at 5 decimals, the AVG at 9", values("1.00001, 1.00001, 1.00003", "DECIMAL(12,5)"), "_bintrail_avg_round", 9, "1.000016666", "DECIMAL(38,9)"},
		{"28 digits before the point", values("9999999999999999999999999999.99, 9999999999999999999999999999.98", "DECIMAL(30,2)"), "_bintrail_avg_round", 2, "9999999999999999999999999999.99", "DECIMAL(38,2)"},
		{"whole numbers", values("1, 2, 4", "INTEGER"), "_bintrail_avg_round", 2, "2.33", "DECIMAL(38,2)"},
		{"whole numbers, a half", values("1, 2", "INTEGER"), "_bintrail_avg_round", 0, "2", "DECIMAL(38,0)"},
		{"whole numbers, a half below zero", values("-1, -2", "INTEGER"), "_bintrail_avg_round", 0, "-2", "DECIMAL(38,0)"},
		{"whole numbers past the AVG", values("1, 2, 4", "INTEGER"), "_bintrail_avg_round", 8, "2.3333", "DECIMAL(38,4)"},
		{"DISTINCT", values("1.23, 1.23, 1.24", "DECIMAL(10,2)"), "_bintrail_avg_round_distinct", 2, "1.24", "DECIMAL(38,2)"},
		{"exact", values("1.23, 1.23, 1.24", "DECIMAL(10,2)"), "_bintrail_avg_exact_round", 2, "1.23", "DECIMAL(38,2)"},
		{"exact DISTINCT", values("1.23, 1.23, 1.24", "DECIMAL(10,2)"), "_bintrail_avg_exact_round_distinct", 2, "1.24", "DECIMAL(38,2)"},
		{"int", values("1, 2, 4", "INTEGER"), "_bintrail_avg_int_round", 1, "2.3", "DECIMAL(38,1)"},
		{"int DISTINCT", values("1, 2, 2", "BIGINT"), "_bintrail_avg_int_round_distinct", 0, "2", "DECIMAL(38,0)"},
		{"a DOUBLE stays one", values("0.5, 0.26", "DOUBLE"), "_bintrail_avg_round", 2, "0.38", "DOUBLE"},
		{"a DOUBLE past four decimals", values("0.5, 0.26", "DOUBLE"), "_bintrail_avg_round", 6, "0.38", "DOUBLE"},
	}
	var items []string
	for i, c := range cases {
		items = append(items, fmt.Sprintf("(SELECT round(%s(x, %d), %d) FROM (%s) v%d) AS c%d", c.call, c.r, c.r, c.from, i, i))
	}
	job := f.job("SELECT " + strings.Join(items, ", "))
	job.Session = Session{MySQLClock: true}
	res, err := r.Run(context.Background(), job)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || len(res.Rows[0]) != len(cases) {
		t.Fatalf("%d rows, want one of %d cells", len(res.Rows), len(cases))
	}
	for i, c := range cases {
		if got := fmt.Sprint(res.Rows[0][i]); got != c.want || res.Columns[i].Type != c.wantTyp {
			t.Errorf("%s: ROUND(%s(x, %d), %d) = %s, %s; want %s, %s", c.name, c.call, c.r, c.r, got, res.Columns[i].Type, c.want, c.wantTyp)
		}
	}

	// Grouped, as a statement writes it.
	job = f.job("SELECT g, round(_bintrail_avg_round(x, 2), 2) AS a FROM (VALUES (1, 255.20::DECIMAL(10,2)), (1, 255.40), (2, -1.00), (2, -1.01), (3, NULL)) v(g, x) GROUP BY g ORDER BY g")
	job.Session = Session{MySQLClock: true}
	res, err = r.Run(context.Background(), job)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := fmt.Sprint(res.Rows), "[[1 255.30] [2 -1.01] [3 <nil>]]"; got != want {
		t.Errorf("grouped = %s, want %s", got, want)
	}
}

// The rounded AVG refuses what the AVG refuses, while the engine prepares
// the statement.
func TestAvgRoundMacros_refused_3515(t *testing.T) {
	f := newCopyFixture(t)
	r := newTestRunner(t, testLimits())
	for _, c := range []struct{ stmt, want string }{
		{"SELECT _bintrail_avg_round(status, 2) FROM shop.orders", avgRefusalType},
		{"SELECT _bintrail_avg_round(DATE '2026-01-01', 2)", avgRefusalType},
		{"SELECT _bintrail_avg_round(CAST(0.1 AS DECIMAL(20,15)), 2)", AvgRefusalDigits},
		{"SELECT _bintrail_avg_round(CAST(90000000000000000000000000000000.00 AS DECIMAL(38,2)), 2)", AvgRefusalDigits},
		{"SELECT _bintrail_avg_round_distinct(CAST(0.1 AS DECIMAL(12,5)), 2)", avgRefusalCut},
		{"SELECT _bintrail_avg_exact_round(CAST(1 AS DOUBLE), 2)", avgRefusalType},
		{"SELECT _bintrail_avg_int_round(CAST(0.4 AS DECIMAL(10,2)), 2)", avgRefusalType},
	} {
		job := f.job(c.stmt)
		job.Session = Session{MySQLClock: true}
		res, err := r.Run(context.Background(), job)
		if err == nil {
			t.Errorf("%s: answered %v, want refused", c.stmt, res.Rows)
		} else if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: refused with %v, want %q", c.stmt, err, c.want)
		}
	}
}
