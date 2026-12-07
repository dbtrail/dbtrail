package readrouter

import (
	"strings"
	"testing"
)

// #3515: an AVG that is the whole first argument of a ROUND whose second
// argument is a whole number written (or absent) is written as the copy's
// rounded average, _bintrail_avg_round(x, r): MySQL rounds the exact
// quotient, and the AVG macro rounded again would round twice. The outer
// ROUND stays, so the column is typed as before. Any other AVG is written as
// before.
func TestForCopyOpts_avgRound_3515(t *testing.T) {
	written := map[string]string{
		"SELECT ROUND(AVG(k), 2) FROM t":                              "SELECT ROUND(_bintrail_avg_round(k, 2), 2) FROM t",
		"SELECT ROUND(AVG(k)) FROM t":                                 "SELECT ROUND(_bintrail_avg_round(k, 0)) FROM t",
		"SELECT round(avg(k),0) FROM t":                               "SELECT round(_bintrail_avg_round(k, 0),0) FROM t",
		"SELECT Round ( AVG ( k ) , -1 ) FROM t":                      "SELECT Round ( _bintrail_avg_round(k, -1) , -1 ) FROM t",
		"SELECT ROUND(AVG(k), - 2) FROM t":                            "SELECT ROUND(_bintrail_avg_round(k, -2), - 2) FROM t",
		"SELECT ROUND(AVG(k), +4) FROM t":                             "SELECT ROUND(_bintrail_avg_round(k, 4), +4) FROM t",
		"SELECT ROUND(AVG(k), 02) FROM t":                             "SELECT ROUND(_bintrail_avg_round(k, 2), 02) FROM t",
		"SELECT ROUND(AVG(k), 30), ROUND(AVG(k), -18) FROM t":         "SELECT ROUND(_bintrail_avg_round(k, 30), 30), ROUND(_bintrail_avg_round(k, -18), -18) FROM t",
		"SELECT ROUND(\n  AVG(k),\n  2\n) FROM t":                     "SELECT ROUND(\n  _bintrail_avg_round(k, 2),\n  2\n) FROM t",
		"SELECT ROUND((AVG(k)), 2) FROM t":                            "SELECT ROUND((_bintrail_avg_round(k, 2)), 2) FROM t",
		"SELECT ROUND(( AVG(k) )) FROM t":                             "SELECT ROUND(( _bintrail_avg_round(k, 0) )) FROM t",
		"SELECT ROUND(AVG(DISTINCT k), 2) FROM t":                     "SELECT ROUND(_bintrail_avg_round_distinct(k, 2), 2) FROM t",
		"SELECT ROUND(AVG(`k`), 2) AS a FROM `t`":                     `SELECT ROUND(_bintrail_avg_round("k", 2), 2) AS a FROM "t"`,
		"SELECT ROUND(AVG(t.k), 2) FROM t":                            "SELECT ROUND(_bintrail_avg_round(t.k, 2), 2) FROM t",
		"SELECT ROUND(AVG(k * 2), 2) FROM t":                          "SELECT ROUND(_bintrail_avg_exact_round(k * 2, 2), 2) FROM t",
		"SELECT ROUND(AVG(k), 2) + ROUND(AVG(b), 1) FROM t":           "SELECT ROUND(_bintrail_avg_round(k, 2), 2) + ROUND(_bintrail_avg_round(b, 1), 1) FROM t",
		"SELECT ROUND(AVG(k -- c\n), 2) FROM t":                       "SELECT ROUND(_bintrail_avg_round(k -- c\n, 2), 2) FROM t",
		"SELECT ROUND(AVG(k), 2) FROM t WHERE s = 'ROUND(AVG(k), 2)'": "SELECT ROUND(_bintrail_avg_round(k, 2), 2) FROM t WHERE s = 'ROUND(AVG(k), 2)'",
		"SELECT ROUND(AVG(k), 2 /* c */) FROM t":                      "SELECT ROUND(_bintrail_avg_round(k, 2), 2 /* c */) FROM t",

		// Not the whole first argument of a ROUND with a whole number written:
		// the AVG macro, as before.
		"SELECT ROUND(AVG(k) + 1, 2) FROM t":   "SELECT ROUND(_bintrail_avg(k) + 1, 2) FROM t",
		"SELECT ROUND(1 + AVG(k), 2) FROM t":   "SELECT ROUND(1 + _bintrail_avg(k), 2) FROM t",
		"SELECT ROUND(100 * AVG(k), 2) FROM t": "SELECT ROUND(100 * _bintrail_avg(k), 2) FROM t",
		"SELECT ROUND(AVG(k), 2.5) FROM t":     "SELECT ROUND(_bintrail_avg(k), 2.5) FROM t",
		"SELECT ROUND(AVG(k), 31) FROM t":      "SELECT ROUND(_bintrail_avg(k), 31) FROM t",
		"SELECT ROUND(AVG(k), -19) FROM t":     "SELECT ROUND(_bintrail_avg(k), -19) FROM t",
		"SELECT ROUND(AVG(k), 100) FROM t":     "SELECT ROUND(_bintrail_avg(k), 100) FROM t",
		"SELECT ROUND(AVG(k), g) FROM t":       "SELECT ROUND(_bintrail_avg(k), g) FROM t",
		"SELECT ROUND(AVG(k), 2, 3) FROM t":    "SELECT ROUND(_bintrail_avg(k), 2, 3) FROM t",
		"SELECT ROUND(AVG(k), (2)) FROM t":     "SELECT ROUND(_bintrail_avg(k), (2)) FROM t",
		"SELECT ROUND(g, AVG(k)) FROM t":       "SELECT ROUND(g, _bintrail_avg(k)) FROM t",
		"SELECT ROUND((AVG(k)) + 1, 2) FROM t": "SELECT ROUND((_bintrail_avg(k)) + 1, 2) FROM t",
		"SELECT TRUNCATE(AVG(k), 2) FROM t":    "SELECT TRUNCATE(_bintrail_avg(k), 2) FROM t",
		"SELECT myround(AVG(k), 2) FROM t":     "SELECT myround(_bintrail_avg(k), 2) FROM t",
		"SELECT round_it(AVG(k), 2) FROM t":    "SELECT round_it(_bintrail_avg(k), 2) FROM t",
		"SELECT db.round(AVG(k), 2) FROM t":    "SELECT db.round(_bintrail_avg(k), 2) FROM t",
		"SELECT ROUND(AVG(k)) + AVG(b) FROM t": "SELECT ROUND(_bintrail_avg_round(k, 0)) + _bintrail_avg(b) FROM t",
		"SELECT AVG(k), ROUND(2, 1) FROM t":    "SELECT _bintrail_avg(k), ROUND(2, 1) FROM t",
		"SELECT (AVG(k)), ROUND(1) FROM t":     "SELECT (_bintrail_avg(k)), ROUND(1) FROM t",
	}
	for stmt, want := range written {
		got, why := ForCopyOpts(stmt, avgRoutedOpts)
		if why != "" || got != want {
			t.Errorf("ForCopyOpts(%q) =\n  %q, %q\nwant\n  %q", stmt, got, why, want)
		}
		// Without the option the copy gets AVG as written.
		if plain, _ := ForCopyOpts(stmt, CopyOptions{}); strings.Contains(plain, "_bintrail_avg") {
			t.Errorf("ForCopyOpts(%q) without MySQLAvg = %q, want AVG as written", stmt, plain)
		}
	}
}

// roundOfAvg on its own: the digits, and false wherever the AVG is not the
// whole first argument of a ROUND with a whole number from -18 to 30.
func TestRoundOfAvg_3515(t *testing.T) {
	cases := []struct {
		bl     string
		digits int
		ok     bool
	}{
		{"ROUND(AVG(k), 2)", 2, true},
		{"ROUND(AVG(k))", 0, true},
		{"ROUND(AVG(k),-18)", -18, true},
		{"ROUND(AVG(k),-0)", 0, true},
		{"ROUND(AVG(k), 30)", 30, true},
		{"ROUND(AVG(k), 31)", 0, false},
		{"ROUND(AVG(k), -19)", 0, false},
		{"ROUND(AVG(k), )", 0, false},
		{"ROUND(AVG(k), 2", 0, false},
		{"ROUND(AVG(k)", 0, false},
		{"AVG(k)", 0, false},
		{"(AVG(k))", 0, false},
		{"xROUND(AVG(k))", 0, false},
		{"_ROUND(AVG(k))", 0, false},
		{"$ROUND(AVG(k))", 0, false},
		{".ROUND(AVG(k))", 0, false},
		{`"ROUND"(AVG(k))`, 0, false},
		{"ROUND(((AVG(k))), 1)", 1, true},
		{"ROUND(((AVG(k)), 1)", 0, false},
	}
	for _, c := range cases {
		at := strings.Index(c.bl, "AVG")
		end := at + strings.Index(c.bl[at:], ")") + 1
		d, ok := roundOfAvg(c.bl, at, end)
		if d != c.digits || ok != c.ok {
			t.Errorf("roundOfAvg(%q) = %d, %v; want %d, %v", c.bl, d, ok, c.digits, c.ok)
		}
	}
}
