package pgshim

import (
	"strings"
	"testing"
)

// A number with an exponent is written as PostgreSQL's numeric for it, with
// the same scale (digits after the point less the exponent, never below
// zero), and a point kept when no digit follows it (#3614).
func TestExponentToDecimal_3614(t *testing.T) {
	for in, want := range map[string]string{
		"2.592e+06": "2592000.",
		"1e5":       "100000.",
		"1E5":       "100000.",
		"1e+5":      "100000.",
		"1.5e-3":    "0.0015",
		"1.50e1":    "15.0",
		"1.5e1":     "15.",
		"0.00e3":    "0.",
		".5e1":      "5.",
		".5e-1":     "0.05",
		"5.e2":      "500.",
		"0e0":       "0.",
		"1e-0":      "1.",
		"1e0":       "1.",
		"1e-1":      "0.1",
		"123.456e1": "1234.56",
		"00012e1":   "120.",
		"0.0e-2":    "0.000",
		"1e16":      "10000000000000000.",
		"1e-15":     "0.000000000000001",
	} {
		got, ok := exponentToDecimal(in)
		if !ok || got != want {
			t.Errorf("%s: %q, %v; want %q", in, got, ok, want)
		}
	}
	for _, in := range []string{"1e17", "1e-17", "1.5e-20", "1e40", "1e-40", "1e41", "1e-41", "1e+", "1e", "1", "1.5", "e5", "1e99999", "1e5x", ".e5"} {
		if got, ok := exponentToDecimal(in); ok {
			t.Errorf("%s: written as %q, want it left", in, got)
		}
	}
}

// Only numbers are written out: strings, quoted names, comments, parameters
// and names that hold the letters are left as written, and so is a text the
// scanner cannot read, and a number with a point against it.
func TestWriteExponents_3614(t *testing.T) {
	for in, want := range map[string]string{
		`SELECT 2.592e+06`: `SELECT 2592000.`,
		`SELECT floor(extract(epoch from created_at)/2.592e+06)*2.592e+06 AS "time"`: `SELECT floor(extract(epoch from created_at)/2592000.)*2592000. AS "time"`,
		`SELECT '1e5', "1e5", 1e5 -- 1e5`:                                            `SELECT '1e5', "1e5", 100000. -- 1e5`,
		"SELECT /* 1e5 */ 1e5, $$1e5$$, E'1e5'":                                      "SELECT /* 1e5 */ 100000., $$1e5$$, E'1e5'",
		`SELECT -1.5E-3*a FROM t WHERE b > 1e2`:                                      `SELECT -0.0015*a FROM t WHERE b > 100.`,
		`SELECT x1e5, 1e5x, $1e5, 1_000e3`:                                           `SELECT x1e5, 1e5x, $1e5, 1_000e3`,
		`SELECT 2e3.5, t.1e5`:                                                        `SELECT 2e3.5, t.1e5`,
		`SELECT x+.1e5, (r).1e5, "q".1e5, a[1].1e5`:                                  `SELECT x+10000., (r).1e5, "q".1e5, a[1].1e5`,
		`SELECT '1e5`:                           `SELECT '1e5`,
		`SELECT 1e100, 1e2`:                     `SELECT 1e100, 100.`,
		`SELECT 1.5e-20 * 1.5e-20`:              `SELECT 1.5e-20 * 1.5e-20`,
		`SELECT 1.5, 2, created_at FROM events`: `SELECT 1.5, 2, created_at FROM events`,
		``:                                      ``,
	} {
		if got := writeExponents(in); got != want {
			t.Errorf("%s:\n got %s\nwant %s", in, got, want)
		}
	}
}

// What the copy is handed has its exponents written out, on both kinds of
// connection, and the screen reads it so: Grafana's 30-day group is not
// refused for its interval.
func TestRewriteForCopy_writesExponents_3614(t *testing.T) {
	const q = `SELECT floor(extract(epoch from placed_at)/2.592e+06)*2.592e+06 AS "time", count(*) FROM pgcmp_orders GROUP BY 1 ORDER BY 1`
	const day = `SELECT floor(extract(epoch from placed_at)/86400.)*86400. AS "time", count(*) FROM pgcmp_orders GROUP BY 1 ORDER BY 1`
	alone, err := RewriteForCopyAlone(q)
	if err != nil {
		t.Fatalf("without a forwarding account: %v", err)
	}
	wantAlone, err := RewriteForCopyAlone(day)
	if err != nil {
		t.Fatal(err)
	}
	if alone != replaceDays(wantAlone) {
		t.Errorf("without a forwarding account:\n got %s\nwant %s", alone, replaceDays(wantAlone))
	}
	if got, want := RewriteForCopy(q), replaceDays(RewriteForCopy(day)); got != want {
		t.Errorf("with a forwarding account:\n got %s\nwant %s", got, want)
	}
	if why := CopyScreen(q, routeTypes); why != "" {
		t.Errorf("the screen sends it to the source: %s", why)
	}
}

// replaceDays turns the 1-day statement of the test above into its 30-day
// one, as writeExponents writes 2.592e+06.
func replaceDays(s string) string { return strings.ReplaceAll(s, "86400.", "2592000.") }

// The port's lexer reads a number with an exponent as the numeric it is,
// written out, with its span on the text as written; one writeExponents
// leaves as written, it does not read.
func TestLexSQL_exponents_3614(t *testing.T) {
	q := `SELECT 2.592e+06, 1.5E-3 FROM t`
	toks, spans, why := lexSQLSpans(q)
	if why != "" {
		t.Fatalf("not read: %s", why)
	}
	var nums []string
	for i, tk := range toks {
		if tk.kind == rtNumber {
			nums = append(nums, tk.text+"@"+q[spans[i][0]:spans[i][1]])
		}
	}
	if got := strings.Join(nums, " "); got != "2592000.@2.592e+06 0.0015@1.5E-3" {
		t.Errorf("numbers %q", got)
	}
	for _, q := range []string{"SELECT 1e100", "SELECT 1e17", "SELECT 2e3.5", "SELECT t.1e5", `SELECT "q".1e5`} {
		if _, why := lexSQL(q); why == "" {
			t.Errorf("%s: read", q)
		}
	}
}

// A number whose positional form passes 18 characters stays as written for a
// copy that answers alone, as before #3614: there it is the engine's DOUBLE,
// where the decimal of 1.5e-20 * 1.5e-20 would need 42 digits and fail.
func TestRewriteForCopyAlone_longExponentAsBefore_3614(t *testing.T) {
	const q = "SELECT 1.5e-20 * 1.5e-20"
	got, err := RewriteForCopyAlone(q)
	if err != nil || got != q {
		t.Errorf("%q, %v; want it as written", got, err)
	}
}
