package pgshim

import (
	"strconv"
	"strings"
)

// maxExponentShift is the largest exponent, either sign, exponentToDecimal
// reads before it builds the positional form: a bound on the work only.
// What is written must also fit maxExponentText.
const maxExponentShift = 40

// maxExponentText is the longest positional form written, the point
// included: the 18 the port's lexer reads a number of (lexSQLSpans). A
// longer one is left as written, and is what it was before (#3614): on a
// connection the copy answers alone it stays a DOUBLE there, where its
// decimal would pass the engine's 38 digits in a product (1.5e-20 *
// 1.5e-20 asks for 42).
const maxExponentText = 18

// writeExponents writes each number with an exponent in stmt (2.592e+06,
// 1.5e-3, 1E5) as the same number without one, outside strings, quoted
// names and comments, and leaves every other byte as written (#3614).
//
// PostgreSQL reads a number with an exponent as a numeric whose scale is the
// digits after its point less its exponent, never below zero, and writes the
// positional form below with that same scale: 2.592e+06 is 2592000,
// 1.5e-3 is 0.0015, 1.50e1 is 15.0. The copy reads an exponent as a DOUBLE
// (1e-1 * 3 is 0.30000000000000004 there), and reads the positional form as
// a decimal of that scale, as PostgreSQL does. A form with no digits after
// its point keeps the point (2592000.): a numeric of scale 0 on both sides,
// where 2592000 would be an integer, and 7 / 2e0 is 3.5, not 3.
//
// Grafana writes the interval of its time macros this way:
// $__timeGroupAlias(created_at, '30d') is floor(extract(epoch from
// created_at)/2.592e+06)*2.592e+06.
//
// A text the scanner cannot read with certainty is left whole.
func writeExponents(stmt string) string {
	if !strings.ContainsAny(stmt, "eE") {
		return stmt
	}
	toks, why := scanSQL(stmt)
	if why != "" {
		return stmt
	}
	var b strings.Builder
	last := 0
	for _, t := range toks {
		if t.kind != scNumber || t.junk || !strings.ContainsAny(t.text, "eE") {
			continue
		}
		if !exponentWritable(stmt, t.start, t.end) {
			continue
		}
		plain, ok := exponentToDecimal(t.text)
		if !ok {
			continue
		}
		b.WriteString(stmt[last:t.start])
		b.WriteString(plain)
		last = t.end
	}
	if last == 0 {
		return stmt
	}
	b.WriteString(stmt[last:])
	return b.String()
}

// exponentToDecimal writes num, digits with an optional point and an
// exponent (the scanner's number), as PostgreSQL's numeric for it without the
// exponent. ok is false for any other text, and for an exponent past
// maxExponentShift, or whose positional form is longer than
// maxExponentText.
func exponentToDecimal(num string) (string, bool) {
	e := strings.IndexAny(num, "eE")
	if e < 0 {
		return "", false
	}
	mant, expText := num[:e], num[e+1:]
	if expText == "" || len(expText) > 4 {
		return "", false
	}
	exp, err := strconv.Atoi(expText)
	if err != nil || exp > maxExponentShift || exp < -maxExponentShift {
		return "", false
	}
	intPart, frac, _ := strings.Cut(mant, ".")
	digits := intPart + frac
	if digits == "" || strings.Trim(digits, "0123456789") != "" {
		return "", false
	}
	// Where the point falls in digits once the exponent moved it.
	point := len(intPart) + exp
	var whole, fraction string
	switch {
	case point <= 0:
		whole, fraction = "0", strings.Repeat("0", -point)+digits
	case point >= len(digits):
		whole = digits + strings.Repeat("0", point-len(digits))
	default:
		whole, fraction = digits[:point], digits[point:]
	}
	whole = strings.TrimLeft(whole, "0")
	if whole == "" {
		whole = "0"
	}
	plain := whole + "." + fraction
	if len(plain) > maxExponentText {
		return "", false
	}
	return plain, true
}

// exponentWritable reports whether the number with an exponent at
// q[start:end] can be written without it where it stands. Not with a point
// against it (2e3.5), nor when it starts with its point right after a name,
// a quote or a bracket (t.1e5, "q".1e5, (r).1e5): the positional form would
// read otherwise there, t.1e5 as the name t10000. writeExponents leaves such
// a number as written, and lexSQL does not read it.
func exponentWritable(q string, start, end int) bool {
	if end < len(q) && q[end] == '.' {
		return false
	}
	if start > 0 && (q[start] == '.' || q[start-1] == '.') {
		if p := q[start-1]; p == '.' || p == '"' || p == '\'' || p == ')' || p == ']' || isIdentByte(p) {
			return false
		}
	}
	return true
}
