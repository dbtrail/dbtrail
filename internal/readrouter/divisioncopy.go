package readrouter

import (
	"regexp"
	"strconv"
	"strings"
)

// The routing port's division (CopyOptions.MySQLDivision): each n / d the
// rewrite can read is written as one of the copy's macros (sqlsandbox's
// divMacros), which divide as MySQL does, a DECIMAL, where the copy's own /
// is a DOUBLE. MySQL holds two values of a quotient (measured on MySQL
// 8.0.46, 8.4.13 and 9.7.4, MariaDB 11.4): the printed one, rounded half away
// from zero to the dividend's scale plus div_precision_increment (2 / 3 is
// 0.6667), which every version prints and groups, sorts, partitions, joins
// and removes duplicates by; and the inner one, cut toward zero at 9 or 18
// decimals (0.666666666), which MySQL 8.0, MySQL 8.4 and MariaDB compute
// with (in arithmetic, a comparison, SUM, ROUND, what a derived table hands
// on), where MySQL 9.7 computes with the printed one: 1 / 7 * 100 is 14.2857
// on MySQL 8 and 14.2900 on MySQL 9. So the copy answers a division only
// where every version answers alike, or differs by the last decimal alone:
//
//   - _bintrail_div_shown(n, d), the printed quotient: a whole column of the
//     outermost select list, a whole GROUP BY or ORDER BY item;
//   - _bintrail_div_round(n, d, k): ROUND(n / d, k), the division its whole
//     first argument and k a whole number from 0 to 4 written in the
//     statement (none is 0): MySQL 8 and MariaDB round the inner quotient to
//     k, MySQL 9 the printed one, which differs at the last decimal only,
//     where the inner quotient lies within half a printed unit of a half;
//   - _bintrail_div(n, d), the inner quotient, compared on its own in
//     WHERE, HAVING, a CASE's WHEN, an IN list or BETWEEN (and a printed
//     column whose alias HAVING compares): a comparison MySQL 9 decides by
//     the last decimal alone can fall the other way.
//
// n is the product to the left of the slash, as MySQL binds * / and %
// left to right (a * b / c is (a * b) / c), with its signs; d the one term
// to its right.
//
// Left as written, which keeps the statement on MySQL (VetoOpts), unless it
// is expensive (heavy.go): a quotient in arithmetic (k / 7 * 100, a / b / c),
// under any call but ROUND (SUM, COALESCE, FLOOR and CEIL, which are a
// BIGINT on MySQL, CONCAT and the other text functions), or a column of a
// subquery, a derived table or a WITH, where the versions' two values part
// by more than a last decimal; a division the text does not delimit with
// certainty (a placeholder, a string, NULL, TRUE or FALSE written as a side,
// DIV or MOD beside it, ^ or COLLATE after it, a CASE right before it, a
// number with a signed exponent anywhere in the statement); a CASE's or an
// IF's value; LIMIT; a join's ON, COUNT(DISTINCT) and PARTITION BY; ROUND
// past 4 decimals (MySQL stops at the printed ones, MariaDB does not); and
// an inner quotient in a statement that removes duplicates (DISTINCT, a
// UNION, INTERSECT or EXCEPT, PARTITION BY) or that groups by a position or
// by the alias of a column with a division in it. The division inside
// FROM_UNIXTIME's argument is UnixTimeVeto's and stays as it is.
//
// The macros refuse, while the copy prepares the statement, a side that is
// not a whole number or a DECIMAL (a DOUBLE, a FLOAT, text, a date): MySQL's
// division of those is a DOUBLE, and so is the copy's own. The router does
// not type the sides; the copy does, a derived table's columns included.

// divKind is which macro a division is written as.
type divKind int

const (
	divLeave divKind = iota
	divInner
	divShown
	divRound
)

// divPlan is one division of a blanked statement: its slash, its sides
// bl[l:slash] and bl[slash+1:r], and what it is written as. For divRound
// the whole ROUND call bl[callS:callE] is replaced, k its decimals.
type divPlan struct {
	slash, l, r  int
	kind         divKind
	callS, callE int
	k            string
	// cond: the quotient is compared, in a condition: never a column's
	// value. inSelect: it is in a select list's column (alias its alias).
	cond     bool
	inSelect bool
	alias    string
}

// span is the text a plan replaces.
func (p divPlan) span() (int, int) {
	if p.kind == divRound {
		return p.callS, p.callE
	}
	return p.l, p.r
}

// maxDivisions and maxDivisionText bound the work: a statement with more
// divisions, or a longer one, keeps every division as written.
const (
	maxDivisions    = 64
	maxDivisionText = 256 << 10
)

var (
	// signedExponent is a number written with a signed exponent (1.5e-3),
	// which the side readers would cut at its sign.
	signedExponent = regexp.MustCompile(`(?i)(?:^|[^\pL\pN_$])(?:\d+\.?\d*|\.\d+)e[+-]`)
	// divDedupe is what removes duplicates or partitions by the printed
	// quotient.
	divDedupe = regexp.MustCompile(`(?i)\b(?:distinct|distinctrow|union|intersect|except)\b|\bpartition[\s\v]+by\b`)
	// divGroupBy opens a GROUP BY.
	divGroupBy = regexp.MustCompile(`(?i)\bgroup[\s\v]+by\b`)
	// divHaving opens a HAVING.
	divHaving = regexp.MustCompile(`(?i)\bhaving\b`)
	// divClauseEnd ends a GROUP BY or a HAVING clause.
	divClauseEnd = regexp.MustCompile(`(?i)\b(?:having|order[\s\v]+by|limit|window|union|intersect|except|for|into|lock)\b|[;)]`)
	// divBacktickName and divBacktickNameAtEnd are a name in backticks,
	// anywhere and at the end; divSelectWord is SELECT.
	divBacktickName      = regexp.MustCompile("`[^`]*`")
	divBacktickNameAtEnd = regexp.MustCompile("`[^`]*`$")
	divSelectWord        = regexp.MustCompile(`(?i)\bselect\b`)
	// castNull is a side that is a NULL written as a CAST.
	castNull = regexp.MustCompile(`(?i)^(?:cast|convert)[\s\v]*\([\s\v]*null\b`)
)

// leftBoundaryWords are the words a dividend may start after: each binds
// looser than * and /.
var leftBoundaryWords = wordSet("select", "distinct", "distinctrow", "all", "where", "and", "or", "xor", "not", "on",
	"having", "when", "then", "else", "case", "between", "by", "like", "is", "in", "any", "some",
	"sql_no_cache", "sql_cache", "sql_calc_found_rows", "high_priority", "straight_join", "sql_small_result",
	"sql_big_result", "sql_buffer_result")

// notSideWords are words a side may not be: a constant whose type the copy
// reads otherwise than MySQL (NULL has none until it is cast; TRUE is a
// BOOLEAN there), or a keyword.
var notSideWords = wordSet("null", "true", "false", "unknown", "default", "interval", "case", "not", "binary",
	"exists", "select", "row", "array", "div", "mod", "collate", "and", "or", "xor", "is", "in", "like")

// selectModifiers may stand between SELECT and the first column.
var selectModifiers = wordSet("distinct", "distinctrow", "all", "sql_no_cache", "sql_cache", "sql_calc_found_rows",
	"high_priority", "straight_join", "sql_small_result", "sql_big_result", "sql_buffer_result")

// aliasEndWords end a select-list column after it and its alias.
var selectItemEnd = wordSet("from", "union", "intersect", "except", "order", "limit", "into", "for", "lock", "window", "having", "where", "group")

// comparisonWords follow or precede a value that is compared.
var comparisonWords = wordSet("and", "or", "xor", "between", "in", "is", "like", "not", "then", "sounds", "regexp", "rlike")

// planDivisions reads every division of bl, a blanked statement (strings
// blanked, comments removed, names quoted with backticks or double quotes),
// and says what each is written as.
func planDivisions(bl string) []divPlan {
	if len(bl) > maxDivisionText || strings.IndexByte(bl, '/') < 0 {
		return nil
	}
	slashes := divisionSlashes(bl)
	if len(slashes) == 0 {
		return nil
	}
	plans := make([]divPlan, len(slashes))
	for i, s := range slashes {
		plans[i] = divPlan{slash: s}
	}
	if len(slashes) > maxDivisions || signedExponent.MatchString(bl) {
		return plans
	}
	for i := range plans {
		planDivision(bl, &plans[i])
	}
	divStatementRules(bl, plans)
	return plans
}

// divisionSlashes are the slashes of bl outside quoted names, strings and
// the argument of a FROM_UNIXTIME call.
func divisionSlashes(bl string) []int {
	opens := map[int]bool{}
	for _, m := range fromUnixTimeCall.FindAllStringIndex(bl, -1) {
		opens[m[1]-1] = true
	}
	var out []int
	depth, exemptAt := 0, -1
	for i := 0; i < len(bl); i++ {
		switch c := bl[i]; c {
		case '"', '`', '\'':
			i = quoteEnd(bl, i)
		case '(':
			depth++
			if exemptAt < 0 && opens[i] {
				exemptAt = depth
			}
		case ')':
			if depth == exemptAt {
				exemptAt = -1
			}
			if depth > 0 {
				depth--
			}
		case '/':
			if exemptAt < 0 {
				out = append(out, i)
			}
		}
	}
	return out
}

// quoteEnd is where the quoted name or blanked string that opens at i ends
// (its closing quote), a doubled quote inside it read as one; len(bl)-1 when
// it never ends.
func quoteEnd(bl string, i int) int {
	q := bl[i]
	for j := i + 1; j < len(bl); j++ {
		if bl[j] == q {
			if j+1 < len(bl) && bl[j+1] == q {
				j++
				continue
			}
			return j
		}
	}
	return len(bl) - 1
}

// quoteStart is where the quoted name or blanked string that closes at j
// opens.
func quoteStart(bl string, j int) int {
	q := bl[j]
	for i := j - 1; i >= 0; i-- {
		if bl[i] == q {
			if i > 0 && bl[i-1] == q {
				i--
				continue
			}
			return i
		}
	}
	return 0
}

// planDivision reads one division's sides and where it stands.
func planDivision(bl string, p *divPlan) {
	l, ok := divLeftSide(bl, p.slash)
	if !ok {
		return
	}
	r, ok := divRightSide(bl, p.slash)
	if !ok {
		return
	}
	p.l, p.r = l, r
	leftSlash := strings.IndexByte(bl[l:p.slash], '/') >= 0
	divPlace(bl, p, leftSlash)
}

// divLeftSide is where the dividend of the / at slash starts: the run of
// terms joined by *, / and % before it, each with its signs.
func divLeftSide(bl string, slash int) (int, bool) {
	pos := slash
	for {
		q := lastNonSpace(bl, pos)
		if q < 0 {
			return 0, false
		}
		s, ok := divAtomBefore(bl, q)
		if !ok {
			return 0, false
		}
		s = divUnarySigns(bl, s)
		p := lastNonSpace(bl, s)
		if p >= 0 && (bl[p] == '*' || bl[p] == '/' || bl[p] == '%') {
			pos = p
			continue
		}
		if !divLooserBefore(bl, s) {
			return 0, false
		}
		return s, true
	}
}

// divUnarySigns takes the unary + and - right before s: a sign after
// something that ends an operand is binary and is not taken.
func divUnarySigns(bl string, s int) int {
	for {
		p := lastNonSpace(bl, s)
		if p < 0 || (bl[p] != '-' && bl[p] != '+') || divEndsOperand(bl, p) {
			return s
		}
		s = p
	}
}

// divEndsOperand reports whether what stands right before p ends an
// operand: a name, a number, a placeholder, a closing parenthesis or quote.
// A keyword does not.
func divEndsOperand(bl string, p int) bool {
	q := lastNonSpace(bl, p)
	if q < 0 {
		return false
	}
	switch c := bl[q]; {
	case c == ')' || c == '`' || c == '"' || c == '\'' || c == '?':
		return true
	case wordByte(c):
		k := q
		for k > 0 && wordByte(bl[k-1]) {
			k--
		}
		w := strings.ToLower(bl[k : q+1])
		return !(leftBoundaryWords[w] || notOperands[w] || notSideWords[w]) || namedByDot(bl, k, q+1-k)
	}
	return false
}

// divAtomBefore is where the term that ends at q starts: a name (qualified
// or quoted), a number, a call or a group in parentheses, as operandStart
// reads one; not a string, a placeholder, NULL, TRUE or FALSE, or a
// hexadecimal or binary number.
func divAtomBefore(bl string, q int) (int, bool) {
	if bl[q] == '\'' || bl[q] == '?' {
		return 0, false
	}
	var s int
	if bl[q] == '"' {
		s = quoteStart(bl, q)
		for s > 0 && bl[s-1] == '.' && s-2 >= 0 && (wordByte(bl[s-2]) || bl[s-2] == '"' || bl[s-2] == '`') {
			k, ok := divAtomBefore(bl, s-2)
			if !ok {
				return 0, false
			}
			s = k
		}
	} else {
		var ok bool
		if s, ok = operandStart(bl, q); !ok {
			return 0, false
		}
	}
	if !divSideText(bl[s : q+1]) {
		return 0, false
	}
	return s, true
}

// divSideText reports whether a term's text is one a side may be.
func divSideText(t string) bool {
	if strings.IndexByte(t, '?') >= 0 || strings.IndexByte(t, '\'') >= 0 && !strings.Contains(t, "(") {
		return false
	}
	w := strings.ToLower(unwrap(strings.TrimSpace(t)))
	if notSideWords[w] || castNull.MatchString(w) {
		return false
	}
	if len(w) > 1 && w[0] == '0' && (w[1] == 'x' || w[1] == 'b') {
		return false
	}
	return true
}

// divLooserBefore reports whether what stands before a dividend starting
// at s binds looser than *: an opening parenthesis, a comma, a comparison,
// a binary + or -, a bitwise operator, or one of leftBoundaryWords. Nothing
// at all is not enough: a piece of a prepared statement may start inside an
// expression.
func divLooserBefore(bl string, s int) bool {
	p := lastNonSpace(bl, s)
	if p < 0 {
		return false
	}
	switch c := bl[p]; {
	case strings.IndexByte("(,=<>+-&|", c) >= 0:
		return true
	case wordByte(c):
		k := p + 1
		for k > 0 && wordByte(bl[k-1]) {
			k--
		}
		return leftBoundaryWords[strings.ToLower(bl[k:p+1])] && !namedByDot(bl, k, p+1-k)
	}
	return false
}

// divRightSide is where the divisor of the / at slash ends: one term, with
// its signs, followed by nothing that binds tighter than / (^, COLLATE, a
// subscript) or as tight and is not read here (DIV, MOD).
func divRightSide(bl string, slash int) (int, bool) {
	f := firstNonSpace(bl, slash+1)
	for f < len(bl) && (bl[f] == '-' || bl[f] == '+') {
		f = firstNonSpace(bl, f+1)
	}
	e, ok := divAtomAfter(bl, f)
	if !ok || !divSideText(bl[f:e]) {
		return 0, false
	}
	n := firstNonSpace(bl, e)
	if n < len(bl) {
		if strings.IndexByte("^[:.(!~", bl[n]) >= 0 {
			return 0, false
		}
		switch strings.ToLower(divWordAt(bl, n)) {
		case "div", "mod", "collate":
			return 0, false
		}
	}
	return e, true
}

// divAtomAfter is where the term that starts at f ends: a name (qualified
// or quoted), a number, a call or a group in parentheses.
func divAtomAfter(bl string, f int) (int, bool) {
	if f >= len(bl) {
		return 0, false
	}
	switch c := bl[f]; {
	case c == '(':
		e, ok := divCloseParen(bl, f)
		return e, ok
	case c == '`' || c == '"':
		e := quoteEnd(bl, f) + 1
		return divQualified(bl, e)
	case asciiDigit(c):
		k := f
		for k < len(bl) && wordByte(bl[k]) {
			k++
		}
		if k < len(bl) && bl[k] == '.' {
			if k+1 >= len(bl) || !asciiDigit(bl[k+1]) {
				return 0, false
			}
			for k++; k < len(bl) && wordByte(bl[k]); k++ {
			}
		}
		return k, true
	case wordByte(c):
		k := f
		for k < len(bl) && wordByte(bl[k]) {
			k++
		}
		w := strings.ToLower(bl[f:k])
		if notSideWords[w] || notOperands[w] {
			return 0, false
		}
		e, ok := divQualified(bl, k)
		if !ok {
			return 0, false
		}
		if m := firstNonSpace(bl, e); m < len(bl) && bl[m] == '(' {
			return divCloseParen(bl, m)
		}
		return e, true
	}
	return 0, false
}

// divQualified takes the .name parts after a name that ends at e.
func divQualified(bl string, e int) (int, bool) {
	for e < len(bl) && bl[e] == '.' {
		n := e + 1
		switch {
		case n < len(bl) && (bl[n] == '`' || bl[n] == '"'):
			e = quoteEnd(bl, n) + 1
		case n < len(bl) && wordByte(bl[n]):
			for e = n; e < len(bl) && wordByte(bl[e]); e++ {
			}
		default:
			return 0, false
		}
	}
	return e, true
}

// divCloseParen is just past the parenthesis that closes the one at f.
func divCloseParen(bl string, f int) (int, bool) {
	depth := 0
	for i := f; i < len(bl); i++ {
		switch bl[i] {
		case '"', '`', '\'':
			i = quoteEnd(bl, i)
		case '(':
			depth++
		case ')':
			if depth--; depth == 0 {
				return i + 1, true
			}
		}
	}
	return 0, false
}

// divOpenParen is the parenthesis that opens the one that closes at e-1.
func divOpenParen(bl string, last int) (int, bool) {
	depth := 0
	for i := last; i >= 0; i-- {
		switch bl[i] {
		case '"', '`', '\'':
			i = quoteStart(bl, i)
		case ')':
			depth++
		case '(':
			if depth--; depth == 0 {
				return i, true
			}
		}
	}
	return 0, false
}

// divWordAt is the word that starts at i, or "".
func divWordAt(bl string, i int) string {
	k := i
	for k < len(bl) && wordByte(bl[k]) {
		k++
	}
	return bl[i:k]
}

// divWordBefore is the word that ends at p (its last byte) and where it
// starts, or "".
func divWordBefore(bl string, p int) (string, int) {
	if p < 0 || !wordByte(bl[p]) {
		return "", -1
	}
	k := p
	for k > 0 && wordByte(bl[k-1]) {
		k--
	}
	return bl[k : p+1], k
}

// divCallName is the name of the call whose parenthesis is at open: a word
// right before it, white space between allowed, not after a dot or a quote
// (a stored function), and not a keyword; or "".
func divCallName(bl string, open int) string {
	p := lastNonSpace(bl, open)
	w, k := divWordBefore(bl, p)
	if w == "" {
		return ""
	}
	lw := strings.ToLower(w)
	if leftBoundaryWords[lw] || notOperands[lw] || notSideWords[lw] {
		return ""
	}
	if b := lastNonSpace(bl, k); b >= 0 && (bl[b] == '.' || bl[b] == '`' || bl[b] == '"') {
		return ""
	}
	return lw
}

// divGrouping reports whether the parenthesis at open groups an expression:
// not a call's, an IN list's or a subquery's.
func divGrouping(bl string, open int) bool {
	p := lastNonSpace(bl, open)
	if p < 0 {
		return true
	}
	switch c := bl[p]; {
	case strings.IndexByte("(,=<>+-*/%&|", c) >= 0:
		return true
	case wordByte(c):
		w, k := divWordBefore(bl, p)
		lw := strings.ToLower(w)
		return lw != "in" && leftBoundaryWords[lw] && !namedByDot(bl, k, len(w))
	}
	return false
}

// divArithmetic widens the quotient bl[*s:*e] by one operator of + - * / %
// and the term on its other side, when one stands beside it. ok is false
// when what stands beside it is an operator the reader does not take.
func divArithmetic(bl string, s, e *int) (widened, ok bool) {
	if p := lastNonSpace(bl, *s); p >= 0 {
		switch c := bl[p]; {
		case c == '*' || c == '/' || c == '%' || (c == '+' || c == '-') && divEndsOperand(bl, p):
			q := lastNonSpace(bl, p)
			if q < 0 {
				return false, false
			}
			a, ok := divAtomBefore(bl, q)
			if !ok {
				return false, false
			}
			*s = divUnarySigns(bl, a)
			return true, true
		case c == '+' || c == '-':
			*s = p
			return true, true
		case c == '^' || c == '!' || c == '~':
			return false, false
		case wordByte(c):
			switch w, _ := divWordBefore(bl, p); strings.ToLower(w) {
			case "div", "mod":
				return false, false
			}
		}
	}
	if n := firstNonSpace(bl, *e); n < len(bl) {
		switch c := bl[n]; {
		case strings.IndexByte("+-*/%", c) >= 0:
			f := firstNonSpace(bl, n+1)
			for f < len(bl) && (bl[f] == '-' || bl[f] == '+') {
				f = firstNonSpace(bl, f+1)
			}
			a, ok := divAtomAfter(bl, f)
			if !ok {
				return false, false
			}
			*e = a
			return true, true
		case c == '^' || c == '[' || c == ':':
			return false, false
		case wordByte(c):
			switch strings.ToLower(divWordAt(bl, n)) {
			case "div", "mod", "collate":
				return false, false
			}
		}
	}
	return false, true
}

// divPlace decides what the division p is written as from where it stands.
func divPlace(bl string, p *divPlan, leftSlash bool) {
	s, e, bare := p.l, p.r, true
	for {
		ps, pe := lastNonSpace(bl, s), firstNonSpace(bl, e)
		if ps >= 0 && bl[ps] == '(' && pe < len(bl) && bl[pe] == ')' && divGrouping(bl, ps) {
			s, e = ps, pe+1
			continue
		}
		widened, ok := divArithmetic(bl, &s, &e)
		if !ok {
			return
		}
		if widened {
			bare = false
			continue
		}
		break
	}
	lb, rb := lastNonSpace(bl, s), firstNonSpace(bl, e)
	rc := byte(0)
	if rb < len(bl) {
		rc = bl[rb]
	}
	rw := strings.ToLower(divWordAt(bl, rb))
	compared := rc == '=' || rc == '<' || rc == '>' || rc == '!' || comparisonWords[rw]
	if lb < 0 {
		return
	}
	switch c := bl[lb]; {
	case c == '(' || c == ',':
		open, clause := lb, ""
		if c == ',' {
			open, clause = divEnclosing(bl, lb)
		}
		if clause != "" {
			divInClause(bl, p, clause, open, s, e, bare, leftSlash, compared)
			return
		}
		if open < 0 {
			return
		}
		name := divCallName(bl, open)
		if !bare {
			// In arithmetic, or under a call: MySQL 9 computes with the
			// printed quotient, MySQL 8 and MariaDB with the inner one.
			return
		}
		if compared {
			// x IN (a / b > 1, ...) and the like: a quotient compared.
			p.kind, p.cond = divInner, true
			return
		}
		switch {
		case name == "round" && c == '(':
			divRoundCall(bl, p, open, rb, leftSlash)
		case name == "" && strings.EqualFold(divWordBeforeParen(bl, open), "in"):
			p.kind, p.cond = divInner, true
		}
	case c == '=' || c == '<' || c == '>':
		if clause, _ := divClauseOf(bl, s); bare && clause != "on" && clause != "limit" && clause != "" && clause != "partition" && clause != "values" && clause != "set" {
			p.kind, p.cond = divInner, true
		}
	case wordByte(c):
		w, k := divWordBefore(bl, lb)
		lw := strings.ToLower(w)
		switch {
		case selectModifiers[lw] && func() bool { q := lastNonSpace(bl, k); return q >= 0 && bl[q] == '(' }():
			// COUNT(DISTINCT k / 7): an aggregate's DISTINCT, by the
			// printed value.
		case selectModifiers[lw] || lw == "select":
			divInClause(bl, p, "select", k, s, e, bare, leftSlash, compared)
		case lw == "by":
			clause, _ := divClauseOf(bl, s)
			divInClause(bl, p, clause, k, s, e, bare, leftSlash, compared)
		case lw == "where" || lw == "having" || lw == "when" || lw == "and" || lw == "or" || lw == "xor" || lw == "not" || lw == "between":
			if clause, _ := divClauseOf(bl, s); bare && clause != "on" && clause != "" && clause != "limit" {
				p.kind, p.cond = divInner, true
			}
		}
	}
}

// divWordBeforeParen is the word right before the parenthesis at open,
// keywords included.
func divWordBeforeParen(bl string, open int) string {
	w, _ := divWordBefore(bl, lastNonSpace(bl, open))
	return w
}

// divInClause decides a quotient that is a column (or part of one) of a
// select list, a GROUP BY or an ORDER BY: bl[s:e] the column's expression
// around the division, bare when it is the division alone.
func divInClause(bl string, p *divPlan, clause string, at, s, e int, bare, leftSlash, compared bool) {
	if !bare || leftSlash {
		// In arithmetic, or over a quotient: MySQL 9 computes with the
		// printed quotient, MySQL 8 and MariaDB with the inner one.
		return
	}
	if compared {
		if clause == "select" || clause == "order" {
			p.kind, p.cond = divInner, true
		}
		return
	}
	switch clause {
	case "select":
		alias, ok := divSelectItemEnd(bl, e)
		if !ok || divDepth(bl, at) != 0 {
			// A subquery's column: what it hands on is the inner quotient
			// on MySQL 8 and MariaDB, the printed one on MySQL 9.
			return
		}
		p.inSelect, p.alias, p.kind = true, alias, divShown
	case "group", "order":
		if divListItemEnd(bl, e) {
			p.kind = divShown
		}
	}
}

// divSelectItemEnd reports whether a select-list column ends at e (with an
// alias, returned): a comma, the end of the list, of the statement or of a
// subquery.
func divSelectItemEnd(bl string, e int) (string, bool) {
	n := firstNonSpace(bl, e)
	alias := ""
	if n < len(bl) {
		w := strings.ToLower(divWordAt(bl, n))
		if w == "as" {
			n = firstNonSpace(bl, n+2)
			w = strings.ToLower(divWordAt(bl, n))
			if w == "" && (n >= len(bl) || bl[n] != '`' && bl[n] != '"') {
				return "", false
			}
		}
		switch {
		case n < len(bl) && (bl[n] == '`' || bl[n] == '"'):
			end := quoteEnd(bl, n)
			alias = bl[n+1 : end]
			n = firstNonSpace(bl, end+1)
		case w != "" && !selectItemEnd[w] && !notOperands[w] && !asciiDigit(w[0]):
			alias = w
			n = firstNonSpace(bl, n+len(w))
		}
	}
	if n >= len(bl) || bl[n] == ',' || bl[n] == ')' || bl[n] == ';' {
		return alias, true
	}
	return alias, selectItemEnd[strings.ToLower(divWordAt(bl, n))]
}

// divListItemEnd reports whether a GROUP BY or ORDER BY item ends at e.
func divListItemEnd(bl string, e int) bool {
	n := firstNonSpace(bl, e)
	if n >= len(bl) || bl[n] == ',' || bl[n] == ')' || bl[n] == ';' {
		return true
	}
	switch strings.ToLower(divWordAt(bl, n)) {
	case "asc", "desc", "limit", "having", "with", "union", "intersect", "except", "for", "into", "lock", "window", "order":
		return true
	}
	return false
}

// divRoundCall decides a division that is the whole first argument of the
// ROUND call whose parenthesis is at open, rb right after it.
func divRoundCall(bl string, p *divPlan, open, rb int, leftSlash bool) {
	if leftSlash {
		// ROUND(a / b / c, k): the dividend is a quotient, computed with as
		// MySQL 9 and MySQL 8 do not agree.
		return
	}
	k, end := "0", rb
	switch {
	case rb < len(bl) && bl[rb] == ')':
	case rb < len(bl) && bl[rb] == ',':
		f := firstNonSpace(bl, rb+1)
		j := f
		for j < len(bl) && asciiDigit(bl[j]) {
			j++
		}
		if j == f || j < len(bl) && (wordByte(bl[j]) || bl[j] == '.') {
			return
		}
		k = strings.TrimLeft(bl[f:j], "0")
		if k == "" {
			k = "0"
		}
		end = firstNonSpace(bl, j)
		if end >= len(bl) || bl[end] != ')' {
			return
		}
	default:
		return
	}
	n, err := strconv.Atoi(k)
	if err != nil || n > 4 {
		// Past the quotient's printed decimals (the dividend's scale plus 4,
		// so never fewer than 4) MySQL rounds to those (ROUND(2 / 3, 6) is
		// 0.6667) and MariaDB to k (0.666667, MariaDB 11.4): up to 4 both
		// round the inner quotient to k, which the macro does.
		return
	}
	_, nameAt := divWordBefore(bl, lastNonSpace(bl, open))
	p.kind, p.callS, p.callE, p.k = divRound, nameAt, end+1, k
}

// divEnclosing reads back from the comma at c: the parenthesis that holds
// it (open, clause "") or the clause whose list it is in ("select",
// "group", "order", ... with where its keyword is).
func divEnclosing(bl string, c int) (open int, clause string) {
	clause, at := divClauseOf(bl, c)
	if clause == "(" {
		return at, ""
	}
	return at, clause
}

// divClauseOf reads back from i, outside parentheses, to the keyword of the
// clause i is in: "select", "where", "having", "on", "group", "order",
// "partition", "when", "then", "else", "limit", "values", "set", ... with
// where it is; "(" and where it is when an unclosed parenthesis comes first;
// "" when neither does.
func divClauseOf(bl string, i int) (string, int) {
	for j := i - 1; j >= 0; j-- {
		switch c := bl[j]; {
		case c == '"' || c == '`' || c == '\'':
			j = quoteStart(bl, j)
		case c == ')':
			o, ok := divOpenParen(bl, j)
			if !ok {
				return "", -1
			}
			j = o
		case c == '(':
			return "(", j
		case wordByte(c):
			w, k := divWordBefore(bl, j)
			j = k
			if namedByDot(bl, k, len(w)) {
				continue
			}
			if strings.EqualFold(w, "end") {
				// A CASE ... END is one value: read back to its CASE.
				if j = divCaseStart(bl, k); j < 0 {
					return "", -1
				}
				continue
			}
			switch lw := strings.ToLower(w); lw {
			case "select", "where", "having", "on", "when", "then", "else", "limit", "offset", "values", "set", "using", "from", "join", "case":
				return lw, k
			case "by":
				prev, _ := divWordBefore(bl, lastNonSpace(bl, k))
				switch lp := strings.ToLower(prev); lp {
				case "group", "order", "partition":
					return lp, k
				}
				return "", -1
			}
		}
	}
	return "", -1
}

// divCaseStart is where the CASE that the END starting at k closes starts,
// outside parentheses, or -1.
func divCaseStart(bl string, k int) int {
	n := 1
	for j := k - 1; j >= 0; j-- {
		switch c := bl[j]; {
		case c == '"' || c == '`' || c == '\'':
			j = quoteStart(bl, j)
		case c == ')':
			o, ok := divOpenParen(bl, j)
			if !ok {
				return -1
			}
			j = o
		case c == '(':
			return -1
		case wordByte(c):
			w, s := divWordBefore(bl, j)
			j = s
			if namedByDot(bl, s, len(w)) {
				continue
			}
			switch strings.ToLower(w) {
			case "end":
				n++
			case "case":
				if n--; n == 0 {
					return s
				}
			}
		}
	}
	return -1
}

// divDepth is how many parentheses are open at i.
func divDepth(bl string, i int) int {
	depth := 0
	for j := 0; j < i && j < len(bl); j++ {
		switch bl[j] {
		case '"', '`', '\'':
			j = quoteEnd(bl, j)
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
	}
	return depth
}

// divStatementRules applies what depends on the whole statement: a printed
// quotient whose alias HAVING compares is the inner one, and an inner
// quotient in a select-list column is left as written where the statement
// removes duplicates or partitions, or groups by a position or by an alias
// of a column that holds a division.
func divStatementRules(bl string, plans []divPlan) {
	having := divClauseNames(bl, divHaving)
	for i := range plans {
		if plans[i].kind == divShown && plans[i].inSelect && plans[i].alias != "" && having[sameName(plans[i].alias)] {
			plans[i].kind = divInner
		}
	}
	dedupe := divDedupe.MatchString(bl)
	group := divClauseNames(bl, divGroupBy)
	position := false
	for n := range group {
		if n != "" && asciiDigit(n[0]) {
			position = true
		}
	}
	groupedAlias := false
	for _, a := range divSlashAliases(bl) {
		if group[sameName(a)] {
			groupedAlias = true
		}
	}
	for i := range plans {
		p := &plans[i]
		if p.kind != divInner || p.cond {
			continue
		}
		if dedupe || position || groupedAlias {
			p.kind = divLeave
		}
	}
}

// divClauseNames are the names and numbers of every clause re opens, up to
// where it ends, folded as sameName folds them.
func divClauseNames(bl string, re *regexp.Regexp) map[string]bool {
	out := map[string]bool{}
	for _, m := range re.FindAllStringIndex(bl, -1) {
		body := bl[m[1]:]
		if e := divClauseEnd.FindStringIndex(body); e != nil {
			body = body[:e[0]]
		}
		for _, tok := range nameToken.FindAllString(body, -1) {
			out[sameName(unquote(strings.Trim(tok, "`")))] = true
		}
		for _, tok := range divBacktickName.FindAllString(body, -1) {
			out[sameName(tok[1:len(tok)-1])] = true
		}
	}
	return out
}

// divSlashAliases are the aliases of every select-list column, of any
// select of the statement, that holds a slash.
func divSlashAliases(bl string) []string {
	var out []string
	for _, m := range divSelectWord.FindAllStringIndex(bl, -1) {
		items, _ := selectItems(bl, m[1])
		for _, it := range items {
			text := strings.TrimSpace(bl[it[0]:it[1]])
			if strings.IndexByte(text, '/') < 0 {
				continue
			}
			toks := nameToken.FindAllString(text, -1)
			if q := divBacktickNameAtEnd.FindString(text); q != "" {
				out = append(out, q[1:len(q)-1])
			} else if len(toks) > 0 {
				out = append(out, unquote(toks[len(toks)-1]))
			}
		}
	}
	return out
}

// wrapDivisions is stmt, MySQL's text, with each division planDivisions
// says to write written as the copy's macro over the statement's own text
// for each side. It is still MySQL's text, for ForCopyOpts to write for the
// copy as it writes the rest.
func wrapDivisions(stmt string) string {
	if strings.IndexByte(stmt, '/') < 0 {
		return stmt
	}
	sc := scan(stmt)
	if sc.refusal != "" || sc.hash {
		return stmt
	}
	var plans []divPlan
	for _, p := range planDivisions(sc.blanked) {
		if p.kind != divLeave {
			plans = append(plans, p)
		}
	}
	if len(plans) == 0 {
		return stmt
	}
	at := sc.blankedAt
	// Spans nest or are apart; anything else is not written.
	for i := range plans {
		for j := range plans {
			a0, a1 := plans[i].span()
			b0, b1 := plans[j].span()
			if i != j && a0 < b1 && b0 < a1 && !(a0 <= b0 && b1 <= a1) && !(b0 <= a0 && a1 <= b1) {
				return stmt
			}
		}
	}
	out, ok := divRender(stmt, at, plans, 0, len(sc.blanked))
	if !ok {
		return stmt
	}
	return out
}

// divRender writes stmt's text for bl[from:to] with each plan inside it
// written as its macro.
func divRender(stmt string, at []int, plans []divPlan, from, to int) (string, bool) {
	var b strings.Builder
	cur := from
	for {
		// The outermost plan that starts first, after cur.
		best := -1
		for i, p := range plans {
			s, e := p.span()
			if s < cur || e > to {
				continue
			}
			if best < 0 {
				best = i
				continue
			}
			bs, be := plans[best].span()
			if s < bs || s == bs && e > be {
				best = i
			}
		}
		if best < 0 {
			b.WriteString(stmt[at[cur]:at[to]])
			return b.String(), true
		}
		p := plans[best]
		s, e := p.span()
		b.WriteString(stmt[at[cur]:at[s]])
		left, ok := divRender(stmt, at, plans, p.l, p.slash)
		if !ok {
			return "", false
		}
		right, ok := divRender(stmt, at, plans, p.slash+1, p.r)
		if !ok {
			return "", false
		}
		name := "_bintrail_div"
		switch p.kind {
		case divShown:
			name = "_bintrail_div_shown"
		case divRound:
			name = "_bintrail_div_round"
		}
		if at[s] > 0 && wordByte(stmt[at[s]-1]) {
			name = " " + name
		}
		b.WriteString(name + "(" + divSideOut(left) + ", " + divSideOut(right))
		if p.kind == divRound {
			b.WriteString(", " + p.k)
		}
		b.WriteString(")")
		cur = e
	}
}

// divSideOut is a side's text moved into the macro: without the white space
// around it, but a line feed after a -- comment in it, which must end there.
func divSideOut(t string) string {
	t = strings.TrimSpace(t)
	if strings.Contains(t, "--") {
		t += "\n"
	}
	return t
}

// DivisionLeft reports whether text, written for the copy, still divides
// with its own / anywhere but inside FROM_UNIXTIME's argument: the copy's
// DOUBLE (VetoOpts keeps such a statement on MySQL unless it is expensive,
// and a prepared statement's piece is refused it).
func DivisionLeft(text string) bool {
	return slashOutsideFromUnixTime(scan(text).blankedCopy)
}

// roundOfQuotient are where the parenthesis of each ROUND call that the
// division rewrite writes as _bintrail_div_round opens in shape (a Shape:
// names in double quotes).
func roundOfQuotient(shape string) map[int]bool {
	out := map[int]bool{}
	if strings.IndexByte(shape, '/') < 0 {
		return out
	}
	for _, p := range planDivisions(shape) {
		if p.kind == divRound {
			if o := strings.IndexByte(shape[p.callS:], '('); o >= 0 {
				out[p.callS+o] = true
			}
		}
	}
	return out
}
