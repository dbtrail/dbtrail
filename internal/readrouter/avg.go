package readrouter

import (
	"regexp"
	"strconv"
	"strings"
)

// The reasons AvgVeto keeps a statement on MySQL, one per cause.
const (
	// VetoAvgArgument: what AVG is given is not a whole-number or DECIMAL column.
	VetoAvgArgument = "AVG of something other than a whole-number or DECIMAL column (over a FLOAT or a DOUBLE MySQL answers a DOUBLE, whose last digits depend on the order of the rows, " +
		"and the type of an expression is not known here)"
	// VetoAvgRefused: the copy's average refused its argument.
	VetoAvgRefused = "AVG of something the copy does not average as MySQL does (text, a date, a DECIMAL of more than 14 decimals or 33 digits in all, " +
		"or an expression whose type on the copy may not be MySQL's)"
	// VetoAvgPlace: the AVG is not a whole column of the select list.
	VetoAvgPlace = "AVG used other than as a whole column of the select list " +
		"(MySQL computes an AVG on more digits than it prints, which arithmetic, a comparison, another call, HAVING, ORDER BY, a window or SELECT DISTINCT would see)"
	// VetoAvgShape: a statement whose names or columns the router cannot read
	// with certainty.
	VetoAvgShape = "AVG in a statement with a subquery, a WITH, a UNION, a function written db.avg or a select list the router could not read, " +
		"where a name may not be the table's column"
	// VetoAvgStar: a * in the select list and a column position in GROUP BY or
	// ORDER BY.
	VetoAvgStar = "AVG with a * in the select list and a column position in GROUP BY or ORDER BY (the * stands for many columns, so the position may name the AVG)"
)

// VetoAvgLeft is why ForCopyOpts refuses a statement under MySQLAvg: an AVG
// call it did not write as the copy's macro (a comment before its
// parenthesis, a placeholder inside it in a prepared statement's piece,
// db.avg(...)), which the copy's own avg would answer as a DOUBLE.
const VetoAvgLeft = "AVG not written as the copy's exact average (the copy's own AVG is a DOUBLE)"

var (
	// avgOpen opens an AVG call, as MySQL reads one: the white space it takes
	// before the parenthesis (callOpen). callsOf keeps out a longer name.
	avgOpen = regexp.MustCompile(`(?i)avg` + callOpen)
	// avgDistinct is DISTINCT at the start of an AVG's argument, as a word:
	// AVG(DISTINCT i) and AVG(DISTINCT(i)).
	avgDistinct = regexp.MustCompile(`(?i)^distinct(?:[^\pL\pN_$]|$)`)
	// avgAlias is what may follow an AVG's closing parenthesis in its select
	// item: nothing, or an alias with or without AS. A string literal (blanked
	// to '' in the shape) is not read as an alias: its name is not known.
	avgAlias = regexp.MustCompile(`(?i)^(?:as[\s\v]+)?("[^"]*"|[\pL\pN_$]+)$`)
	// avgSetOperation is a UNION, INTERSECT or EXCEPT: the copy and MySQL type a
	// column of the result from every branch.
	avgSetOperation = regexp.MustCompile(`(?i)\b(?:union|intersect|except)\b`)
	// nameToken is a quoted name or a word.
	nameToken = regexp.MustCompile(`"[^"]*"|[\pL\pN_$]+`)
	// listClause opens a GROUP BY or an ORDER BY, whose items may name a
	// select-list column by its position.
	listClause = regexp.MustCompile(`(?i)\b(?:group|order)[\s\v]+by\b`)
	// listClauseEnd is a word that ends such a clause.
	listClauseEnd = regexp.MustCompile(`(?i)\b(?:having|group[\s\v]+by|order[\s\v]+by|limit|window|for|lock|into|procedure)\b|;`)
	// sortDirection is ASC or DESC after an ORDER BY item.
	sortDirection = regexp.MustCompile(`(?i)[\s\v]+(?:asc|desc)$`)
	// avgSelectDistinct is DISTINCT or DISTINCTROW as a word.
	avgSelectDistinct = regexp.MustCompile(`(?i)\bdistinct(?:row)?\b`)
	// avgSelectWord is the SELECT a statement opens with.
	avgSelectWord = regexp.MustCompile(`(?i)^[\s\v]*select(?:[^\pL\pN_$]|$)`)
)

// AvgVeto says why the copy must not answer a routed statement because of an
// AVG call, or "" when it can (#2920). Under routing the copy is sent
// AVG(col) as its macro (sqlsandbox's avgMacros), which computes MySQL's
// AVG of whole numbers and of DECIMALs (#3388) exactly: a DECIMAL with the
// argument's decimals and four more (div_precision_increment, which the
// routing port only lets through at its default of 4), rounded half away from
// zero. Measured on MySQL 8.0.46 and
// MariaDB 10.11.19, the same text and the same type and decimals on both:
// AVG of 1, 2 and 4 is 2.3333, of one 1 among 32 rows 0.0313 and of one -1
// -0.0313, of BIGINT values near 2^63 and BIGINT UNSIGNED near 2^64 exact to
// the last digit, of no row and of NULLs only NULL.
//
// shape is Shape of the statement; whole are the whole-number and DECIMAL
// columns of the tables it reads (TINYINT to BIGINT, signed or not, BOOL, and
// the DECIMALs the copy holds as numbers), other all their other columns, the ones whose type is not known among them.
//
// The copy may answer only when every AVG is a whole column of the select
// list (AVG(x), with or without an alias), its argument a bare column in
// whole and in no table's other, with or without DISTINCT. MySQL computes an
// AVG on more digits than it prints (AVG of 1, 2 and 4 is 2.333333333
// inside): AVG(k) * 3 is 7.0000 there, AVG(k) > 2.3333 is true on MySQL 8.0
// and false on MariaDB, and two averages that print alike sort apart. So an
// AVG in arithmetic, in a comparison, under another call, in HAVING or
// ORDER BY, named there by its alias or its position, or as a window, stays
// on MySQL. So do an AVG over a FLOAT or a DOUBLE (its last digits depend on
// the order of the rows), text, a date or an expression (AVG(LENGTH(c))),
// whose type the router does not read; a statement with a
// subquery, a WITH or a UNION, where a name may be the statement's own; and a
// SELECT DISTINCT, which compares the averages.
func AvgVeto(shape string, whole, other []string) string {
	locs := callsOf(avgOpen, shape)
	if len(locs) == 0 {
		return ""
	}
	if subquery.MatchString(shape) || avgSetOperation.MatchString(shape) {
		return VetoAvgShape
	}
	m := avgSelectWord.FindStringIndex(shape)
	if m == nil {
		return VetoAvgShape
	}
	// Right after the word SELECT.
	listStart := m[0] + strings.Index(strings.ToLower(shape[m[0]:m[1]]), "select") + len("select")
	items, listEnd := selectItems(shape, listStart)
	if first := shape[items[0][0]:items[0][1]]; avgSelectDistinct.MatchString(first[:strings.IndexByte(first+"(", '(')]) {
		// SELECT DISTINCT compares the rows, the averages among them. The
		// modifier may come after another (SELECT SQL_NO_CACHE DISTINCT),
		// always before the first item's first parenthesis.
		return VetoAvgPlace
	}
	star := false
	for _, it := range items {
		// An item that ends in * is * or t.* (SQL_NO_CACHE * too): an
		// expression cannot end in one. It expands to every column of a table,
		// so a position after it does not count the written items.
		if strings.HasSuffix(strings.TrimSpace(shape[it[0]:it[1]]), "*") {
			star = true
		}
	}
	known := knownNames(whole, other)
	aliases := map[string]bool{}
	positions := map[int]bool{}
	next := 0
	for _, l := range locs {
		if l[0] < listStart || l[0] >= listEnd {
			// In HAVING, WHERE, ORDER BY, ...: not a column of the select list.
			return VetoAvgPlace
		}
		if l[0] > 0 && (shape[l[0]-1] == '.' || shape[l[0]-1] == '"') {
			// db.avg(...), a stored function.
			return VetoAvgShape
		}
		for next < len(items) && items[next][1] <= l[0] {
			next++
		}
		if next == len(items) {
			return VetoAvgShape
		}
		item := items[next]
		if strings.TrimLeft(shape[item[0]:l[0]], " \t\n\r\f\v") != "" {
			// Something before the AVG in its item: DISTINCT, a sign, an
			// operand, an enclosing call.
			return VetoAvgPlace
		}
		body, ok := closingBody(shape, l[1])
		if !ok {
			return VetoAvgShape
		}
		rest := strings.TrimSpace(shape[l[1]+len(body)+1 : item[1]])
		if rest != "" {
			a := avgAlias.FindStringSubmatch(rest)
			if a == nil || strings.EqualFold(a[1], "over") {
				return VetoAvgPlace
			}
			aliases[sameName(unquote(a[1]))] = true
		}
		positions[next+1] = true
		arg := strings.TrimSpace(body)
		if d := avgDistinct.FindStringIndex(arg); d != nil {
			arg = strings.TrimSpace(arg[len("distinct"):])
		}
		c := columnRef.FindStringSubmatch(unwrap(arg))
		if c == nil || !known[sameName(unquote(c[1]))] {
			return VetoAvgArgument
		}
		next++
	}
	tail := shape[listEnd:]
	for _, tok := range nameToken.FindAllString(tail, -1) {
		if strings.HasPrefix(tok, `"`) && strings.Contains(tok, "(") {
			// ORDER BY `AVG(k)`: the column MySQL names after the call.
			return VetoAvgPlace
		}
		if aliases[sameName(unquote(tok))] {
			return VetoAvgPlace
		}
	}
	for _, c := range listClause.FindAllStringIndex(tail, -1) {
		clause := tail[c[1]:]
		if e := listClauseEnd.FindStringIndex(clause); e != nil {
			clause = clause[:e[0]]
		}
		parts, _ := topLevelArgs(clause)
		for _, p := range parts {
			p = unwrap(strings.TrimSpace(sortDirection.ReplaceAllString(p, "")))
			if n, err := strconv.Atoi(p); err == nil && (positions[n] || star) {
				if !positions[n] {
					return VetoAvgStar
				}
				return VetoAvgPlace
			}
		}
	}
	return ""
}

// AvgVeto is AvgVeto over this shape.
func (s StatementShape) AvgVeto(whole, other []string) string {
	return AvgVeto(string(s), whole, other)
}

// selectItems splits the select list of shape, which starts at from (right
// after SELECT), at its top-level commas, up to the FROM at the top level or
// the end. Each item is its [start, end) in shape; end is where the list
// stops. A quoted name and a blanked string are read whole.
func selectItems(shape string, from int) (items [][2]int, end int) {
	depth, start := 0, from
	for i := from; i < len(shape); i++ {
		switch c := shape[i]; {
		case c == '"' || c == '\'':
			if k := strings.IndexByte(shape[i+1:], c); k >= 0 {
				i += k + 1
			}
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == ',' && depth == 0:
			items = append(items, [2]int{start, i})
			start = i + 1
		case depth == 0 && (c == 'f' || c == 'F') && (i == 0 || !wordByte(shape[i-1])) &&
			len(shape) >= i+4 && strings.EqualFold(shape[i:i+4], "from") && (len(shape) == i+4 || !wordByte(shape[i+4])):
			return append(items, [2]int{start, i}), i
		}
	}
	return append(items, [2]int{start, len(shape)}), len(shape)
}

// mysqlAvgCall is MySQL's AVG(x) or AVG(DISTINCT x), read from rest, the text
// right after the word AVG, as the copy's macro over the same argument:
// _bintrail_avg(x) or _bintrail_avg_distinct(x), or, where the type the copy
// gives x may not be MySQL's (sources.sure is asked of bl, the same text
// blanked), _bintrail_avg_int(x) or _bintrail_avg_int_distinct(x), which
// average whole numbers alone and refuse the rest. n is how many bytes of rest
// the call takes. ok is false when rest does not hold one argument between
// parentheses (a comment before the parenthesis, a piece of a prepared
// statement cut at a placeholder): the call is then left as written, and
// ForCopyOpts refuses it (VetoAvgLeft).
func mysqlAvgCall(rest, bl string, sources *avgSources) (call string, n int, ok bool) {
	args, n, ok := callArgs(rest)
	if !ok || len(args) != 1 || strings.TrimSpace(args[0]) == "" {
		return "", 0, false
	}
	name := "_bintrail_avg_int"
	if blArgs, _, ok := callArgs(bl); ok && len(blArgs) == 1 {
		t := argText(blArgs[0])
		if avgDistinct.MatchString(t) {
			t = t[len("distinct"):]
		}
		if sources.sure(t) {
			name = "_bintrail_avg"
		}
	}
	arg := argText(args[0])
	if avgDistinct.MatchString(arg) {
		return name + "_distinct(" + argText(arg[len("distinct"):]) + ")", n, true
	}
	return name + "(" + arg + ")", n, true
}

// avgSources is what a statement's own names stand for, as far as the copy's
// average needs it. The copy averages a DECIMAL with the decimals the copy
// gives it and a DOUBLE as a DOUBLE, so it must give the argument the type
// MySQL does. It does for a column, a number written, + - *, SUM, COUNT, MIN
// and MAX of those, and a CASE with one value beside whole numbers written and
// NULL (measured on DuckDB 1.5.6 and MySQL 8.0, 8.4 and 9.7: typeof and the
// printed decimals). It does not for a / (a DOUBLE on the copy where MySQL has
// a DECIMAL), CAST(x AS DECIMAL) (3 decimals there, none on MySQL), a string
// beside a number (a DOUBLE on MySQL), or a CASE, a COALESCE or a NULLIF of
// two values and a % (over a SUM, 38 digits wide, the copy cuts the decimals
// of the other value, or answers a DOUBLE). A name may stand for one of those
// through a subquery or a WITH.
type avgSources struct {
	// all: the statement has a UNION, a subquery whose columns are renamed in
	// a list, or an alias that is a string; no name of it is told.
	all bool
	// unsure are the aliases of select items that are not sure, folded.
	unsure map[string]bool
}

var (
	// avgSelect is SELECT as a word.
	avgSelect = regexp.MustCompile(`(?i)\bselect\b`)
	// avgColumnList is a WITH's or a derived table's list of column names.
	avgColumnList = regexp.MustCompile(`(?i)^[\s\v]*\([^()]*\)[\s\v]*as[\s\v]*\([\s\v(]*(?:select|with)\b`)
	// avgRenamed is what follows a subquery that names its columns.
	avgRenamed = regexp.MustCompile("(?i)^[\\s\\v]*(?:as[\\s\\v]+)?(?:`[^`]*`|\"[^\"]*\"|[\\pL\\pN_$]+)[\\s\\v]*\\(")
	// avgNotSure are calls divSideAllowed lets past and an average does not.
	avgNotSure = regexp.MustCompile(`(?i)\bnullif\b`)
	// avgWholeWritten is a whole number written, or NULL.
	avgWholeWritten = regexp.MustCompile(`(?i)^(?:[+-]?\d{1,18}|null)$`)
	// avgWord is a word, a quoted name, a blanked string or a parenthesis.
	avgWord = regexp.MustCompile("`[^`]*`|\"[^\"]*\"|'[^']*'|[\\pL\\pN_$]+|[()]")
)

// avgItem is one item of a select list: the name it has, "" for none told, and
// its text.
type avgItem struct{ name, text string }

// newAvgSources reads bl, a statement blanked.
func newAvgSources(bl string) *avgSources {
	src := &avgSources{unsure: map[string]bool{}}
	if avgSetOperation.MatchString(bl) {
		src.all = true
		return src
	}
	for _, name := range divNameToken.FindAllString(bl, -1) {
		if (name[0] == '`' || name[0] == '"') && strings.ContainsAny(name, "()'") {
			// A parenthesis or a quote in a name would be counted as one of
			// the statement's.
			src.all = true
			return src
		}
	}
	var items []avgItem
	for _, l := range avgSelect.FindAllStringIndex(bl, -1) {
		if namedByDot(bl, l[0], l[1]-l[0]) {
			continue
		}
		if open := lastNonSpace(bl, l[0]); open >= 0 && bl[open] == '(' {
			// A subquery: what follows its closing parenthesis.
			if body, ok := closingBody(bl, open+1); !ok || avgRenamed.MatchString(bl[open+1+len(body)+1:]) {
				src.all = true
				return src
			}
		}
		items = append(items, avgSelectItems(bl, l[1])...)
	}
	for i := 0; i < len(bl); i++ {
		if bl[i] == '(' && avgColumnList.MatchString(bl[i:]) {
			src.all = true
			return src
		}
	}
	for changed, rounds := true, 0; changed; rounds++ {
		if rounds == 50 {
			src.all = true
			return src
		}
		changed = false
		for _, it := range items {
			if it.name == "" || src.unsure[it.name] || src.sure(it.text) {
				continue
			}
			if it.name == "'" {
				src.all = true
				return src
			}
			src.unsure[it.name] = true
			changed = true
		}
	}
	return src
}

// avgSelectItems are the items of the select list that starts at from, right
// after SELECT. An item's name is its last word or quoted name when it is
// after something else (an alias, with AS or without); the text is what is
// before it. A blanked string in its place is the name "'". A column alone,
// and a column after a dot, is not renamed.
func avgSelectItems(bl string, from int) []avgItem {
	var items []avgItem
	type tok struct{ s, e int }
	var toks []tok
	depth, start := 0, from
	flush := func(end int) {
		defer func() { toks, start = nil, end+1 }()
		if len(toks) < 2 {
			return
		}
		last := toks[len(toks)-1]
		if strings.TrimSpace(bl[last.e:end]) != "" || bl[last.s] == ')' || namedByDot(bl, last.s, last.e-last.s) {
			return
		}
		name := bl[last.s:last.e]
		switch {
		case name[0] == '\'':
			name = "'"
		case name[0] == '`' || name[0] == '"':
			name = sameName(name[1 : len(name)-1])
		default:
			name = sameName(name)
		}
		items = append(items, avgItem{name: name, text: bl[start:last.s]})
	}
	pos := from
	for _, l := range avgWord.FindAllStringIndex(bl[from:], -1) {
		s, e := l[0]+from, l[1]+from
		for ; pos < s; pos++ {
			if bl[pos] == ',' && depth == 0 {
				flush(pos)
			}
		}
		pos = e
		switch w := bl[s:e]; {
		case w == "(":
			depth++
		case w == ")":
			if depth--; depth < 0 {
				flush(s)
				return items
			}
		case depth == 0 && selectItemEnd[strings.ToLower(w)] && !namedByDot(bl, s, e-s):
			flush(s)
			return items
		}
		toks = append(toks, tok{s, e})
	}
	for ; pos < len(bl); pos++ {
		if bl[pos] == ',' && depth == 0 {
			flush(pos)
		}
	}
	flush(len(bl))
	return items
}

// sure reports whether the copy gives t, an AVG's argument or a select item
// blanked, the type MySQL gives it, as far as it can be read.
func (src *avgSources) sure(t string) bool {
	if src.all {
		return false
	}
	t, ok := caseValues(t)
	if !ok || strings.ContainsAny(t, "/%") || avgNotSure.MatchString(t) || !divSideAllowed(t) {
		return false
	}
	for _, m := range divNameToken.FindAllStringIndex(t, -1) {
		name := t[m[0]:m[1]]
		if name[0] == '`' || name[0] == '"' {
			name = name[1 : len(name)-1]
		}
		if src.unsure[sameName(name)] {
			return false
		}
	}
	return true
}

// caseValues is t with each CASE written as its value in parentheses: the one
// it has beside whole numbers written and NULL, 0 when it has no other. Its
// conditions do not decide its type. ok is false when a CASE has two such
// values or could not be read.
func caseValues(t string) (string, bool) {
	type frame struct {
		cur   strings.Builder
		value string
		// cond: what is being read is the CASE's operand or a WHEN's
		// condition, not a value.
		cond bool
	}
	stack := []*frame{{}}
	top := func() *frame { return stack[len(stack)-1] }
	// take ends the value being read.
	take := func(f *frame) bool {
		v := unwrap(strings.TrimSpace(f.cur.String()))
		f.cur.Reset()
		if avgWholeWritten.MatchString(v) || v == f.value {
			return true
		}
		if f.value != "" || v == "" {
			return false
		}
		f.value = v
		return true
	}
	from := 0
	for _, l := range avgWord.FindAllStringIndex(t, -1) {
		w := strings.ToLower(t[l[0]:l[1]])
		switch w {
		case "case", "when", "then", "else", "end":
		default:
			continue
		}
		f := top()
		f.cur.WriteString(t[from:l[0]])
		from = l[1]
		if w == "case" {
			stack = append(stack, &frame{cond: true})
			continue
		}
		if len(stack) == 1 {
			return "", false
		}
		switch w {
		case "then":
			if !f.cond {
				return "", false
			}
			f.cur.Reset()
			f.cond = false
		case "when":
			if f.cond {
				// CASE x WHEN.
				f.cur.Reset()
			} else if !take(f) {
				return "", false
			}
			f.cond = true
		case "else", "end":
			if f.cond || !take(f) {
				return "", false
			}
			if w == "end" {
				stack = stack[:len(stack)-1]
				if f.value == "" {
					f.value = "0"
				}
				top().cur.WriteString("(" + f.value + ")")
			}
		}
	}
	if len(stack) != 1 {
		return "", false
	}
	stack[0].cur.WriteString(t[from:])
	return stack[0].cur.String(), true
}

// avgLeft reports whether text, written for the copy, still calls AVG
// (VetoAvgLeft). A name after a dot counts: db.avg(x) is a stored function
// on MySQL and the copy's avg on a column there.
func avgLeft(text string) bool {
	return len(callsOf(avgOpen, scan(text).blanked)) > 0
}
