package readrouter

import (
	"regexp"
	"strings"
)

// collationFreeCalls are the names a statement may write before a
// parenthesis and still be one whose answer the connection's collation
// cannot change (CollationFree): keywords that open a list or a group, and
// functions that return a number or a date, or that return their column
// argument with its own collation (MIN and MAX), and the length functions,
// which return a number counted from their argument and compare nothing
// (#2918; whether the copy counts a column as MySQL does is LengthVeto's).
// DATE is one of the functions that return a date (#3609): it returns a DATE,
// never text, whatever its argument.
// A function that returns text from something other than a column (CONCAT,
// DATE_FORMAT, CAST, LOWER, IFNULL and the rest) is left out: MySQL gives
// that text the connection's collation, and comparing, sorting or grouping
// it follows that collation.
// The spatial calls the copy answers (spatialForCopy) are here too (#3778):
// the predicates and the ones that give a number take geometries and return
// a number, and ST_GeomFromText returns a geometry, whose text is read as
// WKT and compared with nothing. ST_AsText is the one that returns text: it
// is on the list, and asTextPrinted holds it to a column of the answer that
// nothing sorts, groups or compares.
var collationFreeCalls = map[string]bool{
	"in": true, "and": true, "or": true, "not": true, "exists": true, "from": true, "join": true, "on": true,
	"using": true, "where": true, "select": true, "over": true, "distinct": true, "by": true, "when": true,
	"then": true, "else": true, "having": true,
	"count": true, "sum": true, "avg": true, "min": true, "max": true,
	"abs": true, "round": true, "floor": true, "ceil": true, "ceiling": true, "mod": true,
	"date": true, "year": true, "month": true, "day": true, "dayofmonth": true, "dayofyear": true, "quarter": true,
	"hour": true, "minute": true, "second": true,
	"now": true, "curdate": true, "utc_timestamp": true, "utc_date": true,
	"unix_timestamp": true, "datediff": true, "timestampdiff": true,
	"length": true, "octet_length": true, "bit_length": true, "char_length": true, "character_length": true,
	"st_contains": true, "st_within": true, "st_intersects": true,
	"st_distance": true, "st_distance_sphere": true, "st_x": true, "st_y": true,
	"st_geomfromtext": true, "st_astext": true,
}

var (
	// asTextCall is a call of ST_AsText, the one spatial call of
	// collationFreeCalls that returns text.
	asTextCall = regexp.MustCompile(`(?i)(?:^|[^a-z0-9_$.` + "`" + `])(st_astext)` + callOpen)
	// collationFreeName is a word written before a parenthesis.
	collationFreeName = regexp.MustCompile(`(?i)([a-z_][a-z0-9_$]*)` + callOpen)
	// backtickName is a name in backticks, which may hold anything.
	backtickName = regexp.MustCompile("`[^`]*`")
	// hexOrBitNumber is 0x41 or 0b101: a binary string to MySQL.
	hexOrBitNumber = regexp.MustCompile(`(?i)(?:^|[^a-z0-9_$.])0[xb][0-9a-f]`)
	// unionWord: a UNION puts a number or a time beside text in one column,
	// and MySQL turns them into text under the connection's collation.
	unionWord = regexp.MustCompile(`(?i)(?:^|[^a-z0-9_$.` + "`" + `])union(?:$|[^a-z0-9_$])`)
	// quotedHexOrBit: X'..' or B'..'. The written text is ASCII; the value
	// is bytes, which need not be (#3718): X'C3A9' is é. Refused by the
	// ASCII rule even though it looks plain.
	quotedHexOrBit = regexp.MustCompile(`(?i)(?:^|[^a-z0-9_$.` + "`" + `])[xb][ \t\r\n]*''`)
	// orderWord: BETWEEN, REGEXP and RLIKE order (or match under) the
	// connection's collation. Only their subject is read: with a column for
	// subject, every comparison of the operator is anchored to that column's
	// collation, whatever the limits or the pattern are. REGEXP and RLIKE are
	// refused by the port upstream anyway (regexpOnly), so the rule changes
	// nothing for them today; BETWEEN is the live one.
	orderWord = regexp.MustCompile(`(?i)(?:^|[^a-z0-9_$.` + "`" + `])(between|regexp|rlike)(?:$|[^a-z0-9_$])`)
)

// CollationFree reports whether nothing in stmt is text that takes the
// connection's collation, so that its answer is the same under every
// connection collation (#2836). MySQL gives the connection's collation to a
// string literal, to the text a function makes from something that is not a
// column, and to a number or a time it turns into text beside text in a
// UNION's column; a column carries its own collation, which also wins when
// it is compared with a literal. So a statement with no string literal (nor
// a double-quoted string, a hex or bit number, or a placeholder, which may
// be bound to text), no UNION, and whose only calls are of
// collationFreeCalls, compares,
// sorts and groups text by its columns' collations alone. Measured on MySQL
// 8.0.46 under utf8mb4_general_ci and utf8mb4_0900_ai_ci: ORDER BY, GROUP
// BY, DISTINCT, MIN and MAX over columns of three collations, a comparison
// and LIKE between two columns, IN and CASE over columns.
func CollationFree(stmt string) bool {
	sc := scan(stmt)
	if sc.doubleQuoted || strings.ContainsAny(sc.blanked, "'?") || hexOrBitNumber.MatchString(sc.blanked) || unionWord.MatchString(sc.blanked) {
		return false
	}
	return asTextPrinted(sc.blanked) && collationFreeCallsOnly(backtickName.ReplaceAllString(sc.blanked, "``"))
}

// asTextPrinted says whether every ST_AsText of bl (blanked) is only printed
// (#3778): a whole column of the outermost select list, in a statement with
// no DISTINCT, GROUP BY, HAVING or window, and whose ORDER BY names neither
// its alias, nor a place, nor any quoted name (an ORDER BY can name a column
// with no alias by its text in backticks). MySQL gives the text of ST_AsText
// the connection's collation, so sorting, grouping or comparing it follows
// that collation; sending it to the client does not. The rule is the one the
// copy's own writer keeps for another reason (spatialSelectItem: MySQL sorts
// the text by a collation, the copy by its bytes), held here as well so that
// this answer does not lean on that one.
func asTextPrinted(bl string) bool {
	calls := asTextCall.FindAllStringSubmatchIndex(bl, -1)
	if calls == nil {
		return true
	}
	if spatialAlone.MatchString(bl) {
		return false
	}
	for _, m := range calls {
		s := m[2]
		e, ok := divCloseParen(bl, m[3])
		if !ok || divDepth(bl, s) != 0 {
			return false
		}
		if _, _, ok := spatialSelectItem(bl, s, e, true); !ok {
			return false
		}
		if o := spatialOrder.FindStringIndex(bl[e:]); o != nil && strings.ContainsAny(bl[e+o[0]:], "`\"") {
			return false
		}
	}
	return true
}

// collationFreeCallsOnly says whether every call in text (blanked, names as
// “) is one of collationFreeCalls.
func collationFreeCallsOnly(text string) bool {
	for _, m := range collationFreeName.FindAllStringSubmatchIndex(text, -1) {
		// A longer word (xmin), or a name after a dot (db.min, a stored
		// function), is not the call.
		if m[2] > 0 && (wordByte(text[m[2]-1]) || text[m[2]-1] == '.') {
			return false
		}
		if !collationFreeCalls[strings.ToLower(text[m[2]:m[3]])] {
			return false
		}
	}
	return true
}

// CollationFreeASCII reports whether the answer cannot change between a
// connection that compares like utf8mb4_general_ci (probe 11001: the
// _general_ci family of utf8mb4 and utf8mb3) and one that compares like
// utf8mb4_0900_ai_ci (#3718). It is CollationFree plus string literals,
// allowed when every literal is ASCII and no ordering is decided between two
// texts of the connection.
//
// Measured on MySQL 8.0.46 and 8.4.13, against utf8mb4_0900_ai_ci with
// utf8mb4_general_ci and utf8mb3_general_ci: every printable-ASCII pair
// compares and LIKEs alike (control characters too), and so do words; the
// ordering of the same pairs differs in 1,808 of them, so an ordering between
// two of the connection's own texts stays on MySQL. The trailing-space
// difference (PAD SPACE) is the one the port already accepts and documents
// for utf8mb4_unicode_ci.
//
// What still refuses: a byte outside ASCII in any literal, a double-quoted
// string, a placeholder, a hex or bit number (X'..' and B'..' included: the
// written text is ASCII, the value need not be), a UNION, and any call
// outside collationFreeCalls, exactly as CollationFree refuses them. On top
// of that, an ordering operator (<, >, <=, >=, BETWEEN, REGEXP, RLIKE)
// refuses unless one of its operands anchors the comparison away from the
// connection's collation: a column name (its collation wins over a
// literal's), a number (the comparison is numeric), or a call of valueCalls
// (a date or a number always; MIN and MAX only with a column or a number
// argument, since they return the argument with its collation — MAX('1045')
// is a literal in disguise). Two literals ('a' < 'B'), a literal against a
// parenthesized expression or a subquery, and a BETWEEN/REGEXP whose subject
// is not anchored are MySQL's. A CASE holding a literal refuses too, wherever
// it sits: its branches make the connection's text change by row, so ordering
// or aggregating it follows the connection (a CASE of columns alone is
// fine). ORDER BY, GROUP BY, DISTINCT, MIN and MAX over a bare literal are
// constant and cannot differ.
func CollationFreeASCII(stmt string) bool {
	sc := scan(stmt)
	if sc.nonASCIILiteral || sc.doubleQuoted || strings.Contains(sc.blanked, "?") ||
		hexOrBitNumber.MatchString(sc.blanked) || unionWord.MatchString(sc.blanked) ||
		quotedHexOrBit.MatchString(sc.blanked) {
		return false
	}
	if !asTextPrinted(sc.blanked) {
		return false
	}
	text := backtickName.ReplaceAllString(sc.blanked, "``")
	if !collationFreeCallsOnly(text) {
		return false
	}
	if caseWithLiteral(text) {
		return false
	}
	if derivedLiteralColumn(text) {
		return false
	}
	return literalOrderSafe(text, literalAliases(text))
}

// caseEndWord reads CASE, WHEN, THEN, ELSE and END as words, or a blanked
// literal, in one pass of caseWithLiteral.
var caseEndWord = regexp.MustCompile(`(?i)(?:^|[^a-z0-9_$.` + "`" + `])(case|when|then|else|end)(?:$|[^a-z0-9_$])|''`)

// caseWithLiteral says whether a literal sits in a VALUE branch of a CASE
// (after THEN or ELSE) (#3718). Such a CASE returns the connection's text
// THAT CHANGES BY ROW: ordering it, grouping it, aggregating it or comparing
// it follows the connection's collation, and general_ci orders ASCII
// differently from 0900_ai_ci. A literal in a WHEN is a condition, not the
// returned value, and is judged by the ordinary comparison rules, so
// SUM(CASE WHEN status = 'paid' THEN amount ELSE 0 END) passes. A CASE whose
// branches are columns alone keeps their collation and is fine.
func caseWithLiteral(text string) bool {
	// branch is whether the current section of each open CASE is a value
	// branch (THEN/ELSE) rather than a condition (the operand and the WHENs).
	var branch []bool
	for _, m := range caseEndWord.FindAllStringSubmatchIndex(text, -1) {
		if m[2] < 0 { // a blanked literal
			if len(branch) > 0 && branch[len(branch)-1] {
				return true
			}
			continue
		}
		switch strings.ToLower(text[m[2]:m[3]]) {
		case "case":
			branch = append(branch, false)
		case "when":
			if len(branch) > 0 {
				branch[len(branch)-1] = false
			}
		case "then", "else":
			if len(branch) > 0 {
				branch[len(branch)-1] = true
			}
		case "end":
			if len(branch) > 0 {
				branch = branch[:len(branch)-1]
			}
		}
	}
	return false
}

// literalOrderSafe reads the ordering sites of text (blanked, backtick names
// blanked out) and refuses any whose operands are not anchored away from the
// connection's collation (CollationFreeASCII). forbidden holds the names that
// are aliases of literals: they are not base columns and never anchor.
func literalOrderSafe(text string, forbidden map[string]bool) bool {
	for i := 0; i < len(text); i++ {
		var opStart, opEnd int
		switch text[i] {
		case '<':
			switch {
			case i+1 < len(text) && text[i+1] == '<':
				i++ // <<, a bit shift: numeric
				continue
			case i+2 < len(text) && text[i+1] == '=' && text[i+2] == '>':
				i += 2 // <=>, null-safe equality: measured alike
				continue
			case i+1 < len(text) && text[i+1] == '>':
				i++ // <>, inequality: measured alike
				continue
			}
			opStart, opEnd = i, i+1
			if opEnd < len(text) && text[opEnd] == '=' {
				opEnd++
			}
		case '>':
			if i > 0 && (text[i-1] == '-' || text[i-1] == '>') {
				continue // the > of ->, ->> or >>
			}
			if i+1 < len(text) && text[i+1] == '>' {
				i++ // >>, a bit shift: numeric
				continue
			}
			opStart, opEnd = i, i+1
			if opEnd < len(text) && text[opEnd] == '=' {
				opEnd++
			}
		default:
			continue
		}
		before, after := operandBeforeClass(text, opStart, forbidden), operandAfterClass(text, opEnd, forbidden)
		// A parenthesis that is not a value call is never read: it may hold a
		// subquery or a grouped expression whose text takes the connection's
		// collation with a coercibility the other operand does not overrule.
		// Otherwise one anchor is enough: a column's collation wins over a
		// literal's, and a number makes the comparison numeric.
		if before == opParen || after == opParen {
			return false
		}
		if before != opAnchor && after != opAnchor {
			return false
		}
		i = opEnd - 1
	}
	for _, m := range orderWord.FindAllStringSubmatchIndex(text, -1) {
		if !subjectAnchored(text, m[2], forbidden) {
			return false
		}
		if !simpleOperandsAfter(text, m[3], strings.EqualFold(text[m[2]:m[3]], "between"), forbidden) {
			return false
		}
	}
	return true
}

// lastNameSegment is the last part of a possibly qualified, possibly
// backtick-quoted name, lowercased and without backticks: q.x reads as x.
func lastNameSegment(name string) string {
	if i := strings.LastIndex(name, "."); i >= 0 {
		name = name[i+1:]
	}
	return strings.ToLower(strings.Trim(name, "`"))
}

// operandClass is what an operand next to an ordering operator is.
type operandClass int

const (
	opAnchor  operandClass = iota // a column, a number, a value call: anchors the comparison
	opLiteral                     // a string literal, with or without an introducer
	opParen                       // a parenthesis that is not a value call: not read
	opOther                       // a user variable, or anything else
)

// operandBeforeClass classifies the operand that ends just before pos.
// forbidden holds the aliases of literals: such a name is never an anchor.
func operandBeforeClass(text string, pos int, forbidden map[string]bool) operandClass {
	j := pos - 1
	for j >= 0 && sqlSpace(text[j]) {
		j--
	}
	if j < 0 {
		return opOther
	}
	if text[j] == '\'' {
		return opLiteral
	}
	if text[j] == ')' {
		open := matchingOpenParen(text, j)
		if open < 0 {
			return opParen
		}
		word := wordBeforeCall(text, open)
		if !valueCalls[word] {
			return opParen
		}
		if word == "min" || word == "max" {
			if !columnOrNumberArg(text[open+1:j], forbidden) {
				return opParen // MAX of a literal or an expression: never trusted
			}
		}
		return opAnchor
	}
	if !operandByte(text[j]) {
		return opOther
	}
	k := j
	for k >= 0 && operandByte(text[k]) {
		k--
	}
	if k >= 0 && text[k] == '@' {
		return opParen // a user variable is never trusted either
	}
	if forbidden[lastNameSegment(text[k+1:j+1])] {
		return opParen // an alias of a literal is not a base column
	}
	return opAnchor
}

// operandAfterClass classifies the operand that starts at pos.
func operandAfterClass(text string, pos int, forbidden map[string]bool) operandClass {
	j := pos
	for j < len(text) && sqlSpace(text[j]) {
		j++
	}
	if j >= len(text) {
		return opOther
	}
	c := text[j]
	if c == '\'' {
		return opLiteral
	}
	if c == '(' || c == '@' {
		return opParen
	}
	if c == '-' || c == '+' {
		if j+1 < len(text) && text[j+1] >= '0' && text[j+1] <= '9' {
			return opAnchor
		}
		return opOther
	}
	if !operandByte(c) {
		return opOther
	}
	k := j
	for k < len(text) && operandByte(text[k]) {
		k++
	}
	word := strings.ToLower(text[j:k])
	for k < len(text) && sqlSpace(text[k]) {
		k++
	}
	if k < len(text) && text[k] == '\'' {
		return opLiteral // N'..' or _utf8mb4'..': a literal with an introducer
	}
	if k < len(text) && text[k] == '(' {
		if !valueCalls[word] {
			return opParen
		}
		if word == "min" || word == "max" {
			close := matchingCloseParen(text, k)
			if close < 0 || !columnOrNumberArg(text[k+1:close], forbidden) {
				return opParen // MAX of a literal or an expression: never trusted
			}
		}
		return opAnchor
	}
	if forbidden[lastNameSegment(word)] {
		return opParen // an alias of a literal is not a base column
	}
	return opAnchor
}

// simpleOperandRe is one operand of a BETWEEN's limits or a REGEXP's pattern:
// a blanked literal, or a bare name or number. A parenthesis, a variable or
// an expression is not read.
var simpleOperandRe = regexp.MustCompile(`^(?:''|[a-zA-Z0-9_$.` + "`" + `]+)`)

// simpleOperandsAfter reads what follows BETWEEN (limits) or REGEXP/RLIKE
// (pattern) at pos. Only simple operands are accepted: a limit or a pattern
// that is a subquery or an expression can carry the connection's collation
// with a coercibility the subject does not overrule. A limit or pattern that
// is an alias of a literal (forbidden) is not a base column either.
func simpleOperandsAfter(text string, pos int, between bool, forbidden map[string]bool) bool {
	j := pos
	for j < len(text) && sqlSpace(text[j]) {
		j++
	}
	loc := simpleOperandRe.FindStringIndex(text[j:])
	if loc == nil || loc[0] != 0 {
		return false
	}
	if forbidden[lastNameSegment(text[j:loc[1]+j])] {
		return false
	}
	if !between {
		return true
	}
	// BETWEEN wants "<operand> AND <operand>": the AND is the separator, not
	// part of an expression, so it must follow the first operand directly.
	rest := text[j+loc[1]:]
	k := 0
	for k < len(rest) && sqlSpace(rest[k]) {
		k++
	}
	if !wordAt(rest, k, "and") {
		return false
	}
	rest = rest[k+len("and"):]
	k = 0
	for k < len(rest) && sqlSpace(rest[k]) {
		k++
	}
	loc = simpleOperandRe.FindStringIndex(rest[k:])
	if loc == nil || loc[0] != 0 {
		return false
	}
	return !forbidden[lastNameSegment(rest[k:loc[1]+k])]
}

// valueCalls are the collationFreeCalls that return a VALUE which anchors a
// comparison away from the connection's collation: a number, a date, or the
// column argument with its own collation (MIN, MAX). The keywords of that
// list (WHERE, IN, AND, ...) are not calls of a value: `WHERE (col)` is a
// grouped column, not an anchor by itself. The spatial calls that return a
// number are here (#3778); ST_GeomFromText and ST_AsText are not.
var valueCalls = map[string]bool{
	"count": true, "sum": true, "avg": true, "min": true, "max": true,
	"abs": true, "round": true, "floor": true, "ceil": true, "ceiling": true, "mod": true,
	"date": true, "year": true, "month": true, "day": true, "dayofmonth": true, "dayofyear": true, "quarter": true,
	"hour": true, "minute": true, "second": true,
	"now": true, "curdate": true, "utc_timestamp": true, "utc_date": true,
	"unix_timestamp": true, "datediff": true, "timestampdiff": true,
	"length": true, "octet_length": true, "bit_length": true, "char_length": true, "character_length": true,
	"st_contains": true, "st_within": true, "st_intersects": true,
	"st_distance": true, "st_distance_sphere": true, "st_x": true, "st_y": true,
}

// operandByte is a byte of an unquoted operand: a name, a qualified name, a
// number, or a keyword.
func operandByte(c byte) bool {
	return wordByte(c) || c == '.' || c == '`'
}

// matchingOpenParen is the index of the ( that closes at close, or -1.
func matchingOpenParen(text string, close int) int {
	depth := 0
	for i := close; i >= 0; i-- {
		switch text[i] {
		case ')':
			depth++
		case '(':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// wordBeforeCall is the word written before the parenthesis that opens at
// open, lowercased, or "" when there is none.
func wordBeforeCall(text string, open int) string {
	j := open - 1
	for j >= 0 && sqlSpace(text[j]) {
		j--
	}
	k := j
	for k >= 0 && wordByte(text[k]) {
		k--
	}
	if k == j {
		return ""
	}
	return strings.ToLower(text[k+1 : j+1])
}

// matchingCloseParen is the index of the ) that opens at open, or -1.
func matchingCloseParen(text string, open int) int {
	depth := 0
	for i := open; i < len(text); i++ {
		switch text[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// columnOrNumberArg says whether a MIN/MAX argument is one column (plain,
// qualified or backtick-quoted) or one number, and nothing else. MIN and MAX
// return their argument with its collation, so they anchor a comparison only
// then: MAX('1045') is a literal in disguise and MAX(CASE ...) is the
// connection's text changing by row, both refused. An alias of a literal
// (forbidden) is not a base column either. Anything else in the argument
// (DISTINCT, an expression, a nested call) is not read and refuses.
func columnOrNumberArg(arg string, forbidden map[string]bool) bool {
	arg = strings.TrimSpace(arg)
	if arg == "" || strings.ContainsAny(arg, " \t\r\n'()@") {
		return false
	}
	if forbidden[lastNameSegment(arg)] {
		return false
	}
	for i := 0; i < len(arg); i++ {
		if !operandByte(arg[i]) {
			return false
		}
	}
	return true
}

// literalAliasRe reads a literal followed by a name, with AS or without it:
// an alias definition. The name may be any identifier MySQL reads, Unicode
// letters included (wordByte accepts every byte above 0x7F): '10:47' ñ is an
// alias too.
var literalAliasRe = regexp.MustCompile(`(?i)''[ \t\r\n\v\f]+(?:as[ \t\r\n\v\f]+)?([a-zA-Z_\x80-\x{10FFFF}` + "`" + `][a-zA-Z0-9_$\x80-\x{10FFFF}` + "`" + `]*)`)

// sqlKeywords are the words that may follow a literal without being its
// alias (a clause, an operator, a keyword). Any other name there IS an alias.
// The date and time units (DAY, MONTH, YEAR, ...) are NOT here: MySQL reads
// them as ordinary alias names too ('10:47' AS day); the INTERVAL guard in
// literalAliases covers their real use.
var sqlKeywords = map[string]bool{
	"all": true, "and": true, "any": true, "asc": true, "between": true, "by": true,
	"case": true, "collate": true, "cross": true, "desc": true,
	"distinct": true, "else": true, "end": true, "exists": true, "false": true,
	"for": true, "from": true, "full": true, "group": true, "having": true,
	"in": true, "inner": true, "interval": true, "into": true,
	"is": true, "join": true, "left": true, "like": true, "limit": true,
	"not": true, "null": true, "on": true,
	"or": true, "order": true, "outer": true, "over": true,
	"regexp": true, "right": true, "rlike": true, "select": true,
	"set": true, "some": true, "then": true, "true": true, "union": true,
	"using": true, "values": true, "when": true, "where": true, "with": true,
	"straight_join": true, "natural": true, "use": true,
}

// parenAliasRe reads a closing parenthesis followed by a name, with AS or
// without it: an alias for whatever the parenthesis holds.
var parenAliasRe = regexp.MustCompile(`\)[ \t\r\n\v\f]+(?i:as[ \t\r\n\v\f]+)?([a-zA-Z_\x80-\x{10FFFF}` + "`" + `][a-zA-Z0-9_$\x80-\x{10FFFF}` + "`" + `]*)`)

// literalAliases are the names an expression holding a literal is aliased to
// (#3718). The alias is not a base column: it is the literal, or an
// expression built from it, under another name, so it never anchors a
// comparison. This is NOT a global refusal: an alias that no ordering
// operator reads costs nothing (SELECT id, 'paid' AS label), so the operand
// classifiers consult the list. INTERVAL '1' DAY is not an alias: the unit
// follows the literal as part of the interval.
func literalAliases(text string) map[string]bool {
	var out map[string]bool
	add := func(name string) {
		name = strings.ToLower(strings.Trim(name, "`"))
		if sqlKeywords[name] {
			return
		}
		if out == nil {
			out = map[string]bool{}
		}
		out[name] = true
	}
	for _, m := range literalAliasRe.FindAllStringSubmatchIndex(text, -1) {
		if wordBeforeCall(text, m[0]) == "interval" {
			continue
		}
		add(text[m[2]:m[3]])
	}
	for _, m := range parenAliasRe.FindAllStringSubmatchIndex(text, -1) {
		// MAX('10:47') AS x, ('10:47') AS x, (SELECT '10:47') AS x: the alias
		// is refused when the parenthesis it closes holds a literal.
		open := matchingOpenParen(text, m[0])
		if open < 0 || strings.Contains(text[open+1:m[0]], "''") {
			add(text[m[2]:m[3]])
		}
	}
	return out
}

// derivedTableRe reads a derived table: FROM or JOIN followed by ( SELECT.
var derivedTableRe = regexp.MustCompile(`(?i)(?:from|join)[ \t\r\n\v\f]*\([ \t\r\n\v\f]*select\b`)

// derivedLiteralColumn says whether a derived table holds a literal in its
// select list (#3718). Its columns then carry the connection's collation:
// `SELECT x FROM (SELECT '10:47' AS x FROM t) q WHERE x < '1045'` compares
// two of the connection's texts, though x reads as a name. A literal after
// the derived table's own FROM (a filter inside it) is fine: the columns it
// returns keep their own collation.
func derivedLiteralColumn(text string) bool {
	for _, m := range derivedTableRe.FindAllStringIndex(text, -1) {
		open := strings.Index(text[m[0]:m[1]], "(") + m[0]
		close := matchingCloseParen(text, open)
		if close < 0 {
			return true // an unbalanced one is not read either
		}
		content := text[open+1 : close]
		if strings.Contains(selectListOfDerived(content), "''") {
			return true
		}
	}
	return false
}

// selectListOfDerived is the derived table's text up to its own FROM at
// parenthesis depth zero (the whole text when it has none, as SELECT 'a').
func selectListOfDerived(content string) string {
	depth := 0
	for i := 0; i < len(content); i++ {
		switch content[i] {
		case '(':
			depth++
		case ')':
			depth--
		default:
			if depth == 0 && wordAt(content, i, "from") {
				return content[:i]
			}
		}
	}
	return content
}

// wordAt says the keyword w starts at i in text, with no word byte on either
// side.
func wordAt(text string, i int, w string) bool {
	if i+len(w) > len(text) || !strings.EqualFold(text[i:i+len(w)], w) {
		return false
	}
	if i > 0 && wordByte(text[i-1]) {
		return false
	}
	return i+len(w) == len(text) || !wordByte(text[i+len(w)])
}

// subjectAnchored reads the subject of BETWEEN, REGEXP or RLIKE, whose word
// starts at pos, skipping a NOT that belongs to the operator (NOT BETWEEN).
func subjectAnchored(text string, pos int, forbidden map[string]bool) bool {
	j := pos - 1
	for j >= 0 && sqlSpace(text[j]) {
		j--
	}
	k := j
	for k >= 0 && wordByte(text[k]) {
		k--
	}
	if k < j && strings.EqualFold(text[k+1:j+1], "not") {
		return operandBeforeClass(text, k+1, forbidden) == opAnchor
	}
	return operandBeforeClass(text, pos, forbidden) == opAnchor
}
