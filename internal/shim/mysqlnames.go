package shim

import (
	"strings"
	"unicode/utf8"

	"github.com/go-mysql-org/go-mysql/mysql"
)

// mysqlNameMax is the most bytes MySQL keeps of a column's name: a longer
// one is cut there, short of a character that would not fit whole
// (measured on 8.0.46 and 8.4.13: 256 bytes of ASCII, 255 of two-byte
// letters).
const mysqlNameMax = 256

// nameAsMySQL heads the columns of the copy's answer to stmt the way MySQL
// heads them where the statement gives a column no name of its own
// (#3451): count(*) where the copy says count_star(). It is for a port
// that answers from the copy alone (<server>@copy, no router): a routed
// connection asks the source itself (nameAsSource). stmt is the statement
// as the client wrote it, never the text sent to the copy. A column
// mysqlColumnNames is not sure of keeps the copy's name.
func (h *Handler) nameAsMySQL(res *mysql.Result, stmt string) {
	if res == nil || res.Resultset == nil || copyReadsOtherwise(stmt) {
		// copyReadsOtherwise: the copy ran a statement it reads otherwise
		// than MySQL, so its columns need not be the ones MySQL reads.
		return
	}
	fields := res.Resultset.Fields
	names := mysqlColumnNames(stmt, len(fields))
	if names == nil {
		return
	}
	full := make([]string, len(names))
	for i, name := range names {
		if name == "" {
			name = string(fields[i].Name)
		}
		full[i] = name
	}
	h.nameAsSource(res, full, nil)
}

// mysqlColumnNames says how MySQL heads the n columns of a statement's
// answer where the statement gives them no name of its own, read from the
// statement's text. MySQL heads such a column with the expression's text as
// written: its case, its inner spaces, line breaks and comments kept, the
// ones around it left out (count( * ), sum(x)\n  + 1, n/*c*/+1). An entry is
// "" where the copy's own name stays: a column with an alias, a bare column
// (MySQL heads it with its name as written, a matter of case only), a
// string on its own (MySQL heads it with its value), a leading + (which
// MySQL drops), and an item whose end this reading cannot tell from an
// alias. Nil when the select list cannot be lined up with the answer's
// columns one to one: a star, a statement that is not a SELECT, a list of
// another length, a version comment (/*!...*/, which MySQL runs), a string
// with a backslash, or text this reading does not know. So is the copy's own
// SQL, which a client of <server>@copy may write: * EXCLUDE (...),
// COLUMNS(...), DISTINCT ON (...), an alias before a colon (total: sum(x)),
// a :: cast. The copy names those columns, and no MySQL would.
//
// The rule is the one sqlsandbox's postgresColumnNames follows for the
// PostgreSQL port: name a column only when sure, and never fail a
// statement.
func mysqlColumnNames(stmt string, n int) (names []string) {
	defer func() {
		if recover() != nil {
			names = nil
		}
	}()
	if !utf8.ValidString(stmt) {
		return nil
	}
	toks, ok := lexMySQL(stmt)
	if !ok {
		return nil
	}
	items, ok := mysqlSelectList(toks)
	if !ok || len(items) != n {
		return nil
	}
	out := make([]string, n)
	for i, it := range items {
		if len(it) == 0 || isStarItem(it) || copyDialectItem(it) {
			return nil
		}
		out[i] = mysqlItemName(stmt, it)
	}
	return out
}

type myTokKind int

const (
	tkWord   myTokKind = iota // a word not quoted: a name, a keyword, a @variable
	tkNumber                  // 1, 1.50, 1e3, .5
	tkString                  // 'x' or "x"
	tkQuoted                  // `x`
	tkOp                      // a run of operator characters: +, ->>, <=>
	tkOpen                    // (
	tkClose                   // )
	tkComma                   // ,
	tkDot                     // .
	tkSemi                    // ;
	tkParam                   // ? of a prepared statement
	tkGroup                   // a parenthesized group, in mysqlItemName's reading
)

type myTok struct {
	kind       myTokKind
	start, end int
	text       string
}

func (t myTok) is(word string) bool { return t.kind == tkWord && strings.EqualFold(t.text, word) }

func mysqlWordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$' || c >= 0x80
}

func mysqlSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f'
}

const mysqlOpChars = "+-*/%=<>!~^&|:"

// lexMySQL reads the statement into tokens the way MySQL reads it: a /* */
// comment ends at the first */, -- starts a comment only when white space
// or the end follows, # runs to the end of the line, a string holds a
// doubled quote. ok is false for what it does not read with certainty: a
// version comment, a comment inside a comment or a line comment holding a
// carriage return (which the copy reads otherwise, see readrouter's scan),
// a backslash in a string (whose meaning is the session's sql_mode),
// anything left unterminated, and a character it does not know.
func lexMySQL(s string) (toks []myTok, ok bool) {
	n := len(s)
	for i := 0; i < n; {
		c := s[i]
		switch {
		case mysqlSpace(c):
			i++
		case c == '/' && i+1 < n && s[i+1] == '*':
			if i+2 < n && s[i+2] == '!' {
				return nil, false
			}
			end := strings.Index(s[i+2:], "*/")
			if end < 0 || strings.Contains(s[i+2:i+2+end], "/*") {
				return nil, false
			}
			i += end + 4
		case c == '#', c == '-' && i+1 < n && s[i+1] == '-' && (i+2 >= n || mysqlSpace(s[i+2])):
			end := strings.IndexByte(s[i:], '\n')
			if end < 0 {
				end = n - i
			}
			if cr := strings.IndexByte(s[i:i+end], '\r'); cr >= 0 && cr != end-1 {
				return nil, false
			}
			i += end
		case c == '\'' || c == '"' || c == '`':
			j := i + 1
			closed := false
			for j < n {
				if s[j] == '\\' && c != '`' {
					return nil, false
				}
				if s[j] == c {
					if j+1 < n && s[j+1] == c {
						j += 2
						continue
					}
					closed = true
					break
				}
				j++
			}
			if !closed {
				return nil, false
			}
			kind := tkString
			if c == '`' {
				kind = tkQuoted
			}
			toks = append(toks, myTok{kind: kind, start: i, end: j + 1, text: s[i : j+1]})
			i = j + 1
		case c >= '0' && c <= '9', c == '.' && i+1 < n && s[i+1] >= '0' && s[i+1] <= '9':
			j := i
			for j < n && s[j] >= '0' && s[j] <= '9' {
				j++
			}
			if j < n && s[j] == '.' {
				j++
				for j < n && s[j] >= '0' && s[j] <= '9' {
					j++
				}
			}
			if j < n && (s[j] == 'e' || s[j] == 'E') {
				k := j + 1
				if k < n && (s[k] == '+' || s[k] == '-') {
					k++
				}
				if k < n && s[k] >= '0' && s[k] <= '9' {
					for k < n && s[k] >= '0' && s[k] <= '9' {
						k++
					}
					j = k
				}
			}
			kind := tkNumber
			if j < n && mysqlWordByte(s[j]) {
				// 0x41, 0b1, 1x: a word to MySQL or a number of its own
				// spelling; read as a word, which is never named by text
				// alone.
				kind = tkWord
				for j < n && mysqlWordByte(s[j]) {
					j++
				}
			}
			toks = append(toks, myTok{kind: kind, start: i, end: j, text: s[i:j]})
			i = j
		case mysqlWordByte(c), c == '@':
			j := i
			for j < n && s[j] == '@' {
				j++
			}
			for j < n && mysqlWordByte(s[j]) {
				j++
			}
			toks = append(toks, myTok{kind: tkWord, start: i, end: j, text: s[i:j]})
			i = j
		case strings.IndexByte(mysqlOpChars, c) >= 0:
			j := i
			for j < n && strings.IndexByte(mysqlOpChars, s[j]) >= 0 {
				if j > i && (s[j] == '-' && j+1 < n && s[j+1] == '-' || s[j] == '/' && j+1 < n && s[j+1] == '*') {
					// A comment starts here (or a run that only might): the
					// next round reads it.
					break
				}
				j++
			}
			toks = append(toks, myTok{kind: tkOp, start: i, end: j, text: s[i:j]})
			i = j
		default:
			kind, ok := map[byte]myTokKind{'(': tkOpen, ')': tkClose, ',': tkComma, '.': tkDot, ';': tkSemi, '?': tkParam}[c]
			if !ok {
				return nil, false
			}
			toks = append(toks, myTok{kind: kind, start: i, end: i + 1, text: s[i : i+1]})
			i++
		}
	}
	return toks, true
}

// mysqlSelectOptions are the words MySQL takes between SELECT and its first
// column.
var mysqlSelectOptions = map[string]bool{
	"all": true, "distinct": true, "distinctrow": true, "high_priority": true, "straight_join": true,
	"sql_small_result": true, "sql_big_result": true, "sql_buffer_result": true, "sql_no_cache": true,
	"sql_cache": true, "sql_calc_found_rows": true,
}

// mysqlListEnds are the words that end a select list where they stand
// outside parentheses: reserved on MySQL and MariaDB alike, so none of them
// can be a column or an alias written without quotes. EXCEPT, INTERSECT and
// WINDOW are not here, being reserved only on some versions: a statement
// that reaches one of them with no FROM before it meets a second SELECT,
// and is not read.
var mysqlListEnds = map[string]bool{
	"from": true, "into": true, "where": true, "group": true, "having": true, "order": true,
	"limit": true, "union": true, "for": true, "lock": true, "procedure": true,
}

// mysqlSelectList splits the select list of the statement's first SELECT
// (of a parenthesized one, of the one after a WITH, of a UNION's first
// part) into its items, each the tokens between two commas outside
// parentheses. ok is false for a statement that is not a SELECT and for one
// whose list holds a second SELECT outside parentheses.
func mysqlSelectList(toks []myTok) (items [][]myTok, ok bool) {
	i, depth := 0, 0
	for i < len(toks) && toks[i].kind == tkOpen {
		i++
		depth++
	}
	base := depth
	if i < len(toks) && toks[i].is("with") {
		for i++; i < len(toks); i++ {
			switch t := toks[i]; {
			case t.kind == tkOpen:
				depth++
			case t.kind == tkClose:
				depth--
			}
			if depth < base {
				return nil, false
			}
			if depth == base && toks[i].is("select") {
				break
			}
		}
	}
	if i >= len(toks) || !toks[i].is("select") {
		return nil, false
	}
	i++
	for i < len(toks) && toks[i].kind == tkWord && mysqlSelectOptions[strings.ToLower(toks[i].text)] {
		if toks[i].is("distinct") && i+1 < len(toks) && toks[i+1].is("on") {
			// The copy's DISTINCT ON (...): its list is not MySQL's.
			return nil, false
		}
		i++
	}
	var cur []myTok
list:
	for ; i < len(toks); i++ {
		t := toks[i]
		switch {
		case t.kind == tkOpen:
			depth++
		case t.kind == tkClose:
			depth--
			if depth < base {
				break list
			}
		case t.kind == tkSemi:
			break list
		case depth == base && t.kind == tkComma:
			items = append(items, cur)
			cur = nil
			continue
		case depth == base && t.kind == tkWord && mysqlListEnds[strings.ToLower(t.text)]:
			break list
		case depth == base && t.is("select"):
			return nil, false
		}
		cur = append(cur, t)
	}
	return append(items, cur), true
}

// isStarItem says the item holds a star that stands for columns: *, t.*,
// db.t.*, and the copy's own * EXCLUDE (...), * REPLACE (...). A * after an
// operand is a product, and count(*)'s follows a parenthesis.
func isStarItem(it []myTok) bool {
	for i, t := range it {
		if t.kind == tkOp && t.text[0] == '*' && (i == 0 || it[i-1].kind == tkDot) {
			return true
		}
	}
	return false
}

// copyDialectItem says the item is written in the copy's own SQL, which
// <server>@copy takes and MySQL does not: a name before a colon (total:
// sum(x)) or a :: cast, both a colon outside parentheses, and COLUMNS(...),
// which stands for any number of columns. The copy's names stay.
func copyDialectItem(it []myTok) bool {
	depth := 0
	for i, t := range it {
		switch t.kind {
		case tkOpen:
			depth++
		case tkClose:
			depth--
		case tkOp:
			if depth == 0 && strings.Contains(t.text, ":") {
				return true
			}
		case tkWord:
			if t.is("columns") && i+1 < len(it) && it[i+1].kind == tkOpen {
				return true
			}
		}
	}
	return false
}

// mysqlLiteralWords are the reserved words that are a value: an item ending
// in one has no alias after it.
var mysqlLiteralWords = map[string]bool{"null": true, "true": true, "false": true}

// mysqlOperatorWords are the reserved words, on MySQL and MariaDB alike,
// that an operand follows: a word or a string right after one of them is
// that operand, never an alias.
var mysqlOperatorWords = map[string]bool{
	"not": true, "and": true, "or": true, "xor": true, "div": true, "mod": true, "is": true,
	"like": true, "regexp": true, "rlike": true, "binary": true, "collate": true,
}

// mysqlItemName is the name MySQL heads one select-list item's column with,
// or "" for the copy's own name (see mysqlColumnNames).
func mysqlItemName(stmt string, it []myTok) string {
	if it[0].kind == tkOp && it[0].text[0] == '+' {
		return ""
	}
	// The item outside its parentheses: each group one token.
	var top []myTok
	depth := 0
	for _, t := range it {
		switch t.kind {
		case tkOpen:
			if depth == 0 {
				top = append(top, myTok{kind: tkGroup, start: t.start})
			}
			depth++
			continue
		case tkClose:
			depth--
			if depth == 0 {
				top[len(top)-1].end = t.end
			}
			continue
		}
		if depth > 0 {
			continue
		}
		// An alias after AS is caught where every alias is: by what its
		// last token follows (noAliasAfter).
		top = append(top, t)
	}
	if depth != 0 {
		return ""
	}
	// A bare column, a string or any one operand in parentheses is headed
	// as it is without them: (n) n, (1) 1, ('abc') abc. Peeled whole or not
	// (the parentheses of (n)+(x) are two groups), what is left of an item
	// that is not one of these is never a single token or a name.
	inner := it
	for len(inner) >= 2 && inner[0].kind == tkOpen && inner[len(inner)-1].kind == tkClose {
		inner = inner[1 : len(inner)-1]
	}
	if len(inner) < len(it) && (len(inner) == 1 || isNameChain(inner)) {
		return ""
	}
	// A bare column (t.n, `n`) and a lone string end in a token that might
	// be an alias, with nothing before it: noAliasAfter is not sure of them.
	if !noAliasAfter(top) {
		return ""
	}
	if len(it) == 1 && it[0].is("null") {
		// A lone NULL is headed NULL however it is written (null, Null:
		// measured on 8.0.46 and 8.4.13); TRUE, FALSE and a NULL inside an
		// expression (n IS null) keep their spelling.
		return "NULL"
	}
	name := stmt[it[0].start:it[len(it)-1].end]
	if len(name) > mysqlNameMax {
		cut := mysqlNameMax
		for cut > 0 && !utf8.RuneStart(name[cut]) {
			cut--
		}
		name = name[:cut]
	}
	return name
}

// isNameChain says the tokens are a column's name: n, `n`, t.n, db.t.`n`.
// NULL, TRUE and FALSE are values, not names.
func isNameChain(ts []myTok) bool {
	if len(ts)%2 == 0 {
		return false
	}
	for i, t := range ts {
		if i%2 == 1 {
			if t.kind != tkDot {
				return false
			}
			continue
		}
		if t.kind == tkQuoted {
			continue
		}
		if t.kind != tkWord || mysqlLiteralWords[strings.ToLower(t.text)] {
			return false
		}
	}
	return true
}

// noAliasAfter says, of an item read outside its parentheses, that its last
// token cannot be an alias: it ends a call or a group, it is a number, a
// placeholder or a value word, it closes a CASE the item opens, it is the
// unit of an INTERVAL, or it is an operand right after an operator. Any
// other ending might be an alias (count(*) n, count(*) 'n', CASE ... END
// e) and is not sure.
func noAliasAfter(top []myTok) bool {
	last := top[len(top)-1]
	switch {
	case last.kind == tkGroup, last.kind == tkNumber, last.kind == tkParam:
		return true
	case last.kind == tkWord && mysqlLiteralWords[strings.ToLower(last.text)]:
		return true
	case last.is("end"):
		return caseClosesAtEnd(top)
	case len(top) >= 3 && top[len(top)-3].is("interval") && last.kind == tkWord && top[len(top)-2].kind != tkGroup:
		// INTERVAL 1 DAY. Not INTERVAL(n, 1, 2) x, MySQL's INTERVAL()
		// under the alias x; INTERVAL (n+1) DAY is not read either.
		return true
	case last.kind == tkWord, last.kind == tkQuoted, last.kind == tkString:
		// Back over a dotted name (t.n) to what stands before it.
		j := len(top) - 1
		for j >= 2 && top[j-1].kind == tkDot && (top[j-2].kind == tkWord || top[j-2].kind == tkQuoted) {
			j -= 2
		}
		if j == 0 {
			return false
		}
		prev := top[j-1]
		return prev.kind == tkOp || prev.kind == tkWord && mysqlOperatorWords[strings.ToLower(prev.text)]
	}
	return false
}

// caseClosesAtEnd says the item's last token is the END of a CASE it
// opens: CASE ... END and n + CASE ... END, not CASE ... END end (an alias:
// END is no reserved word).
func caseClosesAtEnd(top []myTok) bool {
	open := 0
	for i, t := range top {
		switch {
		case t.is("case"):
			open++
		case t.is("end"):
			open--
			if open == 0 {
				return i == len(top)-1
			}
		}
	}
	return false
}
