package readrouter

import "strings"

// CopyHintName is the optimizer hint that asks the port to answer one
// statement from the copy (#3436), on a connection that is routed for the
// rest:
//
//	SELECT /*+ DBTRAIL_COPY */ state, COUNT(*) FROM orders GROUP BY state
//
// Named like time travel's DBTRAIL_AT, so it cannot be taken for a hint of
// MySQL's own, now or in a later version. Run on MySQL directly, the
// statement still runs: MySQL and MariaDB 12 answer an unknown hint with a
// warning and ignore it, and MariaDB before 12 reads the comment as a plain
// one.
const CopyHintName = "DBTRAIL_COPY"

// timeTravelHintName is time travel's own hint (the port's parser reads
// `SELECT /*+ DBTRAIL_AT='<time>' */ * FROM t`).
const timeTravelHintName = "DBTRAIL_AT"

// CopyHint reports whether stmt carries the copy hint, and returns the
// statement with the hint's comment taken out: that is the text the copy is
// sent, as if the client had written it without the comment. Anything
// else in that comment is MySQL's hints, which the copy does not read.
//
// The hint counts only where MySQL reads an optimizer hint for the whole
// statement: in a `/*+ ... */` comment right after the statement's first
// word, SELECT, with only white space between them (comments may come
// before the SELECT). Inside that comment, it is a word of its own at the
// top level, in any case, not followed by a parenthesis: an argument of
// another hint (QB_NAME(DBTRAIL_COPY)), a quoted word and a longer word
// (NO_DBTRAIL_COPY) are not it. A plain comment, a string literal, a hint
// of a subquery, a statement that opens with WITH or a parenthesis, and any
// statement but a SELECT do not carry it: the port decides where a whole
// statement goes, and MySQL applies a hint to the query block it follows.
//
// timeTravel says the same comment holds DBTRAIL_AT too, time travel's hint,
// which the port does not answer from the copy: the caller refuses the
// statement rather than drop one of the two.
func CopyHint(stmt string) (without string, hinted, timeTravel bool) {
	i := statementStart(stmt)
	if i < 0 || len(stmt)-i < len("select") || !strings.EqualFold(stmt[i:i+len("select")], "select") {
		return stmt, false, false
	}
	selectEnd := i + len("select")
	if selectEnd < len(stmt) && hintWordByte(stmt[selectEnd]) {
		return stmt, false, false
	}
	j := selectEnd
	for j < len(stmt) && mysqlSpace(stmt[j]) {
		j++
	}
	if !strings.HasPrefix(stmt[j:], "/*+") {
		return stmt, false, false
	}
	end := strings.Index(stmt[j+3:], "*/")
	if end < 0 {
		return stmt, false, false
	}
	hinted, timeTravel = hintWords(stmt[j+3 : j+3+end])
	if !hinted {
		return stmt, false, false
	}
	rest := stmt[j+3+end+2:]
	k := 0
	for k < len(rest) && mysqlSpace(rest[k]) {
		k++
	}
	return stmt[:selectEnd] + " " + rest[k:], true, timeTravel
}

// statementStart is where the statement's first word starts, past white
// space and the comments MySQL skips before it; -1 when a comment there is
// never closed, or is one MySQL runs (`/*!`, MariaDB's `/*M!`).
func statementStart(stmt string) int {
	i := 0
	for i < len(stmt) {
		switch c := stmt[i]; {
		case mysqlSpace(c):
			i++
		case strings.HasPrefix(stmt[i:], "/*"):
			if strings.HasPrefix(stmt[i+2:], "!") || strings.HasPrefix(stmt[i+2:], "M!") {
				return -1
			}
			end := strings.Index(stmt[i+2:], "*/")
			if end < 0 {
				return -1
			}
			i += 2 + end + 2
		case c == '#' || (strings.HasPrefix(stmt[i:], "--") && (i+2 == len(stmt) || mysqlSpace(stmt[i+2]))):
			// A line comment: MySQL's -- needs white space after it.
			nl := strings.IndexByte(stmt[i:], '\n')
			if nl < 0 {
				return -1
			}
			i += nl + 1
		default:
			return i
		}
	}
	return -1
}

// hintWords reads the inside of a `/*+ ... */` comment: whether
// CopyHintName, and DBTRAIL_AT, stand in it as words of their own at the top
// level (not inside a hint's parentheses, not quoted, not called).
func hintWords(body string) (copyHint, timeTravel bool) {
	depth := 0
	for k := 0; k < len(body); {
		c := body[k]
		switch {
		case c == '(':
			depth++
			k++
		case c == ')':
			if depth > 0 {
				depth--
			}
			k++
		case c == '\'' || c == '"' || c == '`':
			k = quotedEnd(body, k)
		case hintWordByte(c):
			start := k
			for k < len(body) && hintWordByte(body[k]) {
				k++
			}
			if depth > 0 {
				continue
			}
			word := body[start:k]
			next := k
			for next < len(body) && mysqlSpace(body[next]) {
				next++
			}
			called := next < len(body) && body[next] == '('
			switch {
			case strings.EqualFold(word, CopyHintName) && !called:
				copyHint = true
			case strings.EqualFold(word, timeTravelHintName):
				timeTravel = true
			}
		default:
			k++
		}
	}
	return copyHint, copyHint && timeTravel
}

// quotedEnd is the index just past the quoted text that opens at i: a
// doubled quote stays inside, and so does a character after a backslash in
// a string (not in a backtick-quoted name). The end of s when it never
// closes.
func quotedEnd(s string, i int) int {
	q := s[i]
	for k := i + 1; k < len(s); k++ {
		switch {
		case s[k] == '\\' && q != '`':
			k++
		case s[k] == q:
			if k+1 < len(s) && s[k+1] == q {
				k++
				continue
			}
			return k + 1
		}
	}
	return len(s)
}

// hintWordByte is a byte of a word: a letter, a digit, _ or $, or any byte
// of a character outside ASCII, which MySQL takes in a name too.
func hintWordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$' || c >= 0x80
}

// mysqlSpace is a byte MySQL reads as white space: the space, and the
// control bytes below it (mysqlSpaces).
func mysqlSpace(c byte) bool {
	return c <= ' '
}
