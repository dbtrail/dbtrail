package readrouter

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

// The reasons the rewrite of backtick-quoted names refuses a statement. Each
// is a veto of its own: the statement stays on MySQL and the copy is not
// tried.
const (
	vetoNameString    = "backtick-quoted name right before a string literal (an alias on MySQL, a typed constant on the copy)"
	vetoCommentCR     = "carriage return inside a line comment (the comment ends there on the copy)"
	vetoNameQuote     = "backtick-quoted name that holds a backtick or a double quote (not rewritten for the copy)"
	vetoNameEmpty     = "empty backtick-quoted name"
	vetoNameCall      = "backtick-quoted name right before a parenthesis (a function call on the copy)"
	vetoNamePrefix    = "backtick-quoted name right after U& (a Unicode-escaped name on the copy)"
	vetoNestedComment = "/* inside a comment (the comment ends at another place on the copy)"
	vetoHash          = "# starts a comment on MySQL and a column-position reference on the copy"
	vetoUnterminated  = "unterminated string literal, quoted name or comment"
	vetoHintComment   = "optimizer hint or MySQL comment"
	vetoDoubleQuoted  = "double-quoted string literal"
	vetoBackslash     = "backslash in a string literal (an escape on MySQL, a plain character on the copy)"
)

// scanned is one pass over a statement, read the way MySQL reads it under
// its default sql_mode: where each comment, string literal and
// backtick-quoted name starts and ends. Everything the router derives from a
// statement's text comes from this one reading, so the rewrite for the copy
// and the veto list cannot disagree about what is a literal.
type scanned struct {
	// blanked is the statement with comments removed and string literals
	// replaced by ''; names keep the client's backticks, and a name written
	// against a word is set apart from it by a space.
	blanked string
	// blankedCopy is blanked with the names in double quotes: the copy's text as the
	// veto list reads it.
	blankedCopy string
	// doubleQuoted: a double-quoted string occurred outside comments.
	// backslash: a string literal held a backslash. hash: a `#` comment
	// occurred. All three are read from the client's text, before any
	// rewrite.
	doubleQuoted, backslash, hash bool
	// nonASCIILiteral: a string literal (single or double quoted) held a
	// byte outside ASCII, so its value may be a character the connection's
	// collation compares in its own way (#3718). Read inside the literal
	// only: a comment or a backtick name outside ASCII does not set it.
	nonASCIILiteral bool
	// spaceOutsideASCII: a character the copy takes for white space and
	// MySQL for part of a name (copySpace) occurred outside comments,
	// string literals and quoted names, or anywhere in a statement with a
	// quote inside a /* */ comment or a $, where the copy may take a string
	// literal's for one outside it (see the end of scan). Veto keeps such a
	// statement on
	// MySQL; the rewrite for the copy does not refuse it, since the
	// character changes nothing in how the names are quoted.
	spaceOutsideASCII bool
	// refusal names why the names cannot be rewritten with certainty, or "".
	refusal string
	// raw is the statement with its names in double quotes and nothing else
	// rewritten; keywords are where the words copyText rewrites start in raw
	// and in blanked.
	raw      string
	keywords []keywordAt
	// blankedAt is, for each byte of blanked, where the text it stands for
	// starts in raw (and in the statement, which raw matches byte for byte:
	// a backtick and the double quote written for it are one byte each),
	// and once more at the end, len(raw). A blanked string or comment
	// stands for all of it, so blankedAt[i+1] is where the text of byte i
	// ends (wrapIntervalSteps, #2800).
	blankedAt []int
	// clockKeyword: CURRENT_TIMESTAMP, CURRENT_DATE, LOCALTIME or
	// LOCALTIMESTAMP occurred as a keyword (not a name). blankedCopy then
	// holds the call each means instead (clockKeywordsAsCalls).
	clockKeyword bool
}

// CopyOptions are a server's choices about what the copy may answer that
// MySQL would answer otherwise.
type CopyOptions struct {
	// LikeIgnoresCase sends statements with LIKE to the copy, with LIKE
	// written ILIKE: compared without case, as MySQL compares it under its
	// default collations. Off, LIKE keeps a statement on MySQL (the copy
	// compares it with case). On, accents still differ: MySQL's default
	// collation also ignores them, the copy does not.
	LikeIgnoresCase bool
	// LimitOffsetComma writes MySQL's LIMIT offset, count as LIMIT count
	// OFFSET offset, the only spelling the copy reads (#2628), when both are
	// whole numbers written in the statement that the copy takes as MySQL
	// does (limitOffsetComma). Only the port without routing sets it: a
	// routed statement with the comma stays on MySQL.
	LimitOffsetComma bool
	// MySQLDateFunctions writes MySQL's DATE_FORMAT(d, 'format') as
	// strftime(d, format) and DATEDIFF(a, b) as date_diff('day', CAST(b AS
	// DATE), CAST(a AS DATE)), two functions the copy does not have (#2628),
	// where the rewrite gives MySQL's answer (mysqlDateCall). Both ports set
	// it. Under routing (#2611) it also lets a DATEDIFF the rewrite writes
	// past the veto list (VetoOpts), and the caller keeps on MySQL a call
	// whose date is not a date column or a clock call (DateFunctionVeto).
	MySQLDateFunctions bool
	// MySQLDateSub writes MySQL's DATE_SUB(d, INTERVAL n unit) and
	// SUBDATE(d, INTERVAL n unit) as the copy's _bintrail_date_sub macro
	// (mysqlDateSubCall, #2611), which sqlsandbox defines under
	// Session.MySQLClock: d minus the interval, refused outside the years 1
	// to 9999. Only the routing port sets it, and the caller keeps on MySQL a
	// call the copy would answer another way (DateSubVeto). Off, DATE_SUB is
	// sent as written and the copy refuses it: its own date_sub takes three
	// arguments.
	MySQLDateSub bool
	// MySQLTimestampDiff writes MySQL's TIMESTAMPDIFF(unit, a, b) as one of
	// the copy's _bintrail_timestampdiff macros (mysqlTimestampDiffCall,
	// #2611), which sqlsandbox defines under Session.MySQLClock, and lets a
	// statement whose every call was written so past the veto list
	// (dateDiffVeto). Only the routing port sets it, and the caller keeps on
	// MySQL a call whose dates are not date columns or clock calls
	// (TimestampDiffVeto).
	MySQLTimestampDiff bool
	// MySQLDateAdd writes MySQL's DATE_ADD(d, INTERVAL n unit) and
	// ADDDATE(d, INTERVAL n unit) as the copy's _bintrail_date_add macro
	// (mysqlDateAddCall), and every d + INTERVAL n unit and d - INTERVAL n
	// unit as _bintrail_date_add and _bintrail_date_sub over the same two
	// operands (wrapIntervalSteps, #2800), which sqlsandbox defines under
	// Session.MySQLClock: d plus or minus the interval, refused outside the
	// years 1 to 9999, where MySQL answers NULL and the copy a year of five
	// digits or the year 0. A step it cannot wrap with certainty is refused,
	// and VetoOpts keeps it on MySQL. Only the routing port sets it, with
	// MySQLDateSub; off, the copy computes the step as its own.
	MySQLDateAdd bool
	// MySQLClockKeywords writes CURRENT_TIMESTAMP, LOCALTIME and
	// LOCALTIMESTAMP as now(), and CURRENT_DATE as curdate(), the calls they
	// mean on MySQL (#2611), which the copy's session has with MySQL's values
	// (sqlsandbox's macros, under Session.MySQLClock). The copy reads the
	// keywords as its own: a date and time with its zone and microseconds.
	// Without it the veto keeps them on MySQL. Only the routing port sets it;
	// the port without routing answers them with the copy's meaning.
	MySQLClockKeywords bool
	// MySQLAvg writes MySQL's AVG(x) and AVG(DISTINCT x) as the copy's
	// _bintrail_avg and _bintrail_avg_distinct macros (mysqlAvgCall, #2920),
	// which sqlsandbox defines under Session.MySQLClock: MySQL's average of
	// whole numbers and DECIMALs, a DECIMAL with the argument's decimals and
	// four more, computed exactly (#3388), or as one of the same names with
	// _exact (an expression: no FLOAT or DOUBLE) or _int (whole numbers alone)
	// where the copy may type or compute the argument otherwise (avgSources). An AVG
	// it cannot write so is refused (VetoAvgLeft), and VetoOpts lets AVG past
	// the veto list only when every call was written. An AVG that is the
	// whole first argument of a ROUND is written with _round and the ROUND's
	// digits, rounded once as MySQL rounds it (roundOfAvg, #3515). The routing
	// port sets it, and the caller keeps on MySQL an AVG of anything but a
	// whole-number or DECIMAL column, or one used other than as a column of the select
	// list (AvgVeto). The port without routing sets it too (#3515), and runs
	// the statement again with AVG as written when the copy does not take
	// the macro. Off, AVG is sent as written: the copy's own avg, a DOUBLE.
	MySQLAvg bool
	// MySQLLength writes MySQL's LENGTH and OCTET_LENGTH as the copy's strlen,
	// its count of a text's bytes (#2918): the copy's own length counts
	// characters (length('é') is 1 there and LENGTH('é') 2 on MySQL), and its
	// octet_length takes no text. Only a call is rewritten, and not one after
	// a dot. Only the routing port sets it, and the caller keeps on MySQL a
	// call whose argument is not a text column in utf8mb4, utf8mb3 or ascii
	// (LengthVeto). BIT_LENGTH, CHAR_LENGTH and CHARACTER_LENGTH need no
	// rewrite: the copy's own functions already count the bits and the
	// characters of the UTF-8.
	MySQLLength bool
	// MySQLDivision writes each n / d the rewrite can read with certainty as
	// one of the copy's macros (wrapDivisions), which divide as MySQL does:
	// a DECIMAL, with MySQL's inner decimals where MySQL uses those and its
	// printed ones where it prints, groups or sorts by them, which
	// sqlsandbox defines under Session.MySQLClock. A division left as
	// written is the copy's DOUBLE, and VetoOpts keeps the statement on
	// MySQL for it (DivisionLeft), unless it is expensive. Only the routing
	// port sets it; off, every / is the veto list's, as before.
	MySQLDivision bool
	// MySQLSpatial writes the spatial calls the copy answers as MySQL does as
	// its _bintrail_st_* macros (wrapSpatial, #3711), which sqlsandbox defines
	// under Session.MySQLSpatial, and keeps on MySQL a statement with any
	// other. The routing port sets it, for a statement sent as text whose
	// source may be MySQL 8. Off, every spatial call is the veto list's.
	MySQLSpatial bool
	// MySQLDistance4326, with MySQLSpatial, writes ST_Distance as the macro
	// that takes two points in SRID 4326 too (#3713), and takes a point
	// written in the statement with that SRID. The routing port sets it when
	// the source computes those distances as the copy does. Off, ST_Distance
	// is answered in SRID 0 alone.
	MySQLDistance4326 bool
}

// ForCopy returns the statement the copy is sent: every backtick-quoted name
// outside string literals and comments becomes the same name in double
// quotes, which is how the copy quotes a name, and every STRAIGHT_JOIN
// keyword becomes the join it means (straightJoins). Nothing else is
// translated and no other byte changes.
//
// refusal is non-empty when the statement must not be sent to the copy at
// all, because the rewrite would be a guess or because the copy would read
// its literals another way: a name that holds a backtick or a double quote,
// an empty name, a quoted name right before a parenthesis or right after U&,
// a string, name or comment that never ends, a comment with another one
// opened inside it, a quoted name right before a string literal, a carriage
// return inside a line comment, a quoted INTERVAL amount that is not a whole
// number, a double-quoted string, a backslash in a string, a `#`
// comment, a MySQL hint or version comment. text is then the
// statement as the client wrote it. Veto keeps every such statement on
// MySQL too (it may name another reason first), so a statement that passed
// Veto is never refused here.
func ForCopy(stmt string) (text, refusal string) {
	return ForCopyOpts(stmt, CopyOptions{})
}

// ForCopyOpts is ForCopy under a server's CopyOptions: with LikeIgnoresCase,
// every LIKE keyword is also written ILIKE, with LimitOffsetComma every
// LIMIT offset, count it can rewrite with certainty LIMIT count OFFSET offset,
// and with MySQLDateFunctions every DATE_FORMAT and DATEDIFF it can rewrite
// with certainty the copy's call that answers the same.
func ForCopyOpts(stmt string, o CopyOptions) (text, refusal string) {
	if hintComment.MatchString(stmt) {
		return stmt, vetoHintComment
	}
	if o.MySQLSpatial {
		wrapped, ok := wrapSpatial(stmt, o.MySQLDistance4326)
		if !ok {
			return stmt, vetoSpatial
		}
		stmt = wrapped
	}
	sc := scan(stmt)
	if why := sc.literalVeto(); why != "" {
		return stmt, why
	}
	if sc.hash {
		return stmt, vetoHash
	}
	if o.MySQLDivision {
		// MySQL's text still, as the client wrote it but for the divisions
		// written as the copy's macros, read again from here on.
		if wrapped := wrapDivisions(stmt); wrapped != stmt {
			stmt = wrapped
			sc = scan(stmt)
			if why := sc.literalVeto(); why != "" {
				return stmt, why
			}
		}
	}
	if o.MySQLDateAdd {
		if why := dateAddCallsVeto(sc.blankedCopy); why != "" {
			return stmt, why
		}
		wrapped, ok := wrapIntervalSteps(stmt)
		if !ok {
			return stmt, VetoDateAdd
		}
		if wrapped != stmt {
			sc = scan(wrapped)
			if why := sc.literalVeto(); why != "" {
				return stmt, why
			}
		}
		text := sc.copyText(o)
		if dateAddLeft(text) {
			// A DATE_ADD copyText could not rewrite (a comment before its
			// parenthesis): the copy's own date_add would answer, unchecked.
			return stmt, VetoDateAdd
		}
		if o.MySQLAvg && avgLeft(text) {
			return stmt, VetoAvgLeft
		}
		return text, ""
	}
	text = sc.copyText(o)
	if o.MySQLAvg && avgLeft(text) {
		// An AVG copyText could not write as the macro: the copy's own avg
		// would answer it as a DOUBLE.
		return stmt, VetoAvgLeft
	}
	return text, ""
}

// literalVeto is the part of the veto that comes from how the statement's
// literals and names are written, in the order Veto reports it.
func (sc scanned) literalVeto() string {
	switch {
	case sc.doubleQuoted:
		// MySQL reads "x" as a string; DuckDB as an identifier, which
		// resolves without an error whenever a column has that name. Under
		// ANSI_QUOTES the source reads it as a name too, but the router
		// does not know the client's sql_mode: it is not guessed.
		return vetoDoubleQuoted
	case sc.backslash:
		// MySQL reads a backslash inside a string as an escape ('a\\b' is
		// a\b, '\_' in LIKE is a literal underscore); DuckDB reads it as a
		// plain character, so the same text names a different value and
		// the copy answers, silently, about another string.
		return vetoBackslash
	}
	return sc.refusal
}

// scan reads the statement once. Comments are `/* */`, `-- ` and `#`; a
// string literal is quoted with ' or ", ends at the same quote, and holds a
// doubled quote or a backslash-escaped character; a name is quoted with
// backticks. A quote inside a comment (`-- don't`) opens nothing, and a `#`
// or a backtick inside a string is part of the string.
func scan(stmt string) scanned {
	var sc scanned
	var cp, bl strings.Builder
	n := len(stmt)
	// blank writes s to bl, each byte standing for the text from at in cp.
	blank := func(s string, at int) {
		for range len(s) {
			sc.blankedAt = append(sc.blankedAt, at)
		}
		bl.WriteString(s)
	}
	refuse := func(why string) {
		if sc.refusal == "" {
			sc.refusal = why
		}
	}
	// blankEnd is where the text blanked stands for ends: the statement's end, or
	// the start of a -- or # comment that runs to it, which blanked does not
	// hold (blankedAt's last entry).
	blankEnd := -1
	// afterName is true from the closing backtick of a name until the next
	// byte that is neither white space nor a comment.
	afterName := false
	// prefixAfterName is true while reading the word that follows a name
	// with nothing but white space between.
	prefixAfterName := false
	// word is where the unquoted word being read started, or -1; lastWord
	// is the word before this point when only white space, comments,
	// string literals and quoted names came after it. Together they say
	// whether a string literal is the amount of an INTERVAL ('1' '5', two
	// literals, is one amount on MySQL).
	word, lastWord := -1, ""
	// quoteInComment: a /* */ comment holds a ' or a ".
	quoteInComment := false
	// cpWord and blWord are where the word being read starts in the two
	// texts being written; every STRAIGHT_JOIN and LIKE read as a word is
	// kept in sc.keywords, for copyText to rewrite once the statement is
	// read.
	cpWord, blWord := 0, 0
	endWord := func(i int) {
		for _, kw := range rewrittenKeywords {
			// The same length in bytes too: EqualFold folds Unicode, so
			// current_time\u017ftamp (a long s) would match, and the rewrites
			// that replace len(kw) bytes would leave its last byte behind.
			// MySQL reads such a word as a name, not as the keyword.
			if i-word == len(kw) && strings.EqualFold(stmt[word:i], kw) {
				sc.keywords = append(sc.keywords, keywordAt{word: kw, cp: cpWord, bl: blWord})
			}
		}
		lastWord, word = stmt[word:i], -1
	}
	for i := 0; i < n; {
		c := stmt[i]
		if word >= 0 && !wordByte(c) {
			endWord(i)
		}
		switch {
		case c == '/' && i+1 < n && stmt[i+1] == '*':
			end := strings.Index(stmt[i+2:], "*/")
			if end < 0 {
				refuse(vetoUnterminated)
				cp.WriteString(stmt[i:])
				i = n
				break
			}
			if strings.ContainsAny(stmt[i+2:i+2+end], `'"`) {
				quoteInComment = true
			}
			if strings.Contains(stmt[i+2:i+2+end], "/*") {
				// MySQL ends the comment at the first */; the copy nests
				// comments and ends it at the matching one, so the two read
				// different statements.
				refuse(vetoNestedComment)
			}
			blank(" ", cp.Len())
			cp.WriteString(stmt[i : i+end+4])
			i += end + 4
		case c == '#', c == '-' && i+1 < n && stmt[i+1] == '-' && (i+2 >= n || stmt[i+2] == ' ' || stmt[i+2] == '\t' || stmt[i+2] == '\n'):
			if c == '#' {
				sc.hash = true
			}
			nl := strings.IndexByte(stmt[i:], '\n')
			line := stmt[i:]
			if nl >= 0 {
				line = stmt[i : i+nl]
			}
			if cr := strings.IndexByte(line, '\r'); cr >= 0 && cr != len(line)-1 || cr >= 0 && nl < 0 {
				// MySQL ends a line comment at the line feed; the copy ends
				// it at a carriage return too, and runs what follows. A
				// carriage return right before the line feed is a line end
				// on both.
				refuse(vetoCommentCR)
			}
			if nl < 0 {
				blankEnd = cp.Len()
				cp.WriteString(stmt[i:])
				i = n
				break
			}
			blank("\n", cp.Len())
			cp.WriteString(stmt[i : i+nl+1])
			i += nl + 1
		case c == '\'' || c == '"':
			if afterName || prefixAfterName {
				// `text` 'Label' is the column text under the alias Label
				// on MySQL; "text" 'Label' is the constant 'Label' of type
				// text on the copy. Measured on MySQL 8.4, MariaDB 11.4 and
				// the copy (#2081).
				refuse(vetoNameString)
			}
			if lastWord != "" && copyTypeWords[strings.ToLower(strings.TrimFunc(lastWord, notASCII))] {
				// text 'Label' is the column, or the alias, called text
				// under the name Label on MySQL, and the constant 'Label' of
				// type text on the copy (#2131). The quoted spelling is the
				// case above. lastWord is the word right before the string
				// here: a quoted name between them was refused just above,
				// and a string between them was refused when it started.
				// Characters outside ASCII around the word are left out of
				// it: the copy takes a no-break space for white space.
				refuse(vetoTypeString)
			}
			afterName, prefixAfterName = false, false
			amountOfInterval := strings.EqualFold(lastWord, "interval")
			if c == '"' {
				sc.doubleQuoted = true
			}
			j := i + 1
			closed := false
			for j < n {
				if stmt[j] >= 0x80 {
					sc.nonASCIILiteral = true
				}
				if stmt[j] == '\\' {
					sc.backslash = true
					if j+1 < n && stmt[j+1] >= 0x80 {
						sc.nonASCIILiteral = true
					}
					j += 2
					continue
				}
				if stmt[j] == c {
					if j+1 < n && stmt[j+1] == c {
						j += 2
						continue
					}
					closed = true
					break
				}
				j++
			}
			if !closed {
				refuse(vetoUnterminated)
				j = n - 1
			}
			if closed && TwoDigitYear(stmt[i+1:j]) {
				// MySQL and MariaDB read a year of two digits as 2000 to
				// 2069 or 1970 to 1999; the copy takes the digits for the
				// year. DATE '26-01-15' is 2026-01-15 on the source and
				// 0026-01-15 on the copy, and created_on = '26-01-15' finds
				// the row on one and nothing on the other (#2133). Whether
				// the string is used as a date is not read: any string
				// written this way keeps the statement on the source.
				refuse(vetoTwoDigitYear)
			}
			if amountOfInterval && closed && !wholeNumber(stmt[i+1:j]) {
				// MySQL cuts a quoted amount at the first character that
				// is not a digit: INTERVAL '1e2' DAY is one day and '1.5'
				// one. The copy reads the text as a number: a hundred
				// days. Measured on MySQL 8.4, MariaDB 11.4 and the copy
				// (#2122); a whole number is the same on both.
				refuse(vetoIntervalAmount)
			}
			blank("''", cp.Len())
			cp.WriteString(stmt[i : j+1])
			i = j + 1
		case c == '`':
			j := strings.IndexByte(stmt[i+1:], '`')
			if j < 0 {
				refuse(vetoUnterminated)
				for k := i; k < n; k++ {
					blank(stmt[k:k+1], cp.Len()+k-i)
				}
				cp.WriteString(stmt[i:])
				i = n
				break
			}
			name := stmt[i+1 : i+1+j]
			next := i + j + 2
			switch {
			case next < n && stmt[next] == '`':
				// MySQL writes a backtick inside a name doubled: the name
				// goes on past this one. Where it ends is not guessed.
				refuse(vetoNameQuote)
			case strings.IndexByte(name, '"') >= 0:
				refuse(vetoNameQuote)
			case name == "":
				refuse(vetoNameEmpty)
			case i >= 2 && stmt[i-1] == '&' && (stmt[i-2] == 'u' || stmt[i-2] == 'U'):
				// U&"d\0061ta" is one Unicode-escaped name to the copy;
				// U&`data` is two columns and an operator to MySQL.
				refuse(vetoNamePrefix)
			}
			at := cp.Len()
			cp.WriteByte('"')
			cp.WriteString(name)
			cp.WriteByte('"')
			// In the text the checks read, a name glued to a word stands
			// apart from it: `t`union is the table t and the operator, and
			// a pattern that takes a quote next to a word for "this word is
			// a quoted name" must not take the operator for one.
			if i > 0 && wordByte(stmt[i-1]) {
				blank(" ", at)
			}
			for k := i; k < next; k++ {
				blank(stmt[k:k+1], at+k-i)
			}
			if next < n && wordByte(stmt[next]) {
				blank(" ", at+next-i)
			}
			i = next
			afterName, prefixAfterName = true, false
		default:
			if c >= 0xc0 {
				if r, _ := utf8.DecodeRuneInString(stmt[i:]); copySpace(r) {
					sc.spaceOutsideASCII = true
				}
			}
			switch {
			case prefixAfterName:
				prefixAfterName = wordByte(c)
			case !afterName, c == ' ', c == '\t', c == '\n', c == '\r', c == '\f', c == '\v', c >= 0x80:
				// White space keeps the state, and so does a byte outside
				// ASCII: the copy takes a no-break space or an ideographic
				// space for white space.
			default:
				if c == '(' {
					// `f`(x) is a call on both sides, but not of the same
					// thing: MySQL refuses `count`(*) and takes `sum`(x) for
					// a stored function, where the copy calls its own count
					// and sum. Measured on MySQL 8.4 and the copy (#2081).
					refuse(vetoNameCall)
				}
				// A word right after the name may be a prefix of a string
				// literal (E'..', N'..', _utf8mb4'..', x'..'), which the
				// string case below refuses when the quote follows it.
				prefixAfterName = wordByte(c)
				afterName = false
			}
			switch {
			case wordByte(c):
				if word < 0 {
					word, cpWord, blWord = i, cp.Len(), bl.Len()
				}
			case c != ' ' && c != '\t' && c != '\n' && c != '\r' && c != '\f' && c != '\v':
				lastWord = ""
			}
			blank(stmt[i:i+1], cp.Len())
			cp.WriteByte(c)
			i++
		}
	}
	if word >= 0 {
		endWord(n)
	}
	if quoteInComment || strings.IndexByte(stmt, '$') >= 0 {
		// Before it parses, the copy turns every copySpace character into a
		// plain space outside what it reads as quotes, and it finds the
		// quotes on its own: a quote inside a /* */ comment opens one there
		// (it skips -- comments, not these), and so may a $. So the
		// character inside a string literal can come out a space: SELECT
		// /* ' */ 'a<U+00A0>b' is 'a b' on the copy (DuckDB 1.5.6).
		sc.spaceOutsideASCII = sc.spaceOutsideASCII || strings.ContainsFunc(stmt, copySpace)
	}
	if blankEnd < 0 {
		blankEnd = cp.Len()
	}
	sc.blankedAt = append(sc.blankedAt, blankEnd)
	sc.blanked = bl.String()
	sc.raw = cp.String()
	// Comments and string literals are gone from blanked, so every backtick
	// left in it quotes a name.
	sc.blankedCopy, sc.clockKeyword = clockKeywordsAsCalls(strings.ReplaceAll(sc.blanked, "`", `"`), sc.keywords)
	return sc
}

// wholeNumber reports whether s is digits alone, with or without a sign
// before them and spaces around them.
func wholeNumber(s string) bool {
	s = strings.Trim(s, " ")
	if s != "" && (s[0] == '+' || s[0] == '-') {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// TwoDigitYear reports whether s is written as a date with a year of two
// digits: two digits, a separator (-, / or a space), one or two digits, a
// separator and a digit (26-01-15, 26/1/5, 26-01-15 10:00:00), with or
// without white space before it.
// A year of one digit or of four is the same year on both sides, and with
// dots (26.01.15) or no separator (260115) the copy refuses the string.
func TwoDigitYear(s string) bool {
	s = strings.TrimLeft(s, " \t\n\r\v\f")
	sep := func(c byte) bool { return c == '-' || c == '/' || c == ' ' }
	if len(s) < 6 || !asciiDigit(s[0]) || !asciiDigit(s[1]) || !sep(s[2]) {
		return false
	}
	i := 3
	for i < len(s) && i < 5 && asciiDigit(s[i]) {
		i++
	}
	return i > 3 && i+1 < len(s) && sep(s[i]) && asciiDigit(s[i+1])
}

// copySpace reports whether r is a character outside ASCII the copy reads as
// white space between two words. MySQL reads every character from U+0080 up
// as part of a name, so SELECT a<U+00A0>b is one column there and column a
// under the alias b on the copy. The list is what DuckDB 1.5.6 took for
// white space in SELECT 1<c>+ 2, abs<c>(-1), 'a'<c>AS x and SELECT<c>1
// (#2652). U+0085, U+1680, U+180E, U+2028, U+2029, U+200C and U+200D it
// refused there, as MySQL did, so they are not in it.
func copySpace(r rune) bool {
	switch {
	case r == 0x00a0, 0x2000 <= r && r <= 0x200b, r == 0x202f, r == 0x205f, r == 0x2060, r == 0x3000, r == 0xfeff:
		return true
	}
	return false
}

// notASCII reports whether r is a character outside ASCII.
func notASCII(r rune) bool { return r >= 0x80 }

// wordByte reports whether c can be part of an unquoted word: a letter, a
// digit, an underscore, a dollar sign or a byte of a multi-byte character.
func wordByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 || '0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

// rewrittenKeywords are the words copyText may rewrite, lowercase.
var rewrittenKeywords = []string{"straight_join", "like", "limit", "date_format", "datediff", "date_sub", "subdate", "date_add", "adddate", "timestampdiff",
	"current_timestamp", "current_date", "localtime", "localtimestamp", "avg", "length", "octet_length"}

// lengthCallOpen is what follows LENGTH or OCTET_LENGTH, in the blanked text,
// when the word is a call and not a column of that name.
var lengthCallOpen = regexp.MustCompile(`^` + callOpen)

// keywordAt is where one of rewrittenKeywords starts in the text sent to the
// copy (cp) and in the blanked text (bl).
type keywordAt struct {
	word   string
	cp, bl int
}

// copyText is the statement the copy is sent under o. Each STRAIGHT_JOIN is
// written the way the copy reads the same query: MySQL's join that reads the
// left table first is an inner JOIN when an ON or a USING follows its right
// side, and a CROSS JOIN when none does (MySQL then filters in WHERE). As a
// SELECT modifier (SELECT STRAIGHT_JOIN, SELECT DISTINCT STRAIGHT_JOIN) it
// only orders MySQL's plan and is dropped. With o.LikeIgnoresCase each LIKE
// is written ILIKE, with o.LimitOffsetComma each LIMIT offset, count
// that limitOffsetComma reads is written LIMIT count OFFSET offset, and with
// o.MySQLDateFunctions each DATE_FORMAT and DATEDIFF call mysqlDateCall reads
// is written as the copy's call, with o.MySQLDateSub each DATE_SUB and
// SUBDATE mysqlDateSubCall reads as the copy's macro, with o.MySQLDateAdd each
// DATE_ADD and ADDDATE mysqlDateAddCall reads as the other macro, and with o.MySQLClockKeywords each
// CURRENT_TIMESTAMP, LOCALTIME, LOCALTIMESTAMP and CURRENT_DATE the call it
// means (clockCall), and with o.MySQLLength each LENGTH and OCTET_LENGTH call
// strlen. The keywords are taken from the last one back, so a call inside
// another one's arguments is rewritten first, and the outer one reads its
// arguments from the text already rewritten.
//
// Which of the two joins is read from the blanked text, where comments are
// gone and string literals are ”, so an ON inside either is not seen. A
// wrong pick cannot change the answer: the copy refuses a JOIN with no
// condition and a CROSS JOIN with one as syntax errors, and MySQL answers.
// That is the case of a prepared statement's piece that ends before its ON
// (shim copyParts rewrites the text between placeholders one piece at a
// time).
func (sc scanned) copyText(o CopyOptions) string {
	cp, bl := sc.raw, sc.blanked
	var sources *avgSources
	for k := len(sc.keywords) - 1; k >= 0; k-- {
		j := sc.keywords[k]
		kw := len(j.word)
		if namedByDot(bl, j.bl, kw) {
			// db.straight_join or t.like: a name on MySQL, where any word
			// after a dot is one, and on the copy. Rewritten it would name
			// another table or column.
			continue
		}
		var repl string
		switch {
		case clockKeywords[j.word] != "":
			if !o.MySQLClockKeywords {
				continue
			}
			repl = clockCall(j.word, bl[j.bl+kw:])
		case j.word == "date_format" || j.word == "datediff":
			if !o.MySQLDateFunctions {
				continue
			}
			call, n, ok := mysqlDateCall(j.word, cp[j.cp+kw:])
			if !ok {
				continue
			}
			cp = cp[:j.cp] + call + cp[j.cp+kw+n:]
			continue
		case j.word == "date_sub" || j.word == "subdate":
			if !o.MySQLDateSub {
				continue
			}
			call, n, ok := mysqlDateSubCall(cp[j.cp+kw:], bl[j.bl+kw:])
			if !ok {
				continue
			}
			cp = cp[:j.cp] + call + cp[j.cp+kw+n:]
			continue
		case j.word == "timestampdiff":
			if !o.MySQLTimestampDiff {
				continue
			}
			call, n, ok := mysqlTimestampDiffCall(cp[j.cp+kw:], bl[j.bl+kw:])
			if !ok {
				continue
			}
			cp = cp[:j.cp] + call + cp[j.cp+kw+n:]
			continue
		case j.word == "avg":
			if !o.MySQLAvg {
				continue
			}
			if sources == nil {
				sources = newAvgSources(bl)
			}
			call, n, ok := mysqlAvgCall(cp[j.cp+kw:], bl, j.bl+kw, sources)
			if !ok {
				continue
			}
			cp = cp[:j.cp] + call + cp[j.cp+kw+n:]
			continue
		case j.word == "date_add" || j.word == "adddate":
			if !o.MySQLDateAdd {
				continue
			}
			call, n, ok := mysqlDateAddCall(cp[j.cp+kw:], bl[j.bl+kw:])
			if !ok {
				continue
			}
			cp = cp[:j.cp] + call + cp[j.cp+kw+n:]
			continue
		case j.word == "limit":
			if !o.LimitOffsetComma {
				continue
			}
			offset, count, n, ok := limitOffsetComma(cp[j.cp+kw:], bl[j.bl+kw:])
			if !ok {
				continue
			}
			cp = cp[:j.cp] + "LIMIT " + count + " OFFSET " + offset + cp[j.cp+kw+n:]
			continue
		case j.word == "length" || j.word == "octet_length":
			if !o.MySQLLength || !lengthCallOpen.MatchString(bl[j.bl+kw:]) {
				continue
			}
			repl = "strlen"
		case j.word == "like":
			if !o.LikeIgnoresCase {
				continue
			}
			repl = "ILIKE"
		case straightJoinModifier(bl[:j.bl]):
			repl = ""
		case straightJoinHasCondition(bl[j.bl+kw:]):
			repl = "JOIN"
		default:
			repl = "CROSS JOIN"
		}
		cp = cp[:j.cp] + repl + cp[j.cp+kw:]
	}
	return cp
}

// limitArgs is MySQL's "offset, count" after a LIMIT: two whole numbers and
// a comma, with white space between them that both sides read as white space.
var limitArgs = regexp.MustCompile(`^[ \t\n\r]+([0-9]+)[ \t\n\r]*,[ \t\n\r]*([0-9]+)`)

// limitOffsetComma reads MySQL's LIMIT offset, count from right after the
// keyword, in cp (the text sent to the copy) and in bl (the blanked text). It
// returns the two numbers without their leading zeros (MySQL reads 007 as 7,
// and so does the copy), and how many bytes of cp they take.
//
// ok is false, and nothing is rewritten, unless the numbers stand alone: no
// comment between them (cp and bl then differ there), and after the count
// only the end of the statement, a ";", a ")" or a word that starts the next
// clause (limitEndsBefore). Anything else would be read by the copy as part of
// the OFFSET it is moved next to: LIMIT 1, 2-1 is a syntax error on MySQL and
// would be OFFSET 1-1 on the copy, and LIMIT 1, 2 ROWS would be OFFSET 1 ROWS;
// LIMIT 1, 2.5 and LIMIT 1, 2e3 are errors on MySQL too. And neither number
// may pass 9223372036854775807: MySQL takes up to 18446744073709551615 and
// answers, the copy fails past its 64-bit integer (DuckDB 1.5.6).
func limitOffsetComma(cp, bl string) (offset, count string, n int, ok bool) {
	m := limitArgs.FindStringSubmatchIndex(cp)
	if m == nil || !strings.HasPrefix(bl, cp[:m[1]]) {
		return "", "", 0, false
	}
	if rest := cp[m[1]:]; rest != "" && (wordByte(rest[0]) || rest[0] == '.') {
		return "", "", 0, false
	}
	if rest := strings.TrimLeft(bl[m[1]:], " \t\n\r\f\v"); rest != "" && rest[0] != ';' && rest[0] != ')' && !limitEndsBefore(rest) {
		return "", "", 0, false
	}
	offset, count = noLeadingZeros(cp[m[2]:m[3]]), noLeadingZeros(cp[m[4]:m[5]])
	if !fitsInt64(offset) || !fitsInt64(count) {
		return "", "", 0, false
	}
	return offset, count, m[1], true
}

// limitEndsBefore reports whether rest starts with a word MySQL takes after a
// LIMIT, as a word of its own: FOR UPDATE, LOCK IN SHARE MODE, INTO, a set
// operator, PROCEDURE.
func limitEndsBefore(rest string) bool {
	i := 0
	for i < len(rest) && wordByte(rest[i]) {
		i++
	}
	switch strings.ToLower(rest[:i]) {
	case "for", "lock", "into", "union", "intersect", "except", "procedure":
		return true
	}
	return false
}

// noLeadingZeros is the digits s without the zeros before them, "0" for
// zeros alone.
func noLeadingZeros(s string) string {
	if s = strings.TrimLeft(s, "0"); s == "" {
		return "0"
	}
	return s
}

// fitsInt64 reports whether the digits s, with no leading zero, are at most
// 9223372036854775807.
func fitsInt64(s string) bool {
	const largest = "9223372036854775807"
	return len(s) < len(largest) || len(s) == len(largest) && s <= largest
}

// namedByDot reports whether the keyword of length kw at at in the blanked
// text bl has a dot right before or after it (white space aside): a name
// there, not the keyword.
func namedByDot(bl string, at, kw int) bool {
	return strings.HasSuffix(strings.TrimRight(bl[:at], " \t\n\r\f\v"), ".") ||
		strings.HasPrefix(strings.TrimLeft(bl[at+kw:], " \t\n\r\f\v"), ".")
}

// KeepsJoinOrder reports whether stmt fixes the order of ALL its joins with
// STRAIGHT_JOIN: it holds one (read as copyText reads it: not in a comment
// or a string, not a name next to a dot), and every join of every FROM is
// one, with no other JOIN and no tables listed with commas. The copy is
// then asked to keep the written order (the sandbox's
// Session.KeepJoinOrder): its planner reads the views' row counts as
// guesses, and on a query written for its order it can pick one whose
// intermediate results do not fit anywhere.
//
// All of them, because the copy keeps the order for every join of the
// statement, where MySQL keeps it only for the joins STRAIGHT_JOIN names: a
// STRAIGHT_JOIN in a subquery under an outer FROM of tables listed with
// commas would otherwise join the outer tables in the order written, which
// can pair tables that share no condition. Any doubt is a no, which plans
// the joins as the copy always did. The SELECT STRAIGHT_JOIN modifier over a
// list of tables is a no for that reason too.
func KeepsJoinOrder(stmt string) bool {
	sc := scan(stmt)
	return hasStraightJoin(sc) && !otherJoins(sc.blanked)
}

// HasStraightJoin reports whether stmt holds a STRAIGHT_JOIN in any form, a
// join or the SELECT modifier, read as copyText reads it: not in a comment
// or a string, not a name next to a dot. The client then fixed some order
// of its joins, even where the copy cannot keep it (KeepsJoinOrder says
// no), and the copy must not pick another one for it either.
func HasStraightJoin(stmt string) bool {
	return hasStraightJoin(scan(stmt))
}

func hasStraightJoin(sc scanned) bool {
	for _, j := range sc.keywords {
		if j.word == "straight_join" && !namedByDot(sc.blanked, j.bl, len(j.word)) {
			return true
		}
	}
	return false
}

// fromEnds are the words that end a FROM clause at its own depth.
var fromEnds = map[string]bool{"where": true, "group": true, "order": true, "having": true, "limit": true,
	"union": true, "intersect": true, "except": true, "window": true, "select": true, "for": true, "into": true}

// otherJoins reports whether the blanked text bl joins tables otherwise than
// with STRAIGHT_JOIN: a JOIN of any kind (INNER, CROSS, LEFT, NATURAL: the
// word join on its own), or a comma at the depth of a FROM clause. Read word
// by word with the depth of parentheses, so a comma in a function's
// arguments or a subquery's select list is not one. A FOR ends a FROM only
// at its depth: SUBSTRING(x FROM 1 FOR 2) opens its own.
func otherJoins(bl string) bool {
	inFrom := []bool{false}
	for i := 0; i < len(bl); {
		c := bl[i]
		switch {
		case c == '(':
			inFrom = append(inFrom, false)
			i++
		case c == ')':
			if len(inFrom) > 1 {
				inFrom = inFrom[:len(inFrom)-1]
			}
			i++
		case c == ',':
			if inFrom[len(inFrom)-1] {
				return true
			}
			i++
		case c == '`':
			// A quoted name: skipped whole, whatever it holds.
			end := strings.IndexByte(bl[i+1:], '`')
			if end < 0 {
				return true
			}
			i += end + 2
		case wordByte(c):
			j := i
			for j < len(bl) && wordByte(bl[j]) {
				j++
			}
			w := strings.ToLower(bl[i:j])
			if !namedByDot(bl, i, j-i) {
				switch {
				case w == "join":
					return true
				case w == "from":
					inFrom[len(inFrom)-1] = true
				case fromEnds[w]:
					inFrom[len(inFrom)-1] = false
				}
			}
			i = j
		default:
			i++
		}
	}
	return false
}

// straightJoinModifier reports whether the word before the keyword makes it
// a SELECT modifier: SELECT itself, or DISTINCT or ALL right after it. In
// the join, the word before is the left side: a table, an alias or a ")".
func straightJoinModifier(before string) bool {
	before = strings.TrimRight(before, " \t\n\r\f\v")
	i := len(before)
	for i > 0 && wordByte(before[i-1]) {
		i--
	}
	switch strings.ToLower(before[i:]) {
	case "select", "distinct", "all":
		return true
	}
	return false
}

// straightJoinEnds are the words that end a join's right side when they come
// before any ON or USING: another join, or the next clause.
var straightJoinEnds = map[string]bool{
	"join": true, "straight_join": true, "cross": true, "inner": true, "left": true,
	"right": true, "natural": true, "full": true, "where": true, "group": true,
	"having": true, "order": true, "limit": true, "union": true, "except": true,
	"intersect": true, "window": true, "qualify": true, "for": true, "lock": true,
	"into": true,
}

// straightJoinHasCondition reports whether an ON or a USING follows the right
// side of the join, read from after the keyword: at the same depth of
// parentheses, before a word of straightJoinEnds, a comma, a semicolon or the
// parenthesis that closes the group the join sits in.
func straightJoinHasCondition(after string) bool {
	depth := 0
	for i := 0; i < len(after); {
		c := after[i]
		switch {
		case c == '(':
			depth++
		case c == ')':
			if depth == 0 {
				return false
			}
			depth--
		case depth == 0 && (c == ',' || c == ';'):
			return false
		case wordByte(c):
			j := i
			for j < len(after) && wordByte(after[j]) {
				j++
			}
			if depth == 0 {
				w := strings.ToLower(after[i:j])
				if w == "on" || w == "using" {
					return true
				}
				if straightJoinEnds[w] {
					return false
				}
			}
			i = j
			continue
		}
		i++
	}
	return false
}
