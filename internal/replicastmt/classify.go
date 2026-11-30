package replicastmt

import (
	"encoding/hex"
	"strings"
)

// Changes reports whether text holds a replication statement that changes
// something (CHANGE REPLICATION SOURCE / MASTER / FILTER, START, STOP or
// RESET of a replica, START / STOP GROUP_REPLICATION, in MySQL's or MariaDB's
// words), read conservatively: getting it wrong means refusing too much,
// never letting one through.
//
// The rule is simple on purpose. A pair of replication words (CHANGE then
// MASTER or REPLICATION; START, STOP or RESET then REPLICA, SLAVE,
// REPLICATION or GROUP_REPLICATION; START / STOP ALL SLAVES / REPLICAS)
// anywhere in the text refuses it, whatever the statement starts with and
// wherever the words are: after a label, inside a MariaDB compound statement
// or a SET STATEMENT ... FOR, in any statement of a multi-statement packet,
// inside an executable comment, inside a quoted value. The text is read
// every way a server could read it: each of the four readings of a
// backslash, `--` before a byte above 0x7f as a comment and as code, the
// statements before a quote that never closes, and once more with quotes
// read as mere punctuation, so a quoted value's words count however the
// quotes pair up. Every literal is also read as MySQL builds it, and the
// result read again by the same rule (to maxNesting): adjacent strings
// joined ('CHANGE MAS' 'TER TO ...', with an introducer or a comment
// between), hex (X'..', 0x..) and bit (b'..', 0b..) literals decoded, and
// NUL bytes dropped, which is how ASCII spelled in UTF-16 or UTF-32 reads.
//
// So the text of an application's row that holds the words ("remember to
// stop slave first") is refused too, with an error that says why.
//
// What no text screen can see is SQL built in pieces at run time (CONCAT
// into a variable, then PREPARE FROM it: RunsUnreadSQL) or run inside a
// stored routine. The guard for those is the account the port forwards
// with: it must not hold REPLICATION_SLAVE_ADMIN or SUPER.
func Changes(text string) bool {
	if !mayHold(text) {
		return false
	}
	return changes(text, 0)
}

// RunsUnreadSQL reports whether text holds, anywhere and inside any literal,
// SQL whose statement is built at run time, which no screen of the text can
// read: a PREPARE whose FROM is not one literal (FROM @variable; MariaDB also
// takes an expression), an EXECUTE IMMEDIATE of anything but one literal, or
// a MariaDB compound statement (BEGIN NOT ATOMIC, IF, CASE, LOOP, REPEAT,
// WHILE, FOR, with or without a label).
func RunsUnreadSQL(text string) bool {
	if !mayUnread(text) {
		return false
	}
	return unread(text, 0)
}

// mayUnread is RunsUnreadSQL's fast path, never stricter than the full read:
// the words as plain substrings (no word boundaries: MySQL cuts words its own
// way under latin1 and utf8mb4), a label's colon, or anything mayHide names.
func mayUnread(text string) bool {
	return mayHide(text) || strings.IndexByte(text, ':') >= 0 || hasAnyFold(text, unreadWords)
}

// unreadWords are the words without which RunsUnreadSQL has nothing to find.
var unreadWords = []string{"prepare", "immediate", "begin", "if", "case", "loop", "repeat", "while", "for"}

// maxNesting bounds how deep literals inside literals are read (a PREPARE of
// a PREPARE...): past it, nothing more is learned.
const maxNesting = 3

func changes(text string, depth int) bool {
	return eachStatement(text, true, func(stmt []token) bool {
		if changesOne(stmt) {
			return true
		}
		if depth < maxNesting {
			for _, s := range literals(stmt) {
				if changes(s, depth+1) {
					return true
				}
			}
		}
		return false
	})
}

func unread(text string, depth int) bool {
	return eachStatement(text, false, func(stmt []token) bool {
		if unreadAnywhere(stmt) || compoundStart(stmt) {
			return true
		}
		if depth < maxNesting {
			for _, s := range literals(stmt) {
				if unread(s, depth+1) {
					return true
				}
			}
		}
		return false
	})
}

// eachStatement calls f on every statement of text under every reading,
// until f says true. bare adds the reading with quotes as punctuation.
func eachStatement(text string, bare bool, f func([]token) bool) bool {
	quotes := []bool{false}
	if bare {
		quotes = []bool{false, true}
	}
	for _, r := range readings(text) {
		for _, dash := range []bool{false, true} {
			for _, noStrings := range quotes {
				res := lex(text, lexOptions{escSingle: r[0], escDouble: r[1], execAsCode: true, dashHighCode: dash, noStrings: noStrings})
				for _, stmt := range splitStatements(res.toks) {
					if f(stmt) {
						return true
					}
				}
			}
		}
	}
	return false
}

// mayHold is the port's fast path: every statement runs through Changes, and
// almost none holds a replication word. A text can only hold one if one of
// the four verbs is in it as written, or if it holds what can spell one
// without writing it (mayHide). Allocation-free.
func mayHold(text string) bool {
	if mayHide(text) {
		return true
	}
	for i := 0; i < len(text); i++ {
		switch text[i] | 0x20 {
		case 's':
			if hasFold(text, i, "start") || hasFold(text, i, "stop") {
				return true
			}
		case 'r':
			if hasFold(text, i, "reset") {
				return true
			}
		case 'c':
			if hasFold(text, i, "change") {
				return true
			}
		}
	}
	return false
}

// mayHide reports whether text holds a way to spell a word without writing
// it, or that the fast path might read differently from the full one: a
// backslash escape inside a string ('ST\ART'), a hex or bit literal (X'..',
// 0x.., b'..', 0b..), a NUL byte (UTF-16 and UTF-32 text), two quoted
// strings with only white space or comments between them (MySQL joins
// them), an executable comment (/*! and /*M!, whose content the server
// runs), or any byte above 0x7f (where MySQL cuts a word depends on the
// character set). Each sends the text to the full read. Allocation-free.
func mayHide(text string) bool {
	n := len(text)
	for i := 0; i < n; i++ {
		c := text[i]
		switch {
		case c == '\\' || c == 0 || c >= 0x80:
			return true
		case c == '/' && i+2 < n && text[i+1] == '*' && (text[i+2] == '!' || i+3 < n && text[i+2]|0x20 == 'm' && text[i+3] == '!'):
			return true
		case (c|0x20 == 'x' || c|0x20 == 'b') && i+1 < n && text[i+1] == '\'':
			return true
		case c == '0' && i+1 < n && (text[i+1]|0x20 == 'x' || text[i+1]|0x20 == 'b'):
			return true
		case c == '\'' || c == '"':
			if j := skipBlank(text, i+1); j < n && (text[j] == '\'' || text[j] == '"') {
				return true
			}
		}
	}
	return false
}

// skipBlank returns where text goes on after white space and comments from
// i.
func skipBlank(text string, i int) int {
	n := len(text)
	for i < n {
		switch {
		case isSpace(text[i]):
			i++
		case text[i] == '/' && i+1 < n && text[i+1] == '*':
			end := strings.Index(text[i+2:], "*/")
			if end < 0 {
				return n
			}
			i += end + 4
		case text[i] == '#', text[i] == '-' && i+1 < n && text[i+1] == '-':
			nl := strings.IndexByte(text[i:], '\n')
			if nl < 0 {
				return n
			}
			i += nl + 1
		default:
			return i
		}
	}
	return i
}

// hasFold reports whether text holds word (lower case ASCII) at i, ignoring
// ASCII case.
func hasFold(text string, i int, word string) bool {
	if i+len(word) > len(text) {
		return false
	}
	for j := 0; j < len(word); j++ {
		if text[i+j]|0x20 != word[j] {
			return false
		}
	}
	return true
}

// splitStatements cuts a token list at its top-level semicolons.
func splitStatements(toks []token) [][]token {
	var out [][]token
	start := 0
	for i, t := range toks {
		if t.kind == tokPunct && t.val == ";" {
			if i > start {
				out = append(out, toks[start:i])
			}
			start = i + 1
		}
	}
	if start < len(toks) {
		out = append(out, toks[start:])
	}
	return out
}

// opensChanging reports whether the words at i open a changing replication
// statement: two adjacent words, a third for START/STOP ALL.
func opensChanging(stmt []token, i int) bool {
	w := func(i int) string {
		if i < len(stmt) && stmt[i].kind == tokWord {
			return stmt[i].val
		}
		return ""
	}
	switch w(i) {
	case "change":
		switch w(i + 1) {
		case "master", "replication":
			return true
		}
	case "start", "stop", "reset":
		switch w(i + 1) {
		case "replica", "slave", "replication", "group_replication":
			return true
		case "all":
			switch w(i + 2) {
			case "slaves", "replicas":
				return true
			}
		}
	}
	return false
}

// changesOne: a changing replication statement opens anywhere in stmt.
func changesOne(stmt []token) bool {
	for i := range stmt {
		if opensChanging(stmt, i) {
			return true
		}
	}
	return false
}

// hasAnyFold reports whether any of words appears anywhere in text, as a
// substring, ignoring ASCII case.
func hasAnyFold(text string, words []string) bool {
	for i := 0; i < len(text); i++ {
		for _, w := range words {
			if text[i]|0x20 == w[0] && hasFold(text, i, w) {
				return true
			}
		}
	}
	return false
}

// literalAt reads the literal that starts at token i, as MySQL makes it:
// adjacent strings joined, an introducer (_utf8mb4, N) or a prefix (X, B)
// read. It returns its text, where it ends, and false when no literal starts
// at i.
func literalAt(stmt []token, i int) (string, int, bool) {
	t := stmt[i]
	switch {
	case t.kind == tokWord && strings.HasPrefix(t.val, "0x"):
		if s, ok := decodeHex(t.val[2:]); ok {
			return s, i + 1, true
		}
	case t.kind == tokWord && strings.HasPrefix(t.val, "0b"):
		if s, ok := decodeBits(t.val[2:]); ok {
			return s, i + 1, true
		}
	case t.kind == tokWord && i+1 < len(stmt) && stmt[i+1].kind == tokString:
		switch {
		case t.val == "x":
			if s, ok := decodeHex(stmt[i+1].val); ok {
				return s, i + 2, true
			}
		case t.val == "b":
			if s, ok := decodeBits(stmt[i+1].val); ok {
				return s, i + 2, true
			}
		case t.val == "n" || strings.HasPrefix(t.val, "_"):
			return joinStrings(stmt, i+1)
		}
	case t.kind == tokString:
		return joinStrings(stmt, i)
	}
	return "", i, false
}

// joinStrings joins the strings from token i on, as MySQL joins adjacent
// string literals.
func joinStrings(stmt []token, i int) (string, int, bool) {
	var b strings.Builder
	j := i
	for j < len(stmt) && stmt[j].kind == tokString {
		b.WriteString(stmt[j].val)
		j++
	}
	return b.String(), j, true
}

// literals are the texts a statement's literals stand for, each also without
// its NUL bytes when it has some.
func literals(stmt []token) []string {
	var out []string
	for i := 0; i < len(stmt); {
		s, next, ok := literalAt(stmt, i)
		if !ok {
			i++
			continue
		}
		out = append(out, s)
		if strings.IndexByte(s, 0) >= 0 {
			out = append(out, strings.ReplaceAll(s, "\x00", ""))
		}
		i = next
	}
	return out
}

// unreadAnywhere: somewhere in stmt, a PREPARE ... FROM is followed by
// anything but one literal that ends the statement, or an EXECUTE IMMEDIATE
// by anything but one literal (then the end, or USING). Wherever it is: after
// a label, inside a compound statement, after other words.
func unreadAnywhere(stmt []token) bool {
	isWord := func(i int, w string) bool { return i < len(stmt) && stmt[i].kind == tokWord && stmt[i].val == w }
	for i := range stmt {
		switch {
		case isWord(i, "prepare"):
			for j := i + 1; j < len(stmt); j++ {
				if isWord(j, "from") {
					if !onlyLiteral(stmt, j+1) {
						return true
					}
					break
				}
			}
		case isWord(i, "execute") && isWord(i+1, "immediate"):
			if i+2 >= len(stmt) {
				return true
			}
			_, next, ok := literalAt(stmt, i+2)
			if !ok || next < len(stmt) && !isWord(next, "using") {
				return true
			}
		}
	}
	return false
}

// compoundStart: stmt opens a MariaDB compound statement outside a stored
// program (BEGIN NOT ATOMIC, IF, CASE, LOOP, REPEAT, WHILE, FOR), with or
// without a label in front. None of those words opens any other statement
// (BEGIN alone and BEGIN WORK are transaction control and pass).
func compoundStart(stmt []token) bool {
	i := 0
	if len(stmt) > 1 && stmt[0].kind == tokWord && isPunct(stmt[1], ":") {
		i = 2
	}
	if i >= len(stmt) || stmt[i].kind != tokWord {
		return false
	}
	switch stmt[i].val {
	case "if", "case", "loop", "repeat", "while", "for":
		return true
	case "begin":
		return i+1 < len(stmt) && stmt[i+1].kind == tokWord && stmt[i+1].val == "not"
	}
	return false
}

// onlyLiteral: the tokens from i are exactly one literal.
func onlyLiteral(stmt []token, i int) bool {
	if i >= len(stmt) {
		return false
	}
	_, next, ok := literalAt(stmt, i)
	return ok && next == len(stmt)
}

func decodeHex(s string) (string, bool) {
	if len(s)%2 == 1 {
		// MySQL pads an odd hex literal with a leading 0.
		s = "0" + s
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return "", false
	}
	return string(b), true
}

// decodeBits reads a bit literal's digits into bytes, padded on the left to
// whole bytes as MySQL does.
func decodeBits(s string) (string, bool) {
	if s == "" {
		return "", true
	}
	for len(s)%8 != 0 {
		s = "0" + s
	}
	out := make([]byte, 0, len(s)/8)
	for i := 0; i < len(s); i += 8 {
		var v byte
		for _, c := range s[i : i+8] {
			if c != '0' && c != '1' {
				return "", false
			}
			v = v<<1 | byte(c-'0')
		}
		out = append(out, v)
	}
	return string(out), true
}

// Show reports whether text is one SHOW ... STATUS statement of a replica
// (SHOW REPLICA STATUS, SHOW SLAVE STATUS, MariaDB's SHOW SLAVE 'name'
// STATUS and SHOW ALL SLAVES STATUS), read the plain way.
func Show(text string) bool {
	st, err := Parse(text)
	return err == nil && st.Verb == VerbShow
}
