package replicastmt

import (
	"encoding/hex"
	"strings"
)

// Changes reports whether text holds a replication statement that changes
// something (CHANGE REPLICATION SOURCE / MASTER / FILTER, START, STOP or
// RESET of a replica, in MySQL's or MariaDB's words) anywhere a server could
// run it. SHOW ... STATUS changes nothing and is not one.
//
// It is the screen in front of the port's forwarding, so it reads the text
// every way a server could:
//
//   - every statement of a multi-statement text, not only the first;
//   - an executable comment's content as code, since the server whose
//     version passes its number runs it;
//   - each of the four readings of a backslash (NO_BACKSLASH_ESCAPES or not,
//     for '...' and for "..."), and `--` before a byte above 0x7f as a
//     comment and as code (latin1 against utf8mb4);
//   - the statements before a quote or comment that never closes: on a
//     multi-statement text the server has run those;
//   - the replication words anywhere in a statement, not only at its start,
//     so a compound statement (MariaDB's BEGIN NOT ATOMIC ... END) is seen;
//   - every literal of every statement, read as SQL, since a later PREPARE
//     or EXECUTE can run what a SET, a SELECT ... INTO, a := or a DO put in a
//     variable. A literal is what MySQL makes of it: adjacent strings joined
//     ('CHANGE MAS' 'TER TO ...', with an introducer or a comment between),
//     hex (X'..', 0x..) and bit (b'..', 0b..) literals decoded, and NUL bytes
//     also dropped, which is how ASCII spelled in UTF-16 or UTF-32 reads.
//     Inside a literal only a statement that STARTS with a replication verb
//     counts, so the text of an application's row ("remember to stop slave
//     first") is not refused.
//
// What it cannot see is SQL built in pieces at run time (CONCAT into a
// variable, then PREPARE FROM it, which RunsUnreadSQL reports) or inside a
// stored routine. The guard for those is the account the port forwards
// with: it must not hold REPLICATION_SLAVE_ADMIN or SUPER.
func Changes(text string) bool {
	if !mayHold(text) {
		return false
	}
	return changes(text, 0)
}

// RunsUnreadSQL reports whether text holds a PREPARE ... FROM whose
// statement is not a literal (FROM @variable; MariaDB also takes an
// expression) or a MariaDB EXECUTE IMMEDIATE of anything but a literal: the
// statement it would run is built at run time, and no screen of the text can
// read it. Literals are read through, so a PREPARE inside a PREPARE's
// literal counts too.
func RunsUnreadSQL(text string) bool {
	if !mayHide(text) && !hasWordFold(text, "prepare") && !hasWordFold(text, "immediate") {
		return false
	}
	return unread(text, 0)
}

// maxNesting bounds how deep literals inside literals are read (a PREPARE of
// a PREPARE...): past it, nothing more is learned.
const maxNesting = 3

func changes(text string, depth int) bool {
	return eachStatement(text, func(stmt []token) bool {
		if depth == 0 || firstWord(stmt) == "begin" {
			if changesOne(stmt) {
				return true
			}
		} else if startsChanging(stmt) {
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
	return eachStatement(text, func(stmt []token) bool {
		if unreadSource(stmt) {
			return true
		}
		// The literal of a PREPARE or an EXECUTE IMMEDIATE is run; one
		// elsewhere is only run through a PREPARE FROM a variable, which is
		// refused itself.
		if w := firstWord(stmt); depth < maxNesting && (w == "prepare" || w == "execute") {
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
// until f says true.
func eachStatement(text string, f func([]token) bool) bool {
	for _, r := range readings(text) {
		for _, dash := range []bool{false, true} {
			res := lex(text, lexOptions{escSingle: r[0], escDouble: r[1], execAsCode: true, dashHighCode: dash})
			for _, stmt := range splitStatements(res.toks) {
				if f(stmt) {
					return true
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
// it: a backslash escape inside a string ('ST\ART'), a hex or bit literal
// (X'..', 0x.., b'..', 0b..), a NUL byte (UTF-16 and UTF-32 text), or two
// quoted strings with only white space or comments between them, which
// MySQL joins into one. Allocation-free.
func mayHide(text string) bool {
	n := len(text)
	for i := 0; i < n; i++ {
		c := text[i]
		switch {
		case c == '\\' || c == 0:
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

// hasWordFold reports whether word appears anywhere in text, ignoring ASCII
// case.
func hasWordFold(text, word string) bool {
	for i := 0; i+len(word) <= len(text); i++ {
		if text[i]|0x20 == word[0] && hasFold(text, i, word) {
			return true
		}
	}
	return false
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

func firstWord(stmt []token) string {
	if len(stmt) > 0 && stmt[0].kind == tokWord {
		return stmt[0].val
	}
	return ""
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
	case "start", "stop":
		switch w(i + 1) {
		case "replica", "slave":
			return true
		case "all":
			switch w(i + 2) {
			case "slaves", "replicas":
				return true
			}
		}
	case "reset":
		switch w(i + 1) {
		case "replica", "slave":
			return true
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

// startsChanging: stmt itself is a changing replication statement.
func startsChanging(stmt []token) bool { return opensChanging(stmt, 0) }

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

// unreadSource: stmt is a PREPARE whose FROM is not one literal, or an
// EXECUTE IMMEDIATE whose statement is not one literal.
func unreadSource(stmt []token) bool {
	switch firstWord(stmt) {
	case "prepare":
		for i := 1; i < len(stmt); i++ {
			if stmt[i].kind == tokWord && stmt[i].val == "from" {
				return !onlyLiteral(stmt, i+1)
			}
		}
	case "execute":
		if len(stmt) > 1 && stmt[1].kind == tokWord && stmt[1].val == "immediate" {
			// EXECUTE IMMEDIATE '...' [USING ...]
			if len(stmt) <= 2 {
				return true
			}
			_, next, ok := literalAt(stmt, 2)
			if !ok {
				return true
			}
			return next < len(stmt) && !(stmt[next].kind == tokWord && stmt[next].val == "using")
		}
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
