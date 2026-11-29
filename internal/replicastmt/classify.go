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
//   - the text a PREPARE ... FROM '...', EXECUTE IMMEDIATE '...' or a SET of
//     a variable carries, which a later EXECUTE runs.
//
// What it cannot see is SQL built in pieces at run time (CONCAT into a
// variable, then PREPARE FROM it) or inside a stored routine: the grants of
// the account the port forwards with are the guard for those.
func Changes(text string) bool {
	if !mayHold(text) {
		return false
	}
	return changes(text, 0)
}

// mayHold is the port's fast path: every statement runs through Changes, and
// almost none holds a replication word. A text can only hold one if one of
// the four verbs is in it as written, or if it holds what can spell one
// without writing it: a backslash escape inside a string ('ST\ART') or a hex
// literal (X'5354...', 0x5354...). Allocation-free.
func mayHold(text string) bool {
	for i := 0; i < len(text); i++ {
		switch c := text[i] | 0x20; {
		case text[i] == '\\':
			return true
		case c == 'x' && i+1 < len(text) && text[i+1] == '\'':
			return true
		case text[i] == '0' && i+1 < len(text) && text[i+1]|0x20 == 'x':
			return true
		case c == 's' && (hasFold(text, i, "start") || hasFold(text, i, "stop")):
			return true
		case c == 'r' && hasFold(text, i, "reset"):
			return true
		case c == 'c' && hasFold(text, i, "change"):
			return true
		}
	}
	return false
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

// maxNesting bounds how deep strings inside strings are read (a PREPARE of a
// PREPARE...): past it, nothing more is learned.
const maxNesting = 3

func changes(text string, depth int) bool {
	for _, r := range readings(text) {
		for _, dash := range []bool{false, true} {
			res := lex(text, lexOptions{escSingle: r[0], escDouble: r[1], execAsCode: true, dashHighCode: dash})
			for _, stmt := range splitStatements(res.toks) {
				if changesOne(stmt) {
					return true
				}
				if depth < maxNesting && carriesSQL(stmt) {
					for _, s := range literals(stmt) {
						if changes(s, depth+1) {
							return true
						}
					}
				}
			}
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

// changesOne looks for the opening words of a changing replication statement
// anywhere in one statement: two adjacent words, a third for START/STOP ALL.
func changesOne(stmt []token) bool {
	w := func(i int) string {
		if i < len(stmt) && stmt[i].kind == tokWord {
			return stmt[i].val
		}
		return ""
	}
	for i := range stmt {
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
	}
	return false
}

// carriesSQL: a statement whose string literals may be run as SQL later
// (PREPARE s FROM '...', MariaDB's EXECUTE IMMEDIATE '...', SET @v = '...').
func carriesSQL(stmt []token) bool {
	if len(stmt) == 0 || stmt[0].kind != tokWord {
		return false
	}
	switch stmt[0].val {
	case "prepare", "execute", "set", "select":
		// SELECT ... INTO @v carries text into a variable the same way.
		if stmt[0].val == "select" {
			for _, t := range stmt {
				if t.kind == tokWord && t.val == "into" {
					return true
				}
			}
			return false
		}
		return true
	}
	return false
}

// literals are the texts a statement's literals stand for: its strings, and
// its hex literals decoded (X'...' and 0x...), which MySQL takes as strings.
func literals(stmt []token) []string {
	var out []string
	for i, t := range stmt {
		switch {
		case t.kind == tokString:
			if i > 0 && stmt[i-1].kind == tokWord && stmt[i-1].val == "x" {
				if b, ok := decodeHex(t.val); ok {
					out = append(out, b)
					continue
				}
			}
			out = append(out, t.val)
		case t.kind == tokWord && strings.HasPrefix(t.val, "0x"):
			if b, ok := decodeHex(t.val[2:]); ok {
				out = append(out, b)
			}
		}
	}
	return out
}

func decodeHex(s string) (string, bool) {
	b, err := hex.DecodeString(s)
	if err != nil {
		return "", false
	}
	return string(b), true
}

// Show reports whether text is one SHOW ... STATUS statement of a replica
// (SHOW REPLICA STATUS, SHOW SLAVE STATUS, MariaDB's SHOW SLAVE 'name'
// STATUS and SHOW ALL SLAVES STATUS), read the plain way.
func Show(text string) bool {
	st, err := Parse(text)
	return err == nil && st.Verb == VerbShow
}
