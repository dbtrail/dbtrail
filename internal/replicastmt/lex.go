// Package replicastmt reads the replication statements a MySQL client sends
// to DBTrail's MySQL port: CHANGE REPLICATION SOURCE TO / CHANGE MASTER TO,
// CHANGE REPLICATION FILTER, START and STOP REPLICA / SLAVE, RESET REPLICA /
// SLAVE and SHOW REPLICA / SLAVE STATUS, in MySQL's spelling and MariaDB's.
//
// Two entry points with different jobs:
//
//   - Changes reports whether a text the port received holds, anywhere a
//     server could run it, a replication statement that changes something.
//     It decides what the port refuses, so it errs to that side: every
//     statement of a multi-statement text, executable comments read as code,
//     every reading of a backslash, and the text a PREPARE, EXECUTE IMMEDIATE
//     or SET carries.
//   - Parse reads ONE statement into its parts (verb, channel, options with
//     typed values), the way MySQL's grammar does.
//
// Nothing here ever repeats a value of the statement in an error: a
// CHANGE carries the source's password, and an error message travels to the
// client and into logs. Errors name an option by its keyword, or by its
// position when the keyword itself is not one this package knows.
package replicastmt

import "strings"

// tokKind is what one token of a statement is.
type tokKind int

const (
	tokWord   tokKind = iota // keyword or bare name, lower-cased in val
	tokString                // '...' or "...", unescaped in val
	tokNumber                // digits, maybe with a fraction, raw in val
	tokQuoted                // `...` quoted name, its content in val
	tokPunct                 // one byte: , = ( ) ; . @ and the rest
)

type token struct {
	kind tokKind
	val  string
}

// lexState is how the text ended under one reading.
type lexState int

const (
	lexClosed lexState = iota
	// lexOpenString: a '...' or "..." never closed. Under this reading the
	// server sees a syntax error in the statement that holds it.
	lexOpenString
	// lexOpenOther: a /* comment or a `name` never closed.
	lexOpenOther
)

// lexOptions selects one reading of the text.
type lexOptions struct {
	// escSingle / escDouble: a backslash escapes inside '...' / "..."
	// (MySQL's default; off under NO_BACKSLASH_ESCAPES, which the port does
	// not know for the source).
	escSingle, escDouble bool
	// execAsCode: the content of an executable comment (/*! ... */,
	// MariaDB's /*M! ... */) is read as code, as a server whose version
	// passes its number runs it. Off, an executable comment sets sawExec
	// and is skipped like a comment.
	execAsCode bool
	// dashHighCode: `--` before a byte above 0x7f is NOT a comment. Under
	// latin1 the server reads 0xA0 as a space, so `--` opens a comment there;
	// under utf8mb4 it does not. Changes reads it both ways.
	dashHighCode bool
	// noStrings: a quote is only a punctuation mark and what it encloses is
	// read as code. The conservative reading of Changes: a replication
	// statement inside any quoted value is seen, however the quotes pair up.
	noStrings bool
}

type lexResult struct {
	toks    []token
	state   lexState
	sawExec bool
}

func isSpace(c byte) bool { return c <= ' ' || c == 0x7f || c == 0xa0 }

func isWordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$' || c >= 0x80
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// wordAt reports whether text[j] goes on a word. A lone 0xA0 (latin1's
// no-break space, which MySQL reads as white space) ends one; 0xA0 after a
// byte above 0x7f is the second byte of a UTF-8 letter (à is C3 A0).
func wordAt(text string, j int) bool {
	if text[j] == 0xa0 && (j == 0 || text[j-1] < 0x80) {
		return false
	}
	return isWordByte(text[j])
}

// lex splits text into tokens under one reading. It stops at the first
// construct that never closes and reports it in state; the tokens before it
// are kept, since a server running a multi-statement text has run the
// statements before the broken one.
func lex(text string, o lexOptions) lexResult {
	var r lexResult
	n := len(text)
	inExec := false
	for i := 0; i < n; {
		c := text[i]
		switch {
		case isSpace(c):
			i++
		case inExec && c == '*' && i+1 < n && text[i+1] == '/':
			// The end of an executable comment read as code.
			inExec = false
			i += 2
		case c == '/' && i+1 < n && text[i+1] == '*':
			body := i + 2
			exec := false
			switch {
			case body < n && text[body] == '!':
				exec, body = true, body+1
			case body+1 < n && (text[body] == 'M' || text[body] == 'm') && text[body+1] == '!':
				exec, body = true, body+2
			}
			if exec {
				r.sawExec = true
				if o.execAsCode {
					// The version number in front of the code is not code.
					for body < n && isDigit(text[body]) {
						body++
					}
					inExec = true
					i = body
					continue
				}
			}
			end := strings.Index(text[i+2:], "*/")
			if end < 0 {
				r.state = lexOpenOther
				return r
			}
			i += end + 4
		case c == '#', c == '-' && i+1 < n && text[i+1] == '-' && (i+2 >= n || isSpace(text[i+2]) && !(o.dashHighCode && text[i+2] >= 0x80)):
			nl := strings.IndexByte(text[i:], '\n')
			if nl < 0 {
				i = n
			} else {
				i += nl + 1
			}
		case (c == '\'' || c == '"') && !o.noStrings:
			esc := o.escSingle
			if c == '"' {
				esc = o.escDouble
			}
			val, next, ok := lexString(text, i, esc)
			if !ok {
				r.state = lexOpenString
				return r
			}
			r.toks = append(r.toks, token{tokString, val})
			i = next
		case c == '`':
			j := i + 1
			var b strings.Builder
			closed := false
			for j < n {
				if text[j] == '`' {
					if j+1 < n && text[j+1] == '`' {
						b.WriteByte('`')
						j += 2
						continue
					}
					closed = true
					break
				}
				b.WriteByte(text[j])
				j++
			}
			if !closed {
				r.state = lexOpenOther
				return r
			}
			r.toks = append(r.toks, token{tokQuoted, b.String()})
			i = j + 1
		case isDigit(c) || c == '.' && i+1 < n && isDigit(text[i+1]):
			j := i
			for j < n && isDigit(text[j]) {
				j++
			}
			if j < n && text[j] == '.' {
				j++
				for j < n && isDigit(text[j]) {
					j++
				}
			}
			if j < n && wordAt(text, j) {
				// 1e5, 0x0C, 3abc: not a plain number; one word, which no
				// replication grammar accepts where a number goes.
				for j < n && wordAt(text, j) {
					j++
				}
				r.toks = append(r.toks, token{tokWord, strings.ToLower(text[i:j])})
			} else {
				r.toks = append(r.toks, token{tokNumber, text[i:j]})
			}
			i = j
		case isWordByte(c):
			j := i
			for j < n && wordAt(text, j) {
				j++
			}
			r.toks = append(r.toks, token{tokWord, strings.ToLower(text[i:j])})
			i = j
		default:
			r.toks = append(r.toks, token{tokPunct, string(c)})
			i++
		}
	}
	return r
}

// lexString reads the quoted string that opens at text[i], returning its
// value (with MySQL's escapes and doubled quotes undone), where the text goes
// on, and false when it never closes.
func lexString(text string, i int, esc bool) (string, int, bool) {
	q := text[i]
	n := len(text)
	var b strings.Builder
	for j := i + 1; j < n; j++ {
		c := text[j]
		if esc && c == '\\' && j+1 < n {
			j++
			switch e := text[j]; e {
			case '0':
				b.WriteByte(0)
			case 'b':
				b.WriteByte('\b')
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			case 'Z':
				b.WriteByte(0x1a)
			case '%', '_':
				// MySQL keeps the backslash before these two.
				b.WriteByte('\\')
				b.WriteByte(e)
			default:
				b.WriteByte(e)
			}
			continue
		}
		if c == q {
			if j+1 < n && text[j+1] == q {
				b.WriteByte(q)
				j++
				continue
			}
			return b.String(), j + 1, true
		}
		b.WriteByte(c)
	}
	return "", n, false
}

// readings are the ways a text can be read: one when it holds no backslash,
// else the four the source's sql_mode can make of ' and " strings.
func readings(text string) [][2]bool {
	if strings.IndexByte(text, '\\') < 0 {
		return [][2]bool{{true, true}}
	}
	return [][2]bool{{true, true}, {true, false}, {false, true}, {false, false}}
}
