package pgsubstmt

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

// The lexer reads text as PostgreSQL's scanner does: -- and nested /* */
// comments, '...' strings ('' a quote inside, and a second piece one line
// further joined to the first), E'...' with backslash escapes, U&'...' and
// U&"..." with Unicode escapes and an optional UESCAPE, N'...', B'...' and
// X'...', $tag$...$tag$, "quoted names" and names folded to lower case from
// A to Z only.
//
// It never fails: what never closes (a string, a quoted name, a dollar
// quote) is a token holding the rest of the text, marked unclosed, so a
// caller that reads conservatively still sees what is in it.

type kind int

const (
	kWord   kind = iota // a name or keyword without quotes, A to Z in lower case
	kQuoted             // a "quoted name" or U&"..." name, its content
	kString             // any string that holds text: '...', E'...', U&'...', N'...', $$...$$
	kBits               // B'...' or X'...': no text in it
	kNumber
	kParam // $1
	kOp    // one character of punctuation or an operator
)

type token struct {
	kind kind
	// text: a word in lower case, a quoted name's or a string's content
	// with its escapes read, an operator as written.
	text string
	// raw is the token as written, for an error's "at or near".
	raw string
	// start is the token's first byte in the text.
	start int
	// unclosed marks a string, quoted name or dollar quote that never
	// closes: text is the rest of the text after its opening.
	unclosed bool
	// badEscape marks a string or name whose escapes PostgreSQL refuses
	// (an invalid Unicode escape): text holds it as written.
	badEscape bool
}

type lexOptions struct {
	// backslashQuotes reads a backslash in a plain '...' string as an
	// escape, as standard_conforming_strings off does.
	backslashQuotes bool
}

// lexResult is a text's tokens.
type lexResult struct {
	toks []token
	// openComment is where a /* comment that never closes starts, -1 when
	// none does.
	openComment int
}

func isIdentStart(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c >= 0x80
}

func isIdentByte(c byte) bool { return isIdentStart(c) || c >= '0' && c <= '9' || c == '$' }

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

// lowerASCII folds A to Z only, as PostgreSQL folds a name without quotes.
func lowerASCII(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			b := []byte(s)
			for k := i; k < len(b); k++ {
				if b[k] >= 'A' && b[k] <= 'Z' {
					b[k] += 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}

// blockCommentEnd returns the index just past the */ that closes the
// comment whose body starts at i, nested comments counted; closed is false
// when it never closes.
func blockCommentEnd(q string, i int) (end int, closed bool) {
	depth := 1
	for i < len(q) {
		switch {
		case q[i] == '/' && i+1 < len(q) && q[i+1] == '*':
			depth++
			i += 2
		case q[i] == '*' && i+1 < len(q) && q[i+1] == '/':
			depth--
			i += 2
			if depth == 0 {
				return i, true
			}
		default:
			i++
		}
	}
	return len(q), false
}

// quotedBody reads the quoted text whose opening quote is q[i]: a doubled
// quote is one quote of it, and with escapes a backslash takes the next
// byte along (left in the content for the caller to read). It returns the
// content and the index past the closing quote; ok is false when it never
// closes.
func quotedBody(q string, i int, quote byte, escapes bool) (body string, end int, ok bool) {
	var b strings.Builder
	for j := i + 1; j < len(q); j++ {
		c := q[j]
		if escapes && c == '\\' && j+1 < len(q) {
			b.WriteByte(c)
			b.WriteByte(q[j+1])
			j++
			continue
		}
		if c != quote {
			b.WriteByte(c)
			continue
		}
		if j+1 < len(q) && q[j+1] == quote {
			b.WriteByte(quote)
			j++
			continue
		}
		return b.String(), j + 1, true
	}
	return b.String(), len(q), false
}

// nextPiece returns where a string's next piece opens when only blanks and
// -- comments with a line end among them stand between it and the end of
// the piece before, as PostgreSQL joins them; -1 when no piece follows.
// stop is where the blanks and comments it read end.
func nextPiece(q string, end int) (next, stop int) {
	k, newline := end, false
	for k < len(q) {
		switch {
		case isSpace(q[k]):
			if q[k] == '\n' || q[k] == '\r' {
				newline = true
			}
			k++
		case q[k] == '-' && k+1 < len(q) && q[k+1] == '-':
			for k < len(q) && q[k] != '\n' && q[k] != '\r' {
				k++
			}
		default:
			if newline && q[k] == '\'' {
				return k, k
			}
			return -1, k
		}
	}
	return -1, k
}

// stringPieces reads a '...' string starting at q[i] and every piece joined
// to it; content is joined, escapes left for the caller.
func stringPieces(q string, i int, escapes bool) (body string, end int, ok bool) {
	body, end, ok = quotedBody(q, i, '\'', escapes)
	k, _ := nextPiece(q, end)
	if !ok || k < 0 {
		return body, end, ok
	}
	// Joined in one builder: thousands of pieces cost their length, not
	// its square.
	var b strings.Builder
	b.WriteString(body)
	for ok && k >= 0 {
		var more string
		more, end, ok = quotedBody(q, k, '\'', escapes)
		b.WriteString(more)
		if ok {
			k, _ = nextPiece(q, end)
		}
	}
	return b.String(), end, ok
}

// readEscapes reads E'...' escapes: \b \f \n \r \t, \ooo, \xhh, \uXXXX,
// \UXXXXXXXX, and any other character after a backslash as itself.
func readEscapes(s string) (string, bool) {
	if strings.IndexByte(s, '\\') < 0 {
		return s, true
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '\\' || i+1 >= len(s) {
			b.WriteByte(c)
			continue
		}
		i++
		switch c = s[i]; c {
		case 'b':
			b.WriteByte('\b')
		case 'f':
			b.WriteByte('\f')
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case 'x':
			j := i + 1
			for j < len(s) && j < i+3 && isHex(s[j]) {
				j++
			}
			if j == i+1 {
				b.WriteByte('x')
				continue
			}
			v, _ := strconv.ParseUint(s[i+1:j], 16, 8)
			b.WriteByte(byte(v))
			i = j - 1
		case 'u', 'U':
			n := 4
			if c == 'U' {
				n = 8
			}
			if i+n >= len(s) || !allHex(s[i+1:i+1+n], n) {
				return s, false
			}
			v, _ := strconv.ParseUint(s[i+1:i+1+n], 16, 32)
			if !validRune(v) {
				return s, false
			}
			b.WriteRune(rune(v))
			i += n
		default:
			if c >= '0' && c <= '7' {
				j := i
				for j < len(s) && j < i+3 && s[j] >= '0' && s[j] <= '7' {
					j++
				}
				v, _ := strconv.ParseUint(s[i:j], 8, 16)
				b.WriteByte(byte(v))
				i = j - 1
				continue
			}
			b.WriteByte(c)
		}
	}
	return b.String(), true
}

func isHex(c byte) bool { return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F' }

func allHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !isHex(s[i]) {
			return false
		}
	}
	return true
}

func validRune(v uint64) bool {
	return v != 0 && v <= utf8.MaxRune && (v < 0xD800 || v > 0xDFFF)
}

// readUnicode reads U&'...' escapes with escape character esc: esc then four
// hex digits, esc + then six, esc esc for esc itself.
func readUnicode(s string, esc byte) (string, bool) {
	if strings.IndexByte(s, esc) < 0 {
		return s, true
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != esc {
			b.WriteByte(c)
			continue
		}
		switch {
		case i+1 < len(s) && s[i+1] == esc:
			b.WriteByte(esc)
			i++
		case i+1 < len(s) && s[i+1] == '+' && i+8 <= len(s) && allHex(s[i+2:i+8], 6):
			v, _ := strconv.ParseUint(s[i+2:i+8], 16, 32)
			if !validRune(v) {
				return s, false
			}
			b.WriteRune(rune(v))
			i += 7
		case i+5 <= len(s) && allHex(s[i+1:i+5], 4):
			v, _ := strconv.ParseUint(s[i+1:i+5], 16, 32)
			if !validRune(v) {
				return s, false
			}
			b.WriteRune(rune(v))
			i += 4
		default:
			return s, false
		}
	}
	return b.String(), true
}

// uescape reads a UESCAPE 'c' after a U& token that ends at end: the escape
// character and where the clause ends; ok is false when none follows.
func uescape(q string, end int) (esc byte, after int, ok bool) {
	k := end
	for k < len(q) && isSpace(q[k]) {
		k++
	}
	if k+7 > len(q) || lowerASCII(q[k:k+7]) != "uescape" || k+7 < len(q) && isIdentByte(q[k+7]) {
		return 0, end, false
	}
	k += 7
	for k < len(q) && isSpace(q[k]) {
		k++
	}
	if k+3 <= len(q) && q[k] == '\'' && q[k+2] == '\'' {
		return q[k+1], k + 3, true
	}
	return 0, end, false
}

// lex cuts text into tokens, comments and blanks dropped.
func lex(q string, opt lexOptions) lexResult {
	res := lexResult{openComment: -1}
	add := func(t token) { res.toks = append(res.toks, t) }
	n := len(q)
	for i := 0; i < n; {
		c := q[i]
		switch {
		case isSpace(c):
			i++
		case c == '-' && i+1 < n && q[i+1] == '-':
			for i < n && q[i] != '\n' && q[i] != '\r' {
				i++
			}
		case c == '/' && i+1 < n && q[i+1] == '*':
			end, closed := blockCommentEnd(q, i+2)
			if !closed {
				res.openComment = i
				return res
			}
			i = end
		case c == '\'':
			body, end, ok := stringPieces(q, i, opt.backslashQuotes)
			t := token{kind: kString, start: i, raw: q[i:end], unclosed: !ok}
			if opt.backslashQuotes {
				body, ok = readEscapes(body)
				t.badEscape = !ok
			}
			t.text = body
			add(t)
			i = end
		case c == '"':
			body, end, ok := quotedBody(q, i, '"', false)
			add(token{kind: kQuoted, text: body, raw: q[i:end], start: i, unclosed: !ok})
			i = end
		case c == '$':
			j := i + 1
			if j < n && q[j] >= '0' && q[j] <= '9' {
				for j < n && isIdentByte(q[j]) {
					j++
				}
				add(token{kind: kParam, text: q[i:j], raw: q[i:j], start: i})
				i = j
				break
			}
			if j < n && isIdentStart(q[j]) {
				for j < n && isIdentByte(q[j]) && q[j] != '$' {
					j++
				}
			}
			if j >= n || q[j] != '$' {
				add(token{kind: kOp, text: "$", raw: "$", start: i})
				i++
				break
			}
			tag := q[i : j+1]
			k := strings.Index(q[j+1:], tag)
			if k < 0 {
				add(token{kind: kString, text: q[j+1:], raw: q[i:], start: i, unclosed: true})
				i = n
				break
			}
			end := j + 1 + k + len(tag)
			add(token{kind: kString, text: q[j+1 : j+1+k], raw: q[i:end], start: i})
			i = end
		case c >= '0' && c <= '9' || c == '.' && i+1 < n && q[i+1] >= '0' && q[i+1] <= '9':
			j := i
			for j < n && (isIdentByte(q[j]) || q[j] == '.') && q[j] != '$' {
				j++
			}
			add(token{kind: kNumber, text: q[i:j], raw: q[i:j], start: i})
			i = j
		case isIdentStart(c):
			// A letter right before a quote opens a literal of its own kind
			// only when it is the whole word: xe'..' is a name and a string.
			if i+1 < n && q[i+1] == '\'' {
				switch c | 0x20 {
				case 'e':
					body, end, ok := stringPieces(q, i+1, true)
					text, good := readEscapes(body)
					add(token{kind: kString, text: text, raw: q[i:end], start: i, unclosed: !ok, badEscape: !good})
					i = end
					continue
				case 'n':
					body, end, ok := stringPieces(q, i+1, opt.backslashQuotes)
					if opt.backslashQuotes {
						body, _ = readEscapes(body)
					}
					add(token{kind: kString, text: body, raw: q[i:end], start: i, unclosed: !ok})
					i = end
					continue
				case 'b', 'x':
					body, end, ok := stringPieces(q, i+1, false)
					add(token{kind: kBits, text: body, raw: q[i:end], start: i, unclosed: !ok})
					i = end
					continue
				}
			}
			if c|0x20 == 'u' && i+2 < n && q[i+1] == '&' && (q[i+2] == '\'' || q[i+2] == '"') {
				quote := q[i+2]
				var body string
				var end int
				var ok bool
				if quote == '\'' {
					body, end, ok = stringPieces(q, i+2, false)
				} else {
					body, end, ok = quotedBody(q, i+2, '"', false)
				}
				esc, after, has := uescape(q, end)
				if !has {
					esc, after = '\\', end
				}
				text, good := readUnicode(body, esc)
				k := kString
				if quote == '"' {
					k = kQuoted
				}
				add(token{kind: k, text: text, raw: q[i:end], start: i, unclosed: !ok, badEscape: !good})
				i = after
				continue
			}
			j := i
			for j < n && isIdentByte(q[j]) {
				j++
			}
			add(token{kind: kWord, text: lowerASCII(q[i:j]), raw: q[i:j], start: i})
			i = j
		default:
			_, size := utf8.DecodeRuneInString(q[i:])
			add(token{kind: kOp, text: q[i : i+size], raw: q[i : i+size], start: i})
			i += size
		}
	}
	return res
}
