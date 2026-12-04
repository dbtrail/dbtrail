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
	// start and end are the token's bytes in the text, [start, end), a
	// U&'...' string's UESCAPE clause included.
	start, end int
	// enc is how a string's text is still to be read when the scanner left
	// its escapes as written (scanner.decode off), and esc a U& string's
	// escape character.
	enc encoding
	esc byte
	// unclosed marks a string, quoted name or dollar quote that never
	// closes: text is the rest of the text after its opening.
	unclosed bool
	// badEscape marks a string or name whose escapes PostgreSQL refuses
	// (an invalid Unicode escape): text holds it as written.
	badEscape bool
}

// encoding is what is left to read in a string's text.
type encoding int

const (
	encNone    encoding = iota
	encEscapes          // backslash escapes: E'...', or '...' read with standard_conforming_strings off
	encUnicode          // U&'...' escapes, with token.esc
)

// decodeText reads what enc leaves to read in text; ok is false when
// PostgreSQL refuses the escapes, text then as written.
func decodeText(text string, enc encoding, esc byte) (string, bool) {
	switch enc {
	case encEscapes:
		return readEscapes(text)
	case encUnicode:
		return readUnicode(text, esc)
	}
	return text, true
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
	doubled := false
	j := i + 1
	for ; j < len(q); j++ {
		c := q[j]
		if escapes && c == '\\' && j+1 < len(q) {
			j++
			continue
		}
		if c != quote {
			continue
		}
		if j+1 < len(q) && q[j+1] == quote {
			doubled = true
			j++
			continue
		}
		break
	}
	if j >= len(q) {
		body, end = q[min(i+1, len(q)):], len(q)
	} else {
		body, end, ok = q[i+1:j], j+1, true
	}
	if doubled {
		body = undouble(body, quote, escapes)
	}
	return body, end, ok
}

// undouble is a quoted text's content with each doubled quote read as one;
// with escapes a backslash takes the next byte along, as written.
func undouble(s string, quote byte, escapes bool) string {
	var b strings.Builder
	b.Grow(len(s))
	for j := 0; j < len(s); j++ {
		c := s[j]
		if escapes && c == '\\' && j+1 < len(s) {
			b.WriteByte(c)
			b.WriteByte(s[j+1])
			j++
			continue
		}
		b.WriteByte(c)
		if c == quote && j+1 < len(s) && s[j+1] == quote {
			j++
		}
	}
	return b.String()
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
	b.Grow(len(s))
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
	b.Grow(len(s))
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
	if !hasFold(q, k, "uescape") || k+7 < len(q) && isIdentByte(q[k+7]) {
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

// scanner reads a text one token at a time, comments and blanks dropped,
// holding nothing but where it is: a caller that keeps no token costs no
// memory for the text's length.
type scanner struct {
	q   string
	i   int
	opt lexOptions
	// decode reads each string's escapes and folds words to lower case.
	// Off, a word is as written and a string's text keeps its escapes
	// (token.enc says which), so a caller reads only the strings it needs.
	decode bool
	// openComment is where a /* comment that never closes starts, -1 when
	// none does (yet).
	openComment int
}

func newScanner(q string, opt lexOptions, decode bool) *scanner {
	return &scanner{q: q, opt: opt, decode: decode, openComment: -1}
}

// str is the string token of a '...' string whose opening quote is at
// quote, start being where its prefix begins.
func (s *scanner) str(start, quote int, k kind, enc encoding) token {
	body, end, ok := stringPieces(s.q, quote, enc == encEscapes)
	t := token{kind: k, text: body, raw: s.q[start:end], start: start, end: end, unclosed: !ok, enc: enc}
	if s.decode && enc != encNone {
		var good bool
		t.text, good = decodeText(body, enc, 0)
		t.badEscape, t.enc = !good, encNone
	}
	s.i = end
	return t
}

// next is the next token; false at the end of the text.
func (s *scanner) next() (token, bool) {
	q, n := s.q, len(s.q)
	plain := encNone
	if s.opt.backslashQuotes {
		plain = encEscapes
	}
	for s.i < n {
		i := s.i
		c := q[i]
		switch {
		case isSpace(c):
			s.i++
		case c == '-' && i+1 < n && q[i+1] == '-':
			for s.i < n && q[s.i] != '\n' && q[s.i] != '\r' {
				s.i++
			}
		case c == '/' && i+1 < n && q[i+1] == '*':
			end, closed := blockCommentEnd(q, i+2)
			if !closed {
				s.openComment, s.i = i, n
				return token{}, false
			}
			s.i = end
		case c == '\'':
			return s.str(i, i, kString, plain), true
		case c == '"':
			body, end, ok := quotedBody(q, i, '"', false)
			s.i = end
			return token{kind: kQuoted, text: body, raw: q[i:end], start: i, end: end, unclosed: !ok}, true
		case c == '$':
			j := i + 1
			if j < n && q[j] >= '0' && q[j] <= '9' {
				for j < n && isIdentByte(q[j]) {
					j++
				}
				s.i = j
				return token{kind: kParam, text: q[i:j], raw: q[i:j], start: i, end: j}, true
			}
			if j < n && isIdentStart(q[j]) {
				for j < n && isIdentByte(q[j]) && q[j] != '$' {
					j++
				}
			}
			if j >= n || q[j] != '$' {
				s.i = i + 1
				return token{kind: kOp, text: "$", raw: "$", start: i, end: i + 1}, true
			}
			tag := q[i : j+1]
			k := strings.Index(q[j+1:], tag)
			if k < 0 {
				s.i = n
				return token{kind: kString, text: q[j+1:], raw: q[i:], start: i, end: n, unclosed: true}, true
			}
			end := j + 1 + k + len(tag)
			s.i = end
			return token{kind: kString, text: q[j+1 : j+1+k], raw: q[i:end], start: i, end: end}, true
		case c >= '0' && c <= '9' || c == '.' && i+1 < n && q[i+1] >= '0' && q[i+1] <= '9':
			j := i
			for j < n && (isIdentByte(q[j]) || q[j] == '.') && q[j] != '$' {
				j++
			}
			s.i = j
			return token{kind: kNumber, text: q[i:j], raw: q[i:j], start: i, end: j}, true
		case isIdentStart(c):
			// A letter right before a quote opens a literal of its own kind
			// only when it is the whole word: xe'..' is a name and a string.
			if i+1 < n && q[i+1] == '\'' {
				switch c | 0x20 {
				case 'e':
					return s.str(i, i+1, kString, encEscapes), true
				case 'n':
					return s.str(i, i+1, kString, plain), true
				case 'b', 'x':
					return s.str(i, i+1, kBits, encNone), true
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
				t := token{kind: kString, text: body, raw: q[i:end], start: i, end: after, unclosed: !ok, enc: encUnicode, esc: esc}
				if quote == '"' {
					t.kind = kQuoted
				}
				// A name is always read: it is compared whole.
				if s.decode || quote == '"' {
					var good bool
					t.text, good = readUnicode(body, esc)
					t.badEscape, t.enc = !good, encNone
				}
				s.i = after
				return t, true
			}
			j := i
			for j < n && isIdentByte(q[j]) {
				j++
			}
			s.i = j
			t := token{kind: kWord, text: q[i:j], raw: q[i:j], start: i, end: j}
			if s.decode {
				t.text = lowerASCII(t.text)
			}
			return t, true
		default:
			_, size := utf8.DecodeRuneInString(q[i:])
			s.i = i + size
			return token{kind: kOp, text: q[i : i+size], raw: q[i : i+size], start: i, end: i + size}, true
		}
	}
	return token{}, false
}

// lex cuts text into tokens with their strings read and their words in
// lower case: Parse's reading, for one statement.
func lex(q string, opt lexOptions) lexResult {
	sc := newScanner(q, opt, true)
	var res lexResult
	for {
		t, ok := sc.next()
		if !ok {
			break
		}
		res.toks = append(res.toks, t)
	}
	res.openComment = sc.openComment
	return res
}
