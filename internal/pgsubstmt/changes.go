// Package pgsubstmt reads PostgreSQL's CREATE, ALTER and DROP SUBSCRIPTION
// for DBTrail's PostgreSQL port: Changes says whether a text holds one,
// read conservatively, and Parse reads one statement whole.
//
// A connection string carries the source's password, so a port that is to
// refuse these statements has to know before anything else reads the text:
// before the text is routed, fingerprinted, logged, audited or sent on.
package pgsubstmt

// verbs are the words that, right before SUBSCRIPTION, make a statement
// that changes a subscription.
var verbs = map[string]bool{"create": true, "alter": true, "drop": true}

// maxNesting bounds how deep a value inside a value is read: a DO block's
// EXECUTE of a string that holds a string. Past it nothing more is learned.
const maxNesting = 3

// Changes reports whether text holds CREATE, ALTER or DROP SUBSCRIPTION,
// read conservatively: getting it wrong means refusing too much, never
// letting one through.
//
// The rule is simple on purpose. The two words one after the other, with
// only blanks and comments between them, anywhere in the text refuse it:
// in any statement of the message, after other words, written as quoted
// names (which PostgreSQL never reads as the statement), and inside any
// value that holds text, with its escapes read ('...', E'...', U&'...'
// with or without UESCAPE, N'...', $tag$...$tag$), and the value read again
// by the same rule (to maxNesting): PostgreSQL runs the text of a string
// in a DO block's EXECUTE. The text is read with standard_conforming_strings
// on and off: the port keeps it on, and the other reading costs little. A
// string, name or dollar quote that never closes is read to the end of the
// text.
//
// So the text of an application's value that holds the words ("remember to
// drop subscription x") is refused too, with an error that says why.
//
// Comments are never read: PostgreSQL never runs one. A bit string (B'...',
// X'...') holds no text. What no reading of the text can see is SQL built
// at run time (format() or || into an EXECUTE) or run inside a function:
// the port sends no DO block and no write to the source, and the account it
// sends reads with must not be a superuser nor hold pg_create_subscription.
func Changes(text string) bool {
	if !mayHold(text) {
		return false
	}
	return changes(text, 0)
}

// readings are the ways changes reads a text.
var readings = []lexOptions{{}, {backslashQuotes: true}}

func changes(text string, depth int) bool {
	for _, opt := range readings {
		toks := lex(text, opt).toks
		if pairIn(toks) {
			return true
		}
		if depth >= maxNesting {
			continue
		}
		for _, t := range toks {
			if (t.kind == kString || t.kind == kQuoted) && mayHold(t.text) && changes(t.text, depth+1) {
				return true
			}
		}
	}
	return false
}

// pairIn reports whether one of the verbs and SUBSCRIPTION follow each
// other among toks, as words or as quoted names.
func pairIn(toks []token) bool {
	for i := 0; i+1 < len(toks); i++ {
		a, b := toks[i], toks[i+1]
		if !wordLike(a) || !wordLike(b) {
			continue
		}
		if verbs[lowerASCII(a.text)] && lowerASCII(b.text) == "subscription" {
			return true
		}
	}
	return false
}

func wordLike(t token) bool { return t.kind == kWord || t.kind == kQuoted }

// mayHold is the fast path every statement on the port goes through, and
// almost none holds the words. Never stricter than the full read
// (TestMayHoldNeverStricter): a reading can only find SUBSCRIPTION where
// the text spells it, A to Z in either case, or where an escape writes it,
// which takes a backslash (E'...', U&'...', a plain string read with
// standard_conforming_strings off) or a UESCAPE clause naming another
// escape character, or where a string's pieces join ('...SUB'
// then a line end then 'SCRIPTION...'). Allocation-free.
//
// It reads the text once. A quote whose next piece was looked for and not
// found ends a stretch of blanks and comments; a quote inside that stretch
// (in a -- comment) cannot start a piece either, so it is not looked at
// again, or a line of '--'--'-- would cost its length squared.
func mayHold(text string) bool {
	noPiece := 0
	for i := 0; i < len(text); i++ {
		switch text[i] {
		case '\\':
			return true
		case '\'':
			if i < noPiece {
				continue
			}
			next, stop := nextPiece(text, i+1)
			if next >= 0 {
				return true
			}
			noPiece = stop
		case 's', 'S':
			if hasFold(text, i, "subscription") {
				return true
			}
		case 'u', 'U':
			if hasFold(text, i, "uescape") {
				return true
			}
		}
	}
	return false
}

// hasFold reports whether text holds word at i, A to Z in either case.
func hasFold(text string, i int, word string) bool {
	if len(text)-i < len(word) {
		return false
	}
	for k := 0; k < len(word); k++ {
		c := text[i+k]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != word[k] {
			return false
		}
	}
	return true
}
