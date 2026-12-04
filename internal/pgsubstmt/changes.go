// Package pgsubstmt reads PostgreSQL's CREATE, ALTER and DROP SUBSCRIPTION
// for DBTrail's PostgreSQL port: Changes says whether a text holds one,
// read conservatively, and Parse reads one statement whole.
//
// A connection string carries the source's password, so a port that is to
// refuse these statements has to know before anything else reads the text:
// before the text is routed, fingerprinted, logged, audited or sent on.
package pgsubstmt

import "strings"

// verbs are the words that, right before SUBSCRIPTION, make a statement
// that changes a subscription (Parse's list; changes and mayHold spell
// them out to allocate nothing).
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
// by the same rule (to maxNesting, past which a value that may hold the
// words is refused unread): PostgreSQL runs the text of a string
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

// readings are the ways changes reads a text. The second differs from the
// first only where a backslash is, and is skipped in a text without one.
var readings = []lexOptions{{}, {backslashQuotes: true}}

// changes reads text one token at a time, keeping only whether the token
// before was a verb, and reads each string as it comes to it, so what it
// holds in memory does not grow with the number of tokens. Past
// maxNesting, a text that may hold the words (mayHold) is refused unread.
func changes(text string, depth int) bool {
	if depth > maxNesting {
		return mayHold(text)
	}
	for r, opt := range readings {
		if r > 0 && strings.IndexByte(text, '\\') < 0 {
			continue
		}
		sc := newScanner(text, opt, false)
		prevVerb := false
		for {
			t, ok := sc.next()
			if !ok {
				break
			}
			word := t.kind == kWord || t.kind == kQuoted
			if word && prevVerb && equalFold(t.text, "subscription") {
				return true
			}
			prevVerb = word && (equalFold(t.text, "create") || equalFold(t.text, "alter") || equalFold(t.text, "drop"))
			// A value is read only when what is written of it may spell the
			// words: its letters, an escape, or a second piece.
			if t.kind != kString && t.kind != kQuoted || !mayHold(text[t.start:t.end]) {
				continue
			}
			inner := t.text
			if t.enc != encNone {
				if read, good := decodeText(t.text, t.enc, t.esc); good {
					inner = read
				}
			}
			if changes(inner, depth+1) {
				return true
			}
		}
	}
	return false
}

// equalFold says whether s is word, A to Z in either case.
func equalFold(s, word string) bool { return len(s) == len(word) && hasFold(s, 0, word) }

// mayHold is the fast path every statement on the port goes through, and
// almost none holds the words. Never stricter than the full read
// (TestMayHoldNeverStricter): a reading can only find the pair where the
// text spells both words, A to Z in either case, or where an escape writes
// them, which takes a backslash (E'...', U&'...', a plain string read with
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
	sub, verb := false, false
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
			sub = sub || hasFold(text, i, "subscription")
		case 'u', 'U':
			if hasFold(text, i, "uescape") {
				return true
			}
		case 'c', 'C':
			verb = verb || hasFold(text, i, "create")
		case 'a', 'A':
			verb = verb || hasFold(text, i, "alter")
		case 'd', 'D':
			verb = verb || hasFold(text, i, "drop")
		}
	}
	return sub && verb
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
