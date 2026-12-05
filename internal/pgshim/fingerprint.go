package pgshim

import "strings"

// Fingerprint is a statement's shape for the port's status (#2770): every
// value blanked (strings, numbers and parameters each a ?), names and
// keywords kept, lowercased, one space between tokens. A part the screen
// does not read (a dollar-quoted body, a string with a prefix) ends the
// shape with "…", so no value reaches it; "" for a statement of nothing but
// blanks and comments.
//
// Only a read keeps its shape. Any other statement is refused or answered
// by the port, and its words may be a value written without quotes (ALTER
// ROLE r PASSWORD x, a connection string typed without its quotes,
// OPTIONS (password x)): it is its first word and "…" when that word is one
// the port names in a refusal (fwdNamed), "…" alone otherwise, since a first
// word the port does not know is whatever the client typed (#3324). A text
// of more than one statement is its first word and "…" too.
func Fingerprint(stmt string) string {
	toks, why := lexSQL(stmt)
	first := 0
	for first < len(toks) && toks[first].kind == rtOp && toks[first].text == "(" {
		first++
	}
	// More than one statement: only the first word, since a statement after
	// the first may be anything.
	several := false
	for i, t := range toks {
		if t.kind == rtOp && t.text == ";" && i+1 < len(toks) {
			several = true
			break
		}
	}
	if first < len(toks) && (several || !(toks[first].kind == rtWord && fwdReads[toks[first].text])) {
		if t := toks[first]; t.kind == rtWord && (fwdNamed[t.text] || fwdReads[t.text]) {
			return t.text + " …"
		}
		return "…"
	}
	var b strings.Builder
	// prevWord is the previous token when it is a word: a function's
	// parenthesis is written against its name, count(*).
	prev, prevWord := "", ""
	for _, t := range toks {
		var text string
		switch t.kind {
		case rtString, rtNumber, rtParam:
			text = "?"
		case rtQuoted:
			text = `"` + strings.ReplaceAll(t.text, `"`, `""`) + `"`
		default:
			text = t.text
		}
		call := text == "(" && t.kind == rtOp && prevWord != "" && !parenWords[prevWord]
		if b.Len() > 0 && !noSpaceBetween(prev, text) && !call {
			b.WriteByte(' ')
		}
		b.WriteString(text)
		prev, prevWord = text, ""
		if t.kind == rtWord {
			prevWord = t.text
		}
	}
	if why != "" {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString("…")
	}
	return b.String()
}

// noSpaceBetween: no blank goes after an opening bracket or a dot, nor
// before a closing one, a comma, a dot or a semicolon.
func noSpaceBetween(prev, next string) bool {
	switch prev {
	case "(", "[", ".", "::":
		return true
	}
	switch next {
	case ")", "]", ",", ".", ";", "::", "[":
		return true
	}
	return false
}
