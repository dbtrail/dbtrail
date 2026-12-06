package pgshim

import "fmt"

// aliasInCallOrder names a name of the select list written as a whole key of
// an ORDER BY inside parentheses that open no subquery: a window's (OVER
// (ORDER BY x)), an aggregate's (string_agg(v, ',' ORDER BY x)), WITHIN GROUP
// (ORDER BY x). PostgreSQL reads a name there as a column only, and refuses
// one only the select list gives (42703), where the copy answers. Inside an
// expression of any ORDER BY it is aliasInOrderKey's; the ORDER BY of a
// subquery may sort by its own list's names, and is not read here.
func aliasInCallOrder(toks []rtToken, names map[string]bool) string {
	if len(names) == 0 {
		return ""
	}
	word := func(i int, w string) bool {
		return i >= 0 && i < len(toks) && toks[i].kind == rtWord && toks[i].text == w
	}
	// What the keys of all the ORDER BYs may cost in all is bounded.
	budget := 4*len(toks) + 1<<16
	var opens []int
	for i := range toks {
		switch {
		case isOpTok(toks, i, "("):
			opens = append(opens, i)
		case isOpTok(toks, i, ")"):
			if n := len(opens); n > 0 {
				opens = opens[:n-1]
			}
		}
		if !word(i, "order") || !word(i+1, "by") || len(opens) == 0 {
			continue
		}
		if o := opens[len(opens)-1]; word(o+1, "select") || word(o+1, "with") || isOpTok(toks, o+1, "(") {
			continue
		}
		start, depth := i+2, 0
		for j := i + 2; ; j++ {
			if budget--; budget < 0 {
				return "an ORDER BY the port does not read whole, in a statement with aliases"
			}
			// A frame (ROWS ...) after a key makes it more than one token,
			// an expression to aliasInOrderKey, which reads it.
			end := j >= len(toks) || depth == 0 && (isOpTok(toks, j, ")") || isOpTok(toks, j, ";"))
			if end || depth == 0 && isOpTok(toks, j, ",") {
				if key := bareOrderKey(toks[start:j]); len(key) == 1 && (key[0].kind == rtWord || key[0].kind == rtQuoted) && names[key[0].text] {
					return fmt.Sprintf("the name %s, given in the select list, used as a key of an ORDER BY inside a window or a call", key[0].text)
				}
				start = j + 1
				if end {
					break
				}
				continue
			}
			if isOpTok(toks, j, "(") || isOpTok(toks, j, "[") {
				depth++
			} else if isOpTok(toks, j, ")") || isOpTok(toks, j, "]") {
				depth--
			}
		}
	}
	return ""
}
