package pgshim

import (
	"fmt"
	"strconv"
	"strings"
)

// The main ORDER BY of a trimmed char(n) on a connection with no source.
//
// There the copy's answer is the only one, and the copy sorts text by its
// bytes (B, a, ab) where PostgreSQL sorts by the database's collation (a,
// ab, B), so trimmedUse refuses ORDER BY code. A key of the main ORDER BY
// may sort by the column without naming it: a name the main select list
// gives an item that holds it (code AS x, code x, substr(code, 1, 2) AS x),
// or a position (ORDER BY 2), which a * may fill with it. Each is the
// column's sort, and is refused the same. A key this does not know for
// certain to be something else (a name no column and no item has, say the
// name PostgreSQL gives a call) is refused too.

// trimmedOrderHidden names such a key of the main ORDER BY, "" when none.
// depth is each token's depth of parentheses (trimmedUse's).
func trimmedOrderHidden(toks []rtToken, types map[string][]string, depth []int) string {
	word := func(i int, w string) bool {
		return i >= 0 && i < len(toks) && toks[i].kind == rtWord && toks[i].text == w
	}
	isName := func(t rtToken) bool { return t.kind == rtWord || t.kind == rtQuoted }
	// The main ORDER BY: at depth 0, after the main statement's lists.
	order := -1
	for i := range toks {
		if depth[i] == 0 && word(i, "order") && word(i+1, "by") {
			order = i + 2
		}
	}
	if order < 0 {
		return ""
	}
	// The main select list: the first SELECT at depth 0, to its FROM.
	sel := -1
	for i := range toks {
		if depth[i] == 0 && word(i, "select") {
			sel = i
			break
		}
	}
	var items [][2]int
	if sel >= 0 {
		start := sel + 1
		if word(start, "all") {
			start++
		} else if word(start, "distinct") {
			start++
			if word(start, "on") && isOpTok(toks, start+1, "(") {
				end := closingParen(toks, start+1)
				if end < 0 {
					return "a DISTINCT ON this port does not read, beside a char(n) column" + trimmedOrderOther
				}
				start = end + 1
			}
		}
		for j := start; ; j++ {
			if j >= len(toks) || depth[j] == 0 && (word(j, "from") || isOpTok(toks, j, ";") ||
				toks[j].kind == rtWord && (fromClauseEnd[toks[j].text] || toks[j].text == "union" || toks[j].text == "intersect" || toks[j].text == "except")) {
				items = append(items, [2]int{start, j})
				break
			}
			if depth[j] == depth[sel] && isOpTok(toks, j, ",") {
				items = append(items, [2]int{start, j})
				start = j + 1
			}
		}
	}
	// holds names what in an item may be a trimmed char(n): its first such
	// column, or a star.
	holds := func(it [2]int) string {
		for j := it[0]; j < it[1]; j++ {
			t := toks[j]
			if t.kind == rtOp && t.text == "*" && listStar(toks, j) {
				return "a *"
			}
			if isName(t) && !isOpTok(toks, j+1, ".") && trimmedName(types, strings.ToLower(t.text)) {
				return fmt.Sprintf("the char(n) column %q", strings.ToLower(t.text))
			}
		}
		return ""
	}
	// alias is the name an item gives its value: after AS, or right after
	// the value (code x); "" when it gives none.
	alias := func(it [2]int) (rtToken, bool) {
		n := it[1] - it[0]
		if n < 2 {
			return rtToken{}, false
		}
		last, prev := toks[it[1]-1], toks[it[1]-2]
		if !isName(last) {
			return rtToken{}, false
		}
		if prev.kind == rtWord && prev.text == "as" {
			return last, true
		}
		switch prev.kind {
		case rtWord:
			return last, !aliasStop[prev.text]
		case rtQuoted, rtNumber, rtString, rtTyped, rtParam:
			return last, true
		case rtOp:
			return last, prev.text == ")" || prev.text == "]"
		}
		return rtToken{}, false
	}
	// The keys, each [start, end), without ASC, DESC and NULLS FIRST|LAST.
	start := order
	for j := order; ; j++ {
		end := j >= len(toks) || depth[j] == 0 && (isOpTok(toks, j, ";") || toks[j].kind == rtWord &&
			(toks[j].text == "limit" || toks[j].text == "offset" || toks[j].text == "fetch" || toks[j].text == "for"))
		if !end && !(depth[j] == 0 && isOpTok(toks, j, ",")) {
			continue
		}
		key := toks[start:j]
		start = j + 1
		if n := len(key); n >= 3 && key[n-2].kind == rtWord && key[n-2].text == "nulls" && key[n-1].kind == rtWord && (key[n-1].text == "first" || key[n-1].text == "last") {
			key = key[:n-2]
		}
		if n := len(key); n >= 2 && key[n-1].kind == rtWord && (key[n-1].text == "asc" || key[n-1].text == "desc") {
			key = key[:n-1]
		}
		if why := trimmedOrderKey(key, items, holds, alias, types); why != "" {
			return why
		}
		if end {
			return ""
		}
	}
}

// trimmedOrderKey is trimmedOrderHidden for one key.
func trimmedOrderKey(key []rtToken, items [][2]int, holds func([2]int) string, alias func([2]int) (rtToken, bool), types map[string][]string) string {
	if len(key) != 1 {
		// An expression: PostgreSQL reads a name inside one as a column,
		// never as an item's name, and trimmedUse reads the columns.
		return ""
	}
	k := key[0]
	switch k.kind {
	case rtNumber:
		n, err := strconv.Atoi(k.text)
		if err != nil || n < 1 || n > len(items) {
			return "a position in ORDER BY (" + k.text + ") this port cannot match to an item of the select list, beside a char(n) column" + trimmedOrderOther
		}
		for i := 0; i < n; i++ {
			if what := holds(items[i]); what == "a *" {
				// A star before or at it: which column it is is not known.
				return "a position in ORDER BY (" + k.text + ") after a *, beside a char(n) column" + trimmedOrderOther
			}
		}
		if what := holds(items[n-1]); what != "" {
			return what + ", sorted by its position in the select list (" + k.text + ")" + trimmedOrderOther
		}
		return ""
	case rtWord, rtQuoted:
		clean := false
		for _, it := range items {
			a, ok := alias(it)
			if !ok || !strings.EqualFold(a.text, k.text) {
				continue
			}
			if what := holds(it); what != "" {
				return what + ", sorted by the name the select list gives it (" + strconv.Quote(k.text) + ")" + trimmedOrderOther
			}
			clean = true
		}
		if clean {
			return ""
		}
		if _, column := types[strings.ToLower(k.text)]; column {
			// A column's name: trimmedUse reads it as the column.
			return ""
		}
		return "a name in ORDER BY (" + strconv.Quote(k.text) + ") that is no column and no name of the select list this port reads, beside a char(n) column" + trimmedOrderOther
	}
	return ""
}

// trimmedOrderOther closes a veto of trimmedOrderHidden.
const trimmedOrderOther = ", in ORDER BY, on a connection whose only answer would be the copy's order of text"
