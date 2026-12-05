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
// gives an item that holds it (code AS x, code x, substr(code, 1, 2) AS x,
// or the name PostgreSQL gives substr(code, 1, 2) itself), or a position
// (ORDER BY 2), which a * may fill with it. Each is the column's sort, and is
// refused the same. A position this cannot place is refused too.
//
// A name the list does not give is the name of a column of the FROM clause,
// and trimmedUse reads it as one: the column itself is refused, and so is a
// subquery or a WITH that gives it another name.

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
	// DISTINCT, ALL and DISTINCT ON (...) stay in the first item: they hold
	// no column of the list's own, and give no name to it.
	sel := -1
	for i := range toks {
		if depth[i] == 0 && word(i, "select") {
			sel = i
			break
		}
	}
	var items []trimmedItem
	if sel >= 0 {
		start := sel + 1
		for j := start; ; j++ {
			if j >= len(toks) || depth[j] == 0 && (word(j, "from") || isOpTok(toks, j, ";") ||
				toks[j].kind == rtWord && (fromClauseEnd[toks[j].text] || toks[j].text == "union" || toks[j].text == "intersect" || toks[j].text == "except")) {
				items = append(items, trimmedItem{start, j})
				break
			}
			if depth[j] == 0 && isOpTok(toks, j, ",") {
				items = append(items, trimmedItem{start, j})
				start = j + 1
			}
		}
	}
	// holds names what in an item may be a trimmed char(n): its first such
	// column, or a * that may bring one. star says the item holds a *.
	holds := func(it trimmedItem) (what string, star bool) {
		for j := it.start; j < it.end; j++ {
			t := toks[j]
			if t.kind == rtOp && t.text == "*" && listStar(toks, j) {
				star = true
				if !trimmedStarClean(toks, j, types, depth) {
					return "a *", true
				}
				continue
			}
			if isName(t) && !isOpTok(toks, j+1, ".") && trimmedName(types, strings.ToLower(t.text)) {
				return fmt.Sprintf("the char(n) column %q", strings.ToLower(t.text)), star
			}
		}
		return "", star
	}
	// alias is the name an item gives its value: after AS, or right after
	// the value (code x); ok false when it gives none.
	alias := func(it trimmedItem) (string, bool) {
		if it.end-it.start < 2 {
			return "", false
		}
		last, prev := toks[it.end-1], toks[it.end-2]
		if !isName(last) {
			return "", false
		}
		switch prev.kind {
		case rtWord:
			return last.text, prev.text == "as" || !aliasStop[prev.text]
		case rtQuoted, rtNumber, rtString, rtTyped, rtParam:
			return last.text, true
		case rtOp:
			return last.text, prev.text == ")" || prev.text == "]"
		}
		return "", false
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
		if why := trimmedOrderKey(toks, key, items, holds, alias); why != "" {
			return why
		}
		if end {
			return ""
		}
	}
}

// trimmedItem is one item of a select list, the tokens [start, end).
type trimmedItem struct{ start, end int }

// trimmedOrderKey is trimmedOrderHidden for one key.
func trimmedOrderKey(toks, key []rtToken, items []trimmedItem, holds func(trimmedItem) (string, bool), alias func(trimmedItem) (string, bool)) string {
	if len(key) != 1 {
		// An expression: PostgreSQL reads a name inside one as a column,
		// never as an item's name, and trimmedUse reads the columns.
		return ""
	}
	k := key[0]
	switch k.kind {
	case rtNumber:
		n, err := strconv.Atoi(k.text)
		if err != nil || n < 1 {
			return "a position in ORDER BY (" + k.text + ") this port cannot match to an item of the select list, beside a char(n) column" + trimmedOrderOther
		}
		// Up to the first *, a position is its item. From there on how
		// many columns each * brings is not known: the position is one of
		// them or of an item after, and may be the column unless none of
		// them is.
		for i, it := range items {
			what, star := holds(it)
			if star {
				for _, rest := range items[i:] {
					if what, _ := holds(rest); what != "" {
						return "a position in ORDER BY (" + k.text + ") at or after a *, which may be " + what + trimmedOrderOther
					}
				}
				return ""
			}
			if i == n-1 {
				if what != "" {
					return what + ", sorted by its position in the select list (" + k.text + ")" + trimmedOrderOther
				}
				return ""
			}
		}
		return "a position in ORDER BY (" + k.text + ") this port cannot match to an item of the select list, beside a char(n) column" + trimmedOrderOther
	case rtWord, rtQuoted:
		for _, it := range items {
			what, _ := holds(it)
			if what == "" {
				continue
			}
			if a, ok := alias(it); ok {
				if a == k.text {
					return what + ", sorted by the name the select list gives it (" + strconv.Quote(k.text) + ")" + trimmedOrderOther
				}
				continue
			}
			// No name given: PostgreSQL names the item after a name in it
			// (code::text is code, substr(code, 1, 2) is substr).
			for j := it.start; j < it.end; j++ {
				if t := toks[j]; (t.kind == rtWord || t.kind == rtQuoted) && t.text == k.text && !isOpTok(toks, j+1, ".") {
					return what + ", sorted by the name PostgreSQL gives its item (" + strconv.Quote(k.text) + ")" + trimmedOrderOther
				}
			}
		}
	}
	return ""
}

// trimmedStarClean reports whether the * at j brings no trimmed char(n): its
// FROM holds only tables of the catalog that hold none (starMayBringUserType,
// read with the screen's types, which name a table that holds one), or is
// one subquery whose own list names none and has no * of its own.
func trimmedStarClean(toks []rtToken, j int, types map[string][]string, depth []int) bool {
	if !starMayBringUserType(toks, j, types) {
		return true
	}
	from := -1
	for k := j + 1; k < len(toks); k++ {
		if depth[k] == depth[j] && toks[k].kind == rtWord && toks[k].text == "from" {
			from = k
			break
		}
	}
	if from < 0 || !isOpTok(toks, from+1, "(") || from+2 >= len(toks) || toks[from+2].kind != rtWord || toks[from+2].text != "select" {
		return false
	}
	end := closingParen(toks, from+1)
	if end < 0 {
		return false
	}
	// Nothing in that FROM but the subquery and its name.
	k := end + 1
	if k < len(toks) && toks[k].kind == rtWord && toks[k].text == "as" {
		k++
	}
	if k < len(toks) && (toks[k].kind == rtQuoted || toks[k].kind == rtWord && !aliasStop[toks[k].text] && !fromClauseEnd[toks[k].text]) {
		k++
	}
	if k < len(toks) && !isOpTok(toks, k, ";") && !(toks[k].kind == rtWord && (fromClauseEnd[toks[k].text] ||
		toks[k].text == "union" || toks[k].text == "intersect" || toks[k].text == "except")) {
		return false
	}
	for m := from + 3; m < end; m++ {
		t := toks[m]
		if depth[m] == depth[from]+1 && t.kind == rtWord && t.text == "from" {
			break
		}
		if t.kind == rtOp && t.text == "*" && listStar(toks, m) {
			return false
		}
		if (t.kind == rtWord || t.kind == rtQuoted) && !isOpTok(toks, m+1, ".") && trimmedName(types, strings.ToLower(t.text)) {
			return false
		}
	}
	return true
}

// trimmedOrderOther closes a veto of trimmedOrderHidden.
const trimmedOrderOther = ", in ORDER BY, on a connection whose only answer would be the copy's order of text"
