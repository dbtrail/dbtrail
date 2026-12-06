package pgshim

import (
	"strconv"
	"strings"
)

// The main ORDER BY of a trimmed char(n) on a connection with no source.
//
// There the copy's answer is the only one, and the copy sorts text by its
// bytes (B, a, ab) where PostgreSQL sorts by the database's collation (a,
// ab, B), so trimmedUse refuses ORDER BY code. A key of the main ORDER BY
// may sort by the column's text without naming it: the name the main select
// list gives an item whose value is that text (code AS x, code x,
// substr(code, 1, 2) AS x, or the name PostgreSQL gives such an item, code
// or substr), or its position (ORDER BY 2), which a * may fill with it. Each
// is the column's sort, and is refused the same. An item whose value is not
// the column's text (count(code), code IS NULL) sorts no text of it. A
// position this cannot place is refused.
//
// A name the list does not give is the name of a column of the FROM clause,
// and trimmedUse reads it as one: the column itself is refused, and so is a
// subquery or a WITH that gives it another name (AS, or a list of column
// names).

// trimmedColsKey, before a table's name, holds which of its columns, in
// order, is a char(n) the view trims (trimmedColumnOrder). No name a
// statement writes starts with it.
const trimmedColsKey = trimmedKey + relKey

// The marks under trimmedColsKey: neither is a type, a name or a mark of
// padded.go.
const (
	trimmedColMark = "\x00trimmed"
	otherColMark   = "\x00other"
)

// trimmedColumnOrder notes in the screen's types which columns of t, in
// order, are a char(n) the view trims, when the statement reads t. A name
// two schemas share gets nil: its order is not known.
func trimmedColumnOrder(out map[string][]string, t *CatalogTable, read func(*CatalogTable) bool) {
	if read != nil && !read(t) {
		return
	}
	key := trimmedColsKey + strings.ToLower(t.Name)
	if _, twice := out[key]; twice {
		out[key] = nil
		return
	}
	marks := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		marks[i] = otherColMark
		if sourceMark(c) == charNType && c.TrimmedOnCopy {
			marks[i] = trimmedColMark
		}
	}
	out[key] = marks
}

// trimmedOrder reads the main ORDER BY of one statement.
type trimmedOrder struct {
	toks  []rtToken
	types map[string][]string
	depth []int
	// items are the main select list's, from is its FROM (-1 when none).
	items []trimmedItem
	from  int
}

// trimmedItem is one item of a select list, the tokens [start, end).
type trimmedItem struct{ start, end int }

// trimmedOrderHidden names a key of the main ORDER BY that sorts by a
// trimmed char(n)'s text without naming it, "" when none. depth is each
// token's depth of parentheses (trimmedUse's).
func trimmedOrderHidden(toks []rtToken, types map[string][]string, depth []int) string {
	r := &trimmedOrder{toks: toks, types: types, depth: depth, from: -1}
	word := func(i int, w string) bool {
		return i >= 0 && i < len(toks) && toks[i].kind == rtWord && toks[i].text == w
	}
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
	if sel >= 0 {
		start := sel + 1
		for j := start; ; j++ {
			if j >= len(toks) || depth[j] == 0 && (word(j, "from") || isOpTok(toks, j, ";") ||
				toks[j].kind == rtWord && (fromClauseEnd[toks[j].text] || toks[j].text == "union" || toks[j].text == "intersect" || toks[j].text == "except")) {
				r.items = append(r.items, trimmedItem{start, j})
				if word(j, "from") {
					r.from = j
				}
				break
			}
			if depth[j] == 0 && isOpTok(toks, j, ",") {
				r.items = append(r.items, trimmedItem{start, j})
				start = j + 1
			}
		}
	}
	// Each key, without ASC, DESC, NULLS FIRST|LAST and the parentheses
	// around it (bareOrderKey): (x) and (2) sort as x and 2 do.
	start := order
	for j := order; ; j++ {
		end := j >= len(toks) || depth[j] == 0 && (isOpTok(toks, j, ";") || toks[j].kind == rtWord &&
			(toks[j].text == "limit" || toks[j].text == "offset" || toks[j].text == "fetch" || toks[j].text == "for"))
		if !end && !(depth[j] == 0 && isOpTok(toks, j, ",")) {
			continue
		}
		key := bareOrderKey(toks[start:j])
		start = j + 1
		if why := r.key(key); why != "" {
			return why
		}
		if end {
			return ""
		}
	}
}

// value is an item's value and the name it gives it: without a DISTINCT,
// ALL or DISTINCT ON (...) before it, and without [AS] name after it.
func (r *trimmedOrder) value(it trimmedItem) (v []rtToken, name string, named bool) {
	v = r.toks[it.start:it.end]
	if len(v) > 0 && v[0].kind == rtWord && (v[0].text == "distinct" || v[0].text == "all") {
		v = v[1:]
		if len(v) > 1 && v[0].kind == rtWord && v[0].text == "on" && isOpTok(v, 1, "(") {
			if end := closingParen(v, 1); end > 0 {
				v = v[end+1:]
			}
		}
	}
	if n := len(v); n >= 2 && (v[n-1].kind == rtWord || v[n-1].kind == rtQuoted) {
		prev := v[n-2]
		switch {
		case prev.kind == rtWord && prev.text == "as":
			return v[:n-2], v[n-1].text, true
		case prev.kind == rtWord && !aliasStop[prev.text],
			prev.kind == rtQuoted || prev.kind == rtNumber || prev.kind == rtString || prev.kind == rtTyped || prev.kind == rtParam,
			prev.kind == rtOp && (prev.text == ")" || prev.text == "]"):
			return v[:n-1], v[n-1].text, true
		}
	}
	return v, "", false
}

// textOf is the trimmed char(n) whose text a value is: the column alone,
// qualified or not, or a substr or substring of it; "" for any other
// value. trimmedUse refuses the column inside any other call.
func (r *trimmedOrder) textOf(v []rtToken) string {
	isName := func(t rtToken) bool { return t.kind == rtWord || t.kind == rtQuoted }
	switch {
	case len(v) == 1 && isName(v[0]),
		len(v) == 3 && isName(v[0]) && isOpTok(v, 1, ".") && isName(v[2]),
		len(v) == 5 && isName(v[0]) && isOpTok(v, 1, ".") && isName(v[2]) && isOpTok(v, 3, ".") && isName(v[4]):
		if n := strings.ToLower(v[len(v)-1].text); trimmedName(r.types, n) {
			return n
		}
	case len(v) >= 3 && v[0].kind == rtWord && (v[0].text == "substr" || v[0].text == "substring") &&
		isOpTok(v, 1, "(") && closingParen(v, 1) == len(v)-1:
		for _, t := range v[2 : len(v)-1] {
			if n := strings.ToLower(t.text); isName(t) && trimmedName(r.types, n) {
				return n
			}
		}
	}
	return ""
}

// implicitName is the name PostgreSQL gives an item of no name of its own:
// a column's, or a call's ("" for any other value).
func implicitName(v []rtToken) string {
	switch {
	case len(v) >= 1 && (v[len(v)-1].kind == rtWord || v[len(v)-1].kind == rtQuoted) && (len(v) == 1 || isOpTok(v, len(v)-2, ".")):
		return v[len(v)-1].text
	case len(v) >= 3 && v[0].kind == rtWord && isOpTok(v, 1, "(") && closingParen(v, 1) == len(v)-1:
		return v[0].text
	}
	return ""
}

// star reports whether a value is a * of the list: * or q.*.
func (r *trimmedOrder) star(it trimmedItem, v []rtToken) (int, bool) {
	at := -1
	switch {
	case len(v) == 1 && isOpTok(v, 0, "*"):
		at = it.end - 1
	case len(v) == 3 && isOpTok(v, 1, ".") && isOpTok(v, 2, "*"):
		at = it.end - 1
	default:
		return -1, false
	}
	return at, listStar(r.toks, at)
}

// starColumns is, for a * over one table of the catalog and nothing else in
// the FROM clause, whether each column it brings is a trimmed char(n); ok
// false when that is not known.
func (r *trimmedOrder) starColumns(v []rtToken) (cols []bool, ok bool) {
	toks := r.toks
	if r.from < 0 {
		return nil, false
	}
	j := r.from + 1
	if j >= len(toks) || toks[j].kind != rtWord {
		return nil, false
	}
	table := toks[j].text
	if isOpTok(toks, j+1, ".") {
		if j+2 >= len(toks) || toks[j+2].kind != rtWord {
			return nil, false
		}
		table = toks[j+2].text
		j += 2
	}
	name := table
	k := j + 1
	if k < len(toks) && toks[k].kind == rtWord && toks[k].text == "as" {
		k++
	}
	if k < len(toks) && toks[k].kind == rtWord && !aliasStop[toks[k].text] && !fromClauseEnd[toks[k].text] {
		name = toks[k].text
		k++
	}
	if k < len(toks) && !isOpTok(toks, k, ";") && !(toks[k].kind == rtWord && (fromClauseEnd[toks[k].text] ||
		toks[k].text == "union" || toks[k].text == "intersect" || toks[k].text == "except")) {
		return nil, false
	}
	if len(v) == 3 && strings.ToLower(v[0].text) != name {
		return nil, false
	}
	marks := r.types[trimmedColsKey+strings.ToLower(table)]
	if marks == nil {
		// Not a table of the catalog the statement reads, or a name two
		// schemas share.
		return nil, false
	}
	for _, m := range marks {
		cols = append(cols, m == trimmedColMark)
	}
	return cols, true
}

// key is trimmedOrderHidden for one key.
func (r *trimmedOrder) key(key []rtToken) string {
	if len(key) != 1 {
		// An expression: PostgreSQL reads a name inside one as a column,
		// never as an item's name, and trimmedUse reads the columns.
		return ""
	}
	k := key[0]
	switch k.kind {
	case rtNumber:
		return r.position(k.text)
	case rtWord, rtQuoted:
		if trimmedName(r.types, strings.ToLower(k.text)) {
			// The column's own name: trimmedUse refuses it as it always did.
			return ""
		}
		for _, it := range r.items {
			v, name, named := r.value(it)
			if !named {
				name = implicitName(v)
			}
			if name != k.text {
				continue
			}
			if col := r.textOf(v); col != "" {
				return "the char(n) column " + strconv.Quote(col) + ", sorted by the name " + strconv.Quote(k.text) + " its item has in the select list" + trimmedOrderOther
			}
		}
	}
	return ""
}

// position is key for a position, written as text.
func (r *trimmedOrder) position(text string) string {
	// Not a whole number (1.5), or 0: no column, placed below.
	n, _ := strconv.Atoi(text)
	var slots []string // the trimmed char(n) each column of the answer is the text of, "" for none
	for i, it := range r.items {
		if len(slots) >= n {
			break
		}
		v, _, _ := r.value(it)
		at, isStar := r.star(it, v)
		if !isStar {
			slots = append(slots, r.textOf(v))
			continue
		}
		if cols, ok := r.starColumns(v); ok {
			for _, trimmed := range cols {
				col := ""
				if trimmed {
					col = "a char(n) column of the *"
				}
				slots = append(slots, col)
			}
			continue
		}
		if !trimmedStarClean(r.toks, at, r.types, r.depth) {
			return "a position in ORDER BY (" + text + ") at or after a * that may bring a char(n) column" + trimmedOrderOther
		}
		// A * that brings none, of a number of columns not known: the
		// position is one of them or of an item after it.
		for _, rest := range r.items[i+1:] {
			if rv, _, _ := r.value(rest); r.textOf(rv) != "" {
				return "a position in ORDER BY (" + text + ") at or after a *, which may be the char(n) column " + strconv.Quote(r.textOf(rv)) + trimmedOrderOther
			}
		}
		return ""
	}
	if n < 1 || n > len(slots) {
		return "a position in ORDER BY (" + text + ") this port cannot match to a column of the answer, beside a char(n) column" + trimmedOrderOther
	}
	if col := slots[n-1]; col != "" {
		if !strings.HasPrefix(col, "a ") {
			col = "the char(n) column " + strconv.Quote(col)
		}
		return col + ", sorted by its position in the select list (" + text + ")" + trimmedOrderOther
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
		if (t.kind == rtWord || t.kind == rtQuoted) && trimmedName(types, strings.ToLower(t.text)) {
			return false
		}
	}
	return true
}

// trimmedOrderOther closes a veto of trimmedOrderHidden.
const trimmedOrderOther = ", in ORDER BY, on a connection whose only answer would be the copy's order of text"
