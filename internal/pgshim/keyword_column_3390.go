package pgshim

// Words of PostgreSQL's syntax spelled like a column (#3390).
//
// The rule of user_types.go reads every name of a statement against the
// columns it covers. A word of the syntax is no name: with a bytea column
// called by, ORDER BY id does not use it, and neither does extract(year FROM
// d) a column called year. Taken for a use, each made an ordinary statement
// the source's, or refused it where there is no source.
//
// Told by where the word stands, never by the word alone: PostgreSQL takes
// most of these words for a column's name in other places (SELECT year FROM
// v, ORDER BY first). A word is the syntax's only where PostgreSQL's grammar
// reads nothing else there; anywhere this does not know, it stays a use, as
// before.

// keywordNotColumn reports whether the token at i stands where PostgreSQL
// reads no column: a word of its syntax, or a name given after AS. Never a
// word after a dot (v.order is a column), nor a quoted one in any place
// where a column may stand ("by" is the column).
func keywordNotColumn(toks []rtToken, i int) bool {
	if i < 0 || i >= len(toks) || isOpTok(toks, i-1, ".") {
		return false
	}
	word := func(j int, words ...string) bool {
		if j < 0 || j >= len(toks) || toks[j].kind != rtWord {
			return false
		}
		for _, w := range words {
			if toks[j].text == w {
				return true
			}
		}
		return false
	}
	if toks[i].kind != rtWord {
		// A name given with AS (id AS "by"; the copy's text quotes by there,
		// copywords.go): an alias, or a type in a CAST, never a column.
		return toks[i].kind == rtQuoted && word(i-1, "as")
	}
	switch toks[i].text {
	case "order", "group":
		// Reserved: a column of that name is written quoted or after a dot.
		return true
	case "by":
		// ORDER BY, GROUP BY, PARTITION BY. After a partition that opens no
		// window (SELECT partition by), by is a name given to that column, a
		// bare alias: still no column of the table.
		return word(i-1, "order", "group", "partition")
	case "partition":
		// Only where it opens a window: elsewhere, before by, it is a column
		// (SELECT 'a' < partition by FROM v compares it).
		return word(i+1, "by") && isOpTok(toks, i-1, "(")
	case "first", "next":
		if word(i-1, "fetch") {
			// FETCH FIRST n ROWS ONLY.
			return true
		}
	}
	if word(i-1, "as") {
		return true
	}
	// ASC, DESC, NULLS FIRST, NULLS LAST. PostgreSQL's scanner reads NULLS
	// before FIRST or LAST as a word of its own, never a name.
	if orderModifier(toks, i) {
		return true
	}
	// The field of extract(<field> FROM x), any word there.
	return isOpTok(toks, i-1, "(") && word(i-2, "extract") && word(i+1, "from")
}

// keywordsNotColumns are the positions of toks where keywordNotColumn holds,
// nil when none.
func keywordsNotColumns(toks []rtToken) map[int]bool {
	var out map[int]bool
	for i := range toks {
		if keywordNotColumn(toks, i) {
			if out == nil {
				out = map[int]bool{}
			}
			out[i] = true
		}
	}
	return out
}
