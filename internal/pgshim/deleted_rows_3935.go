package pgshim

import (
	"strings"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// A statement that reads a table with the rows deleted since a moment
// (#3935):
//
//	SELECT count(*) FROM orders_since('2026-01-01')
//
// The table function is the copy's alone, over the rows its updates kept:
// PostgreSQL has none of that name. So the copy answers the statement or
// refuses it, whatever the source's plan would say, inside a transaction
// block too, and nothing of it is sent there: for this one statement the
// connection is one that sends nothing to a source (session.copyOnly).

// readsDeletedRows says stmt calls <table>_since( in a FROM clause, for a
// table of the copy. A function of the user's own whose name ends that way and
// begins with no table's is not one, and goes where it always went; so does
// every function when the copy's tables cannot be listed.
func (s *session) readsDeletedRows(stmt string) bool {
	if !strings.Contains(strings.ToLower(stmt), sqlsandbox.SinceSuffix) || !s.hasCopy() || s.bound.Catalog == nil {
		return false
	}
	toks, why := lexSQL(stmt)
	if why != "" {
		return false
	}
	var tables []CatalogTable
	for i, t := range toks {
		if t.kind != rtWord && t.kind != rtQuoted || !strings.HasSuffix(strings.ToLower(t.text), sqlsandbox.SinceSuffix) || !isOpTok(toks, i+1, "(") {
			continue
		}
		// What stands before the name and its schema: FROM, JOIN or a comma.
		at, schema := i-1, ""
		if isOpTok(toks, at, ".") && at > 0 {
			schema, at = toks[at-1].text, at-2
		}
		if at < 0 || !(isOpTok(toks, at, ",") || toks[at].kind == rtWord && (toks[at].text == "from" || toks[at].text == "join")) {
			continue
		}
		if tables == nil {
			v, perr := s.catalog()
			if perr != nil {
				return false
			}
			tables = v.tables
		}
		name := t.text[:len(t.text)-len(sqlsandbox.SinceSuffix)]
		for _, c := range tables {
			if strings.EqualFold(c.Name, name) && (schema == "" || strings.EqualFold(c.Schema, schema)) {
				return true
			}
		}
	}
	return false
}

// sinceAsTables is q with each <table>_since(...) of a FROM clause written as
// the table itself, whose columns the call returns: the text the screens and
// the lists of a statement's columns read. They know a function by none of its
// columns, and would refuse or mistrust the statement for the call.
func sinceAsTables(q string) string {
	if !strings.Contains(strings.ToLower(q), sqlsandbox.SinceSuffix) {
		return q
	}
	toks, spans, why := lexSQLSpans(q)
	if why != "" {
		return q
	}
	var b strings.Builder
	from := 0
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		if t.kind != rtWord && t.kind != rtQuoted || !strings.HasSuffix(strings.ToLower(t.text), sqlsandbox.SinceSuffix) || !isOpTok(toks, i+1, "(") {
			continue
		}
		end, depth := i+1, 0
		for ; end < len(toks); end++ {
			if isOpTok(toks, end, "(") {
				depth++
			} else if isOpTok(toks, end, ")") {
				if depth--; depth == 0 {
					break
				}
			}
		}
		if end == len(toks) {
			return q
		}
		b.WriteString(q[from:spans[i][0]])
		b.WriteString(quoteIdent(t.text[:len(t.text)-len(sqlsandbox.SinceSuffix)]))
		from, i = spans[end][1], end
	}
	b.WriteString(q[from:])
	return b.String()
}
