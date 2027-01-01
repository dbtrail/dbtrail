package shim

import (
	"strings"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// aliasesWithAS writes AS before every alias of a select list that the
// statement gives without it (#3973): SELECT SUM(x) value FROM t becomes
// SELECT SUM(x) AS value FROM t. MySQL takes as a bare alias any word it does
// not reserve; the copy takes none of its own keywords there, 343 words that
// MySQL 8.4 accepts (value, name, type, year, month), and reads every one of
// them after AS. The two spellings mean the same on
// both sides.
//
// It is for a statement the copy already refused as a syntax error
// (sqlsandbox.IsSyntaxError), and only there: one the copy reads is run as
// written, whatever this reading would make of it. So no list of the copy's
// keywords is kept, and a word this takes for an alias by mistake costs a
// second refusal, never an answer.
//
// stmt is returned as it is when nothing is to be written, or when lexMySQL
// does not read the statement with certainty. Every select list is looked at:
// the statement's, a subquery's, a CTE's, each part of a UNION.
func aliasesWithAS(stmt string) string {
	toks, ok := lexMySQL(stmt)
	if !ok {
		return stmt
	}
	var at []int // where in stmt an AS goes, in order
	for _, i := range bareAliases(toks) {
		at = append(at, toks[i].start)
	}
	if len(at) == 0 {
		return stmt
	}
	var b strings.Builder
	from := 0
	for _, pos := range at {
		b.WriteString(stmt[from:pos])
		b.WriteString("AS ")
		from = pos
	}
	b.WriteString(stmt[from:])
	return b.String()
}

// openSelect is a select list being read: the parentheses it stands in, and
// its current item's tokens outside parentheses of its own.
type openSelect struct {
	depth int
	item  []int // indexes into the tokens; a group is its closing parenthesis
}

// bareAliases lists, in order, the tokens that are an alias of a select list
// written without AS.
func bareAliases(toks []myTok) []int {
	var found []int
	var open []openSelect // the lists being read, the innermost last
	depth := 0
	endItem := func() {
		s := &open[len(open)-1]
		if i, ok := bareAliasOf(toks, s.item); ok {
			found = append(found, i)
		}
		s.item = nil
	}
	for i, t := range toks {
		inList := len(open) > 0 && open[len(open)-1].depth == depth
		switch {
		case t.kind == tkOpen:
			depth++
			continue
		case t.kind == tkClose:
			if inList {
				endItem()
				open = open[:len(open)-1]
			}
			depth--
			inList = len(open) > 0 && open[len(open)-1].depth == depth
		case t.is("select") && (i == 0 || toks[i-1].kind != tkDot):
			if inList {
				// A second SELECT with no end of the list before it: not
				// a list this reads.
				open = open[:len(open)-1]
			}
			open = append(open, openSelect{depth: depth})
			continue
		case inList && t.kind == tkComma:
			endItem()
			continue
		case inList && (t.kind == tkSemi || t.kind == tkWord && toks[i-1].kind != tkDot && endsSelectList(t)):
			endItem()
			open = open[:len(open)-1]
			continue
		}
		if inList {
			s := &open[len(open)-1]
			s.item = append(s.item, i)
		}
	}
	for len(open) > 0 {
		// The statement ended inside its list: SELECT 1 value. An open
		// parenthesis never closed is the copy's to refuse.
		if open[len(open)-1].depth == depth {
			endItem()
		}
		open = open[:len(open)-1]
	}
	return found
}

// endsSelectList adds EXCEPT and INTERSECT to mysqlListEnds: where a server
// does not reserve them they could be an alias, and then the statement is
// left as the copy refused it.
func endsSelectList(t myTok) bool {
	return mysqlListEnds[strings.ToLower(t.text)] || t.is("except") || t.is("intersect")
}

// reservedInItem are the other words, besides mysqlOperatorWords, that MySQL
// reserves and that an operand follows inside an item: OVER w, CASE ... THEN
// a. None can be an alias, and the word after one is not an alias either.
var reservedInItem = map[string]bool{
	"as": true, "between": true, "over": true, "interval": true, "case": true, "when": true, "then": true, "else": true, "to": true,
}

// operatorOnCopy are words MySQL takes as an alias (SELECT x glob) and an
// operand follows on the copy or, for ESCAPE, on both.
var operatorOnCopy = map[string]bool{"escape": true, "ilike": true, "glob": true, "similar": true}

// reservedOnMySQL says w, in lower case, is a word of an item that MySQL
// never takes for a name.
func reservedOnMySQL(w string) bool {
	return mysqlLiteralWords[w] || mysqlOperatorWords[w] || reservedInItem[w]
}

// bareAliasOf says which token of an item, if any, is its alias written
// without AS: its last one, a word right after a whole operand, unless that
// word closes a CASE or is the unit of an INTERVAL.
func bareAliasOf(toks []myTok, item []int) (int, bool) {
	// SELECT DISTINCT value: an option of the SELECT is no operand.
	for len(item) > 0 && toks[item[0]].kind == tkWord && mysqlSelectOptions[strings.ToLower(toks[item[0]].text)] {
		item = item[1:]
	}
	n := len(item)
	if n < 2 {
		return 0, false
	}
	last, prev := toks[item[n-1]], toks[item[n-2]]
	if last.kind != tkWord || last.text[0] == '@' || !endsOperand(prev) || reservedOnMySQL(strings.ToLower(last.text)) {
		return 0, false
	}
	cases, unit := 0, false
	for k, i := range item {
		t := toks[i]
		if t.kind != tkWord || k > 0 && toks[item[k-1]].kind == tkDot {
			continue
		}
		switch {
		case t.is("case"):
			cases++
		case t.is("end") && cases > 0:
			cases--
			if k == n-1 {
				return 0, false
			}
		case t.is("interval"):
			unit = true
		case unit && endsOperand(toks[item[k-1]]):
			// The first word after an INTERVAL's amount is its unit. An
			// INTERVAL(n, 1, 2) day, MySQL's function, is read so too and
			// left as it is.
			if k == n-1 {
				return 0, false
			}
			unit = false
		}
	}
	return item[n-1], cases == 0
}

// endsOperand says a whole operand can end at t.
func endsOperand(t myTok) bool {
	switch t.kind {
	case tkClose, tkNumber, tkString, tkQuoted, tkParam:
		return true
	case tkWord:
		w := strings.ToLower(t.text)
		return !mysqlOperatorWords[w] && !reservedInItem[w] && !operatorOnCopy[w]
	}
	return false
}

// withAliasesAS is what to run again after the copy refused stmt with err, or
// "" when the refusal is the statement's answer.
func withAliasesAS(stmt string, err error) string {
	if !sqlsandbox.IsSyntaxError(err) || copyReadsOtherwise(stmt) {
		return ""
	}
	if text := aliasesWithAS(stmt); text != stmt {
		return text
	}
	return ""
}
