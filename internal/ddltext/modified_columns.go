package ddltext

import (
	"strings"

	"github.com/dbtrail/dbtrail/internal/event"
)

// ModifiedColumns reads an ALTER TABLE that does nothing but MODIFY columns,
// or CHANGE them under the name they have (#3749), and returns the table it names and each column with the
// definition the statement gives it, in the statement's order. It is
// AddedColumnDefs' sibling and reads a statement the same way: ok is false
// for everything else and for anything it cannot account for, because the
// caller takes the answer as the whole of what the statement did. What a
// definition says (the type, NULL, a default) is the caller's to judge.
// Not read, on purpose:
//
//   - any clause that is not MODIFY [COLUMN] name definition or CHANGE
//     [COLUMN] name name definition, except ALGORITHM and LOCK. A CHANGE
//     that gives the column another name renames it as well;
//   - MODIFY COLUMN IF EXISTS and CHANGE COLUMN IF EXISTS (MariaDB), which
//     succeed when the column is not there;
//   - a definition AddedColumnDefs would not read for an added column (a
//     PRIMARY or KEY, a word a definition is not made of);
//   - a column named twice;
//   - every text AddedColumns does not read (see there).
func ModifiedColumns(queryStr, defaultSchema string) (tbl event.DDLTable, defs []AddedColumnDef, ok bool) {
	none := event.DDLTable{}
	tbl, clauses, ok := alterClauses(queryStr, defaultSchema)
	if !ok {
		return none, nil, false
	}
	seen := map[string]bool{}
	for _, clause := range clauses {
		c := Scanner{S: clause}
		if c.Keyword("ALGORITHM") || c.Keyword("LOCK") {
			if !ddlOptionValue(c.S[c.I:]) {
				return none, nil, false
			}
			continue
		}
		change := false
		if !c.Keyword("MODIFY") {
			if !c.Keyword("CHANGE") {
				return none, nil, false
			}
			change = true
		}
		c.Keyword("COLUMN")
		c.Space()
		quoted := c.I < len(c.S) && (c.S[c.I] == '`' || c.S[c.I] == '"')
		name, ok := c.Ident()
		if !ok || !quoted && (strings.EqualFold(name, "IF") || strings.EqualFold(name, "COLUMN")) {
			return none, nil, false
		}
		// CHANGE old new definition with the one name twice, spelled the
		// same, is MODIFY name definition. Another name, or the same one
		// in another case, renames the column.
		if change {
			if to, ok := c.Ident(); !ok || to != name {
				return none, nil, false
			}
		}
		if !addedColumnDefinition(c.S[c.I:]) {
			return none, nil, false
		}
		// MySQL compares column names without case.
		key := strings.ToLower(name)
		if seen[key] {
			return none, nil, false
		}
		seen[key] = true
		defs = append(defs, AddedColumnDef{Name: name, Definition: strings.TrimSpace(c.S[c.I:])})
	}
	if len(defs) == 0 {
		return none, nil, false
	}
	return tbl, defs, true
}
