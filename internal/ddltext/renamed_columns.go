package ddltext

import (
	"strings"

	"github.com/dbtrail/dbtrail/internal/event"
)

// RenamedColumn is one column an ALTER TABLE renames, both names spelled as
// written.
type RenamedColumn struct {
	From, To string
}

// RenamedColumns reads an ALTER TABLE that does nothing but rename columns
// (#3749), and returns the table it names and the renames, in the
// statement's order. It is AddedColumns' sibling and reads a statement the
// same way: ok is false for everything else and for anything it cannot
// account for, because the caller takes the answer as the whole of what the
// statement did. Not read, on purpose:
//
//   - any clause that is not RENAME COLUMN old TO new, except ALGORITHM and
//     LOCK. CHANGE [COLUMN] old new definition renames too, and writes the
//     column's definition again: whether that changed it the text does not
//     say. RENAME [TO|AS] name and RENAME INDEX|KEY rename something else;
//   - a name that the statement uses twice, on either side: MySQL reads
//     RENAME COLUMN a TO b, RENAME COLUMN b TO a as a swap, and what the
//     caller does with a row keyed by a name needs each name to have one
//     meaning. A rename to the same name in another case is refused with it;
//   - every text AddedColumns does not read (see there).
func RenamedColumns(queryStr, defaultSchema string) (tbl event.DDLTable, renames []RenamedColumn, ok bool) {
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
		if !c.Keyword("RENAME") || !c.Keyword("COLUMN") {
			return none, nil, false
		}
		from, ok := c.Ident()
		if !ok || !c.Keyword("TO") {
			return none, nil, false
		}
		to, ok := c.Ident()
		if !ok || strings.TrimSpace(c.S[c.I:]) != "" {
			return none, nil, false
		}
		// MySQL compares column names without case.
		for _, name := range []string{from, to} {
			key := strings.ToLower(name)
			if seen[key] {
				return none, nil, false
			}
			seen[key] = true
		}
		renames = append(renames, RenamedColumn{From: from, To: to})
	}
	if len(renames) == 0 {
		return none, nil, false
	}
	return tbl, renames, true
}
