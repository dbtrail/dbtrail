package ddltext

import (
	"strings"

	"github.com/dbtrail/dbtrail/internal/event"
)

// RenamedColumn is one column an ALTER TABLE renames, both names spelled as
// written.
type RenamedColumn struct {
	From, To string
	// Definition is what CHANGE [COLUMN] old new definition wrote after the
	// new name, "" for RENAME COLUMN. Whether it is the definition the
	// column had is the caller's to prove.
	Definition string
}

// RenamedColumns reads an ALTER TABLE that does nothing but rename columns
// (#3749), and returns the table it names and the renames, in the
// statement's order. It is AddedColumns' sibling and reads a statement the
// same way: ok is false for everything else and for anything it cannot
// account for, because the caller takes the answer as the whole of what the
// statement did. Not read, on purpose:
//
//   - any clause that is not RENAME COLUMN old TO new or CHANGE [COLUMN]
//     old new definition, except ALGORITHM and LOCK. CHANGE writes the
//     column's definition again, which is returned with the rename: whether
//     that changed the column the text alone does not say. CHANGE COLUMN IF
//     EXISTS (MariaDB) is not read. RENAME [TO|AS] name and RENAME INDEX|KEY
//     rename something else;
//   - a name that the statement uses twice, on either side: MySQL reads
//     RENAME COLUMN a TO b, RENAME COLUMN b TO a as a swap, and what the
//     caller does with a row keyed by a name needs each name to have one
//     meaning. A rename to the same name in another case is refused with it;
//   - every text AddedColumns does not read (see there).
func RenamedColumns(queryStr, defaultSchema string) (tbl event.DDLTable, renames []RenamedColumn, ok bool) {
	return renamedColumns(queryStr, defaultSchema, false)
}

// ColumnRenames reads the columns an ALTER TABLE renames among whatever else
// it does (#3935): RenamedColumns without its first refusal, for a caller that
// only needs the names. ok is false for a statement it cannot read and for a
// name used twice; true with no renames for one that renames no column.
func ColumnRenames(queryStr, defaultSchema string) (tbl event.DDLTable, renames []RenamedColumn, ok bool) {
	return renamedColumns(queryStr, defaultSchema, true)
}

func renamedColumns(queryStr, defaultSchema string, among bool) (tbl event.DDLTable, renames []RenamedColumn, ok bool) {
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
		var from, to, definition string
		if c.Keyword("CHANGE") {
			c.Keyword("COLUMN")
			c.Space()
			quoted := c.I < len(c.S) && (c.S[c.I] == '`' || c.S[c.I] == '"')
			if from, ok = c.Ident(); !ok || !quoted && (strings.EqualFold(from, "IF") || strings.EqualFold(from, "COLUMN")) {
				return none, nil, false
			}
			// The same name, in any case, is no rename: ModifiedColumns
			// reads the one spelled the same.
			if to, ok = c.Ident(); ok && among && strings.EqualFold(from, to) {
				continue
			}
			if !ok || strings.EqualFold(from, to) {
				return none, nil, false
			}
			if !among && !addedColumnDefinition(c.S[c.I:]) {
				return none, nil, false
			}
			definition = strings.TrimSpace(c.S[c.I:])
		} else {
			if !c.Keyword("RENAME") || !c.Keyword("COLUMN") {
				if among {
					continue
				}
				return none, nil, false
			}
			if from, ok = c.Ident(); !ok || !c.Keyword("TO") {
				return none, nil, false
			}
			if to, ok = c.Ident(); !ok || strings.TrimSpace(c.S[c.I:]) != "" {
				return none, nil, false
			}
		}
		// MySQL compares column names without case.
		for _, name := range []string{from, to} {
			key := strings.ToLower(name)
			if seen[key] {
				return none, nil, false
			}
			seen[key] = true
		}
		renames = append(renames, RenamedColumn{From: from, To: to, Definition: definition})
	}
	if len(renames) == 0 && !among {
		return none, nil, false
	}
	return tbl, renames, true
}
