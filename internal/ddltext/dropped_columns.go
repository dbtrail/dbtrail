package ddltext

import (
	"strings"

	"github.com/dbtrail/dbtrail/internal/event"
)

// dropTargetsNotColumns are the words that, unquoted after DROP, name
// something that is not a column: an index, a key, a constraint, a
// partition, MariaDB's IF EXISTS, system versioning or an application period.
var dropTargetsNotColumns = map[string]bool{
	"IF": true, "INDEX": true, "KEY": true, "CONSTRAINT": true, "PRIMARY": true,
	"FOREIGN": true, "CHECK": true, "PARTITION": true, "PERIOD": true, "SYSTEM": true,
	"COLUMN": true, "TABLESPACE": true,
}

// DroppedColumns reads an ALTER TABLE that does nothing but drop columns
// (#3749), and returns the table it names and the columns it drops, spelled
// as written. It is AddedColumns' sibling and reads a statement the same way:
// ok is false for everything else and for anything it cannot account for,
// because the caller takes the answer as the whole of what the statement did.
// Not read, on purpose:
//
//   - any clause that is not DROP [COLUMN] name, except ALGORITHM and LOCK;
//   - DROP COLUMN IF EXISTS (MariaDB), which succeeds when the column is not
//     there, and anything after the name (RESTRICT, CASCADE);
//   - a column named twice;
//   - every text AddedColumns does not read (see there).
func DroppedColumns(queryStr, defaultSchema string) (tbl event.DDLTable, cols []string, ok bool) {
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
		if !c.Keyword("DROP") {
			return none, nil, false
		}
		c.Keyword("COLUMN")
		c.Space()
		quoted := c.I < len(c.S) && (c.S[c.I] == '`' || c.S[c.I] == '"')
		name, ok := c.Ident()
		if !ok || !quoted && dropTargetsNotColumns[strings.ToUpper(name)] {
			return none, nil, false
		}
		if strings.TrimSpace(c.S[c.I:]) != "" {
			return none, nil, false
		}
		// MySQL compares column names without case.
		key := strings.ToLower(name)
		if seen[key] {
			return none, nil, false
		}
		seen[key] = true
		cols = append(cols, name)
	}
	if len(cols) == 0 {
		return none, nil, false
	}
	return tbl, cols, true
}
