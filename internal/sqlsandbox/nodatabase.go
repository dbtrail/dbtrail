package sqlsandbox

import "strings"

// tableRefs is the base tables the parsed statement names, with the names a
// WITH in scope binds left out (walkRefs). Only the tables: the rest of
// collectRefs is not needed where this is asked.
func tableRefs(stmt any) []TableRef {
	var r Refs
	walkRefs(stmt, nil, &r)
	return r.Tables
}

// noDatabaseTable reports whether msg, the copy's error for a statement run
// with no database, is its catalog error for a table the statement wrote
// with no database of its own (#3514). Such a name is looked up in main,
// where the copy's tables are not; MySQL answers it with "No database
// selected". A name written with its database, or one the copy failed on
// for any other reason, is not this. Names compare without case, as the
// copy resolves them.
func noDatabaseTable(msg string, refs []TableRef) bool {
	lower := strings.ToLower(msg)
	if !strings.Contains(lower, "catalog error") {
		return false
	}
	for _, t := range refs {
		// DUAL is MySQL's word for no table at all, never a table to look
		// up in a database: the copy's error for it is not this one.
		if t.Catalog != "" || t.Schema != "" || t.Name == "" || strings.EqualFold(t.Name, "dual") {
			continue
		}
		if strings.Contains(lower, "table with name "+strings.ToLower(t.Name)+" does not exist") {
			return true
		}
	}
	return false
}
