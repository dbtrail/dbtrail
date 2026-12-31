package shim

import (
	"regexp"
	"strings"
)

// Statements a client library sends on its own on a connection the copies
// answer alone (a group of servers, or <server>@copy). SQLAlchemy sends
// ROLLBACK as it connects, so a refusal there meant it could not connect at
// all (#3957).

// txControlRE is BEGIN, START TRANSACTION, COMMIT or ROLLBACK, whole. On a
// connection that only reads the copy they have nothing to do. ROLLBACK TO
// SAVEPOINT and COMMIT RELEASE are not among them: one names a savepoint
// that was never made, and the other asks for the connection to be closed.
var txControlRE = regexp.MustCompile(`(?is)^\s*(?:/\*[^!+].*?\*/\s*)*(?:` +
	`begin(?:\s+work)?` +
	`|start\s+transaction(?:\s+(?:with\s+consistent\s+snapshot|read\s+only|read\s+write)(?:\s*,\s*(?:with\s+consistent\s+snapshot|read\s+only|read\s+write))*)?` +
	`|(?:commit|rollback)(?:\s+work)?(?:\s+and\s+no\s+chain)?(?:\s+no\s+release)?` +
	`)\s*;?\s*$`)

// showFullTablesRE is SHOW FULL TABLES [FROM db], which SQLAlchemy lists a
// database's tables with.
var showFullTablesRE = regexp.MustCompile("(?is)^\\s*show\\s+full\\s+tables(?:\\s+(?:from|in)\\s+(`[^`]+`|[^\\s;`]+))?\\s*;?\\s*$")

// showFullTablesSQL is SHOW FULL TABLES for the copy: its own SHOW TABLES,
// so it lists the same and refuses a database that is not there. The copy's
// tables are views over its files, but they are the source's tables and are
// listed as such; the events view, which no source has, is a view.
func showFullTablesSQL(schema string) string {
	kind := "BASE TABLE"
	if strings.EqualFold(schema, "main") {
		kind = "VIEW"
	}
	return `SELECT name AS ` + quoteDuckIdent("Tables_in_"+schema) + `, '` + kind + `' AS "Table_type" FROM (SHOW TABLES FROM ` + quoteDuckIdent(schema) + `)`
}
