package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// A table refused for a change of its columns names the statements that made
// it (#3749): the ones capture recorded for the table between the backup and
// this update. The refusal said the columns differ and why the update could
// not apply the difference itself; which statement to look at was left to
// the reader.

const (
	// refusalStatementsMax is how many statements a refusal quotes.
	refusalStatementsMax = 3
	// refusalStatementBytes is how much of each it quotes.
	refusalStatementBytes = 300
)

// explainWindowStatements adds to a shape refusal the statements recorded
// for the table inside the window, oldest first. The refusal keeps its text
// and its ErrSchemaChanged tag. A window with none recorded, or an index
// that cannot be asked, adds nothing: the refusal stands on its own.
func explainWindowStatements(ctx context.Context, db *sql.DB, err error, schema, table string, w DDLWindow) error {
	if err == nil || db == nil {
		return err
	}
	rows, lerr := loadWindowDDLs(ctx, db, schema, table, w)
	if lerr != nil {
		return err
	}
	said := windowStatementsSaid(rows, w)
	if said == "" {
		return err
	}
	return fmt.Errorf("%w. Recorded for the table since the backup: %s", err, said)
}

// windowStatementsSaid is the statements of rows inside w for a message:
// each once (capture records a statement again when it reads it again), cut
// to refusalStatementBytes, the first refusalStatementsMax of them.
func windowStatementsSaid(rows []windowDDL, w DDLWindow) string {
	type key struct {
		file  string
		pos   uint64
		query string
	}
	seen := map[key]bool{}
	var parts []string
	more := 0
	for _, d := range rows {
		if w.place(d.destructiveDDL) == ddlOutside {
			continue
		}
		k := key{d.File, d.Pos, d.Query}
		if seen[k] {
			continue
		}
		seen[k] = true
		if len(parts) == refusalStatementsMax {
			more++
			continue
		}
		q := strings.Join(strings.Fields(d.Query), " ")
		if q == "" {
			q = d.Type
		}
		if len(q) > refusalStatementBytes {
			q = strings.ToValidUTF8(q[:refusalStatementBytes], "") + " ..."
		}
		parts = append(parts, fmt.Sprintf("`%s` at %s", q, d.at()))
	}
	if more > 0 {
		parts = append(parts, fmt.Sprintf("and %d more", more))
	}
	return strings.Join(parts, "; ")
}
