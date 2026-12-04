package console

import (
	"context"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// mysqlTailsUnsaid is why a statement of the MySQL port in fresh mode reads
// its tables without their recent changes when statementTailsFresh gave no
// reason for it (#3215), "" when it does not: a table that cannot have a
// tail now, or tails stopped at two instants after one passed its budget.
// The same reason pgTailsUnsaid gives the PostgreSQL port, for the same
// cases.
//
// Unlike statementTailsFresh's own reason, it never refuses the statement,
// under routing or not: such a table can stay without a tail until its next
// snapshot or for good (a text key), and every heavy statement over it would
// go to MySQL meanwhile. The copy answers from the snapshot, and the reason
// is the answer's warning (freshSnapshotNote).
//
// "" for a PostgreSQL statement (its port decides it, pgTailsUnsaid), for a
// statement whose tables could not be told from its text (tailsKnown false:
// that path is unchanged), and wherever pgTailsUnsaid gives "".
func mysqlTailsUnsaid(ctx context.Context, sess sqlsandbox.Session, tailsKnown bool, tailTables, readTables []views.BaselineTable, allTailed bool, statement string) string {
	if sess.PostgresRules || pgPortStatement(ctx) || !tailsKnown {
		return ""
	}
	return pgTailsUnsaid(true, tailTables, readTables, allTailed, statement)
}
