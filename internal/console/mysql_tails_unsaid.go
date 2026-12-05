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

// onlyUnanchoredKeepTails says the only tables of read that keep a statement
// from its tails are ones whose snapshot does not record its binlog position
// (indexTailSource.snapshotUnanchored, #3215): with those set aside, the rest
// read their tails at one instant, or are on their way to it, or none is
// left. Such a snapshot is read as
// it was before #3215, with nothing said; a table without a tail for any other
// reason (a text key, capture not recording it, a tail stopped over its
// budget) still gets the warning. False for a keeper not over the index (a
// PostgreSQL source), and when no table of read is such a snapshot.
func (s *Server) onlyUnanchoredKeepTails(ctx context.Context, k *tailKeeper, tables, read []views.BaselineTable) bool {
	src, ok := k.src.(*indexTailSource)
	if !ok {
		return false
	}
	var rest []views.BaselineTable
	quiet := false
	for _, t := range read {
		if src.snapshotUnanchored(t) {
			quiet = true
			continue
		}
		rest = append(rest, t)
	}
	if !quiet {
		return false
	}
	if len(rest) == 0 {
		return true
	}
	// statementTailsFresh's own sorting of the rest, without its wait: tails
	// at one instant (ok), or one on its way ("not ready", a missing), keep
	// nothing from the statement but those snapshots; a table that cannot
	// have a tail, or tails at two instants, is ok false with no missing.
	_, _, _, ok, missing := s.statementTailsFresh(ctx, k, tables, rest, 0)
	return ok || missing != ""
}

// mysqlTailsUnsaidReason is mysqlTailsUnsaid, except while the index holds
// no captured change at all (a new install, before the first write capture
// records): then the snapshot holds everything there is, nothing could be
// laid over it, and the answer says nothing, as it did before #3215. holds
// reports whether the index holds a change; it is asked only when there is a
// warning to give. When it fails, or is nil, the warning stays: never less
// warning on a doubt.
func mysqlTailsUnsaidReason(ctx context.Context, holds func(context.Context) (bool, error), sess sqlsandbox.Session, tailsKnown bool, tailTables, readTables []views.BaselineTable, allTailed bool, statement string) string {
	unsaid := mysqlTailsUnsaid(ctx, sess, tailsKnown, tailTables, readTables, allTailed, statement)
	if unsaid == "" || holds == nil {
		return unsaid
	}
	if held, err := holds(ctx); err == nil && !held {
		return ""
	}
	return unsaid
}
