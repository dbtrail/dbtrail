package console

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/views"
)

// The PostgreSQL port's refusals before running in fresh mode (#3086,
// #3116). A routed MySQL statement (sqlsandbox.Session.StrictStar) is refused
// in two cases, and MySQL answers it: a table it reads has no recent changes
// ready when fresh mode's wait ends, so the copy would answer from the
// snapshot alone; or the recent changes it would read are older than an
// earlier answer of the copy on the same connection (seenFloor), so a value
// the client was shown could go back. The PostgreSQL port marks a statement
// for each case it is refused in, apart (pgshim.RunOptions.NeedTails and
// NoOlderTails): a light statement whose source can answer it gets both, and
// a statement the source's plan found expensive stays on the copy, marked at
// most for the first. A marked statement is refused with the same error a
// routed MySQL one is: the port sends it to the source. Unmarked, the copy
// answers it with a note that says why, as it answers a MySQL connection
// that does not route.
//
// Only those two refusals. The rest of what StrictStar asks of a statement
// (MySQL's columns, its text and its dates) is MySQL's, and a PostgreSQL
// statement is not held to it.

type pgNeedTailsKey struct{}

// WithPGNeedTails marks ctx for a PostgreSQL statement not answered from the
// snapshot alone: in fresh mode SQLOnCopy.Run refuses it before it runs,
// with a *sqlsandbox.MayHaveChangedError, when the wait for its tables'
// recent changes ends without them.
func WithPGNeedTails(ctx context.Context) context.Context {
	return context.WithValue(ctx, pgNeedTailsKey{}, true)
}

// pgNeedTails reports whether ctx was marked by WithPGNeedTails.
func pgNeedTails(ctx context.Context) bool {
	v, _ := ctx.Value(pgNeedTailsKey{}).(bool)
	return v
}

// PGNeedsTails reports whether ctx was marked by WithPGNeedTails, for the
// host that marks it.
func PGNeedsTails(ctx context.Context) bool { return pgNeedTails(ctx) }

type pgNoOlderTailsKey struct{}

// WithPGNoOlderTails marks ctx for a PostgreSQL statement not answered with
// recent changes older than an earlier answer of the copy on the connection
// read (#3116): in fresh mode SQLOnCopy.Run refuses it before it runs, with
// a *sqlsandbox.MayHaveChangedError.
func WithPGNoOlderTails(ctx context.Context) context.Context {
	return context.WithValue(ctx, pgNoOlderTailsKey{}, true)
}

// pgNoOlderTails reports whether ctx was marked by WithPGNoOlderTails.
func pgNoOlderTails(ctx context.Context) bool {
	v, _ := ctx.Value(pgNoOlderTailsKey{}).(bool)
	return v
}

// PGNoOlderTails reports whether ctx was marked by WithPGNoOlderTails, for
// the host that marks it.
func PGNoOlderTails(ctx context.Context) bool { return pgNoOlderTails(ctx) }

type pgStartOnlyKey struct{}

// WithPGStartOnly marks ctx for a PostgreSQL statement that is not run: its
// tables' recent changes are started as its run would start them, every
// refusal before a run is given as for a run, and where the statement would
// run SQLOnCopy.Run returns sqlsandbox.ErrStartedOnly instead (#3923). A
// statement that reads no table of the copy, and one on a server that keeps
// no recent changes (fast mode), is run: nothing was started.
func WithPGStartOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, pgStartOnlyKey{}, true)
}

// pgStartOnly reports whether ctx was marked by WithPGStartOnly.
func pgStartOnly(ctx context.Context) bool {
	v, _ := ctx.Value(pgStartOnlyKey{}).(bool)
	return v
}

type pgPortStatementKey struct{}

// WithPGPortStatement marks ctx for a statement the PostgreSQL port answers a
// client with (not its catalog reads, not its probes): in fresh mode such a
// statement is never read without its tables' recent changes with nothing
// said (pgTailsUnsaid).
func WithPGPortStatement(ctx context.Context) context.Context {
	return context.WithValue(ctx, pgPortStatementKey{}, true)
}

// pgPortStatement reports whether ctx was marked by WithPGPortStatement.
func pgPortStatement(ctx context.Context) bool {
	v, _ := ctx.Value(pgPortStatementKey{}).(bool)
	return v
}

// PGPortStatement reports whether ctx was marked by WithPGPortStatement, for
// the host that marks it.
func PGPortStatement(ctx context.Context) bool { return pgPortStatement(ctx) }

// pgTailsUnsaid is why a PostgreSQL statement in fresh mode reads its tables
// without their recent changes when statementTailsFresh gave no reason for
// it (#3116), "" when it does not. Three ways led there with nothing said:
// a table that cannot have a tail now, tails stopped over their budget (both
// statementTailsFresh's ok false with no missing), and a statement whose
// tables could not be told from its text (sqlTailTables, tailsKnown false:
// a name with a letter outside ASCII, a qualified name that matches no view,
// a parse that is unsure). The reason then goes where statementTailsFresh's
// own does: a statement marked WithPGNeedTails is refused and the source
// answers it, any other is answered from the snapshot with the reason as its
// note. A statement that reads no table of the copy, or reads the change log
// (read as it is, not at an instant), gets "".
//
// The MySQL port gives the same reason for the first two ways, as a
// warning only, never a refusal (mysqlTailsUnsaid, #3215).
func pgTailsUnsaid(tailsKnown bool, tailTables, readTables []views.BaselineTable, allTailed bool, statement string) string {
	if allTailed || sqlMentionsEvents(statement) {
		return ""
	}
	if !tailsKnown {
		if len(readTables) == 0 {
			return ""
		}
		return "the tables this statement reads could not be told from its text, so their newest captured changes were not laid over the snapshot"
	}
	if len(tailTables) == 0 {
		return ""
	}
	names := make([]string, 0, len(tailTables))
	for _, t := range tailTables {
		names = append(names, t.Schema+"."+t.Table)
	}
	return "the newest captured changes of the tables it reads (" + strings.Join(names, ", ") + ") cannot all be laid over the snapshot now"
}

// pgNothingCapturedReason is the reason pgTailsUnsaid's "cannot all be laid
// over" gives way to when the index holds no change of the PostgreSQL
// database at all (#3421): on a fresh install, before anything was written
// to a published table, or after rotation removed every captured change.
// The warning stays (with capture stopped, the same state answers with old
// rows, and this warning is the only sign of it); only its reason changes,
// since there are no newer changes that could not be laid over the snapshot.
// No final period: freshSnapshotNote adds it.
const pgNothingCapturedReason = "no change of this database has been captured yet: nothing was written to its published tables since capture began, or capture is behind"

// pgTailsUnsaidReason is pgTailsUnsaid, except for a statement whose tables
// are known but cannot all be read with their tails: when the index holds no
// captured change, its reason is pgNothingCapturedReason. holds reports
// whether the index holds one. It is asked only when there is a warning to
// give, and only for that reason: a statement whose tables could not be told
// from its text is warned for its text, whatever the index holds. When holds
// is nil (not a PostgreSQL tail source) or fails, the reason is
// pgTailsUnsaid's own: never less warning.
func pgTailsUnsaidReason(ctx context.Context, holds func(context.Context) (bool, error), tailsKnown bool, tailTables, readTables []views.BaselineTable, allTailed bool, statement string) string {
	missing := pgTailsUnsaid(tailsKnown, tailTables, readTables, allTailed, statement)
	if missing == "" || !tailsKnown || holds == nil {
		return missing
	}
	if held, err := holds(ctx); err != nil || held {
		return missing
	}
	return pgNothingCapturedReason
}

// indexHoldsChange reports whether the index of a server holds any captured
// change (#3421 for a PostgreSQL server, #3215 for a MySQL one). The index is
// the server's own, one database per source, so a row there is a change of
// this server.
func indexHoldsChange(ctx context.Context, db *sql.DB) (bool, error) {
	var one int
	err := db.QueryRowContext(ctx, "SELECT 1 FROM binlog_events LIMIT 1").Scan(&one)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

// How long a statement's warning waits for the index to say whether it holds
// a change, and how long after an index that did not answer the next
// statements do not ask (#3888).
//
// The answer only chooses between two wordings of a warning that is given
// either way. Asked with the statement's own context, an index that had
// stopped answering (its node lost: connections neither made nor refused)
// kept every statement of the port waiting for the connection timeout, 10 s
// each, after the copy had already answered: measured on EKS, 58 s of answers
// 1 to 10 s late, and here 10 s on every statement for as long as the index
// was away.
const (
	indexHoldsWait    = 2 * time.Second
	indexHoldsBackoff = 15 * time.Second
)

// indexHoldsAsker asks indexHoldsChange for a statement's warning: bounded,
// and not at all for a while after an index that did not answer.
type indexHoldsAsker struct {
	ask  func(context.Context, *sql.DB) (bool, error)
	now  func() time.Time
	wait time.Duration // 0: indexHoldsWait

	mu     sync.Mutex
	failed map[*sql.DB]time.Time
}

var warningIndexHolds = &indexHoldsAsker{ask: indexHoldsChange, now: time.Now}

// holds is indexHoldsChange within indexHoldsWait. After an error it answers
// with an error at once for indexHoldsBackoff, so one statement in that time
// waits, not every one. An error means "not known": the callers then keep
// the warning's own reason, never less warning. A caller that was itself
// cancelled is not an index that did not answer.
//
// The question runs on a goroutine of its own and is left behind when its
// time is up: a read given up on is then stopped on the server
// (internal/querykill), which dials a second connection and, with the index
// silent, takes its own 5 s more. The statement does not wait for that. What
// is left behind ends by itself within those two limits.
func (a *indexHoldsAsker) holds(ctx context.Context, db *sql.DB) (bool, error) {
	a.mu.Lock()
	at, bad := a.failed[db]
	if bad && a.now().Sub(at) < indexHoldsBackoff {
		a.mu.Unlock()
		return false, errIndexNotAsked
	}
	a.mu.Unlock()

	wait := a.wait
	if wait <= 0 {
		wait = indexHoldsWait
	}
	type answer struct {
		held bool
		err  error
	}
	got := make(chan answer, 1)
	go func() {
		c, cancel := context.WithTimeout(context.WithoutCancel(ctx), wait)
		defer cancel()
		held, err := a.ask(c, db)
		got <- answer{held, err}
	}()
	timer := time.NewTimer(wait + wait/10)
	defer timer.Stop()
	var ans answer
	select {
	case ans = <-got:
	case <-timer.C:
		ans.err = errIndexSilent
	case <-ctx.Done():
		// The statement's own end, not the index's silence.
		return false, ctx.Err()
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if ans.err == nil {
		delete(a.failed, db)
		return ans.held, nil
	}
	if a.failed == nil {
		a.failed = map[*sql.DB]time.Time{}
	}
	a.failed[db] = a.now()
	return false, ans.err
}

// errIndexSilent: the index did not answer within indexHoldsWait.
var errIndexSilent = errors.New("the index did not answer in time")

// errIndexNotAsked: the index did not answer a moment ago, so it was not
// asked again.
var errIndexNotAsked = errors.New("the index did not answer a moment ago and was not asked again")

// What a heavy PostgreSQL statement the copy answered with older data was
// told, by kind (PGOlderKind), for the port's status (#3116).
const (
	// PGOlderTailsNotReady: from the snapshot alone, without the recent
	// changes of a table it reads (freshSnapshotNote).
	PGOlderTailsNotReady = "tails_not_ready"
	// PGOlderThanEarlier: with recent changes older than an earlier answer
	// of the copy on the connection read.
	PGOlderThanEarlier = "older_than_earlier"
)

// PGOlderKind is the kind of older data a note of SQLOnCopy.Run says an
// answer holds, "" for a note that says neither.
func PGOlderKind(note string) string {
	switch {
	case strings.HasPrefix(note, pgOlderThanEarlierNote):
		return PGOlderThanEarlier
	case strings.HasPrefix(note, "Answered from its ") && strings.Contains(note, " without the newest captured changes: "):
		return PGOlderTailsNotReady
	}
	return ""
}

// pgOlderThanEarlierNote begins the note of an answer read with recent
// changes older than an earlier answer of the copy on the connection
// (runSQLAt); a test holds the two the same.
const pgOlderThanEarlierNote = "Answered from captured changes older than an earlier answer of the copy on this connection"
