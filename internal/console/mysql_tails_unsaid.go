package console

import (
	"context"
	"log/slog"
	"sync"
	"time"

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
// that path is unchanged), for one the router vouched for as unchanged
// (sess.UnchangedWithin: its tables were shown to be the source's, so the
// snapshot is not behind), and wherever pgTailsUnsaid gives "".
func mysqlTailsUnsaid(ctx context.Context, sess sqlsandbox.Session, tailsKnown bool, tailTables, readTables []views.BaselineTable, allTailed bool, statement string) string {
	if sess.PostgresRules || pgPortStatement(ctx) || !tailsKnown || sess.UnchangedWithin > 0 {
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

// mysqlNothingCapturedReason is the reason unsaid gives way to when the index
// holds no change of the MySQL server at all: on a fresh install, before
// anything was written to a table capture records, or after rotation removed
// every captured change. The warning stays, with this reason: with capture
// broken from its first day, the same state answers with old rows, and this
// warning is the only sign of it. pgNothingCapturedReason's, for a server.
// No final period: freshSnapshotNote adds it.
const mysqlNothingCapturedReason = "no change of this server has been captured yet: nothing was written to the tables capture records since capture began, or capture is behind"

// mysqlTailsUnsaidReason is unsaid (mysqlTailsUnsaid's reason, "" for none),
// or mysqlNothingCapturedReason when the index holds no captured change.
// holds reports whether it holds one; it is asked only when there is a
// warning to give. When it fails, or is nil, the reason is unsaid itself.
func mysqlTailsUnsaidReason(ctx context.Context, holds func(context.Context) (bool, error), unsaid string) string {
	if unsaid == "" || holds == nil {
		return unsaid
	}
	held, err := holds(ctx)
	if err != nil {
		mysqlNoteHoldsUnread(err)
		return unsaid
	}
	if !held {
		return mysqlNothingCapturedReason
	}
	return unsaid
}

// mysqlNothingMissing says that a statement given mysqlNothingCapturedReason
// misses nothing, so it gets no warning at all (#3547): capture is KNOWN to
// have held every change the source had at an instant within caughtUpWindow
// of now (the caught-up stamp, captureSample.caughtUp); the source writes
// every change to its binary log (sourceLogsEverything: no binlog-do-db or
// binlog-ignore-db, which leave writes out of the binlog while its
// heartbeats keep the stamp fresh, so the index would stay empty for good
// over a copy that ages; on a replica, log_replica_updates on); and
// copyUnchanged's proof, from that instant, finds no change of tables since
// their snapshots (no event after the cut, no schema change, no loss or drop
// in capture, no change of source server, capture begun at or before each
// snapshot, every table one capture records). Anything not known keeps the
// warning: no server id, a tail source that is not the index's, which tables
// capture records not known, no stamp or one not within the window, a sample
// that could not be read, a source whose binary log scope is not known (not
// read here, a MariaDB source, a read that failed), any reason the proof
// gives.
//
// The stamp is read FIRST and the index after (copyUnchangedAt's order): a
// change indexed between the statement's read of the index (holds) and the
// stamp is found by the proof's own lookups.
//
// What the window leaves, said plainly: a change committed on the source
// within the last caughtUpWindow that capture has not indexed yet is not
// seen, the bound the copy's lag number already has. The stamp's age is
// measured against now, so a capture cut from the source keeps the warning
// away for at most caughtUpWindow after its last stamp (the sample kept for
// captureReadEvery holds the stamp, not its age). A write the source never
// logs (SET sql_log_bin = 0) is not seen by anything; on a replica, "caught
// up" is with the replica (one stopped, or filtering with replicate-*, is
// behind its own source with nothing said). The first stamp of a quiet source
// can take two heartbeats at one position (parser.StreamParser's idle
// pair), up to 2 * captureHeartbeatPeriod after capture connects, plus a
// checkpoint, and a sample read before it (no stamp) is kept for up to
// captureReadEvery: until then the warning stays (84 s after server add,
// measured on a quiet MySQL 8.4).
func (s *Server) mysqlNothingMissing(ctx context.Context, b *bundle, k *tailKeeper, tables []views.BaselineTable) bool {
	why := s.mysqlNothingMissingWhy(ctx, b, k, tables)
	if why != "" {
		slog.Debug("console: fresh mode keeps the nothing-captured warning", "reason", why)
	}
	return why == ""
}

// mysqlNothingMissingWhy is why mysqlNothingMissing is false, "" when it is
// true.
func (s *Server) mysqlNothingMissingWhy(ctx context.Context, b *bundle, k *tailKeeper, tables []views.BaselineTable) string {
	id, ok := tailsFor(ctx)
	switch {
	case !ok:
		return "the statement names no server"
	case b == nil || b.db == nil:
		return "no index connection"
	case k == nil:
		return "no tails"
	case len(tables) == 0:
		return "no table"
	}
	src, ok := k.src.(*indexTailSource)
	if !ok || src.capturesUnknown {
		return "which tables capture records is not known here"
	}
	sample, have := s.captureSampleFor(ctx, b, id)
	// now AFTER the sample is read: a sample read just now is not after it.
	now := time.Now()
	wm := caughtUpWatermark(now, sample, have)
	if wm.Through.IsZero() {
		return "capture is not known to be caught up now"
	}
	// After the stamp, so a capture cut from a source that is down opens no
	// connection to it: the stamp has already kept the warning.
	if why := s.sourceLogsEverything(ctx, id); why != "" {
		return why
	}
	wm.Captures = src.captures
	return s.copyUnchangedAt(ctx, b, id, tables, wm, now, caughtUpWindow, s.freshNoteUnchangedProof())
}

// caughtUpWatermark is the capture watermark the caught-up stamp of sample
// gives at now: Through is the stamp when the sample was read (have), within
// captureReadEvery before now and not after it, and the stamp is within
// caughtUpWindow of now on either side (behindBeforeRun's rule); zero
// otherwise.
func caughtUpWatermark(now time.Time, sample captureSample, have bool) CaptureWatermark {
	if !have || sample.caughtUp.IsZero() || sample.readAt.After(now) || now.Sub(sample.readAt) > captureReadEvery {
		return CaptureWatermark{}
	}
	if d := now.Sub(sample.caughtUp); d > caughtUpWindow || d < -caughtUpWindow {
		return CaptureWatermark{}
	}
	return CaptureWatermark{Through: sample.caughtUp}
}

// mysqlHoldsUnreadSaid is when mysqlNoteHoldsUnread last logged, for the
// process.
var mysqlHoldsUnreadSaid struct {
	mu sync.Mutex
	at time.Time
}

// mysqlNoteHoldsUnread logs, at debug level and at most once a minute, that
// whether the index holds a captured change could not be read: the warning
// then keeps its own reason.
func mysqlNoteHoldsUnread(err error) {
	mysqlHoldsUnreadSaid.mu.Lock()
	due := time.Since(mysqlHoldsUnreadSaid.at) >= time.Minute
	if due {
		mysqlHoldsUnreadSaid.at = time.Now()
	}
	mysqlHoldsUnreadSaid.mu.Unlock()
	if due {
		slog.Debug("console: whether the index holds a captured change could not be read; the fresh-mode warning keeps its reason (said once a minute)", "error", err)
	}
}
