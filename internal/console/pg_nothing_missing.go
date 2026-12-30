package console

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/status"
	"github.com/dbtrail/dbtrail/internal/views"
)

// pgNothingMissing says that a PostgreSQL statement given
// pgNothingCapturedReason misses nothing, so it gets no warning at all and is
// not refused for it (#3566, the PostgreSQL port's side of #3547). Before the
// first write to a published table, every answer of a new install carried
// "without the newest captured changes": correct, but read as a failure on
// the very first query.
//
// It is asked only when the index holds no captured change at all
// (pgTailsUnsaidReason gave pgNothingCapturedReason). Nothing is missing when
// every one of these is known:
//
//   - capture was caught up with the source at an instant within
//     caughtUpWindow of now: the caught-up stamp, which the PostgreSQL
//     capture writes only when the walsender's sent position reached the
//     source's flushed WAL within a second of asking it (pgstreamrun), read
//     FIRST, before anything below asks the index;
//   - capture has indexed the source past each table's snapshot: the
//     position below which every commit is in the index
//     (reconstruct.PGSentThrough) is at or past the file's floor and, for a
//     full read, past the position its rows are as of (PGAnchorLSN);
//   - capture did not start reading the source after a table's snapshot
//     (stream_state.pg_capture_from_lsn, when the index records it);
//   - every table is one capture records, its snapshot has a cut a tail
//     could start from (pgTailSource.cut), it did not enter capture after
//     that cut, no loss of capture or dropped change is on record since its
//     rows were read, and the index still holds every hour of its window
//     (the checks a tail's Start and Fill make).
//
// Together: an empty index over a capture that indexed every commit from
// each snapshot up to a moment it was caught up means no published table
// changed since its snapshot, up to that moment. Anything not known keeps
// the warning in the same words: no server id, no tails, no stamp or one
// outside the window, no position saved, a read that fails, any refusal of
// the checks above.
//
// What it leaves, as #3547 does: a commit within the last caughtUpWindow that
// capture has not indexed yet is not seen, the bound the copy's lag number
// already has. A schema change with no write after it sends no Relation
// message, so nothing in the index records it; a tail over the same table
// has the same blind spot. The source's publication is what capture records:
// a table outside it is outside capture (Captures), never silently empty.
//
// through, when nothing is missing, is the moment capture was caught up that
// the answer rests on: the tables' snapshots hold the source as of it, which
// is what the PostgreSQL port reports as how far such an answer reaches
// (sqlOutcome.UnchangedThrough, #3915).
func (s *Server) pgNothingMissing(ctx context.Context, b *bundle, k *tailKeeper, tables []views.BaselineTable) (through time.Time, ok bool) {
	through, why := s.pgNothingMissingAt(ctx, b, k, tables)
	if why != "" {
		slog.Debug("console: fresh mode keeps the nothing-captured warning", "reason", why)
		return time.Time{}, false
	}
	return through, true
}

// pgNothingMissingWhy is why pgNothingMissing is false, "" when it is true.
func (s *Server) pgNothingMissingWhy(ctx context.Context, b *bundle, k *tailKeeper, tables []views.BaselineTable) string {
	_, why := s.pgNothingMissingAt(ctx, b, k, tables)
	return why
}

// pgNothingMissingAt is pgNothingMissingWhy with the caught-up moment the
// answer rests on, zero when why is not empty.
func (s *Server) pgNothingMissingAt(ctx context.Context, b *bundle, k *tailKeeper, tables []views.BaselineTable) (through time.Time, why string) {
	wm, why := s.pgCaughtUpFor(ctx, b, k, tables)
	if why != "" {
		return time.Time{}, why
	}
	if why := s.pgUnchangedSinceSnapshots(ctx, b, k, tables); why != "" {
		return time.Time{}, why
	}
	return wm, ""
}

// pgCaughtUpFor is pgNothingMissing's first part: what must be there before
// the index is asked anything, and the caught-up stamp.
func (s *Server) pgCaughtUpFor(ctx context.Context, b *bundle, k *tailKeeper, tables []views.BaselineTable) (through time.Time, why string) {
	id, ok := tailsFor(ctx)
	switch {
	case !ok:
		return time.Time{}, "the statement names no server"
	case b == nil || b.db == nil:
		return time.Time{}, "no index connection"
	case k == nil:
		return time.Time{}, "no tails"
	case len(tables) == 0:
		return time.Time{}, "no table"
	}
	src, ok := k.src.(*pgTailSource)
	if !ok || src.capturesUnknown {
		return time.Time{}, "which tables capture records is not known here"
	}
	sample, have := s.captureSampleFor(ctx, b, id)
	// now AFTER the sample is read: a sample read just now is not after it.
	now := time.Now()
	wm := caughtUpWatermark(now, sample, have)
	if wm.Through.IsZero() {
		return time.Time{}, "capture is not known to be caught up now"
	}
	return wm.Through, ""
}

// pgUnchangedSinceSnapshots is pgNothingMissing's second part, asked of the
// index once pgCaughtUpFor passed: "" when the index, holding no captured
// change, vouches that each table is unchanged since its snapshot.
func (s *Server) pgUnchangedSinceSnapshots(ctx context.Context, b *bundle, k *tailKeeper, tables []views.BaselineTable) string {
	id, _ := tailsFor(ctx)
	src := k.src.(*pgTailSource)
	ctx, cancel := context.WithTimeout(ctx, copyUnchangedTimeout)
	defer cancel()
	unreadable := func(what string, err error) string {
		s.freshNoteFaults.warn(id, "fresh mode: the index could not answer whether a PostgreSQL statement's tables changed since their snapshot; the statement keeps the warning that no change was captured yet",
			"server", id, "reading", what, "error", err)
		return "the index could not be read (" + what + ")"
	}
	sent, sentOK, err := reconstruct.PGSentThrough(ctx, b.db)
	switch {
	case err != nil:
		return unreadable("how far capture has indexed the source", err)
	case !sentOK:
		return "the index does not record how far capture has indexed the source"
	}
	// The index is asked again for a change AFTER sent is read: the caller
	// asked before the stamp, and a change indexed between the two is below
	// sent, so it is seen here.
	if held, err := indexHoldsChange(ctx, b.db); err != nil {
		return unreadable("whether the index holds a captured change", err)
	} else if held {
		return "a change was captured while this statement was being answered"
	}
	st, err := status.LoadStreamState(ctx, b.db)
	if err != nil {
		return unreadable("the capture's state", err)
	}
	if err := pgReadLedgerStrict(ctx, b.db, st); err != nil {
		return unreadable("the capture's record of dropped changes", err)
	}
	// Where capture started reading the source (#3078), read once for every
	// table: a snapshot whose changes start before it misses what was
	// committed between the two, which an empty index does not show. A
	// capture that has saved no position yet records it too (#3915). A read
	// that fails keeps the warning; a start that is not recorded (an index
	// from before #2843) leaves the checks below to answer, as before.
	start, startKnown, err := query.PGCaptureStartRead(ctx, b.db)
	if err != nil {
		return unreadable("where capture started reading the source", err)
	}
	for _, t := range tables {
		if startKnown {
			if c := src.cut(t); c.refusal == "" && c.floor != 0 && start > c.floor {
				return fmt.Sprintf("capture started reading the source at %s, after the snapshot of %s.%s (%s)",
					reconstruct.PGLSNText(start), t.Schema, t.Table, reconstruct.PGLSNText(c.floor))
			}
		}
		if why, err := src.unchangedSinceCut(ctx, t, sent, st); err != nil {
			return unreadable(t.Schema+"."+t.Table, err)
		} else if why != "" {
			return why
		}
	}
	return ""
}

// unchangedSinceCut is why the index cannot vouch that t is unchanged since
// its snapshot, given that it holds no captured change and capture has
// indexed every commit below sent: "" when it can. The checks are the ones a
// tail of t makes before it is laid (Start, Fill), over an empty window.
func (x *pgTailSource) unchangedSinceCut(ctx context.Context, t views.BaselineTable, sent uint64, st *status.StreamStateInfo) (string, error) {
	name := t.Schema + "." + t.Table
	if x.captures != nil && !x.captures(t.Schema, t.Table) {
		return name + " is outside what capture records", nil
	}
	c := x.cut(t)
	switch {
	case c.refusal != "":
		return c.refusal, nil
	case c.floor == 0:
		return "the snapshot of " + name + " does not record an LSN to continue from", nil
	case sent < c.floor:
		return fmt.Sprintf("capture has indexed the source through %s, before the snapshot of %s (%s)",
			reconstruct.PGLSNText(sent), name, reconstruct.PGLSNText(c.floor)), nil
	case c.md.PGAnchorLSN != 0 && sent < c.md.PGAnchorLSN:
		return fmt.Sprintf("the snapshot of %s was read at %s, and capture has indexed the source through %s",
			name, reconstruct.PGLSNText(c.md.PGAnchorLSN), reconstruct.PGLSNText(sent)), nil
	}
	if e := query.PGTableEnteredCaptureAfter(x.b.db, t.Schema, t.Table, c.floor); e.Err != nil {
		return "", fmt.Errorf("read when %s entered capture: %w", name, e.Err)
	} else if e.Late {
		return fmt.Sprintf("%s entered capture (%s at %s) after its snapshot's position", name, e.Kind, reconstruct.PGLSNText(e.LSN)), nil
	}
	readLSN, sourceRead := c.readPoint()
	if why := pgTailCaptureLoss(st, readLSN, sourceRead, t.Schema, t.Table); why != "" {
		return why, nil
	}
	err := query.VerifyMergedCoverage(ctx, x.b.db, query.FetchMergedOptions{
		Opts: c.windowOptions(t), DBName: x.b.dbName, NoArchive: true,
		NeverPartitionedBefore: reconstruct.PGNeverPartitionedBefore(ctx, x.b.db, x.b.dbName, t.Schema, t.Table, c.floor),
	})
	var gap *query.GapError
	switch {
	case errors.As(err, &gap):
		return "the index no longer holds every change since the snapshot of " + name + " (older partitions were rotated out, or the index began after the snapshot)", nil
	case err != nil:
		return "", fmt.Errorf("check the index holds %s's changes since its snapshot: %w", name, err)
	}
	return "", nil
}
