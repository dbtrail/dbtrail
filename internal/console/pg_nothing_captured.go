package console

import (
	"context"
	"log/slog"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/views"
)

// A PostgreSQL source with no write since its snapshot. The keeper has no
// tail for its tables then: a tail is read up to the event the capture
// recorded for its saved position (pgTailSource.Newest), and a capture that
// has carried no transaction records none, so the keeper's update reads
// nothing and publishes no view (refreshLocked). A table with no view and
// no build on its way is one that "cannot have a tail now" (tailNone), and
// on the PostgreSQL port a statement over it was told the newest captured
// changes of its tables "cannot all be laid over the snapshot now"
// (pgTailsUnsaid), or, if light, sent to the source: on a copy that holds
// every change there is. The first write after the snapshot gave the
// capture an event, the tables a tail, and the note went away.
//
// pgNothingCapturedSince tells that case from the ones the note is about:
// each table reads a snapshot a tail could start from, capture records it,
// has shown it read the source past the snapshot's position, recorded no
// loss and no change of the table's definition since, and the index holds
// no change of it from the snapshot on. Then nothing captured is missing
// from the answer, and nothing is said.

// pgNothingCapturedTimeout bounds the reads that tell it: the index's, per
// table, on the statement's clock.
const pgNothingCapturedTimeout = copyUnchangedTimeout

// pgTailsUnsaidFor is pgTailsUnsaid for a statement whose tables have tails
// kept by k, with the case of a source quiet since its snapshot told apart:
// "" when the PostgreSQL source of k proves nothing was captured since the
// snapshot of every table the statement reads.
func pgTailsUnsaidFor(ctx context.Context, k *tailKeeper, tailsKnown bool, tailTables, readTables []views.BaselineTable, allTailed bool, statement string) string {
	why := pgTailsUnsaid(tailsKnown, tailTables, readTables, allTailed, statement)
	if why == "" || !tailsKnown || k == nil {
		return why
	}
	src, ok := k.src.(*pgTailSource)
	if !ok {
		return why
	}
	if src.nothingCapturedSince(ctx, tailTables) {
		return ""
	}
	return why
}

// nothingCapturedSince reports whether, for every table of tables, nothing
// was captured since its snapshot that a tail would lay over it. Every
// condition a tail is held to that does not need the tail itself is asked
// (Start, Fill, Broken, anchorReached), and one more that the tail does not
// need: the capture's sent-through position (every commit of the source below
// it is in the index) at or past the snapshot's. Without it, "no change in
// the index" could be a capture behind the snapshot. Anything that cannot be
// told, an error included, is false: the note stays.
func (x *pgTailSource) nothingCapturedSince(ctx context.Context, tables []views.BaselineTable) bool {
	if len(tables) == 0 || x.capturesUnknown {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, pgNothingCapturedTimeout)
	defer cancel()
	// A position not recorded (no capture, none received yet, a stale save)
	// is 0, short of every floor: cut refuses a snapshot that records none.
	sent, _, err := reconstruct.PGSentThrough(ctx, x.b.db)
	if err != nil {
		return false
	}
	for _, t := range tables {
		if x.captures != nil && !x.captures(t.Schema, t.Table) {
			return false
		}
		c := x.cut(t)
		if c.refusal != "" || sent < c.floor || sent < c.md.PGAnchorLSN {
			return false
		}
		if e := query.PGTableEnteredCaptureAfter(x.b.db, t.Schema, t.Table, c.floor); e.Err != nil || e.Late {
			return false
		}
		rows, err := x.b.engine.Fetch(ctx, query.Options{Schema: t.Schema, Table: t.Table, Since: &c.since, Limit: 1})
		if err != nil || len(rows) > 0 {
			return false
		}
		// The hours of the window are all in the index: one rotated out
		// may have held a change.
		if err := query.VerifyMergedCoverage(ctx, x.b.db, query.FetchMergedOptions{
			Opts: c.windowOptions(t), DBName: x.b.dbName, NoArchive: true,
			NeverPartitionedBefore: reconstruct.PGNeverPartitionedBefore(ctx, x.b.db, x.b.dbName, t.Schema, t.Table, c.floor),
		}); err != nil {
			return false
		}
	}
	// Last, over all of them at once: a loss on record, a dropped change, a
	// TRUNCATE, a DROP or a change of definition since the snapshot.
	broken, err := x.Broken(ctx, tables)
	if err != nil {
		slog.Debug("Engine Routing: whether a quiet table's snapshot is whole could not be told", "error", err)
		return false
	}
	return len(broken) == 0
}
