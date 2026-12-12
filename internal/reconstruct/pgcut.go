package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// pgFoldBounds is where a PostgreSQL fold stops and the next one starts
// (#1596).
//
// Every row of a PostgreSQL transaction carries its commit LSN as both
// start_pos and end_pos, so the MySQL seam (this fold `end_pos <= C`, the
// next `start_pos >= C`) would hand the transaction at C to both. The
// PostgreSQL seam is: this fold reads `end_pos <= Until` and the next one
// `start_pos >= Next`, with Next = Until + 1.
type pgFoldBounds struct {
	// Until bounds this fold's fetch (UntilPos); nil = the index holds no
	// event, nothing to fold.
	Until *query.BinlogPos
	// Next is the LSN the next fold starts from: the folded snapshot's
	// MetaKeyLSN. Never below the floor: when nothing is folded, the floor.
	Next uint64
	// Since is what the folded snapshot records as MetaKeyPGDeltaSince
	// (pgRunEnd.foldedDeltaSince): carried with Next, so a caller cannot
	// write one without the other.
	Since time.Time
}

// empty reports whether a fold from floor (the baseline's MetaKeyLSN, an
// inclusive start) can fetch nothing: no event, or every event before floor.
func (b pgFoldBounds) empty(floor uint64) bool {
	return b.Until == nil || b.Until.Pos < floor
}

// pgFirstEventPast is firstEventPast, a seam so the unit tests can answer it
// without the partition listing it walks; the integration test runs the real
// one.
var pgFirstEventPast = firstEventPast

// lsnText spells an LSN the way pgcapture writes it (%X/%X). Not pglogrepl:
// this package is linked into the MySQL binary, which must not link the
// PostgreSQL driver (cliapp/pgfree_test.go).
func lsnText(lsn uint64) string { return fmt.Sprintf("%X/%X", lsn>>32, uint32(lsn)) }

// PGDeltaFloor is where a reader of a PostgreSQL snapshot fetches the
// changes after it from: the snapshot's LSN floor (MetaKeyLSN), nil for a
// MySQL snapshot (it records a binlog coordinate, AnchorOf) or a PostgreSQL
// one taken before the floor was recorded. The floor is read before the
// snapshot opens, so a transaction can commit at or after it and before the
// snapshot's time, yet be missing from the snapshot (#771): a reader that
// starts at the snapshot's time drops it, with nothing to say so. Reading
// from the floor applies some changes the snapshot already holds again,
// which is harmless: every change is a full row image.
func PGDeltaFloor(bmeta baseline.DumpMetadata) *query.BinlogPos {
	if bmeta.LSN == 0 || bmeta.BinlogFile != "" {
		return nil
	}
	return lsnPos(bmeta.LSN)
}

// PGDeltaMargin is how far before a PostgreSQL snapshot's time a reader is
// sure to look for the changes it may be missing when the snapshot records no
// bound (MetaKeyPGDeltaSince). The only change a snapshot from `bintrail-pg
// baseline` can miss is one whose commit raced the snapshot's start: its
// commit time is just before the snapshot's, by far less than this. A commit
// held longer than this across the snapshot's start (a synchronous standby
// that stopped answering) is not covered. The fetch itself reads further back
// (query.CoarseSinceFloor under a position); the margin is what the
// coverage check holds the index to, so it stays short: an hour reached
// before a new index's first partition and refused every snapshot taken in
// its first hour.
//
// A full read records the same instant in its files (pgbaseline), so the two
// are one value: baseline.PGDeltaMargin.
const PGDeltaMargin = baseline.PGDeltaMargin

// PGDeltaWindow is where a reader of a snapshot fetches the changes after it
// from: since and from (SincePos), and whether since is a recorded or
// documented bound the fetch must keep (query.Options.SinceProven). For a
// MySQL snapshot, or a PostgreSQL one with no floor: snapshotTime, nil,
// false. For a PostgreSQL one: the floor, and MetaKeyPGDeltaSince (never
// after snapshotTime) or PGDeltaMargin before snapshotTime. A
// MetaKeyPGDeltaSince that does not parse refuses.
func PGDeltaWindow(bmeta baseline.DumpMetadata, snapshotTime time.Time) (since time.Time, from *query.BinlogPos, proven bool, err error) {
	from = PGDeltaFloor(bmeta)
	if from == nil {
		return snapshotTime, nil, false, nil
	}
	since = snapshotTime.Add(-PGDeltaMargin)
	if bmeta.PGDeltaSince != "" {
		t, perr := time.Parse(time.RFC3339, bmeta.PGDeltaSince)
		if perr != nil {
			return time.Time{}, nil, false, fmt.Errorf("the snapshot's bound on how far back its missing changes reach (%s = %q) cannot be read; %s",
				baseline.MetaKeyPGDeltaSince, bmeta.PGDeltaSince, pgRebaseline)
		}
		since = t.UTC()
		if since.After(snapshotTime) {
			since = snapshotTime
		}
	}
	return since, from, true, nil
}

// PGEventCapNote is what a PostgreSQL read adds to a per-row event cap's
// refusal: the count starts at the snapshot's LSN floor, which can be before
// the snapshot's time (#1596), so a nearer target time may not bring it
// under. "" when pg is false.
func PGEventCapNote(pg bool) string {
	if !pg {
		return ""
	}
	return " (on PostgreSQL the count starts at the snapshot's LSN floor, which can be before its time: a newer snapshot brings it down where a nearer time does not)"
}

func lsnPos(lsn uint64) *query.BinlogPos {
	return &query.BinlogPos{File: lsnText(lsn), Pos: lsn}
}

// resolvePGFoldBounds finds the bounds of a PostgreSQL fold to the point in
// time at, from a baseline whose floor is floor and whose snapshot was taken
// at baselineAt, read with the time bound prevSince (PGDeltaWindow):
// resolvePGRunEnd, then boundsFor. A run of several tables calls the two
// apart, the first once (see pgRunEnd).
func resolvePGFoldBounds(ctx context.Context, db *sql.DB, at time.Time, floor uint64, baselineAt, prevSince time.Time) (pgFoldBounds, error) {
	if err := pgPointAfterBaseline(at, baselineAt); err != nil {
		return pgFoldBounds{}, err
	}
	run, err := resolvePGRunEnd(ctx, db, at)
	if err != nil {
		return pgFoldBounds{}, err
	}
	return run.boundsFor(floor, baselineAt, prevSince)
}

// pgRunEnd is where every PostgreSQL fold of one run stops, read once per run
// (#1596): read per table while capture writes, the tables of one snapshot
// would each be folded through a different LSN.
//
//   - The first event committed after at, in commit order (event_id: a
//     PostgreSQL stream writes in commit order), is where the next fold
//     starts; this one stops just before its LSN.
//   - With none after at, this fold takes everything, and the next starts
//     after the newest event, when the stream's checkpoint shows that
//     event's transaction complete. A transaction too large for one index
//     write is visible in parts until its commit is checkpointed (#2391); its
//     LSN is then left whole to the next fold, never split between two.
//   - An LSN that goes backwards is impossible on one cluster: the index now
//     follows another one (a restored or replaced cluster, whose LSNs started
//     over). Refused when it shows: the first event past at with an LSN above
//     the newest event's here, the newest event committed after a baseline
//     with an LSN below its floor in boundsFor. Not caught once the other
//     cluster's LSNs pass the old ones everywhere this looks: no cluster
//     identity is recorded.
//   - The two events are read one after the other while capture writes, so
//     the first one past at can be an event written after the newest one was
//     read: later in the WAL than it, on the same cluster (#3044). Its
//     event_id says so, and the newest event is then read again: an LSN goes
//     backwards only between two events of which the one written first has
//     the higher LSN.
//   - An event with LSN 0 is refused: no commit has it, the index row is
//     damaged, and no bound can be placed around it.
//
// The newest event is the index's, of every table: one index database
// follows one source, the premise ResolveSnapshotCut makes for MySQL. An
// index holding a second source's rows would put the end, and the bound
// foldedDeltaSince derives from it, past where this source's capture is.
type pgRunEnd struct {
	at time.Time
	// indexKey names the index this run reads (its server's address and
	// database), for the lines said once per index (#3610).
	indexKey string
	// none: the index holds no event.
	none bool
	// until is the last LSN a fold of this run may take.
	until     uint64
	newestEnd uint64
	newestAt  time.Time
	// caughtUpAt is the source's own clock when capture last had everything
	// the source had (stream_state.pg_caught_up_source_at): on a primary its
	// time then, on a standby the commit time of the last transaction it had
	// replayed. A change capture had not received by then committed after
	// it, on the clock commit times are on. Read BEFORE the newest event: a
	// change the index did not hold at that read is one capture had not
	// received at the stamp. Read after, a change delivered between the two
	// reads would be past the run's end with a commit before the stamp.
	// Zero: not known.
	caughtUpAt time.Time
	// allIn: the run ends at the newest change the index holds, with its
	// transaction complete, so what it leaves for the next fold is only what
	// capture had not delivered. False when a change past at was found, or
	// when the newest one is left whole to the next fold: those are in the
	// index, and may have committed before the stamp. On an index with no
	// change at all it also needs no archive to exist (see resolvePGRunEnd).
	allIn bool
	// shapes holds the shapes the stream recorded, read once for each floor
	// the run's tables start from (pgRunShapes). nil: every table reads its
	// own, as a run with one table always did.
	shapes *pgRunShapes
	// reachID is the id of the newest event the index held when the run took
	// every change through it (allIn with no change past at): every change
	// the run holds has an id at or below it, so a reader whose cursor has
	// passed it has every change the run's snapshot holds (#3084). 0 when the
	// run does not end there: a change past at was found (the cursor passes
	// the run's end by position once it reaches that change), or the newest
	// transaction is left whole to the next fold.
	reachID uint64
	// held is the tables this run brought up to its end (pgruncut.go). nil
	// for a run over an index with no change: it records no run cut.
	held *pgRunHeld
}

// pgRunShapes is the stream's recorded shapes, kept for one run. Every table
// of a PostgreSQL fold checks its own shape against them, and reading them
// is one grouping over every shape the index holds, which grows with each
// restart of capture and each table: a run of several hundred tables read
// that list several hundred times, each read bounded at 15 seconds, and a
// read past the bound failed its table. The tables of one snapshot nearly
// always start from one floor, so one read answers them all.
//
// What a table is checked against is the shapes seen below the run's cut,
// and the cut was placed before any table began: a shape recorded while the
// run goes on is past it, and no table looks at it.
type pgRunShapes struct {
	mu      sync.Mutex
	byFloor map[uint64][]metadata.PGShape
}

// from is the shapes seen at or after floor, with the newest before it, read
// by load the first time a floor is asked for. A failed read is not kept:
// the next table tries again. The list handed over is shared and must not be
// changed.
func (c *pgRunShapes) from(floor uint64, load func() ([]metadata.PGShape, error)) ([]metadata.PGShape, error) {
	if c == nil {
		return load()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if shapes, ok := c.byFloor[floor]; ok {
		return shapes, nil
	}
	shapes, err := load()
	if err != nil {
		return nil, err
	}
	if c.byFloor == nil {
		c.byFloor = map[uint64][]metadata.PGShape{}
	}
	c.byFloor[floor] = shapes
	return shapes, nil
}

// readPGCaughtUpAt reads stream_state.pg_caught_up_source_at. Zero when
// there is none, on an index that predates the column, and on a read that
// failed: the bound is then the one a fold recorded before the stamp existed.
//
// Not caught_up_at: that one is this host's clock, and a standby that
// replays hours late is "caught up" at a moment long after the commit time of
// changes it has yet to replay.
func readPGCaughtUpAt(ctx context.Context, db *sql.DB) time.Time {
	var at sql.NullTime
	err := db.QueryRowContext(ctx, `SELECT pg_caught_up_source_at FROM stream_state WHERE id = 1 AND flavor = 'postgres'`).Scan(&at)
	if err != nil || !at.Valid {
		return time.Time{}
	}
	return at.Time.UTC()
}

// noArchives reports whether the index records no archived partition. False
// when that cannot be read.
func noArchives(ctx context.Context, db *sql.DB) bool {
	var n int
	return db.QueryRowContext(ctx, `SELECT COUNT(*) FROM (SELECT 1 FROM archive_state LIMIT 1) one`).Scan(&n) == nil && n == 0
}

// pgRunEndAttempts is how many times resolvePGRunEnd reads the newest event
// and the first one past the point before it gives up on an index whose
// events past the point keep being written after the newest one it read. One
// more read settles it while the event found stays in the index: the newest
// event read after it was found is that event or a later one. Only a capture
// that starts again in between, and removes what it indexed past its saved
// position, asks for more.
const pgRunEndAttempts = 3

// pgCutFloors is where a PostgreSQL fold's search for the first change past
// its point may start (#3553): cutFloors' rule and checks (cutFloorStore),
// kept apart from the MySQL one so neither path ever reads what the other
// left. Without it the search of every update read the current hour's
// changes from its first one, and took longer with every minute of the hour
// (1 s at :10, 109 s at :55 at 7,300 changes a second).
//
// The witness is the newest change read with the search, by id, LSN text and
// LSN (binlog_file, end_pos). A capture that starts again removes what it
// indexed past its saved position (deleteEventsPastCheckpointPG) and writes
// it again under new, higher ids: the witness is gone when it was among them,
// and the floor is dropped. An index emptied and rebuilt starts its ids over:
// the witness id is gone or names another change, and the floor is dropped.
// What the check cannot tell apart is a rebuilt index whose row under the
// witness id is again a row of the same transaction; that index follows the
// same source from about the same start, and the rows below the floor are
// those same transactions.
//
// It rests on ONE writer making the index's rows visible in id order: today
// the TxnBatcher of a capture run (pgstreamrun), one goroutine, each batch
// committed before the next begins. A row only ever appears above every row
// a search could have seen. Writers committing in parallel would break that:
// a transaction holding id 2 that commits after the one holding id 3 is
// invisible to a search that then remembers a floor past 3, and every later
// search starts above it (a reproduction ended a run at 0x1030 instead of
// 0x101F: the copy ahead of the change it should have stopped before).
// Parallelizing writes to the index means revisiting this floor first.
var pgCutFloors = &cutFloorStore{m: map[string]cutFloor{}}

// resolvePGRunEnd reads a run's pgRunEnd at the point at, searching from the
// start of the point's hour. resolvePGRefreshRunEnd is the same for a fold.
func resolvePGRunEnd(ctx context.Context, db *sql.DB, at time.Time) (pgRunEnd, error) {
	return resolvePGRunEndFloored(ctx, db, at, false)
}

// resolvePGRefreshRunEnd is resolvePGRunEnd for a fold (ReconstructTables):
// the search may start where an earlier fold's ended (pgCutFloors), and
// leaves where this one ended for the next. The same split as
// resolveRefreshCut, for the same reason: the start rests on the index's own
// writers, see cutFloorStore.
func resolvePGRefreshRunEnd(ctx context.Context, db *sql.DB, at time.Time) (pgRunEnd, error) {
	return resolvePGRunEndFloored(ctx, db, at, true)
}

// resolvePGRunEndFloored is resolvePGRunEnd; floored says whether the search
// may start at a remembered floor and leave one.
func resolvePGRunEndFloored(ctx context.Context, db *sql.DB, at time.Time, floored bool) (pgRunEnd, error) {
	// First: see pgRunEnd.caughtUpAt. Not read again with the newest event:
	// an earlier stamp says less, never more.
	run := pgRunEnd{at: at, caughtUpAt: readPGCaughtUpAt(ctx, db), held: &pgRunHeld{}}
	var cut *query.BinlogPos
	var newestID, cutID uint64
	var newest newestEvent
	for attempt := 1; ; attempt++ {
		// The index's name is read with the newest change, as
		// newestIndexedEvent reads it: an index this cannot name gets no
		// floor ("" is never remembered).
		var file, host, dbName sql.NullString
		var port sql.NullInt64
		err := db.QueryRowContext(ctx, `SELECT binlog_file, end_pos, event_timestamp, event_id, @@hostname, @@port, DATABASE() FROM binlog_events
			WHERE binlog_file IS NOT NULL AND end_pos IS NOT NULL
			ORDER BY event_id DESC LIMIT 1`).Scan(&file, &run.newestEnd, &run.newestAt, &newestID, &host, &port, &dbName)
		if errors.Is(err, sql.ErrNoRows) {
			// No change in the live index. A fold of such a run reads nothing
			// (pgFoldBounds.empty), archives included, so the bound may move
			// only when there is no archive that could hold a change past the
			// floor: an index rotated empty with its changes archived keeps the
			// bound it had, and the next fold that finds a change reads them.
			return pgRunEnd{at: at, caughtUpAt: run.caughtUpAt, none: true, allIn: noArchives(ctx, db)}, nil
		}
		if err != nil {
			return pgRunEnd{}, fmt.Errorf("find where a PostgreSQL fold stops (newest indexed event): %w", err)
		}
		if run.newestEnd == 0 {
			return pgRunEnd{}, errors.New("the newest change in the index has LSN 0, which no PostgreSQL commit has: the index row is damaged; a fold cannot place its bounds")
		}
		// Read with the search, never after it: a search that found nothing
		// past at has shown it of every change up to the newest one read
		// BEFORE it, and of no change written after.
		newest = newestEvent{id: newestID, file: file.String, end: run.newestEnd}
		if host.Valid && host.String != "" && port.Valid && dbName.Valid && dbName.String != "" {
			newest.index = fmt.Sprintf("%s:%d/%s", host.String, port.Int64, dbName.String)
		}
		var floor uint64
		if floored {
			// Sound only with one writer in id order: see pgCutFloors.
			floor = pgCutFloors.floorFor(ctx, db, newest.index, at)
		}
		cut, cutID, err = pgFirstEventPast(ctx, db, at, floor)
		if err != nil {
			return pgRunEnd{}, err
		}
		// Written after the newest event was read (#3044): the two are not
		// one picture of the index, and say nothing about each other's LSN.
		if cut == nil || cutID <= newestID {
			break
		}
		if attempt >= pgRunEndAttempts {
			return pgRunEnd{}, fmt.Errorf("the first change in the index after %s was written after the newest change read just before it, %d reads in a row: "+
				"where a PostgreSQL fold stops could not be read (a capture that keeps starting again does this, and so would index rows that record no end position)",
				at.UTC().Format(time.RFC3339), attempt)
		}
	}
	if cut != nil {
		switch {
		case cut.Pos == 0:
			return pgRunEnd{}, fmt.Errorf("the first change in the index after %s has LSN 0, which no PostgreSQL commit has: the index row is damaged; a fold cannot place its bounds",
				at.UTC().Format(time.RFC3339))
		case cut.Pos > run.newestEnd:
			// The event found was in the index when the newest one was read
			// (the loop above), written before it.
			return pgRunEnd{}, fmt.Errorf("the first change in the index after %s (LSN %s) is later in the WAL than the newest change (LSN %s): "+
				"the index now follows another PostgreSQL cluster than the one the snapshot was taken from; take a new snapshot (`bintrail-pg baseline`)",
				at.UTC().Format(time.RFC3339), lsnText(cut.Pos), lsnText(run.newestEnd))
		}
		run.until = cut.Pos - 1
		if floored {
			// No change below the one found is past at.
			pgCutFloors.remember(newest.index, at, cutID, &newest)
		}
		return run, nil
	}
	var checkpoint sql.NullInt64
	err := db.QueryRowContext(ctx, `SELECT binlog_position FROM stream_state WHERE id = 1 AND flavor = 'postgres'`).Scan(&checkpoint)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return pgRunEnd{}, fmt.Errorf("find where a PostgreSQL fold stops (stream checkpoint): %w", err)
	}
	if floored {
		// No change up to the newest one read before the search is past at.
		pgCutFloors.remember(newest.index, at, newestID+1, &newest)
	}
	run.until = run.newestEnd - 1
	if checkpoint.Valid && uint64(checkpoint.Int64) >= run.newestEnd {
		run.until, run.allIn = run.newestEnd, true
		run.reachID = newestID
	}
	return run, nil
}

// lagBehind is how far the newest change the index holds is before the
// point, when no change past the point was found: how much of the time up to
// the point a snapshot folded to it does not hold yet. 0 otherwise.
func (r pgRunEnd) lagBehind() time.Duration {
	if r.none || !r.newestAt.Before(r.at) {
		return 0
	}
	return r.at.Sub(r.newestAt)
}

// pgPointAfterBaseline refuses an at before the baseline: the baseline
// already holds changes after at, which no fold can take out.
func pgPointAfterBaseline(at, baselineAt time.Time) error {
	if at.Before(baselineAt) {
		return fmt.Errorf("the requested point %s is before the snapshot (taken %s), which already holds later changes; use an older snapshot",
			at.UTC().Format(time.RFC3339), baselineAt.UTC().Format(time.RFC3339))
	}
	return nil
}

// boundsFor is the run's end for one table, from a baseline whose floor is
// floor, whose snapshot was taken at baselineAt and whose changes were read
// from the time prevSince (PGDeltaWindow). A zero prevSince is refused: it
// would leave the folded snapshot no bound, and its reader would fall back to
// a margin before the fold's own time, past changes capture has not
// delivered yet.
func (r pgRunEnd) boundsFor(floor uint64, baselineAt, prevSince time.Time) (pgFoldBounds, error) {
	if err := pgPointAfterBaseline(r.at, baselineAt); err != nil {
		return pgFoldBounds{}, err
	}
	if prevSince.IsZero() {
		return pgFoldBounds{}, errors.New("a PostgreSQL fold was given no time its changes were read from; it cannot record how far back the changes after it reach")
	}
	b := pgFoldBounds{Next: floor}
	if !r.none {
		if r.newestEnd < floor && r.newestAt.After(baselineAt) {
			return pgFoldBounds{}, fmt.Errorf("the newest change in the index (committed %s, LSN %s) is after the snapshot (taken %s) but before its LSN %s: "+
				"the index now follows another PostgreSQL cluster than the one the snapshot was taken from; take a new snapshot (`bintrail-pg baseline`)",
				r.newestAt.UTC().Format(time.RFC3339), lsnText(r.newestEnd), baselineAt.UTC().Format(time.RFC3339), lsnText(floor))
		}
		b = foldFrom(floor, r.until)
	}
	b.Since = r.foldedDeltaSince(b, floor, prevSince)
	return b, nil
}

// foldedDeltaSince is what a snapshot folded to b records as
// MetaKeyPGDeltaSince: no change at or after b.Next committed before it.
// prevSince is the bound the fold read its own changes with (PGDeltaWindow).
//
// When nothing was folded the next fold starts at the same floor, so
// prevSince still holds. Otherwise a change this run did not fold is in the
// index past the run's end, or has not reached the index yet (capture is
// behind, or was stopped). Either one committed after the newest change the
// index holds, and, when a change past at was found, after at: commit times
// follow commit order within PGDeltaMargin, the premise PGDeltaWindow's
// margin already makes. The point alone would not do: a change committed
// before at that capture delivers only after this run has an LSN past the
// next floor and a time before at, and a reader that started at at would
// drop it.
//
// A source with no change gives none of that: the newest change the index
// holds stays where it was, the bound with it, and the index in time drops
// the hours the bound points at, after which the next update is refused and
// the source is read in full. When capture was caught up is what moves it
// (pgRunEnd.caughtUpAt): with every change the index held folded or below
// the floor (allIn), a change left for the next fold had not reached the
// index, so it committed after that moment too. Not when the newest change
// is left whole to the next fold, or one past at was found: those are in the
// index, and say nothing about the stamp.
//
// Truncated down to the second, as RFC3339 writes it.
func (r pgRunEnd) foldedDeltaSince(b pgFoldBounds, floor uint64, prevSince time.Time) time.Time {
	var caught time.Time
	if r.allIn && !r.caughtUpAt.IsZero() {
		caught = r.caughtUpAt
		if r.at.Before(caught) {
			caught = r.at
		}
	}
	since := prevSince
	if b.Next != floor {
		since = r.at
		if r.newestAt.Before(since) {
			since = r.newestAt
		}
		since = since.Add(-PGDeltaMargin)
	}
	if c := caught.Add(-PGDeltaMargin); !caught.IsZero() && c.After(since) {
		since = c
	}
	return since.UTC().Truncate(time.Second)
}

// heldSince is the bound every table the run brought to its end holds: what
// a file the run folded records (foldedDeltaSince for a fold that took
// changes up to until, Next past any floor). A table carried forward was
// read over the same window and found unchanged, so its rows hold every
// change committed before it as well as a file the run wrote. Zero for a
// run over an index with no change, which writes no record.
func (r pgRunEnd) heldSince() time.Time {
	if r.none {
		return time.Time{}
	}
	next := r.until + 1
	return r.foldedDeltaSince(pgFoldBounds{Next: next}, next-1, time.Time{})
}

// foldFrom is the bounds of a fold from floor through until: nothing to fold
// when until is below floor, and the next fold starts at the floor again,
// never below it (a Next below the floor would apply again changes the
// baseline already holds).
func foldFrom(floor, until uint64) pgFoldBounds {
	if until < floor {
		return pgFoldBounds{Next: floor}
	}
	return pgFoldBounds{Until: lsnPos(until), Next: until + 1}
}
