package streamrun

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/observe"
	"github.com/dbtrail/dbtrail/internal/parser"
	"github.com/dbtrail/dbtrail/internal/serverid"
)

// ─── streamState ───────────────────────────────────────────────────────────────────

// streamState holds the current replication position and counters used for
// checkpointing. It is persisted to stream_state after each checkpoint interval.
type streamState struct {
	mode       string // "position" or "gtid"
	binlogFile string
	binlogPos  uint64 // per-EVENT byte offset — advances on every event (metrics/display; GTID-mode checkpoint + dedup)
	// safeFile/safePos hold the last POSITION-mode SAFE resume point: a byte
	// offset that only advances at a transaction end (EventCommit) or a DDL,
	// never inside a transaction. saveCheckpoint persists these in position
	// mode so a resume can never land between the ROWS_EVENTs of one split
	// statement and crash StartSync with "invalid table id, no corresponding
	// table map event" (#775), nor after some statements of a transaction that
	// is still open (#2391). Mirrors the commit-only gtidSet semantics of #491;
	// non-GTID sources get it because the stream parser announces their
	// transaction ends too (an EventCommit with no GTID). Unused in
	// GTID mode (that path keeps checkpointing the per-event binlogPos, which
	// deleteEventsSinceCheckpointGTID relies on).
	safeFile string
	safePos  uint64
	// dedupFloorID is a LOWER BOUND on the event_id of every row the next
	// resume's dedup would delete, persisted with the checkpoint so that
	// delete is a primary-key range instead of a full table scan (#1690).
	//
	// The rule that makes it valid, and the only one that does: it advances at
	// the SAME event that advances the coordinate the checkpoint persists.
	// checkpointPosition already branches on mode for that reason, and this
	// branches with it — position mode at the commit/DDL boundary that moves
	// safePos, GTID mode at the commit that moves gtidSet. Getting
	// that pairing wrong does not merely slow the delete down, it makes it
	// miss rows:
	//
	//   - Keyed on the checkpoint INSTANT instead: in position mode safePos
	//     trails binlogPos, so rows between them are already in the table and
	//     already match the delete. A floor taken at the instant sits above
	//     them and they survive as duplicates.
	//   - Keyed on the position boundary in GTID mode: GTID mode persists the
	//     PER-EVENT position, which can sit inside an open transaction, so the
	//     floor must wait for the commit that moves gtidSet, or it would climb
	//     past that transaction's earlier rows — the exact rows the straggler
	//     pass exists to find.
	//
	// Zero means "no floor", which reduces both passes to the unbounded
	// statements they were before: a checkpoint written by an older build, a
	// run that has not flushed a batch yet all land there. Slower, never
	// wrong. A run that starts with no checkpoint (first run, --reset) starts
	// from freshDedupFloor instead, and the gap auto-advance carries the saved
	// floor.
	dedupFloorID  int64
	gtidSet       string // serialized GTID set (GTID mode only)
	flavor        string // source flavor: "mysql" (default) or "mariadb"; selects the GTID parser on resume
	eventsIndexed int64
	lastEventTime sql.NullTime
	serverID      uint32
	bintrailID    string // resolved server identity (empty = unknown, stored as NULL)
	// sourceIdentity names the server the checkpoint's binlog coordinates
	// belong to (sourceIdentity in gtid_renumbered.go; empty = unknown, stored
	// as NULL). File numbers are compared only between checkpoints of one
	// identity (#2171).
	sourceIdentity string
	// fileIdentity is the identity of the checkpoint's binlog file as LOADED
	// from stream_state.binlog_file_identity (#2172; "" = unknown, NULL).
	// fileIdents is the running stream's registry the checkpoint WRITES it
	// from; nil for the bare states a gap advance or --reset writes, which
	// store NULL.
	fileIdentity string
	fileIdents   *fileIdentities

	// skips is the shared capture-skip tally (#1034): the StreamParser records
	// every event it read and dropped (column-count mismatch, statement-format
	// DML, ...) and saveCheckpoint persists the counters to
	// stream_state.capture_skips alongside the position, so `status` can render
	// the Capture health verdict. nil (external/test callers, --reset's fresh
	// state, the gap auto-advance stamp) persists NULL, which the upsert's
	// COALESCE turns into "preserve whatever is already there".
	skips *parser.SkipCounters
	// skipsSaved is skips.Recorded() as of the last save of the tally, by a
	// checkpoint or by saveSkipsAhead.
	skipsSaved uint64
	// lastSaveErr is the error of the most recent checkpoint save, nil when
	// it succeeded. One restarts itself after a cut transaction only when the
	// final save succeeded: an older checkpoint may not bound the cleanup.
	lastSaveErr error
	// caughtUpReadAt is when the newest EventCaughtUp marker (#2556) that
	// arrived outside a transaction was read off the wire; zero = none since
	// the last stamp. At that moment every event the source had sent was
	// consumed, and none was inside a transaction, so the next successful
	// checkpoint, which first writes every complete transaction, makes that
	// moment true and stamps it into stream_state.caught_up_at. It is the
	// READ time, not the save time: events that arrive after the marker, or
	// sit in the channel when the checkpoint runs, are after it, so the stamp
	// stays true whatever the loop does next (a tick before the queued
	// events, stop(), a retried save).
	caughtUpReadAt time.Time
	// clearCaughtUp makes the next save write caught_up_at = NULL: --reset
	// and the gap auto-advance move the checkpoint to coordinates an old
	// stamp says nothing about (#2556). One-shot: a successful save clears
	// it, since the advanced state can become the running one.
	clearCaughtUp bool
	// link says whether the stream still receives from its source (#3549);
	// nil = it is not known, and every save counts as progress.
	link *sourceLink

	// accGTID is the in-memory accumulated GTID set (GTID mode only).
	// It is serialized to gtidSet on checkpoint. Typed as the gomysql.GTIDSet
	// interface so it can hold either a *MysqlGTIDSet or, for a MariaDB source,
	// a *MariadbGTIDSet. Position mode leaves it a true nil interface, which the
	// advanceGTID guard relies on.
	accGTID gomysql.GTIDSet

	// owner is this run's capture owner token (claimCaptureOwner, #3393):
	// every save of this state checks it in the save's own transaction and is
	// refused with ErrCaptureOwnerChanged once another run claimed the
	// capture. Empty (tests that drive the loop without One) saves unfenced,
	// as before.
	owner string
}

// loadStreamState loads the saved stream_state row, returning nil if no row exists.
func loadStreamState(db *sql.DB) (*streamState, error) {
	var s streamState
	var gtidSet, bintrailID, srcIdentity, fileIdentity sql.NullString
	// dedup_floor_event_id is NULL on every checkpoint an older build wrote,
	// and that has to read as 0 = no floor, not as an error: the whole point
	// is that an index nobody has migrated still resumes, just with the
	// unbounded delete it always had (#1690).
	var dedupFloor sql.NullInt64
	err := db.QueryRow(`
		SELECT mode, binlog_file, binlog_position, gtid_set, flavor,
		       events_indexed, last_event_time, server_id, bintrail_id,
		       dedup_floor_event_id, source_identity, binlog_file_identity
		FROM stream_state WHERE id = 1`).Scan(
		&s.mode, &s.binlogFile, &s.binlogPos, &gtidSet, &s.flavor,
		&s.eventsIndexed, &s.lastEventTime, &s.serverID, &bintrailID,
		&dedupFloor, &srcIdentity, &fileIdentity)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query stream_state: %w", err)
	}
	if gtidSet.Valid {
		s.gtidSet = gtidSet.String
	}
	if bintrailID.Valid {
		s.bintrailID = bintrailID.String
	}
	s.sourceIdentity = srcIdentity.String
	s.fileIdentity = fileIdentity.String
	if dedupFloor.Valid && dedupFloor.Int64 > 0 {
		s.dedupFloorID = dedupFloor.Int64
	}
	return &s, nil
}

// noteDedupFloor raises the resume-dedup floor, never lowers it. Monotone
// because every caller passes the newest id the indexer has assigned, and a
// floor that moved DOWN would still be a valid lower bound while a floor that
// moved UP past rows it must cover would not — so the guard is really about
// the zero an Indexer reports before its first flush, which must not undo a
// floor a later restart already earned.
func (s *streamState) noteDedupFloor(id int64) {
	if id > s.dedupFloorID {
		s.dedupFloorID = id
	}
}

// checkpointPosition returns the (binlog_file, binlog_position) to persist for a
// checkpoint. POSITION mode persists the last commit/DDL boundary
// (safeFile/safePos) instead of the per-event binlogFile/binlogPos, so a resume
// never lands on a byte offset mid-statement — StartSync from between the
// ROWS_EVENTs of one split statement closes the stream with "invalid table id, no
// corresponding table map event" and crash-loops the supervisor (#775). GTID mode
// keeps persisting the per-event binlogPos: its resume is transaction-aligned
// (StartSyncGTID) and deleteEventsSinceCheckpointGTID relies on that offset. The
// safeFile=="" fallback keeps external/test callers that never populate safe*
// (e.g. a hand-built streamState) on the pre-#775 behavior.
func checkpointPosition(state *streamState) (string, uint64) {
	if state.mode == "position" && state.safeFile != "" {
		return state.safeFile, state.safePos
	}
	return state.binlogFile, state.binlogPos
}

// isPositionCheckpointBoundary reports whether an event marks a valid POSITION-mode
// resume point: a transaction end (EventCommit, which the stream parser emits
// with or without a GTID) or a DDL (EventDDL). Every other position is inside a
// transaction: between the ROWS_EVENTs of one split statement (#775, StartSync
// from there crash-loops), or after a statement whose transaction is still open
// (#2391, a resume from there keeps the transaction's first statements as
// already written, so the index can never take back half a transaction).
//
// One known exception: CREATE TABLE ... SELECT logs the DDL and then its rows
// in ONE transaction, and the DDL is a boundary here because nothing at that
// point says rows follow. A resume from it replays all of those rows from
// their TABLE_MAP, and the resume cleanup removes the ones already written, so
// it does not split anything that cannot be read again.
func isPositionCheckpointBoundary(ev parser.Event) bool {
	switch ev.EventType {
	case parser.EventCommit, parser.EventDDL:
		return true
	}
	return false
}

// checkpointInsertArgs builds the placeholder arguments for the shared
// stream_state INSERT column list (id=1, mode, binlog_file, binlog_position,
// gtid_set, flavor, events_indexed, last_event_time, last_checkpoint=UTC_TIMESTAMP(),
// server_id, bintrail_id) used by saveCheckpoint and the persistGapAutoAdvance
// stamp: NULLs for empty gtid_set/last_event_time/bintrail_id, the flavor
// canonicalized (empty→mysql, reachable only from tests: every writer in One
// runs after the flavor was resolved from the server; an invalid flavor fails loud rather than
// persisting garbage into the NOT NULL column), and the #775 safe-boundary
// position (see checkpointPosition).
func checkpointInsertArgs(state *streamState) ([]any, error) {
	var gtidSet any
	if state.gtidSet != "" {
		gtidSet = state.gtidSet
	}
	var lastEventTime any
	if state.lastEventTime.Valid {
		lastEventTime = state.lastEventTime.Time
	}
	var bintrailIDArg any
	if state.bintrailID != "" {
		bintrailIDArg = state.bintrailID
	}
	flavor, err := normalizeFlavor(state.flavor)
	if err != nil {
		return nil, err
	}
	var srcIdentity any
	if state.sourceIdentity != "" {
		srcIdentity = state.sourceIdentity
	}
	file, pos := checkpointPosition(state)
	return []any{state.mode, file, pos, gtidSet, flavor,
		state.eventsIndexed, lastEventTime, state.serverID, bintrailIDArg, srcIdentity}, nil
}

// SourceHeartbeatPeriod is the replication heartbeat period capture asks the
// source for, on its own connection: the source sends a heartbeat after this
// long with nothing to send. The StreamParser turns one into EventCaughtUp
// (#2556) and must know the same period.
const SourceHeartbeatPeriod = 30 * time.Second

// saveCheckpoint persists the current stream state to the stream_state table.
//
// capture_skips (#1034) rides every checkpoint — it is the only writer of that
// column. A nil state.skips serializes to NULL and the update arm's COALESCE
// preserves the existing value, so the checkpoint-shaped writers that build a
// bare streamState (--reset's fresh state, the gap auto-advance stamp, tests)
// never wipe the monotonic counters a daemon persisted.
func saveCheckpoint(db *sql.DB, state *streamState) error {
	args, err := checkpointInsertArgs(state)
	if err != nil {
		return err
	}
	var captureSkips any
	skipsRecorded := state.skips.Recorded()
	if state.skips != nil {
		snap, err := state.skips.Snapshot()
		if err != nil {
			return fmt.Errorf("serialize capture-skip counters: %w", err)
		}
		captureSkips = snap
	}
	args = append(args, captureSkips)
	// NULL when there is no floor, so the column reads as "no daemon has
	// written one" rather than as a floor of zero. Unlike capture_skips this
	// is deliberately NOT COALESCEd: a checkpoint-shaped writer replaces the
	// floor with its own (--reset writes the fresh floor of its new start)
	// rather than preserving one that belongs to coordinates it discarded
	// (#1690).
	// caught_up_at (#2556): the marker's read time on the index clock, as
	// UTC_TIMESTAMP(6) minus how long ago it was read (Go's monotonic clock),
	// so the column shares last_checkpoint's clock. A NULL interval makes the
	// value NULL, which the update arm's COALESCE turns into "keep the last
	// one": the column says when capture was LAST caught up, and the reader
	// compares it with now. clearCaughtUp overrides both with NULL. The
	// interval is measured before the statement travels, so the stamp is
	// later than the read by about one round trip to the index: milliseconds,
	// the same order as the hop the heartbeat itself took.
	var caughtUpAgo any
	if !state.caughtUpReadAt.IsZero() {
		caughtUpAgo = max(time.Since(state.caughtUpReadAt).Microseconds(), 0)
	}
	args = append(args, caughtUpAgo)
	var dedupFloor any
	if state.dedupFloorID > 0 {
		dedupFloor = state.dedupFloorID
	}
	args = append(args, dedupFloor)
	// The identity of the file the checkpoint names (#2172), NULL when this
	// run has not seen it. Always overwritten, never kept: an old identity
	// beside a new file name would read as a renumbering on the next start.
	var fileIdentity any
	if file, _ := checkpointPosition(state); state.fileIdents.get(file) != "" {
		fileIdentity = state.fileIdents.get(file)
	}
	args = append(args, fileIdentity, state.clearCaughtUp)
	// mode is in the UPDATE arm for the cross-mode --reset path (#1079): the
	// reset no longer DELETEs the row, so the mode switch must land through
	// this upsert. For every other caller mode is invariant across the run.
	// #959: bound the checkpoint write with a deadline (see indexer.WriteTimeout)
	// so a mid-statement network stall fails fast instead of freezing the daemon
	// on kernel TCP retransmission — invisible to the supervisor.
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	const stmt = `
		INSERT INTO stream_state
		    (id, mode, binlog_file, binlog_position, gtid_set, flavor,
		     events_indexed, last_event_time, last_checkpoint, server_id, bintrail_id, source_identity,
		     capture_skips, caught_up_at, dedup_floor_event_id, binlog_file_identity)
		VALUES (1, ?, ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(), ?, ?, ?, ?, UTC_TIMESTAMP(6) - INTERVAL ? MICROSECOND, ?, ?)
		ON DUPLICATE KEY UPDATE
		    mode            = VALUES(mode),
		    binlog_file     = VALUES(binlog_file),
		    binlog_position = VALUES(binlog_position),
		    gtid_set        = VALUES(gtid_set),
		    flavor          = VALUES(flavor),
		    events_indexed  = VALUES(events_indexed),
		    last_event_time = VALUES(last_event_time),
		    last_checkpoint = UTC_TIMESTAMP(),
		    server_id       = VALUES(server_id),
		    bintrail_id     = VALUES(bintrail_id),
		    source_identity = VALUES(source_identity),
		    capture_skips   = COALESCE(VALUES(capture_skips), capture_skips),
		    caught_up_at    = IF(?, NULL, COALESCE(VALUES(caught_up_at), caught_up_at)),
		    dedup_floor_event_id = VALUES(dedup_floor_event_id),
		    binlog_file_identity = VALUES(binlog_file_identity)`
	// A run of One saves only while it owns the capture (capture_owner.go,
	// #3393), checked in the save's own transaction.
	if state.owner != "" {
		err = withOwner(ctx, db, state.owner, "save the position", func(conn *sql.Conn) error {
			_, err := conn.ExecContext(ctx, stmt, args...)
			return err
		})
	} else {
		_, err = db.ExecContext(ctx, stmt, args...)
	}
	if err == nil {
		state.clearCaughtUp = false
		// Read before the document was: a skip recorded in between is in the
		// document and saved again by the next save, never left out.
		state.skipsSaved = skipsRecorded
	}
	return err
}

// saveSkipsAhead saves the capture-skip tally when it changed since its last
// save, and is called before every write of rows to the index (#3851).
//
// The parser records a dropped event before it sends the events that follow
// it, so with this save first, a reader that sees a row in the index also
// sees every drop that came before that row in the binlog. A checkpoint
// alone saves the tally after the rows: a snapshot update that ran in
// between read a tally without the drop, folded the rows past it, and
// published a table that lacks the dropped change as up to date.
//
// A stream_state with no row yet is left alone: the first checkpoint writes
// it, tally included.
func saveSkipsAhead(db *sql.DB, state *streamState) error {
	if state.skips == nil {
		return nil
	}
	recorded := state.skips.Recorded()
	if recorded == state.skipsSaved {
		return nil
	}
	snap, err := state.skips.Snapshot()
	if err != nil {
		return fmt.Errorf("serialize capture-skip counters: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	const stmt = `UPDATE stream_state SET capture_skips = ? WHERE id = 1`
	if state.owner != "" {
		err = withOwner(ctx, db, state.owner, "save the record of dropped changes", func(conn *sql.Conn) error {
			_, err := conn.ExecContext(ctx, stmt, snap)
			return err
		})
	} else {
		_, err = db.ExecContext(ctx, stmt, snap)
	}
	if err != nil {
		return fmt.Errorf("save the record of dropped changes before the rows that follow them: %w", err)
	}
	state.skipsSaved = recorded
	return nil
}

// loadCaptureSkips reads the persisted capture-skip counters (#1034) so a
// restarting daemon resumes the monotonic tallies instead of zeroing the
// DEGRADED verdict. Runs after EnsureSchema (One's step order), so the column
// exists; an empty table returns "" (nothing persisted yet).
func loadCaptureSkips(db *sql.DB) (string, error) {
	var raw sql.NullString
	err := db.QueryRow(`SELECT capture_skips FROM stream_state WHERE id = 1`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return raw.String, nil
}

// beginResumeCleanup announces the resume-time dedup and returns the function
// that closes it out. It exists because of what #1690 measured: on a 48 GB
// index the step took 28 minutes, said nothing at all while it ran, and then
// deleted zero rows — from the outside, indistinguishable from a hung daemon.
// So the start line is unconditional, and so is the end line: "it deleted
// nothing" is the answer an operator most often needs and the one today's
// rows>0 warning never gave.
//
// The returned closure is called with whatever the pass produced, error
// included, so the phase is always cleared — a failed cleanup must not leave a
// supervisor reporting "resume_cleanup" forever.
func beginResumeCleanup(hooks *Hooks, mode, anchor, file string, pos uint64) func(rows int64, err error) {
	if hooks != nil && hooks.OnPhase != nil {
		hooks.OnPhase(PhaseResumeCleanup)
	}
	started := time.Now()
	// One keeps a running checklist on stdout ("Source: ... \u2713", "Snapshot: ...",
	// "Streaming from ..."), and that is what an operator actually watches scroll
	// by. Before this, the longest step in the whole sequence was the only one
	// that wrote nothing to it, leaving a silent hole between "Snapshot:" and
	// "Streaming from" \u2014 the shape that reads as hung. It goes to stdout rather
	// than only to slog on purpose: the two lines that matter here are Info
	// level, so `--log-level warn` would silence exactly the "it started" and
	// "it deleted nothing" readings while leaving the noisy ones. Same reasoning
	// as the always-visible messages in docs/rotation-and-status.md.
	fmt.Printf("Cleanup: removing indexed events at or beyond %s:%d before capture starts (minutes on a large index)\n", file, pos)
	slog.Info("dedup-on-resume: deleting any events at or beyond the resume point before capture starts; "+
		"this reads binlog_events and can take minutes on a large index, and no events are captured until it finishes",
		"mode", mode, "anchor", anchor, "file", file, "pos", pos)
	return func(rows int64, err error) {
		if hooks != nil && hooks.OnPhase != nil {
			hooks.OnPhase("")
		}
		took := time.Since(started).Round(time.Millisecond)
		if err == nil {
			fmt.Printf("Cleanup: removed %d events in %s \u2713\n", rows, took)
		} else {
			fmt.Printf("Cleanup: FAILED after %s\n", took)
		}
		switch {
		case err != nil:
			// rows is whatever landed before the failure: the position delete
			// can succeed and the GTID straggler pass still fail, and those
			// rows are gone either way. The error is returned as well, and the
			// caller logs it again; this line is here for the duration, which
			// the returned error cannot carry and which separates "refused at
			// once" from "died twelve minutes in".
			slog.Error("dedup-on-resume: failed; capture will not start",
				"mode", mode, "anchor", anchor, "file", file, "pos", pos,
				"rows_deleted", rows, "duration", took, "error", err)
		case rows > 0:
			slog.Warn("dedup-on-resume: deleted events at or beyond the resume point to avoid re-insert duplicates",
				"mode", mode, "anchor", anchor, "file", file, "pos", pos,
				"rows_deleted", rows, "duration", took)
		default:
			slog.Info("dedup-on-resume: finished, nothing to delete",
				"mode", mode, "anchor", anchor, "file", file, "pos", pos,
				"rows_deleted", 0, "duration", took)
		}
	}
}

// deleteEventsSinceCheckpoint removes rows at or beyond (file, pos) from
// binlog_events — the resume-time dedup for #759 (see the call site in One).
// file == "" (no prior checkpoint) is a no-op. "Later file" is
// length-then-lexicographic (mirrors buildQuery's UntilPos cut in
// internal/query/query.go, #840): MySQL pads the numeric suffix to a fixed
// width, so after mysql-bin.999999 comes mysql-bin.1000000 and plain
// `binlog_file > ?` would invert — a straight lexicographic compare puts the
// pre-rollover file "greater" and wrongly deletes already-indexed rows on
// every resume that straddles a rollover. Equal-length names — the same
// padded width — keep the plain string comparison as the fast path.
// binlog_events is partitioned by event_timestamp, not binlog_file, so nothing
// here can prune a partition and no index covers binlog_file or start_pos.
// floor is what keeps that from being a full table scan (#1690): it is a lower
// bound on the event_id of every row this predicate can match, and event_id
// leads the PRIMARY KEY, so `event_id >= floor` turns the statement into a
// range on it. floor <= 0 omits the term and runs the original statement.
//
// The floor PRUNES; it never SELECTS. The position predicate below is
// untouched and remains the exact filter, so a floor that is too low only
// widens the range — and a floor is only ever too low, because it is taken
// before the rows it bounds are written (see streamState.dedupFloorID).
// Measured on a 300k-row, 49-partition fixture: 300,000 table row reads
// without it, 0 with it (51 index descents, one per partition, plus 901
// index-order reads), deleting the identical 802 rows.
func deleteEventsSinceCheckpoint(db indexExecer, file string, pos uint64, floor int64) (int64, error) {
	if file == "" {
		return 0, nil
	}
	where := `(CHAR_LENGTH(binlog_file) > CHAR_LENGTH(?)
		    OR (CHAR_LENGTH(binlog_file) = CHAR_LENGTH(?) AND binlog_file > ?))
		    OR (binlog_file = ? AND start_pos >= ?)`
	args := []any{file, file, file, file, pos}
	if floor > 0 {
		// Parenthesised: the position predicate is a top-level OR, and ANDing
		// the floor onto it without brackets would bind to the last branch
		// only and leave the "later file" branch unbounded — deleting rows a
		// floor was supposed to exclude is not the failure here, but a silent
		// full scan on the common path is.
		where = `event_id >= ? AND (` + where + `)`
		args = append([]any{floor}, args...)
	}
	res, err := db.ExecContext(context.Background(), `DELETE FROM binlog_events WHERE `+where, args...)
	if err != nil {
		return 0, fmt.Errorf("delete events since checkpoint %s:%d: %w", file, pos, err)
	}
	return res.RowsAffected()
}

// deleteEventsSinceCheckpointGTID is the GTID-mode sibling of
// deleteEventsSinceCheckpoint. GTID mode needs an extra pass: binlog_position
// advances on EVERY event (streamLoop), but gtid_set only advances at commit
// (#491), so a time-based checkpoint tick can persist a binlog_position that
// sits mid-transaction — ahead of what the durable gtid_set covers. Rows from
// that still-open transaction may already be flushed to binlog_events (batch
// flushes are not commit-aligned) with start_pos BELOW the checkpoint's
// binlog_position. On resume, StartSyncGTID replays the whole open
// transaction from its start (GTID replay is transaction-, not
// byte-aligned), so those straggler rows would duplicate.
//
// After the position-keyed delete, this scans the same binlog_file for
// distinct GTIDs below pos and removes any not contained in savedSet — i.e.
// transactions the checkpoint's gtid_set had not yet durably recorded.
// Scoped to one file: a transaction never spans a binlog rotation, so an
// open transaction's rows always live in the file the checkpoint was last
// written against.
func deleteEventsSinceCheckpointGTID(db indexExecer, file string, pos uint64, savedSet gomysql.GTIDSet, flavor string, floor int64) (int64, error) {
	posStarted := time.Now()
	n, err := deleteEventsSinceCheckpoint(db, file, pos, floor)
	if err != nil || file == "" || savedSet == nil {
		return n, err
	}

	// The straggler scan is a SECOND pass over the same table, and #1690
	// measured it taking LONGER than the delete before it (18 minutes against
	// 10). Splitting the two in the log is what lets an operator tell which of
	// them a silent daemon is sitting in.
	slog.Info("dedup-on-resume: position pass done; now scanning the checkpoint's binlog file "+
		"for open-transaction stragglers (a second pass over binlog_events)",
		"file", file, "pos", pos,
		"position_pass_rows", n, "position_pass_duration", time.Since(posStarted).Round(time.Millisecond))

	// The floor matters MORE here than in the pass above. Left unbounded this
	// query does not merely scan the table, it picks a worse plan than one:
	// DISTINCT is delivered by idx_gtid, so MySQL walks that whole index and
	// fetches the clustered row behind every entry just to test binlog_file
	// and start_pos, throwing away 98% of them. Measured in production at
	// 42.6M rows (type: index, key: idx_gtid, filtered: 1.67) it took 18
	// minutes and read twice the table, against 10 minutes for the full-table
	// DELETE before it. The same fixture that reproduces that plan at 300k
	// rows flips to a PRIMARY range of 1,728 rows once the floor is present.
	//
	// Valid here for the same reason as above, by a different route: the rows
	// this looks for belong to transactions the checkpoint's gtid_set does not
	// cover, i.e. transactions after the last commit — and the floor was taken
	// AT that commit.
	stragglerWhere := `binlog_file = ? AND start_pos < ? AND gtid IS NOT NULL`
	stragglerArgs := []any{file, pos}
	if floor > 0 {
		stragglerWhere = `event_id >= ? AND ` + stragglerWhere
		stragglerArgs = append([]any{floor}, stragglerArgs...)
	}
	rows, err := db.QueryContext(context.Background(), `SELECT DISTINCT gtid FROM binlog_events WHERE `+stragglerWhere, stragglerArgs...)
	if err != nil {
		return n, fmt.Errorf("scan pre-checkpoint gtids for stragglers: %w", err)
	}
	defer rows.Close()

	var stragglers []string
	for rows.Next() {
		var g string
		if err := rows.Scan(&g); err != nil {
			return n, fmt.Errorf("scan straggler gtid: %w", err)
		}
		single, parseErr := parseGTIDSetForFlavor(flavor, g)
		if parseErr != nil {
			slog.Warn("dedup-on-resume: failed to parse a row's gtid; deleting it defensively as a possible straggler",
				"gtid", g, "error", parseErr)
			stragglers = append(stragglers, g)
			continue
		}
		if !savedSet.Contain(single) {
			stragglers = append(stragglers, g)
		}
	}
	if err := rows.Err(); err != nil {
		return n, fmt.Errorf("iterate straggler gtids: %w", err)
	}
	// Closed before the DELETE below: on one connection (the owner's
	// transaction, cleanupOwned) the next statement cannot run while a
	// result set is still open.
	if err := rows.Close(); err != nil {
		return n, fmt.Errorf("close straggler gtid scan: %w", err)
	}
	if len(stragglers) == 0 {
		return n, nil
	}

	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(stragglers)), ",")
	args := make([]any, len(stragglers))
	for i, g := range stragglers {
		args[i] = g
	}
	// Bounded to the checkpoint's file (the only place the scan above looked,
	// and a transaction never spans a rotation) and, with a floor, to rows
	// this capture could have written: a GTID string can repeat in older
	// history (a MariaDB source after RESET MASTER numbers 0-1-1 again), and
	// an unbounded delete by GTID would take that history with it.
	stmt := `DELETE FROM binlog_events WHERE gtid IN (` + placeholders + `) AND binlog_file = ?`
	args = append(args, file)
	if floor > 0 {
		stmt += ` AND event_id >= ?`
		args = append(args, floor)
	}
	res, err := db.ExecContext(context.Background(), stmt, args...)
	if err != nil {
		return n, fmt.Errorf("delete straggler gtid events: %w", err)
	}
	n2, err := res.RowsAffected()
	return n + n2, err
}

// freshDedupFloor is the dedup floor for a run that starts with no checkpoint
// (a first run, or --reset): one above every row already in binlog_events, a
// valid lower bound for every row this run writes (event_id only grows). With
// it, the resume cleanup of this run's first checkpoint can only touch this
// run's rows. Without it the cleanup is unbounded, and a first checkpoint that
// carries binlog coordinates (a fresh GTID start seeds them) would let it
// delete older history in the same index: rows under a file name that sorts
// after the new one, or whose GTID string repeats.
func freshDedupFloor(db *sql.DB) (int64, error) {
	var floor int64
	if err := db.QueryRow(`SELECT COALESCE(MAX(event_id), 0) + 1 FROM binlog_events`).Scan(&floor); err != nil {
		return 0, fmt.Errorf("read the index's highest event_id for a fresh dedup floor: %w", err)
	}
	return floor, nil
}

// continuesNumbering reports whether a position-mode replay start
// (file, pos) sits at or after the saved checkpoint (savedFile, savedPos) in
// the SAME binlog numbering: the same base name (the part before the last
// dot), and a suffix that sorts at or after the checkpoint's, length first
// as deleteEventsSinceCheckpoint compares them (#840). An equal start is the
// ordinary crash replay and continues.
//
// A start that sorts BELOW the checkpoint, or carries another base name, is a
// numbering that started over (RESET MASTER / RESET BINARY LOGS AND GTIDS, a
// regenerated file, a log_bin rename): the unfillable-gap advance moved back
// to the source's oldest file, which only happens when the checkpoint's file
// is gone (#2170). Positions of the two numberings say nothing about each
// other, so the resume cleanup must not compare them. Names are compared
// byte for byte: a difference only in letter case reads as another base
// name, which skips the cleanup (deletes less, never more).
func continuesNumbering(savedFile string, savedPos uint64, file string, pos uint64) bool {
	savedBase, savedSuffix := splitBinlogName(savedFile)
	base, suffix := splitBinlogName(file)
	if base != savedBase {
		return false
	}
	if len(suffix) != len(savedSuffix) {
		return len(suffix) > len(savedSuffix)
	}
	if suffix != savedSuffix {
		return suffix > savedSuffix
	}
	return pos >= savedPos
}

// positionCleanupSkipNotice is the log message and the startup checklist line
// for a position-mode resume cleanup skipped by #2170. pastEnd is
// gapResult.CheckpointPastEnd: the checkpoint's file still exists but ends
// before the checkpoint, which a source crash that lost the file's tail and a
// numbering that started over with the same name both produce. That case must
// not claim a renumbering: after a crash the replay from the oldest file
// re-sends changes already indexed, and keeping the rows makes those
// duplicates, which the line has to say (a deleted row the source cannot send
// again is worse, so the rows are kept either way).
func positionCleanupSkipNotice(pastEnd bool, savedFile string, savedPos uint64, startFile string, startPos uint32) (warn, line string) {
	if pastEnd {
		return "dedup-on-resume: skipped; the checkpoint position is past the end of its binlog file, " +
				"which still exists on the source, so the start could not be placed against it: either the " +
				"file's tail was lost in a source crash or the binlog numbering started over with the same " +
				"file name. Every indexed row was kept; if the tail was lost in a crash, changes the source " +
				"still has from the new start on that were already indexed will be indexed again (duplicates)",
			fmt.Sprintf("Cleanup: skipped, the checkpoint %s:%d is past the end of that file and the start %s:%d "+
				"could not be placed (a crash that lost the file's tail, or the numbering started over); "+
				"indexed events are kept, and events indexed before may be indexed twice",
				savedFile, savedPos, startFile, startPos)
	}
	return "dedup-on-resume: skipped; the source's binlog numbering started over " +
			"(RESET MASTER or a log_bin rename), so no indexed row can be " +
			"placed against the new start and every one is kept; the capture loss stamped " +
			"for the jump reports the changes in between",
		fmt.Sprintf("Cleanup: skipped, the binlog numbering started over (checkpoint %s:%d, now starting at %s:%d); indexed events are kept",
			savedFile, savedPos, startFile, startPos)
}

// splitBinlogName splits "binlog.000123" into ("binlog", "000123"). A name
// with no dot is all base, with an empty suffix.
func splitBinlogName(name string) (base, suffix string) {
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		return name[:i], name[i+1:]
	}
	return name, ""
}

// persistGapAutoAdvance durably records an unfillable-gap auto-advance. It stamps
// gap_lost_at FIRST, then writes the advanced checkpoint — never the reverse.
// Ordering is a data-loss-safety invariant: once the checkpoint is advanced past
// the purge floor the next restart sees no gap, so a loss record written
// afterwards (and failing) would let the advanced checkpoint silently outlive the
// only durable trace of the permanently lost events — the console would show a
// healthy RUNNING badge over a stream that skipped data (#402). Both writes fail
// loud; a failed stamp aborts startup with the OLD checkpoint intact, so the gap
// is re-detected and re-recorded on the next start. saveCheckpoint's upsert does
// not touch the gap_lost_* columns, so the stamp survives it. Nothing clears
// it: an explicit monitor Stop ACKNOWLEDGES it (gap_acked_at) and the record
// stays for the readers that refuse a window spanning the loss; a jumping
// --reset re-stamps it with the discarded range (#1079) and a same-position
// --reset leaves it intact.
//
// The existing-row arm also records where the first loss started
// (indexer.GapLostFromSQL), read from the row before this stamp: the old
// checkpoint's last change, which is where the skipped events begin. The
// missing-row arm has no earlier change to read and starts the loss at the
// stamp, which is the rule from before that column existed.
//
// The stamp also sets gap_acked_at = NULL, in the same statement: a new loss
// is never born acknowledged. Without it, a loss stamped in the same second as
// (or, on a skewed clock, before) the acknowledgement of an EARLIER loss would
// read as acknowledged and no alarm would ever fire for it. The column exists
// here because oneRun migrates the schema before any path reaches this.
//
// The stamp is an INSERT…ON DUPLICATE KEY UPDATE, not a bare UPDATE (#1081): the
// stream_state row can vanish between loadStreamState and this stamp (operator
// DELETE, a concurrent pre-#1079 --reset, a concurrent bintrail-pg reset on a
// shared index) — a bare UPDATE would match zero rows without error and the
// subsequent saveCheckpoint would seed a fresh row with NULL gap_lost_* columns:
// checkpoint advanced, loss unrecorded. The existing-row arm updates ONLY the
// gap_lost_* columns and gap_acked_at — the checkpoint advance still lands exclusively in the
// second statement, preserving the stamp-before-advance ordering; the
// missing-row arm seeds the advanced state and the stamp atomically, so on that
// arm the advance cannot land without the stamp. That guarantee is per-arm, not
// per-pair: a row DELETEd between an existing-row stamp and saveCheckpoint is
// re-seeded by saveCheckpoint's INSERT arm without gap_lost_* — a residual
// milliseconds-wide window (vs the minutes-wide one this closes) that only a
// single combined stamp+advance statement would eliminate. Deliberately no RowsAffected check:
// go-sql-driver reports CHANGED rows, not matched, so an identical re-stamp
// within the same UTC_TIMESTAMP() second (supervisor crash-loop) would report 0
// and abort a healthy startup.
func persistGapAutoAdvance(db *sql.DB, advanced *streamState, gapMessage string) error {
	advanced.clearCaughtUp = true // #2556: an old stamp describes skipped coordinates
	args, err := checkpointInsertArgs(advanced)
	if err != nil {
		return fmt.Errorf("failed to persist gap-loss record before auto-advance: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), indexer.WriteTimeout)
	defer cancel()
	if _, err := db.ExecContext(ctx, `
		INSERT INTO stream_state
		    (id, mode, binlog_file, binlog_position, gtid_set, flavor,
		     events_indexed, last_event_time, last_checkpoint, server_id, bintrail_id, source_identity,
		     gap_lost_at, gap_lost_detail, gap_lost_from)
		VALUES (1, ?, ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(), ?, ?, ?, UTC_TIMESTAMP(), ?, UTC_TIMESTAMP())
		ON DUPLICATE KEY UPDATE
		    `+indexer.GapLostFromSQL+`,
		    gap_lost_at     = UTC_TIMESTAMP(),
		    gap_lost_detail = VALUES(gap_lost_detail),
		    gap_acked_at    = NULL`,
		append(args, gapMessage)...); err != nil {
		return fmt.Errorf("failed to persist gap-loss record before auto-advance: %w", err)
	}
	if err := saveCheckpoint(db, advanced); err != nil {
		return fmt.Errorf("failed to save advanced checkpoint: %w", err)
	}
	return nil
}

// resetJumpDetail classifies a --reset checkpoint discard. It returns
// noop=true when the new start position equals the discarded checkpoint —
// nothing was skipped. Otherwise it returns a human-readable description of
// the jumped-over range, suitable for gap_lost_detail. The check is
// deliberately conservative in three ways: cross-mode discards (position→gtid
// or the reverse) have no comparable coordinates and are treated as a jump;
// direction is not inferred, so a reset to an EARLIER position also records a
// loss verdict; and equality is coordinates-only — after a source rebuild
// (RESET MASTER + restore) the same coordinates can name a different history,
// which no checkpoint comparison can see. GTID sets are compared structurally
// with the parser for flavor (MySQL UUID sets vs MariaDB domain-server-seq),
// so formatting differences never fake a jump on either flavor.
func resetJumpDetail(old *streamState, flavor, mode, file string, pos uint32, gtidSet string) (noop bool, detail string) {
	switch {
	case old.mode == "position" && mode == "position":
		if old.binlogFile == file && old.binlogPos == uint64(pos) {
			return true, ""
		}
	case old.mode == "gtid" && mode == "gtid":
		equal := gtidSetsEqual
		if flavor == gomysql.MariaDBFlavor {
			equal = mariadbGTIDSetsEqual
		}
		if equal(old.gtidSet, gtidSet) {
			return true, ""
		}
	}
	return false, fmt.Sprintf(
		"checkpoint discarded via --reset: was %s, restarting at %s; events in between were skipped and are permanently lost",
		describeCheckpoint(old.mode, old.binlogFile, old.binlogPos, old.gtidSet),
		describeCheckpoint(mode, file, uint64(pos), gtidSet))
}

// classifyResetDiscard wraps resetJumpDetail with one refinement: a --reset
// that discarded a POSITION-mode checkpoint and restarted in AUTO-DISCOVERED
// GTID mode (the #1131 first-run path on a gtid_mode=ON source) always lands
// in resetJumpDetail's cross-mode arm, which cannot compare coordinates and
// so reports a jump — stamping gap_lost_at and printing "permanently lost"
// even when the old checkpoint sits exactly at the source's current position,
// i.e. nothing was skipped. That stamp is sticky: it permanently fails
// `status --fail-on-gap` and degrades `verify --check recover` to
// inconclusive, a false-alarm class worse than the noise it prevents.
//
// For exactly that combination (old.mode=="position", new mode=="gtid",
// start point auto-discovered, not operator-specified) the source's current
// binlog position is consulted: old == current ⇒ no-op, no stamp. On any
// discovery error or coordinate inequality the conservative jump
// classification stands — over-reporting a gap is recoverable review noise;
// under-reporting one is silent data loss.
func classifyResetDiscard(old *streamState, flavor, mode, file string, pos uint32, gtidSet string,
	autoDiscovered bool, currentPosition func() (string, uint32, error),
) (noop bool, detail string) {
	noop, detail = resetJumpDetail(old, flavor, mode, file, pos, gtidSet)
	if noop || !autoDiscovered || old.mode != "position" || mode != "gtid" || currentPosition == nil {
		return noop, detail
	}
	curFile, curPos, err := currentPosition()
	if err != nil {
		slog.Warn("could not read the source's current binlog position to refine the reset classification; keeping the conservative gap record",
			"error", err)
		return noop, detail
	}
	if old.binlogFile == curFile && old.binlogPos == uint64(curPos) {
		slog.Info("reset switched position→GTID mode at the source's current coordinates; no events were skipped",
			"file", curFile, "pos", curPos)
		return true, ""
	}
	return noop, detail
}

// persistResetDiscard durably persists a --reset checkpoint discard once the
// new start position is resolved. A jump is recorded exactly like an
// unfillable-gap auto-advance: gap_lost stamp FIRST, then the fresh
// checkpoint (the #402 ordering invariant, via persistGapAutoAdvance),
// user-visible output and the supervisor hook only after the record is
// durable. A no-op discard skipped nothing, so only the fresh checkpoint is
// written and any prior gap_lost record is left untouched; a jump replaces a
// prior record's detail with the reset detail and, being a new loss, withdraws
// any acknowledgement of the prior one (the loss flag itself never clears
// here or anywhere — monitor Stop is the acknowledgment path).
func persistResetDiscard(db *sql.DB, fresh *streamState, noop bool, detail string, hooks *Hooks) error {
	if noop {
		fresh.clearCaughtUp = true // #2556: the reset starts a new capture
		if err := saveCheckpoint(db, fresh); err != nil {
			return fmt.Errorf("failed to persist reset checkpoint: %w", err)
		}
		slog.Info("--reset discarded a checkpoint at the same position; nothing was skipped")
		return nil
	}
	slog.Warn("--reset is skipping binlog history", "detail", detail)
	if err := persistGapAutoAdvance(db, fresh, detail); err != nil {
		return err
	}
	fmt.Printf("Reset: %s\n", detail)
	if hooks != nil && hooks.OnGapAutoAdvance != nil {
		hooks.OnGapAutoAdvance(detail)
	}
	return nil
}

// describeCheckpoint renders a checkpoint's coordinates for human-readable
// loss records: "file:pos" in position mode, "gtid_set <set>" in GTID mode.
func describeCheckpoint(mode, file string, pos uint64, gtidSet string) string {
	if mode == "gtid" {
		if strings.TrimSpace(gtidSet) == "" {
			return "gtid_set (empty)"
		}
		return fmt.Sprintf("gtid_set %s", gtidSet)
	}
	return fmt.Sprintf("%s:%d", file, pos)
}

// ─── TLS configuration ───────────────────────────────────────────────────────────────

// buildTLSConfig is config.BuildTLSConfig: the one TLS builder capture and
// the console's checks share, so they cannot disagree about a mode.
func buildTLSConfig(mode, ca, cert, key, serverName string) (*tls.Config, error) {
	return config.BuildTLSConfig(mode, ca, cert, key, serverName)
}

// connectHelper opens an index or source helper connection honoring --ssl-mode,
// mirroring the binlog syncer's TLS via the same buildTLSConfig. These
// connections carry full row images (PII) and credentials, so --ssl-mode must
// protect them too, not only the replication stream (#946). label names the
// connection in log/error messages.
//
// The connect itself is config.ConnectSSL, shared with the console's checks of
// the same source: under "preferred" it is the SAME explicit two-step as the
// syncer (try TLS, and only if the server genuinely lacks TLS log a loud
// warning and retry in cleartext, never the driver's OWN silent
// AllowFallbackToPlaintext), so every connection that may send data
// unencrypted warns identically. required/verify-* never retry: a
// TLS-incapable server fails closed with an actionable hint.
// sourceFKLoggingEvery is how often a running capture re-reads the source's
// start and cascade setting (metadata.RecordSourceFKLogging): the window
// before a restart that recover-cascade cannot attribute is at most this long.
const sourceFKLoggingEvery = time.Minute

func connectHelper(dsn, label, mode, ca, cert, key string) (*sql.DB, error) {
	// Settings errors first and unwrapped (a bad --ssl-mode or an unreadable
	// --ssl-ca is a local problem): wrapped below they would carry tlsHint's
	// "enable TLS on the server" advice, which points at the wrong fix.
	if _, err := buildTLSConfig(mode, ca, cert, key, config.DSNHost(dsn)); err != nil {
		return nil, err
	}
	// A tls= in the DSN wins (operator override), but under a mandatory
	// --ssl-mode that override can silently WEAKEN the connection (e.g. a stale
	// tls=skip-verify under --ssl-mode=verify-identity: encrypted but
	// unauthenticated). Surface the precedence so it is a conscious choice. The
	// message stays neutral: the DSN's own tls= may also be *stronger* than the
	// mode, and we can't tell which here (#946).
	if tlsHint(mode) != "" && config.DSNHasExplicitTLS(dsn) {
		slog.Warn("this connection's DSN sets its own tls= parameter, which takes "+
			"precedence over --ssl-mode; verify it meets your security requirement",
			"connection", label, "ssl_mode", mode)
	}
	db, err := config.ConnectSSL(dsn, config.SSL{Mode: mode, CA: ca, Cert: cert, Key: key}, func(err error) {
		slog.Warn("server does not support TLS; connecting WITHOUT encryption "+
			"(--ssl-mode preferred) — credentials and data will be sent in cleartext",
			"connection", label, "error", err)
	})
	if err != nil {
		return nil, fmt.Errorf("connect %s%s: %w", label, tlsHint(mode), err)
	}
	return db, nil
}

// SourceConnectError is a failure to open the helper connection to the
// source, which is the first thing a run opens with the source's login: a
// login the source refuses fails here, before the replication connection is
// tried. It reads exactly as the error it holds. It exists because that error
// is the SQL driver's, the same type the index connection fails with, so its
// number alone cannot say which server refused.
type SourceConnectError struct{ Err error }

func (e *SourceConnectError) Error() string { return e.Err.Error() }
func (e *SourceConnectError) Unwrap() error { return e.Err }

// tlsHint returns a parenthetical remediation appended to a helper-connection
// error when --ssl-mode mandates TLS, so a server that lacks TLS fails with an
// actionable message instead of a bare handshake error (#946).
func tlsHint(mode string) string {
	switch mode {
	case "required", "verify-ca", "verify-identity":
		return fmt.Sprintf(" (--ssl-mode=%s requires TLS; enable TLS on the server, "+
			"or use --ssl-mode=preferred to fall back to an unencrypted connection)", mode)
	default:
		return ""
	}
}

// isTLSUnsupportedError is config.IsTLSUnsupportedError: the ONLY condition
// under which --ssl-mode=preferred may retry in cleartext (#947), for the
// helper connections and the binlog syncer alike.
func isTLSUnsupportedError(err error) bool {
	return config.IsTLSUnsupportedError(err)
}

// ─── Start position resolution ───────────────────────────────────────────────

// NormalizeGTIDSet zero-pads each UUID in a GTID set to the standard
// 8-4-4-4-12 format. Some MySQL-compatible services (e.g. Amazon RDS) return
// GTIDs with leading zeros stripped from UUID segments, producing UUIDs shorter
// than 36 characters (e.g. "5512139-1432-11f1-8d8d-0693b428a89b" instead of
// "05512139-1432-11f1-8d8d-0693b428a89b"). The go-mysql library requires
// standard-length UUIDs, so this function normalizes before parsing.
func NormalizeGTIDSet(s string) string {
	// Expected segment lengths in a UUID: 8-4-4-4-12.
	segLens := [5]int{8, 4, 4, 4, 12}

	// A GTID set is comma-separated entries like "uuid:intervals,uuid:intervals".
	entries := strings.Split(s, ",")
	for i, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		// Split "uuid:intervals" at the first colon.
		colon := strings.IndexByte(entry, ':')
		if colon < 0 {
			continue // malformed, let the parser handle it
		}
		uuid := entry[:colon]
		rest := entry[colon:] // includes the ":"

		parts := strings.Split(uuid, "-")
		if len(parts) != 5 {
			continue // not a UUID shape, let the parser handle it
		}

		changed := false
		for j, seg := range parts {
			if len(seg) < segLens[j] {
				parts[j] = strings.Repeat("0", segLens[j]-len(seg)) + seg
				changed = true
			}
		}
		if changed {
			entries[i] = strings.Join(parts, "-") + rest
		} else {
			entries[i] = entry
		}
	}
	return strings.Join(entries, ",")
}

// parseGTIDSetForFlavor parses a GTID set string with the parser for the given
// flavor: ParseMariadbGTIDSet for "mariadb", ParseMysqlGTIDSet otherwise. Both
// library functions return the gomysql.GTIDSet interface (and a true-nil
// interface on error), so this never produces a typed-nil. The caller is
// responsible for any flavor-appropriate normalization first (see
// normalizeGTIDForFlavor).
func parseGTIDSetForFlavor(flavor, s string) (gomysql.GTIDSet, error) {
	if flavor == gomysql.MariaDBFlavor {
		return gomysql.ParseMariadbGTIDSet(s)
	}
	return gomysql.ParseMysqlGTIDSet(s)
}

// normalizeGTIDForFlavor zero-pads UUIDs for MySQL (see NormalizeGTIDSet) and
// leaves MariaDB domain-server-seq GTIDs untouched (they have no UUID to pad).
func normalizeGTIDForFlavor(flavor, s string) string {
	if flavor == gomysql.MariaDBFlavor {
		return s
	}
	return NormalizeGTIDSet(s)
}

// normalizeFlavor canonicalizes a source flavor: empty defaults to MySQL,
// "mysql"/"mariadb" pass through, and anything else is rejected. It is the
// single home for both the empty→mysql default and the supported-flavor check,
// used on checkpoint persistence (saveCheckpoint). One no longer uses it: it
// validates the declared flavor with metadata.NormalizeDeclaredFlavor and
// resolves the real one from the server.
func normalizeFlavor(flavor string) (string, error) {
	switch flavor {
	case "":
		return gomysql.MySQLFlavor, nil
	case gomysql.MySQLFlavor, gomysql.MariaDBFlavor:
		return flavor, nil
	default:
		return "", fmt.Errorf("invalid source flavor %q: must be %q or %q", flavor, gomysql.MySQLFlavor, gomysql.MariaDBFlavor)
	}
}

// resolveStart determines the start position for replication for a MySQL source.
// It is a thin wrapper over resolveStartForFlavor; see that function for the
// full contract. Kept so existing MySQL callers and tests are unchanged.
func resolveStart(
	startFile, startGTID string, startPos uint32,
	saved *streamState,
) (mode, file, gtidStr string, pos uint32, accGTID gomysql.GTIDSet, err error) {
	return resolveStartForFlavor(startFile, startGTID, startPos, saved, gomysql.MySQLFlavor)
}

// resolveStartForFlavor determines the start position for replication. It returns
// the mode ("position" or "gtid"), file, GTID string, pos, and an optional
// pre-parsed GTID set (non-nil only in GTID mode). flavor selects the GTID
// parser; for "mariadb" the set is parsed as domain-server-seq and not UUID
// zero-padded. Position mode returns a true-nil accGTID interface.
func resolveStartForFlavor(
	startFile, startGTID string, startPos uint32,
	saved *streamState, flavor string,
) (mode, file, gtidStr string, pos uint32, accGTID gomysql.GTIDSet, err error) {
	// Saved checkpoint takes priority — makes re-running the same command
	// idempotent (the user doesn't need to remove --start-file to resume).
	// Exception: if the user explicitly requests a *different* mode than the
	// saved checkpoint (e.g. saved=position but --start-gtid given, or
	// saved=gtid but --start-file given), honor the flag to allow seamless
	// mode switching without deleting stream_state.
	if saved != nil {
		if startFile != "" && startGTID != "" {
			return "", "", "", 0, nil, fmt.Errorf("--start-file and --start-gtid are mutually exclusive")
		}

		// A checkpoint written under a different source flavor. flavor is the
		// one the server was detected as (or declared, when detection failed),
		// so "pass the saved flavor" is no longer advice anyone can follow.
		// A GTID checkpoint refuses: its set is written in one dialect and
		// cannot be parsed in the other, and continuing would persist a mixed
		// state. A position checkpoint follows the server: file and offset mean
		// the same thing in both flavors, and the case this exists for is a
		// MariaDB an older build captured under the old "mysql" default. The
		// next checkpoint records the new flavor. Rows predating the column read
		// back as the migration default 'mysql'; an empty flavor (defensive)
		// adopts silently. --reset clears the checkpoint (saved == nil).
		if saved.flavor != "" && saved.flavor != flavor {
			if saved.mode == "gtid" {
				return "", "", "", 0, nil, fmt.Errorf(
					"saved checkpoint is a %s GTID set, but the source is %s; a GTID set cannot carry over between the two. "+
						"Check that --source-dsn points at the server this index was captured from, or run with --reset to start fresh "+
						"(the skipped range is recorded as permanently lost)",
					saved.flavor, flavor)
			}
			slog.Warn("saved checkpoint was written under another source flavor; resuming at the same binlog position as the detected flavor",
				"saved_flavor", saved.flavor, "flavor", flavor, "file", saved.binlogFile, "pos", saved.binlogPos)
		}

		// Detect mode switch: user explicitly requests a different mode.
		switchToGTID := saved.mode == "position" && startGTID != "" && startFile == ""
		switchToPosition := saved.mode == "gtid" && startFile != "" && startGTID == ""

		if switchToGTID {
			slog.Warn("switching from position mode to GTID mode", "old_file", saved.binlogFile, "old_pos", saved.binlogPos)
			startGTID = normalizeGTIDForFlavor(flavor, startGTID)
			gs, parseErr := parseGTIDSetForFlavor(flavor, startGTID)
			if parseErr != nil {
				return "", "", "", 0, nil, fmt.Errorf("invalid --start-gtid: %w", parseErr)
			}
			return "gtid", "", startGTID, 0, gs, nil
		}
		if switchToPosition {
			slog.Warn("switching from GTID mode to position mode", "old_gtid_set", saved.gtidSet)
			return "position", startFile, "", startPos, nil, nil
		}

		// Same mode or no flags — resume from saved state.
		if startFile != "" || startGTID != "" {
			slog.Warn("checkpoint exists; ignoring --start-file/--start-gtid and resuming from saved state")
		}
		if saved.mode == "gtid" {
			// flavor is authoritative here: the guard above refuses a GTID
			// checkpoint whose flavor is set and differs.
			normalized := normalizeGTIDForFlavor(flavor, saved.gtidSet)
			slog.Info("resuming from GTID set", "gtid_set", normalized, "flavor", flavor)
			gs, parseErr := parseGTIDSetForFlavor(flavor, normalized)
			if parseErr != nil {
				return "", "", "", 0, nil, fmt.Errorf("invalid saved gtid_set %q: %w", saved.gtidSet, parseErr)
			}
			return "gtid", "", normalized, 0, gs, nil
		}
		// stream_state.binlog_position is BIGINT UNSIGNED but COM_BINLOG_DUMP
		// carries the offset as uint32, so a checkpoint past 4GiB (a single
		// transaction larger than max_binlog_size delays rotation until commit)
		// cannot be addressed in position mode. Casting would silently wrap to
		// an arbitrary earlier offset and re-index history; fail loud instead.
		//
		// NOTE (#845): every current writer of binlogPos derives it from
		// replication.EventHeader.LogPos, itself a uint32 wire field, so
		// saved.binlogPos can in practice never exceed math.MaxUint32 through
		// this codebase's own capture path — the wraparound happens upstream,
		// at the source, before this value is ever read here. The guard that
		// actually catches the wrap is in parser.StreamParser.Run
		// (internal/parser/stream.go): it detects a same-file LogPos going
		// backward with no intervening RotateEvent and fails loud LIVE, during
		// streaming, before a corrupt checkpoint can ever be persisted. This
		// check is kept as cheap defensive insurance (a hand-edited
		// stream_state row, or a future writer that stops deriving from
		// LogPos) — it must not be relied on as the primary fix.
		if saved.binlogPos > math.MaxUint32 {
			return "", "", "", 0, nil, fmt.Errorf(
				"saved binlog position %d in %q exceeds 4GiB, the COM_BINLOG_DUMP protocol limit for position-mode resume; "+
					"switch to GTID mode, which has no such limit: pass --start-gtid with the source's current executed GTID set (%s)",
				saved.binlogPos, saved.binlogFile, parser.GTIDExecutedHint(flavor))
		}
		slog.Info("resuming from position", "file", saved.binlogFile, "pos", saved.binlogPos)
		return "position", saved.binlogFile, "", uint32(saved.binlogPos), nil, nil
	}

	// No checkpoint — use flags for initial start position (first run).
	if startFile != "" && startGTID != "" {
		return "", "", "", 0, nil, fmt.Errorf("--start-file and --start-gtid are mutually exclusive")
	}
	if startGTID != "" {
		startGTID = normalizeGTIDForFlavor(flavor, startGTID)
		gs, parseErr := parseGTIDSetForFlavor(flavor, startGTID)
		if parseErr != nil {
			return "", "", "", 0, nil, fmt.Errorf("invalid --start-gtid: %w", parseErr)
		}
		return "gtid", "", startGTID, 0, gs, nil
	}
	if startFile != "" {
		return "position", startFile, "", startPos, nil, nil
	}

	return "", "", "", 0, nil, fmt.Errorf(
		"no start position specified and no saved stream state found; " +
			"provide --start-file or --start-gtid to begin streaming")
}

// resolveStartWithAutoDiscoverForFlavor wraps resolveStartForFlavor with an
// auto-discover fallback for the first-run, no-flags case. When neither
// --start-file nor --start-gtid is set AND no checkpoint exists yet, the
// provided callbacks are invoked to query the source's current coordinates
// (matching the behavior of `bintrail agent` BYOS mode); they are typically
// config.CurrentGTIDExecuted / config.CurrentBinlogPosition over sourceDB, and
// exist as callbacks so the discovery side-effect can be unit-tested without a
// real *sql.DB.
//
// All other paths (saved checkpoint, explicit flags, mutually-exclusive flags,
// invalid GTID, etc.) delegate to resolveStartForFlavor unchanged. flavor is
// threaded into resolveStartForFlavor so saved/flag GTID sets parse with the
// right flavor.
//
// gtidAutoDiscover is tried BEFORE the position callback. The caller picks it
// by flavor: config.CurrentGTIDExecuted for MySQL, config.CurrentMariaDBGTIDPos
// (@@gtid_binlog_pos) for MariaDB. A non-empty set selects GTID mode (parsed
// with the same flavor-aware parser as the --start-gtid branch), so a fresh
// stream checkpoints in GTID mode and live-source verify works out of the box
// (#1131 for MySQL; MariaDB since verify compares @@gtid_binlog_pos per
// domain). A gtidAutoDiscover ERROR is fatal, not a fallback: an operator on a
// GTID source must not silently end up in position mode.
//
// An EMPTY set means different things per flavor:
//   - MySQL (gtid_mode not ON, or zero transactions): fall back to the
//     position callback, unchanged. A MySQL binlog can hold transactions
//     without GTIDs (written before gtid_mode was turned on), so a GTID start
//     from an empty set could replay them.
//   - MariaDB (a server that has written no transaction yet): every MariaDB
//     transaction carries a GTID, so an empty binlog GTID state means the
//     binlog holds no transaction and a GTID start from the empty set is
//     exactly "from now on". The position callback still runs first as a
//     probe: log_bin=OFF also empties @@gtid_binlog_pos, and the probe is what
//     names that.
func resolveStartWithAutoDiscoverForFlavor(
	startFile, startGTID string, startPos uint32,
	saved *streamState, flavor string,
	autoDiscover func() (string, uint32, error),
	gtidAutoDiscover func() (string, error),
) (mode, file, gtidStr string, pos uint32, accGTID gomysql.GTIDSet, err error) {
	mode, file, gtidStr, pos, accGTID, err = resolveStartForFlavor(startFile, startGTID, startPos, saved, flavor)
	if err == nil {
		return
	}
	// Only fall back to auto-discover when the failure is the specific
	// "no start position" case (saved == nil and no flags). Other errors
	// (mutually-exclusive flags, invalid GTID, corrupt saved state) must
	// propagate so the operator sees the real problem.
	if saved != nil || startFile != "" || startGTID != "" {
		return
	}
	if gtidAutoDiscover != nil {
		set, dErr := gtidAutoDiscover()
		if dErr != nil {
			if flavor == gomysql.MariaDBFlavor {
				return "", "", "", 0, nil, fmt.Errorf("auto-discover MariaDB GTID position (@@gtid_binlog_pos): %w", dErr)
			}
			return "", "", "", 0, nil, fmt.Errorf("auto-discover executed GTID set: %w", dErr)
		}
		if set != "" {
			set = normalizeGTIDForFlavor(flavor, set)
			gs, parseErr := parseGTIDSetForFlavor(flavor, set)
			if parseErr != nil {
				return "", "", "", 0, nil, fmt.Errorf("auto-discovered %s %q is unparseable: %w", gtidDiscoverySource(flavor), set, parseErr)
			}
			return "gtid", "", set, 0, gs, nil
		}
		if flavor == gomysql.MariaDBFlavor {
			// The probe is the only thing that tells "nothing written yet"
			// from log_bin=OFF here, so it is required, never skipped.
			if autoDiscover == nil {
				return "", "", "", 0, nil, fmt.Errorf("MariaDB @@gtid_binlog_pos is empty and no binlog position probe is wired to confirm log_bin is ON")
			}
			if _, _, pErr := autoDiscover(); pErr != nil {
				return "", "", "", 0, nil, fmt.Errorf("auto-discover binlog position: %w", pErr)
			}
			gs, parseErr := parseGTIDSetForFlavor(flavor, "")
			if parseErr != nil {
				return "", "", "", 0, nil, fmt.Errorf("empty MariaDB GTID set: %w", parseErr)
			}
			return "gtid", "", "", 0, gs, nil
		}
		// MySQL, empty set: fall through to position discovery below.
	}
	if autoDiscover == nil {
		return // the original "no start position" error
	}
	af, ap, dErr := autoDiscover()
	if dErr != nil {
		return "", "", "", 0, nil, fmt.Errorf("auto-discover binlog position: %w", dErr)
	}
	return "position", af, "", ap, nil, nil
}

// emptyAsWord renders an empty GTID set readably in durable loss messages.
func emptyAsWord(set string) string {
	if strings.TrimSpace(set) == "" {
		return "(empty)"
	}
	return set
}

// captureFromPosition reads the source's binlog position for the capture
// start a fresh GTID run records (#2606); a variable so a test can write to
// the source just before it, which only a read made after the start set
// sees.
var captureFromPosition = config.CurrentBinlogPosition

// gtidStartAnchor records the source's binlog coordinates for a fresh
// GTID-mode start, so its first checkpoint carries a binlog_file. Without one
// the checkpoint has an empty binlog_file until the first row event, both resume
// cleanups (deleteEventsSinceCheckpoint, deleteEventsSinceCheckpointGTID) skip
// an empty file, and a crash after the first batch but before the next
// checkpoint duplicates that batch on restart.
//
// wrap reads the position BEFORE the GTID set, so nearly every transaction
// the stream will receive (the ones missing from that set) sits at or past
// the position, which is what the position-keyed cleanup deletes. Not quite
// all on MySQL: a transaction is written to the binlog shortly before it
// joins gtid_executed, so one can sit just below the position and still be
// missing from the set. In the same file the straggler pass catches it; only
// if the file rotated between the two reads can it come back once more after
// a crash. That residue duplicates, it never loses.
//
// The coordinates only bound the cleanup from above. What keeps it from
// touching older history in the same index is the fresh dedup floor
// (freshDedupFloor), set for every run that starts without a checkpoint.
type gtidStartAnchor struct {
	file string
	pos  uint32
	err  error
	read bool
}

func (a *gtidStartAnchor) wrap(position func() (string, uint32, error), gtid func() (string, error)) func() (string, error) {
	return func() (string, error) {
		a.read = true
		a.file, a.pos, a.err = position()
		return gtid()
	}
}

// seed returns the coordinates to seed the checkpoint with, ok=false when
// the position was never read or could not be read.
func (a *gtidStartAnchor) seed() (string, uint32, bool) {
	if !a.read || a.err != nil || a.file == "" {
		return "", 0, false
	}
	return a.file, a.pos, true
}

// gtidDiscoverySource names the server variable a fresh GTID start is read
// from, for logs and errors.
func gtidDiscoverySource(flavor string) string {
	if flavor == gomysql.MariaDBFlavor {
		return "gtid_binlog_pos"
	}
	return "gtid_executed"
}

// gtidAutoDiscoverFor returns the first-run GTID discovery for the resolved
// flavor: @@gtid_binlog_pos on MariaDB, @@gtid_executed (gated on gtid_mode=ON)
// on MySQL. See resolveStartWithAutoDiscoverForFlavor for what each empty
// value means.
func gtidAutoDiscoverFor(flavor string, sourceDB *sql.DB) func() (string, error) {
	if flavor == gomysql.MariaDBFlavor {
		return func() (string, error) { return config.CurrentMariaDBGTIDPos(sourceDB) }
	}
	return func() (string, error) { return config.CurrentGTIDExecuted(sourceDB) }
}

// autoDiscoveredGTIDLine logs a first-run GTID start and returns the terminal
// line for it. The MySQL line is byte-identical to the one before MariaDB
// started in GTID mode. The full set goes to the structured log; the terminal
// line is truncated (a long-lived multi-source server's set can span many
// blocks).
func autoDiscoveredGTIDLine(flavor, set string) string {
	if flavor != gomysql.MariaDBFlavor {
		slog.Info("auto-discovered executed GTID set (gtid_mode=ON)", "gtid_set", set)
		return fmt.Sprintf("Start position: auto-discovered GTID set %s ✓\n", truncateForDisplay(set, 120))
	}
	if set == "" {
		slog.Info("MariaDB source has written no transaction yet (@@gtid_binlog_pos is empty); starting in GTID mode from the empty set")
		return "Start position: GTID mode, from the first transaction (the source has written none yet) ✓\n"
	}
	slog.Info("auto-discovered MariaDB GTID position (@@gtid_binlog_pos)", "gtid_set", set)
	return fmt.Sprintf("Start position: GTID mode, from %s ✓\n", truncateForDisplay(set, 120))
}

// truncateForDisplay shortens s for a single terminal line. GTID sets are
// ASCII, so byte slicing cannot split a rune. Callers log the full value via
// slog before printing the truncated form.
func truncateForDisplay(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "… (truncated; full set in the log)"
}

// ─── Gap detection ──────────────────────────────────────────────────────────────

// gapResult describes a binlog gap between the saved checkpoint and the source.
type gapResult struct {
	HasGap   bool   // true if a gap exists between checkpoint and source
	Fillable bool   // true if the gap can be filled (binlogs still available)
	Message  string // human-readable description of the gap

	// The earliest available binlog: where an unfillable position-mode gap
	// restarts, and, on a resume that fits (RebuildUndetectable), where the
	// restart goes if the checkpoint's file proves to be another file (#2172).
	EarliestFile string
	EarliestPos  uint32

	// For unfillable gaps in GTID mode: the purged GTID set to use as base.
	PurgedGTIDSet string

	// RebuildUndetectable is set by position-mode gap detection when it resumes
	// reading from an existing binlog at a valid offset (no gap, or a fillable
	// gap). In that case a source rebuild (RESET MASTER + restore) that regrew a
	// same-named binlog past the checkpoint offset is INVISIBLE here — the file
	// exists and checkpointPos <= size, so the check passes and the stream reads
	// a potentially DIFFERENT history. GTID mode detects this divergence (the
	// executed-set comparison in detectGTIDGap); position mode has no identity
	// signal at gap-detection time. Callers surface this as an escalated warning.
	// Never set by the GTID detectors — GTID resumes stay false.
	RebuildUndetectable bool

	// CheckpointPastEnd is set by position-mode gap detection when the
	// checkpoint's file still exists but is shorter than the checkpoint
	// position. Two causes look identical here: the source lost the file's
	// tail in a crash (sync_binlog != 1), or its numbering started over and
	// reused the name. The resume cleanup must not claim either (#2170).
	CheckpointPastEnd bool
}

// detectPositionGap queries the source MySQL for available binary logs and
// checks whether the checkpoint file still exists. Returns a gapResult.
// timeout caps how long SHOW BINARY LOGS may take — RDS instances with many
// binlog files can take >10s, so callers should pass a generous value.
func detectPositionGap(sourceDB *sql.DB, checkpointFile string, checkpointPos uint32, timeout time.Duration) (*gapResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	rows, err := sourceDB.QueryContext(ctx, "SHOW BINARY LOGS")
	if err != nil {
		return nil, fmt.Errorf("SHOW BINARY LOGS: %w", err)
	}
	defer rows.Close()

	// SHOW BINARY LOGS returns varying columns across MySQL versions;
	// we only need the first two (Log_name, File_size).
	cols, colErr := rows.Columns()
	if colErr != nil {
		return nil, fmt.Errorf("SHOW BINARY LOGS columns: %w", colErr)
	}
	if len(cols) < 2 {
		return nil, fmt.Errorf("SHOW BINARY LOGS returned %d columns, expected at least 2", len(cols))
	}

	type binlogEntry struct {
		name string
		size int64
	}
	var logs []binlogEntry
	for rows.Next() {
		var name string
		var size int64
		vals := make([]any, len(cols))
		vals[0] = &name
		vals[1] = &size
		for i := 2; i < len(cols); i++ {
			vals[i] = new(sql.RawBytes)
		}
		if err := rows.Scan(vals...); err != nil {
			return nil, fmt.Errorf("scan SHOW BINARY LOGS: %w", err)
		}
		logs = append(logs, binlogEntry{name, size})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate SHOW BINARY LOGS: %w", err)
	}
	if len(logs) == 0 {
		return nil, fmt.Errorf("SHOW BINARY LOGS returned no results")
	}

	// Check if the checkpoint file exists in the list.
	for _, l := range logs {
		if l.name == checkpointFile {
			// File exists but checkpoint position exceeds file size — the file
			// may have been regenerated (e.g., RESET MASTER). Treat as unfillable.
			if int64(checkpointPos) > l.size {
				return &gapResult{
					HasGap:            true,
					Fillable:          false,
					CheckpointPastEnd: true,
					EarliestFile:      logs[0].name,
					EarliestPos:       4,
					Message: fmt.Sprintf(
						"binlog gap: file %s exists but checkpoint position %d exceeds file size %d; "+
							"file may have been regenerated after RESET MASTER",
						checkpointFile, checkpointPos, l.size),
				}, nil
			}
			// File still exists and position is valid — gap is fillable.
			// Either way we resume reading the existing file from checkpointPos,
			// so a same-named regrown binlog after a source rebuild is undetectable
			// here (see gapResult.RebuildUndetectable).
			// EarliestFile is set here too: when the file under this name
			// turns out to be another file (#2172), the restart begins there.
			currentFile := logs[len(logs)-1].name
			if checkpointFile == currentFile {
				return &gapResult{HasGap: false, RebuildUndetectable: true, EarliestFile: logs[0].name, EarliestPos: 4}, nil
			}
			return &gapResult{
				HasGap:              true,
				Fillable:            true,
				RebuildUndetectable: true,
				EarliestFile:        logs[0].name,
				EarliestPos:         4,
				Message: fmt.Sprintf(
					"gap detected: checkpoint is at %s:%d, source is at %s; replaying missed events",
					checkpointFile, checkpointPos, currentFile),
			}, nil
		}
	}

	// File not found — binlogs have been purged.
	earliest := logs[0]
	return &gapResult{
		HasGap:       true,
		Fillable:     false,
		EarliestFile: earliest.name,
		EarliestPos:  4, // first 4 bytes are the magic number header, not event data
		Message: fmt.Sprintf(
			"binlog gap detected but CANNOT be filled: required file %s has been purged; "+
				"earliest available binlog is %s; events between these positions are permanently lost",
			checkpointFile, earliest.name),
	}, nil
}

// gtidSetsEqual parses two GTID set strings and compares them structurally,
// avoiding false mismatches from formatting differences (UUID case, ordering).
// Returns false (not an error) if either string cannot be parsed as a valid
// GTID set — the caller should treat this as "not equal" and proceed with
// gap detection.
func gtidSetsEqual(a, b string) bool {
	if a == "" && b == "" {
		return true
	}
	ga, err := gomysql.ParseMysqlGTIDSet(NormalizeGTIDSet(a))
	if err != nil {
		slog.Debug("gtidSetsEqual: failed to parse first GTID set", "gtid_set", a, "error", err)
		return false
	}
	gb, err := gomysql.ParseMysqlGTIDSet(NormalizeGTIDSet(b))
	if err != nil {
		slog.Debug("gtidSetsEqual: failed to parse second GTID set", "gtid_set", b, "error", err)
		return false
	}
	return ga.Equal(gb)
}

// detectGTIDGap queries the source MySQL for @@gtid_purged and @@gtid_executed,
// then checks whether the checkpoint GTID set requires any purged GTIDs.
// timeout caps how long the GTID system-variable queries may take.
func detectGTIDGap(sourceDB *sql.DB, checkpointGTID string, timeout time.Duration) (*gapResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	checkpointGTID = NormalizeGTIDSet(strings.TrimSpace(checkpointGTID))

	var purgedStr, executedStr string
	if err := sourceDB.QueryRowContext(ctx, "SELECT @@gtid_purged").Scan(&purgedStr); err != nil {
		return nil, fmt.Errorf("query @@gtid_purged: %w", err)
	}
	if err := sourceDB.QueryRowContext(ctx, "SELECT @@gtid_executed").Scan(&executedStr); err != nil {
		return nil, fmt.Errorf("query @@gtid_executed: %w", err)
	}

	purgedStr = NormalizeGTIDSet(strings.TrimSpace(purgedStr))
	executedStr = NormalizeGTIDSet(strings.TrimSpace(executedStr))

	// If purged is empty, all GTIDs are still available.
	if purgedStr == "" {
		if gtidSetsEqual(checkpointGTID, executedStr) {
			return &gapResult{HasGap: false}, nil
		}
		return &gapResult{
			HasGap:   true,
			Fillable: true,
			Message:  "gap detected: checkpoint GTID set is behind source @@gtid_executed; replaying missed events",
		}, nil
	}

	if checkpointGTID == "" {
		return nil, fmt.Errorf("checkpoint GTID set is empty; cannot perform gap detection")
	}

	// Parse both GTID sets.
	checkpoint, err := gomysql.ParseMysqlGTIDSet(checkpointGTID)
	if err != nil {
		return nil, fmt.Errorf("parse checkpoint GTID set: %w", err)
	}
	purged, err := gomysql.ParseMysqlGTIDSet(purgedStr)
	if err != nil {
		return nil, fmt.Errorf("parse @@gtid_purged: %w", err)
	}

	cpSet, ok := checkpoint.(*gomysql.MysqlGTIDSet)
	if !ok {
		return nil, fmt.Errorf("unexpected GTID set type %T from checkpoint parse", checkpoint)
	}
	purgedSet, ok := purged.(*gomysql.MysqlGTIDSet)
	if !ok {
		return nil, fmt.Errorf("unexpected GTID set type %T from purged parse", purged)
	}

	// Check if the stream would need any purged GTIDs on resume. MySQL sends
	// all GTIDs NOT in the checkpoint set, so we must check two directions:
	//
	// 1. Forward: for each UUID in the checkpoint, does the purged set contain
	//    any transaction IDs that the checkpoint doesn't have? If so, MySQL
	//    would need to send those GTIDs but they've been purged.
	// 2. Reverse: are there UUIDs in the purged set that the checkpoint has
	//    never seen? MySQL would try to send all of that UUID's GTIDs, but
	//    some have been purged.
	needsPurged := false

	// Direction 1: for each UUID in the purged set, check if the checkpoint
	// fully covers all purged intervals. If the checkpoint doesn't contain all
	// purged GTIDs for a UUID, MySQL would need to send them but they're gone.
	// This correctly handles non-contiguous intervals (e.g., checkpoint has
	// uuid:1-100,200-300 but purged has uuid:1-150 — GTIDs 101-150 are lost).
	//
	// Direction 2 (inline): if a purged UUID is absent from the checkpoint
	// entirely, MySQL would try to send all of that UUID's GTIDs.
	//
	// go-mysql v1.15.0+ shapes MysqlGTIDSet as map[uuid]map[tag]intervals to
	// carry MySQL 8.4 tagged GTIDs; untagged GTIDs live under the zero Tag, so
	// on an untagged source the inner loop runs exactly once per UUID and
	// reduces to the old per-UUID interval check. A tag present in the purged
	// set but absent from the checkpoint is the tagged analog of Direction 2.
	for uuid, purgedTags := range *purgedSet {
		cpTags, exists := (*cpSet)[uuid]
		if !exists {
			// Purged UUID the checkpoint has never seen.
			needsPurged = true
			break
		}
		for tag, purgedIntervals := range purgedTags {
			if len(purgedIntervals) == 0 {
				continue
			}
			cpIntervals, ok := cpTags[tag]
			if !ok || len(cpIntervals) == 0 {
				needsPurged = true
				break
			}
			// Check if the checkpoint's intervals fully contain the purged
			// intervals. IntervalSlice.Contain(sub) returns true if sub is a
			// subset of s.
			if !cpIntervals.Contain(purgedIntervals) {
				needsPurged = true
				break
			}
		}
		if needsPurged {
			break
		}
	}

	if needsPurged {
		return &gapResult{
			HasGap:        true,
			Fillable:      false,
			PurgedGTIDSet: purgedStr,
			Message: fmt.Sprintf(
				"GTID gap detected but CANNOT be filled: required GTIDs have been purged from the source; "+
					"purged set: %s; events in the purged range are permanently lost",
				purgedStr),
		}, nil
	}

	// Checkpoint is ahead of (or equal to) the purged set — gap is fillable.
	if gtidSetsEqual(checkpointGTID, executedStr) {
		return &gapResult{HasGap: false}, nil
	}
	return &gapResult{
		HasGap:   true,
		Fillable: true,
		Message:  "gap detected: checkpoint GTID set is behind source @@gtid_executed; replaying missed events",
	}, nil
}

// detectMariaDBGTIDGap is the MariaDB analog of detectGTIDGap. MariaDB has no
// @@gtid_purged, so the purge floor is derived from BINLOG_GTID_POS(<earliest
// surviving binlog>, 4) — the GTID state recorded at the start of the oldest
// binlog the source still has. Every GTID strictly before that floor is gone.
// The floor is empty when nothing has been purged (the very first binlog, whose
// starting state is "nothing executed", still exists).
//
// The three one-shot queries — SHOW BINARY LOGS, BINLOG_GTID_POS, and
// @@gtid_binlog_pos (the executed set, MariaDB's @@gtid_executed analog) — are
// bounded by timeout.
func detectMariaDBGTIDGap(sourceDB *sql.DB, checkpointGTID string, timeout time.Duration) (*gapResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	checkpointGTID = strings.TrimSpace(checkpointGTID)

	// 1. The oldest surviving binlog (first row of SHOW BINARY LOGS).
	earliestFile, err := earliestBinlogFile(ctx, sourceDB)
	if err != nil {
		return nil, err
	}

	// 2. The purge floor: the GTID state at the start of that file. BINLOG_GTID_POS
	//    returns SQL NULL (not an empty string) when the oldest binlog is the
	//    first-ever one — i.e. nothing has been purged — so scan through a
	//    NullString and treat NULL as "no floor". A plain string Scan would error
	//    on NULL, which is the common no-purge case.
	var floorNS sql.NullString
	if err := sourceDB.QueryRowContext(ctx, "SELECT BINLOG_GTID_POS(?, 4)", earliestFile).Scan(&floorNS); err != nil {
		return nil, fmt.Errorf("query BINLOG_GTID_POS(%q, 4): %w", earliestFile, err)
	}
	floorStr := strings.TrimSpace(floorNS.String)

	// 3. The executed set.
	var executedStr string
	if err := sourceDB.QueryRowContext(ctx, "SELECT @@gtid_binlog_pos").Scan(&executedStr); err != nil {
		return nil, fmt.Errorf("query @@gtid_binlog_pos: %w", err)
	}
	executedStr = strings.TrimSpace(executedStr)

	// Nothing purged: every GTID is still available, so the only question is
	// whether the checkpoint is caught up or merely behind.
	if floorStr == "" {
		if mariadbGTIDSetsEqual(checkpointGTID, executedStr) {
			return &gapResult{HasGap: false}, nil
		}
		return &gapResult{
			HasGap:   true,
			Fillable: true,
			Message:  "gap detected: checkpoint MariaDB GTID set is behind source @@gtid_binlog_pos; replaying missed events",
		}, nil
	}

	// An empty checkpoint is legitimate here (unlike MySQL's detectGTIDGap): a
	// capture started on a MariaDB that had written nothing yet holds the empty
	// set until its first transaction. It means "saw nothing", which parses to
	// an empty set and fails the per-domain coverage check below in every
	// domain of the floor: an unfillable gap, not a refusal.
	checkpoint, err := parseMariadbSet(checkpointGTID)
	if err != nil {
		return nil, fmt.Errorf("parse checkpoint GTID set: %w", err)
	}
	floor, err := parseMariadbSet(floorStr)
	if err != nil {
		return nil, fmt.Errorf("parse purge floor (BINLOG_GTID_POS): %w", err)
	}

	// The gap is unfillable iff the checkpoint has NOT seen everything up to the
	// purge floor: some purged GTID the checkpoint never indexed is permanently
	// gone. PurgedGTIDSet carries the floor so the caller can auto-advance to it.
	if !mariadbCheckpointCoversFloor(checkpoint, floor) {
		return &gapResult{
			HasGap:        true,
			Fillable:      false,
			PurgedGTIDSet: floorStr,
			Message: fmt.Sprintf(
				"MariaDB GTID gap detected but CANNOT be filled: required GTIDs have been purged from the source "+
					"(purge floor %s is beyond checkpoint %s); events in the purged range are permanently lost",
				floorStr, emptyAsWord(checkpointGTID)),
		}, nil
	}

	// Checkpoint covers the floor — any gap is fillable.
	if mariadbGTIDSetsEqual(checkpointGTID, executedStr) {
		return &gapResult{HasGap: false}, nil
	}
	return &gapResult{
		HasGap:   true,
		Fillable: true,
		Message:  "gap detected: checkpoint MariaDB GTID set is behind source @@gtid_binlog_pos; replaying missed events",
	}, nil
}

// earliestBinlogFile returns the name of the oldest binlog the source still
// retains — the first row of SHOW BINARY LOGS (both MySQL and MariaDB order it
// oldest-first). The column-tolerant scan mirrors detectPositionGap: only the
// first column (Log_name) is needed, and extra columns vary across versions.
func earliestBinlogFile(ctx context.Context, sourceDB *sql.DB) (string, error) {
	rows, err := sourceDB.QueryContext(ctx, "SHOW BINARY LOGS")
	if err != nil {
		return "", fmt.Errorf("SHOW BINARY LOGS: %w", err)
	}
	defer rows.Close()

	cols, colErr := rows.Columns()
	if colErr != nil {
		return "", fmt.Errorf("SHOW BINARY LOGS columns: %w", colErr)
	}
	if len(cols) < 1 {
		return "", fmt.Errorf("SHOW BINARY LOGS returned no columns")
	}

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return "", fmt.Errorf("iterate SHOW BINARY LOGS: %w", err)
		}
		return "", fmt.Errorf("SHOW BINARY LOGS returned no results")
	}

	var name string
	vals := make([]any, len(cols))
	vals[0] = &name
	for i := 1; i < len(cols); i++ {
		vals[i] = new(sql.RawBytes)
	}
	if err := rows.Scan(vals...); err != nil {
		return "", fmt.Errorf("scan SHOW BINARY LOGS: %w", err)
	}
	return name, nil
}

// parseMariadbSet parses a MariaDB GTID set string into the concrete
// *MariadbGTIDSet — the gap logic needs the per-domain map, not the interface.
func parseMariadbSet(s string) (*gomysql.MariadbGTIDSet, error) {
	set, err := gomysql.ParseMariadbGTIDSet(s)
	if err != nil {
		return nil, err
	}
	ms, ok := set.(*gomysql.MariadbGTIDSet)
	if !ok {
		return nil, fmt.Errorf("unexpected GTID set type %T from MariaDB parse", set)
	}
	return ms, nil
}

// mariadbGTIDSetsEqual parses two MariaDB GTID set strings and compares them
// structurally, so ordering differences never cause a false mismatch. It returns
// false (not an error) on a parse failure — the caller treats that as "not equal"
// and proceeds with gap detection. The MariaDB sibling of gtidSetsEqual.
//
// Like the MySQL gtidSetsEqual, this uses go-mysql's set Equal, which keys by
// (domain, server). Its only failure mode here is reporting "behind, replaying"
// when the stream is actually caught up — harmless: the syncer resumes from the
// checkpoint, finds nothing past it, and tails live. The unfillable decision (the
// path that records permanent data loss) uses mariadbCheckpointCoversFloor, which
// is server-agnostic.
func mariadbGTIDSetsEqual(a, b string) bool {
	if a == "" && b == "" {
		return true
	}
	ga, err := gomysql.ParseMariadbGTIDSet(a)
	if err != nil {
		slog.Debug("mariadbGTIDSetsEqual: failed to parse first GTID set", "gtid_set", a, "error", err)
		return false
	}
	gb, err := gomysql.ParseMariadbGTIDSet(b)
	if err != nil {
		slog.Debug("mariadbGTIDSetsEqual: failed to parse second GTID set", "gtid_set", b, "error", err)
		return false
	}
	return ga.Equal(gb)
}

// mariadbCheckpointCoversFloor reports whether the checkpoint has already seen
// every GTID at or below the purge floor — i.e. resuming from the checkpoint will
// not require any GTID the source has purged.
//
// It compares the sequence number PER DOMAIN and deliberately ignores the
// server_id, because a MariaDB GTID sequence is domain-GLOBAL: within one
// replication domain the sequence increments monotonically regardless of which
// server writes the event. So the next GTID a checkpoint at domainSeq needs is
// domainSeq+1, which is still available iff checkpointSeq >= floorSeq. This is
// the "per-domain seq >= other.seq" semantics gate #1 was designed around.
//
// go-mysql v1.15.0+ holds ONE GTID per domain in MariadbGTIDSet, matching
// MariaDB's own position semantics (@@gtid_binlog_pos and BINLOG_GTID_POS
// carry exactly one GTID per domain), so the domain's frontier is the entry
// itself — the old max-across-servers aggregation has no input to aggregate
// anymore. Upstream's set-level Contain now performs this same
// ignore-the-server_id comparison (pre-v1.15.0 it re-keyed by (domain,
// server) and false-alarmed across a failover); the explicit loop is kept
// because this check is a data-loss gate — the comparison it performs should
// be readable here, not inherited from a dependency's semantics.
//
// Legacy-checkpoint corner: a checkpoint accumulated by go-mysql <= v1.14.0
// after a mid-capture primary failover could serialize TWO server_ids for one
// domain (its set was keyed by (domain, server), serialized in map order).
// v1.15.0+ parses such a string by collapsing the domain to the LAST entry,
// warning "out of order binlog" when the higher sequence came first. The
// mid-capture failover topology remains explicitly untested either way
// (docs/mariadb.md); a fresh checkpoint clears the legacy shape.
func mariadbCheckpointCoversFloor(checkpoint, floor *gomysql.MariadbGTIDSet) bool {
	for domain, floorGTID := range floor.Sets {
		cpGTID, ok := checkpoint.Sets[domain]
		if !ok {
			// The source purged GTIDs in a domain the checkpoint never indexed —
			// those events are unreachable.
			return false
		}
		if cpGTID.SequenceNumber < floorGTID.SequenceNumber {
			return false
		}
	}
	return true
}

// ─── Stream loop ────────────────────────────────────────────────────────────────

// The caps on how much of ONE source transaction capture holds in an open
// index transaction before it makes what it has visible anyway (#2391): see
// indexer.DefaultMaxTxnRows. Each split is counted in
// bintrail_stream_transaction_splits_total and the first one logged.
// Variables so a test can shrink them; they are not configuration.
var (
	maxTxnRows = indexer.DefaultMaxTxnRows
	maxTxnOpen = indexer.DefaultMaxTxnOpen
)

// commitWithin is how long complete transactions wait for a batch to fill
// before they are committed anyway (#2666): see indexer.DefaultCommitWithin.
// Called when a capture loop starts, never at package initialization: an env
// file's BINTRAIL_COMMIT_WITHIN is applied to the environment after that. A
// variable so a test can change it.
var commitWithin = indexer.CommitWithinFromEnv

// checkpointSoonest is how soon after one save of the position the next may
// be made because rows were committed (#2645). The interval's save stays: it
// is the one a quiet source gets, and the one that logs at info. A variable so
// a test can change it.
var checkpointSoonest = 150 * time.Millisecond

// savedCoords is the part of a save that says how far capture read: the
// safe coordinates in position mode, the set in GTID mode. Not GTID mode's
// coordinates: they move with every event, inside a transaction too, and a
// save for those would say nothing a reader can use.
type savedCoords struct {
	file string
	pos  uint64
	gtid string
}

func coordsOf(state *streamState) savedCoords {
	if state.mode == "gtid" {
		return savedCoords{gtid: state.gtidSet}
	}
	// No safe point yet: checkpointPosition falls back to the per-event
	// coordinates, which can sit inside a transaction. Not a reason to save.
	return savedCoords{file: state.safeFile, pos: state.safePos}
}

// streamLoop consumes parser events, flushes batches to MySQL, and writes
// checkpoints to stream_state at the given interval, and once the position
// moved, at most every checkpointSoonest (#2645).
//
// A crash between a commit of rows and the save of their position leaves
// rows in the index past the saved position, as a crash between a commit and
// the interval's save always did: the resume deletes what was written at or
// after the saved position (deleteEventsSinceCheckpoint) and reads it again.
// Saving more often only shrinks that window. An early save never names a
// transaction whose rows are not committed: it is made only when no complete
// transaction waits uncommitted, and not inside a CREATE TABLE ... SELECT
// whose GTID its DDL already added to the set.
//
// A reader of the index never sees part of a source transaction (#2391).
// Rows of COMPLETE transactions are batched together as before, up to the
// batch size, and each batch commits in one statement (or one index
// transaction when it needs more than one). Rows of the transaction still
// being read are never committed with them: once they fill a batch they go to
// an index transaction of their own, which commits when the source
// transaction's end (EventCommit or EventDDL) arrives, or in parts past
// maxTxnRows / maxTxnOpen. A stop in the middle of a transaction discards its
// rows, and the next resume reads it again.
//
// DDL events flush the current batch and are never inserted. The DDL
// HANDLING (auto-snapshot + resolver swap + schema_changes record) is NOT
// done here on purpose: this loop runs behind the parser through a buffered
// channel, so by the time a DDL reaches it the parser has already decoded —
// and, for a new table, skipped — the rows that followed the DDL in the
// binlog. That work lives in the parser's synchronous DDL hook
// (StreamParser.SetSyncDDLHook, #396).
// ErrStopWithoutFlush, as the cause a caller cancels One's context with
// (context.WithCancelCause), stops the stream WITHOUT writing what it holds:
// neither the pending batch nor the position. A process that lost its
// capture lock must not write after it knows, because another process may be
// capturing into the same index by then. Nothing is lost: the events after
// the last durable checkpoint are read again by whoever captures next, whose
// resume cleanup drops any row of a batch that was already in flight.
// One returns this error when it stopped this way.
var ErrStopWithoutFlush = errors.New("capture stopped without writing its pending batch or position: this process lost its capture lock")

// stopWithoutFlush reports whether ctx was cancelled with ErrStopWithoutFlush.
func stopWithoutFlush(ctx context.Context) bool {
	return errors.Is(context.Cause(ctx), ErrStopWithoutFlush)
}

func streamLoop(
	ctx context.Context,
	events <-chan parser.Event,
	idx *indexer.Indexer,
	db *sql.DB,
	checkpointInterval time.Duration,
	state *streamState,
	m *observe.StreamMetrics,
	hooks *Hooks,
) error {
	ticker := time.NewTicker(checkpointInterval)
	defer ticker.Stop()

	// saved is the position the last successful save wrote (#2645), lastSave
	// when a save was last tried; soon fires when a save was held back by
	// checkpointSoonest.
	saved := coordsOf(state)
	var lastSave time.Time
	// oftenOff: an early save failed, and none is tried until a save
	// succeeds.
	oftenOff := false
	var soon *time.Timer
	defer func() {
		if soon != nil {
			soon.Stop()
		}
	}()

	// The writer: complete transactions batched together, the one being read
	// held in an index transaction of its own until its end (#2391).
	w := indexer.NewTxnBatcher(idx, maxTxnRows, maxTxnOpen, indexer.TxnBatcherHooks{
		// Checked on every write, not only on the ctx.Done branch below: a
		// full batch, a DDL or the parser's closed channel can win the select
		// against a cancellation that already happened.
		Stopped: func() error {
			if stopWithoutFlush(ctx) {
				return ErrStopWithoutFlush
			}
			// The drops before these rows, saved before them (#3851).
			return saveSkipsAhead(db, state)
		},
		Statement: func(rows int) {
			m.BatchSize.Observe(float64(rows))
			m.BatchFlushes.Inc()
		},
		WriteError: func() { m.Errors.WithLabelValues("batch_flush").Inc() },
		Published: func(n int64, stamps []indexer.CommitStamp) {
			state.eventsIndexed += n
			m.EventsIndexed.Add(float64(n))
			// T2 (#1225): only at the COMMIT that makes the rows visible,
			// never at an INSERT inside a still-open transaction.
			observeCommitStamps(m, stamps, time.Now())
			if n > 0 && hooks != nil && hooks.OnIndexed != nil {
				hooks.OnIndexed(n)
			}
		},
		Split: func(why string, rows int64, open time.Duration, first bool) {
			m.TxnSplits.Inc()
			if first {
				slog.Warn("a source transaction is too large to make visible all at once; readers can see part of it until its end is captured",
					"reason", why, "rows_so_far", rows, "open_for", open.Round(time.Millisecond),
					"row_cap", maxTxnRows, "time_cap", maxTxnOpen,
					"file", state.binlogFile, "pos", state.binlogPos)
			}
		},
	})
	defer w.Close()
	w.SetCommitWithin(commitWithin())

	// ddlClaimed: in GTID mode, the transaction being read began with a DDL
	// whose GTID is already in the durable set (CREATE TABLE ... SELECT logs
	// the DDL, then its rows, then an XID). A resume will NOT read that
	// transaction again, so a stop inside it must keep its rows, not discard
	// them. Cleared at the next transaction start or end.
	// An ALTER TABLE never claims: its transaction is the statement alone.
	ddlClaimed := false

	// checkpoint commits the rows of complete transactions, then persists the
	// stream position, which in both modes never claims more than that (the
	// position-mode safe point and the GTID set advance only at transaction
	// ends). A transaction still being read stays uncommitted and keeps
	// arriving. A flush failure is RETURNED to the caller so the stream aborts
	// loudly and replays from the last durable checkpoint on restart — the
	// same fail-loud contract the batch-full and DDL flushes follow.
	// Swallowing it here let an un-indexable event (e.g. one over the server's
	// max_allowed_packet) be silently skipped (#652). A saveCheckpoint failure
	// is NOT data loss — it only re-streams from an older checkpoint on restart —
	// so it stays a warning.
	//
	// often is a save of the commit path (#2645): it logs at debug, success
	// and failure alike, since it runs several times a second under load and
	// the interval's save says the same thing at info every checkpointInterval.
	checkpointAt := func(often bool) error {
		if err := w.CommitComplete(); err != nil {
			return err
		}
		// Asked again right before the write: a capture lock lost after
		// CommitComplete looked must not save a position over the one the
		// next capture writes.
		if stopWithoutFlush(ctx) {
			return ErrStopWithoutFlush
		}
		state.lastSaveErr = nil
		err := saveCheckpoint(db, state)
		// From the end of the write: one slow to fail is not followed by
		// another at once.
		lastSave = time.Now()
		// Another run took over the capture (#3393): this one stops, and
		// writes nothing more. Not a warning: a run that went on would keep
		// indexing beside the one that owns the capture now.
		if errors.Is(err, ErrCaptureOwnerChanged) {
			state.lastSaveErr = err
			m.Errors.WithLabelValues("checkpoint").Inc()
			return err
		}
		if err != nil {
			state.lastSaveErr = err
			if often {
				// Early saves stop until a save succeeds: a failure that
				// lasts is tried, and warned about, at the interval, as
				// before #2645, not several times a second at debug.
				oftenOff = true
				slog.Debug("saveCheckpoint failed", "error", err)
			} else {
				slog.Warn("saveCheckpoint failed", "error", err)
			}
			m.Errors.WithLabelValues("checkpoint").Inc()
		} else {
			saved, oftenOff = coordsOf(state), false
			// Stamped: the next stamp needs a new marker. A failed save
			// keeps it, so the next tick retries with the same read time.
			state.caughtUpReadAt = time.Time{}
			m.CheckpointSaves.Inc()
			reportCheckpoint(hooks, state.link, time.Now())
			level := slog.LevelInfo
			if often {
				level = slog.LevelDebug
			}
			slog.Log(context.Background(), level, "checkpoint saved",
				"file", state.binlogFile,
				"pos", state.binlogPos,
				"events_indexed", state.eventsIndexed)
		}
		return nil
	}
	checkpoint := func() error { return checkpointAt(false) }

	// saveSoon saves the position once it moved (#2645), so a reader
	// comparing the source's position with the saved one is held back by about
	// checkpointSoonest, not by checkpointInterval. Moved counts transactions
	// with no row capture keeps (another table's, a DDL, a rotation): their
	// end is a position the source reports too. Only when no
	// complete transaction waits in the batcher: then CommitComplete writes
	// nothing, every transaction the saved coordinates name is already in the
	// index, and the save adds no INSERT (a busy source keeps its full
	// batches). Saved at most once per checkpointSoonest; one held back by it
	// is made when soon fires, unless a later commit made it first.
	saveSoon := func() error {
		// ddlClaimed: in GTID mode a CREATE TABLE ... SELECT's GTID is in the
		// set from its DDL on, before its rows arrive. Saved now, a crash
		// before its end would resume past rows never indexed.
		if oftenOff || ddlClaimed || coordsOf(state) == saved || w.CompleteRows() > 0 {
			return nil
		}
		if wait := checkpointSoonest - time.Since(lastSave); wait > 0 {
			if soon == nil {
				soon = time.NewTimer(wait)
			}
			return nil
		}
		return checkpointAt(true)
	}

	// stop ends the loop on cancellation or a closed channel. The rows of a
	// transaction still being read are discarded, written or not: committing
	// them would leave half a transaction visible for as long as capture stays
	// down. The resume reads that transaction again from the checkpoint. The
	// one exception is ddlClaimed, whose transaction a resume would not read.
	stop := func() error {
		if stopWithoutFlush(ctx) {
			return ErrStopWithoutFlush
		}
		if w.InTxn() {
			if ddlClaimed {
				if err := w.End(); err != nil {
					return err
				}
			} else if n := w.Discard(); n > 0 {
				slog.Info("capture stopped inside a source transaction; its rows are not kept, and the next resume reads it again",
					"rows_discarded", n, "file", state.binlogFile, "pos", state.binlogPos)
			}
		}
		return checkpoint()
	}

	// advanceGTID adds a committed transaction's GTID to the durable set. It is
	// called only at commit boundaries (EventCommit / EventDDL), never at the
	// leading EventGTID, so a checkpoint can never persist a GTID whose rows were
	// not fully received and indexed (#491). No-op in position mode (accGTID nil)
	// and for non-GTID sources (empty gtid).
	advanceGTID := func(gtid string) {
		if gtid == "" || state.accGTID == nil {
			return
		}
		if err := state.accGTID.Update(gtid); err != nil {
			// This is the sole path to durable GTID progress; on a persistent
			// failure the checkpoint silently freezes while rows keep indexing and
			// checkpoints keep "succeeding" with the stale set. Log loudly (Error,
			// not Warn) — a frozen-but-green checkpoint means a full re-stream on
			// the next restart. Update only errors on a malformed GTID, which the
			// parser does not produce, so this should never fire in practice.
			slog.Error("failed to update GTID set — durable checkpoint is not advancing",
				"gtid", gtid, "error", err)
			m.Errors.WithLabelValues("gtid_update").Inc()
			return
		}
		state.gtidSet = state.accGTID.String()
		// AFTER the Update succeeded, never before. If the set did not
		// advance, this transaction is still uncommitted as far as the
		// checkpoint is concerned, so its rows are stragglers the next resume
		// must delete — and the floor has to stay below them to find them.
		state.noteDedupFloor(idx.FirstIDOfLastBatch())
	}

	for {
		// After whatever the last turn committed. Not on a stop: stop() saves
		// on its own, and a stop without flush must write nothing.
		if ctx.Err() == nil {
			if err := saveSoon(); err != nil {
				return err
			}
		}
		var soonC <-chan time.Time
		if soon != nil {
			soonC = soon.C
		}
		select {
		case <-ctx.Done():
			return stop()

		case <-ticker.C:
			// Not inside a CREATE TABLE ... SELECT in GTID mode: its GTID
			// is in the set since its DDL and its rows are not all indexed
			// yet, so a crash after this save would resume past them. The
			// next tick saves. (A stop inside it keeps its rows: stop.)
			if ddlClaimed {
				continue
			}
			if err := checkpoint(); err != nil {
				return err
			}

		case <-soonC:
			// The held-back save: saveSoon at the top of the loop makes it,
			// if nothing saved in between.
			soon = nil

		case <-w.CapC():
			if err := w.OnCap(); err != nil {
				return err
			}

		case <-w.WithinC():
			// Complete transactions have waited long enough for a batch to
			// fill (#2666). Their rows become visible now, and their position
			// is saved right after (#2645, saveSoon at the top of the loop,
			// which keeps a very short BINTRAIL_COMMIT_WITHIN from saving
			// more often than checkpointSoonest).
			if err := w.CommitComplete(); err != nil {
				return err
			}

		case ev, ok := <-events:
			if !ok {
				return stop()
			}
			// The caught-up marker (#2556) carries no position and no row:
			// handled here, before anything below moves the checkpoint or
			// the event clock. Inside a transaction it is ignored (the
			// parser never sends one there; this is the belt): rows of that
			// transaction were read before it and are not written yet. Later
			// events do not cancel it, they are after its read time.
			if ev.EventType == parser.EventCaughtUp {
				if !w.InTxn() && !ev.ReadAt.IsZero() {
					state.caughtUpReadAt = ev.ReadAt
				}
				continue
			}
			// Update position tracking from each event.
			if ev.BinlogFile != "" {
				state.binlogFile = ev.BinlogFile
			}
			state.binlogPos = ev.EndPos
			// Advance the POSITION-mode safe checkpoint only at transaction ends
			// and DDL, never inside a transaction (#775, #2391). The per-event
			// binlogPos above stays for metrics/display and GTID-mode checkpointing.
			if isPositionCheckpointBoundary(ev) {
				state.safeFile, state.safePos = state.binlogFile, ev.EndPos
				// The floor travels with the coordinate the checkpoint
				// persists, and in position mode that is safePos, right here.
				// GTID mode deliberately does NOT take it here: its persisted
				// position is the per-event one, which can sit inside an open
				// transaction, so it takes the floor at the commit instead
				// (advanceGTID below).
				if state.mode == "position" {
					state.noteDedupFloor(idx.FirstIDOfLastBatch())
				}
			}
			if !ev.Timestamp.IsZero() {
				state.lastEventTime = sql.NullTime{Time: ev.Timestamp, Valid: true}
			}

			switch ev.EventType {
			case parser.EventGTID:
				// Transaction start marker — attribution only. The GTID is NOT
				// added to the durable set here; that happens at EventCommit, so a
				// checkpoint mid-transaction can't claim a half-streamed
				// transaction (#491).
				ddlClaimed = false
				continue
			case parser.EventCommit:
				// Transaction committed: all its rows have been received, so it is
				// now safe to advance the durable GTID checkpoint, and to let
				// readers see the transaction.
				advanceGTID(ev.GTID)
				ddlClaimed = false
				if err := w.End(); err != nil {
					return err
				}
				continue
			case parser.EventDDL:
				// A DDL ends whatever came before it. It writes every pending
				// row, then auto-commits its own GTID (insertion itself is
				// handled by the parser's synchronous hook).
				if err := w.End(); err != nil {
					return err
				}
				if err := w.CommitComplete(); err != nil {
					return err
				}
				advanceGTID(ev.GTID)
				// Not an ALTER TABLE: no row follows it under its GTID, so
				// its end is a position to save like any other. Held back,
				// the position of an ALTER TABLE with nothing after it was
				// never saved, and the update that waits for capture to be
				// past the statement read the table again instead (#3749).
				ddlClaimed = state.accGTID != nil && ev.GTID != "" && ev.DDLType != parser.DDLAlterTable
				continue
			}

			m.EventsReceived.Inc()
			if !ev.Timestamp.IsZero() {
				ts := float64(ev.Timestamp.Unix())
				m.LastEventTimestamp.Set(ts)
				m.ReplicationLag.Set(float64(time.Now().Unix()) - ts)
			}
			slog.Debug("event received",
				"schema", ev.Schema,
				"table", ev.Table,
				"type", ev.EventType,
				"gtid", ev.GTID)

			if err := w.Add(ev); err != nil {
				return err
			}
		}
	}
}

// ─── Config / One ───────────────────────────────────────────────

// Config carries everything ONE replication stream needs — the by-value
// equivalent of the strm* package globals. It exists so the control plane can
// run N streams concurrently in one process (each with its own config), while
// `bintrail stream` keeps wiring its flags through a single instance
// unchanged. Plain data plus optional observer hooks and required Deps: the
// zero value is invalid; build it from the cobra layer's streamConfigFromFlags
// or populate it explicitly.
type Config struct {
	IndexDSN  string
	SourceDSN string
	// Flavor is the DECLARED source flavor: "mysql", "mariadb", or empty.
	// One asks the server (Deps.DetectSourceFlavor) and runs as what it
	// reports: empty lets detection decide, a declared flavor that contradicts
	// it refuses, and a failed detection is accepted only when declared (with
	// a warning). The resolved value selects the GTID parser and the
	// BinlogSyncer flavor, and is persisted to stream_state for resume.
	Flavor      string
	ServerID    uint32
	StartFile   string
	StartPos    uint32
	StartGTID   string
	BatchSize   int
	Schemas     string
	Tables      string
	Checkpoint  int // seconds
	MetricsAddr string
	// MetricsSource is the value of the Prometheus "source" label for this
	// stream — the supervisor sets it to the registry entry ID so N
	// concurrent streams stay distinguishable on one /metrics endpoint.
	// Empty = fall back to the resolved bintrail_id (or "default").
	MetricsSource string
	// MetricsScrapeInterval is how often (seconds) the bintrail_index_* gauges
	// are refreshed from a status snapshot. 0 = the 60s default.
	MetricsScrapeInterval int
	// IndexMetrics forces the bintrail_index_* scraper on even when this stream
	// sets neither MetricsAddr nor MetricsSource — the `bintrail-console watch`
	// daemon's OWN primary stream needs this, since it serves /metrics centrally
	// (MetricsAddr empty) and isn't supervisor-launched (MetricsSource empty).
	IndexMetrics bool
	SSLMode      string
	SSLCA        string
	SSLCert      string
	SSLKey       string
	Format       string
	Reset        bool
	NoGapFill    bool
	GapTimeout   int // seconds
	// Hooks, when non-nil, lets a supervisor observe this stream's liveness
	// without polling. Plain `bintrail stream` leaves it nil.
	Hooks *Hooks
	// Deps are the host-supplied helper functions One needs (see Deps). All
	// fields are required.
	Deps Deps
}

// Hooks are liveness callbacks a supervisor attaches to one stream.
// All fields are optional. They are invoked synchronously from the stream
// loop — implementations must be fast and non-blocking.
type Hooks struct {
	// OnCheckpoint fires after every successful checkpoint save — the
	// "attached and healthy" signal (the ticker checkpoints even with zero
	// events, so an idle source still reports progress). Not while the
	// stream receives nothing from its source: such a save fires
	// OnSourceLost instead (#3549).
	OnCheckpoint func()
	// OnIndexed fires after every successful batch flush with rows written.
	OnIndexed func(n int64)
	// OnGapAutoAdvance fires when an unfillable binlog gap forced the stream
	// to advance past purged events — data in the gap is permanently lost.
	OnGapAutoAdvance func(detail string)
	// OnSourceConnected fires once per run, after the source connection is
	// open and its binlog settings pass validation, before the schema
	// snapshot: the console's first-run list shows the connection as its own
	// step (#1606).
	OnSourceConnected func()
	// OnReplicationStarted fires once per run, after the source accepted the
	// start of the binlog stream: the replication connection, which opens
	// after the helper connection behind OnSourceConnected and can be refused
	// on its own (an account that needs TLS the stream does not use, a
	// missing REPLICATION SLAVE).
	OnReplicationStarted func()
	// OnPhase names a startup step that runs BEFORE capture and can take
	// minutes, so a supervisor shows what the stream is doing instead of an
	// unqualified "pending" (#1690). Fires with a Phase* constant when the
	// step starts and with "" when it ends — including on the error path, so
	// a failed step never leaves a phase stuck. Only steps that can outlast
	// an operator's patience get one; the fast ones stay silent.
	OnPhase func(phase string)
	// OnPhaseDetail qualifies the phase OnPhase last named, in a few words for
	// an operator ("connection 812, running for 14m0s"). It fires right after
	// OnPhase, again whenever the detail changes, and with "" when the phase
	// ends. It is text to show, never to decide on.
	OnPhaseDetail func(detail string)
	// OnRunStart fires at the start of every pass of One, including the
	// passes One starts by itself after a transaction cut by a disconnect.
	// A restart policy that measures a run's healthy time from its first
	// checkpoint resets that clock here: a pass that waits and never streams
	// must not inherit the streaming of the pass before it.
	OnRunStart func()
	// OnFlavorResolved fires once per run with the flavor the stream will
	// capture as, right after the source was asked what it is. A caller that
	// hands the flavor to other work (extension source jobs) takes it from
	// here, not from the declared Config.Flavor, which may be empty.
	OnFlavorResolved func(flavor string)
	// OnSourceLost fires instead of OnCheckpoint when a checkpoint is saved
	// while the stream has received nothing from its source for longer than
	// two heartbeat periods (#3549): the replication client reconnects by
	// itself and without limit, so One keeps running and the save only writes
	// the position again. since is when the stream last received anything;
	// reason says why in words (the client's last error, when it logged one).
	// The next OnCheckpoint or OnIndexed means the source is back.
	OnSourceLost func(since time.Time, reason string)
	// OnMetricsSource fires once per pass with the source label this run's
	// bintrail_stream_* metrics carry: the id a status line keys its words
	// on. A stream that sets no Config.MetricsSource (watch's main source)
	// learns it only here, since it is the server identity One resolves;
	// "default" when that could not be resolved, as on the series.
	OnMetricsSource func(label string)
}

// FlavorOnce wraps fn for use as Hooks.OnFlavorResolved by a caller that runs
// One more than once on the same hooks (a restart loop): fn runs for the first
// resolved flavor only. Safe for concurrent calls.
func FlavorOnce(fn func(flavor string)) func(flavor string) {
	var once sync.Once
	return func(flavor string) { once.Do(func() { fn(flavor) }) }
}

// PhaseResumeCleanup is the OnPhase value for the resume-time dedup: the
// delete (and, in GTID mode, the open-transaction straggler pass) that runs
// before StartSync so a replayed window cannot double-index. On a large index
// it is minutes of work with no events flowing, which is exactly the window
// #1690 found indistinguishable from a hung daemon.
const PhaseResumeCleanup = "resume_cleanup"

// Deps are the host-supplied functions One needs that are NOT part of the
// streaming engine itself — source preflight/validation, server-identity
// resolution, schema snapshot/resolver/filters, DDL schema-change recording,
// source-DSN parsing, and JSON summary output. They live in the binary that
// builds the Config so streamrun stays a pure engine and never imports the
// cmd layer (or anything it would drag in). Every field must be set.
type Deps struct {
	ValidateBinlogFormat   func(db *sql.DB) error
	ValidateBinlogRowImage func(db *sql.DB) error
	ValidateNoFKCascades   func(db *sql.DB, schemas []string) error
	ParseSchemaList        func(s string) []string
	ResolveServerIdentity  func(ctx context.Context, sourceDB, indexDB *sql.DB, sourceDSN string) (string, error)
	EnsureResolver         func(indexDB, sourceDB *sql.DB, schemas []string) (*metadata.Resolver, error)
	BuildIndexFilters      func(schemas, tables string) parser.Filters
	InsertSchemaChange     func(db *sql.DB, ev parser.Event, snapshotID *int) error
	ParseSourceDSN         func(dsn string) (host string, port uint16, user, password string, err error)
	OutputJSON             func(v any) error
	// DetectSourceFlavor asks the source what it is (metadata.DetectSourceFlavor).
	DetectSourceFlavor func(db *sql.DB) (flavor, version string, err error)
}

// validate fails fast when a required dependency is unset. One calls every Deps
// field with no nil guard, so without this a missing one would nil-panic deep in
// the stream (after two DB connections) with a message that names no field — and
// the compiler can't catch a newly-added field that wasn't wired into the host's
// streamDeps(). Named errors here turn that into an immediate, actionable failure.
func (d Deps) validate() error {
	switch {
	case d.ValidateBinlogFormat == nil:
		return errors.New("streamrun.Deps.ValidateBinlogFormat is nil")
	case d.ValidateBinlogRowImage == nil:
		return errors.New("streamrun.Deps.ValidateBinlogRowImage is nil")
	case d.ValidateNoFKCascades == nil:
		return errors.New("streamrun.Deps.ValidateNoFKCascades is nil")
	case d.ParseSchemaList == nil:
		return errors.New("streamrun.Deps.ParseSchemaList is nil")
	case d.ResolveServerIdentity == nil:
		return errors.New("streamrun.Deps.ResolveServerIdentity is nil")
	case d.EnsureResolver == nil:
		return errors.New("streamrun.Deps.EnsureResolver is nil")
	case d.BuildIndexFilters == nil:
		return errors.New("streamrun.Deps.BuildIndexFilters is nil")
	case d.InsertSchemaChange == nil:
		return errors.New("streamrun.Deps.InsertSchemaChange is nil")
	case d.ParseSourceDSN == nil:
		return errors.New("streamrun.Deps.ParseSourceDSN is nil")
	case d.OutputJSON == nil:
		return errors.New("streamrun.Deps.OutputJSON is nil")
	case d.DetectSourceFlavor == nil:
		return errors.New("streamrun.Deps.DetectSourceFlavor is nil")
	}
	return nil
}

// drainParser stops the stream's parser goroutine and returns its final error.
//
// While parked, the parser (sp.Run) returns only on context cancellation — it
// is blocked in GetEvent waiting for the next binlog event, or on a send to a
// full events buffer (every such send is a select with a <-ctx.Done() arm).
// One derives a cancellable context whose deferred cancel runs only once One
// returns, so when streamLoop returns an error mid-stream (the ticker /
// batch-full / DDL flush paths, with the caller's ctx still live) a bare
// `<-parseErrCh` would block forever and One would hang instead of surfacing the
// failure to its supervisor — turning a fail-loud abort into a silent wedge
// (#652). Cancelling BEFORE the receive guarantees the parser unblocks.
// Idempotent on the clean-exit paths (the context is already cancelled, or the
// parser already returned via close(events)). sp.Run converts cancellation to a
// nil return, so the resulting parseErr is nil and dropped by the caller's
// `parseErr != nil` guard; a genuine upstream parser failure (ctx still live)
// is non-nil and surfaced.
func drainParser(cancel context.CancelFunc, parseErrCh <-chan error) error {
	cancel()
	return <-parseErrCh
}

// One runs one complete replication stream — connect, validate,
// resolve identity, snapshot, gap-check, sync, index, checkpoint — until ctx
// is cancelled or a fatal error occurs. It is self-contained by design: no
// package globals, no signal handling, safe to run N instances concurrently
// (each against its own index database).
//
// One restarts itself, in process, when the parser stops with
// parser.ErrResentCutTransaction: the connection to the source dropped in the
// middle of a transaction whose first rows were already captured, and the
// source re-sent it whole. Restarting is what indexes it once: the resume
// cleanup of the last checkpoint deletes the partial copy (its GTID is not in
// the saved set), and the transaction is read again in full. Every caller
// (stream, up, watch and its console sources) gets that without its own
// restart policy. Any other error returns unchanged. A restart that fails the
// same way again within a minute counts toward a limit; past it the error is
// returned, so a source that keeps cutting transactions stops loudly instead
// of spinning.
func One(ctx context.Context, cfg Config) error {
	const maxQuickRestarts = 5
	quick := 0
	for {
		started := time.Now()
		if cfg.Hooks != nil && cfg.Hooks.OnRunStart != nil {
			cfg.Hooks.OnRunStart()
		}
		err := oneRunFn(ctx, cfg)
		if err == nil || ctx.Err() != nil || !errors.Is(err, parser.ErrResentCutTransaction) {
			return err
		}
		if time.Since(started) > time.Minute {
			quick = 0
		}
		quick++
		if quick > maxQuickRestarts {
			return fmt.Errorf("gave up after %d quick restarts: %w", maxQuickRestarts, err)
		}
		slog.Warn("restarting capture from its last checkpoint so a transaction cut by a disconnect is indexed once",
			"error", err, "restart", quick)
		// The restart resumes from the checkpoint the pass just left. The
		// first pass's start instructions must not apply again: --reset would
		// throw that checkpoint away (skipping the rest of the transaction and
		// recording a false loss), and --start-* would replay without the
		// resume cleanup.
		cfg.Reset = false
		cfg.StartFile, cfg.StartPos, cfg.StartGTID = "", 0, ""
		select {
		case <-time.After(cutRestartDelay):
		case <-ctx.Done():
			return err
		}
	}
}

// notRestartableIfUnsaved keeps a cut-transaction error from restarting capture
// in process when the final checkpoint could not be saved: the restart would
// resume from an older checkpoint, which may not bound the cleanup of the
// partial copy (a start from an explicit --start-gtid records no file). The
// error then returns without the sentinel, so it stops loudly and a later
// start cleans up from whatever checkpoint is durable.
func notRestartableIfUnsaved(parseErr, lastSaveErr error) error {
	if lastSaveErr == nil || !errors.Is(parseErr, parser.ErrResentCutTransaction) {
		return parseErr
	}
	return fmt.Errorf("%s; the final checkpoint could not be saved (%v), so capture does not restart itself", parseErr.Error(), lastSaveErr)
}

// oneRunFn and cutRestartDelay are seams for One's restart test.
var (
	oneRunFn        = oneRun
	cutRestartDelay = time.Second
)

// oneRun is one pass of One: connect, resume or start, and stream until ctx
// ends or an error stops it.
func oneRun(ctx context.Context, cfg Config) error {
	if !cliutil.IsValidOutputFormat(cfg.Format) {
		return fmt.Errorf("invalid --format %q; must be text or json", cfg.Format)
	}
	// Reject non-positive --gap-timeout values: a zero or negative timeout
	// would produce an immediately-cancelled context inside detectPositionGap
	// / detectGTIDGap, surfacing as a misleading "context deadline exceeded"
	// error whose recovery hint (`--reset`) discards the saved checkpoint.
	if cfg.GapTimeout <= 0 {
		return fmt.Errorf("invalid --gap-timeout %d: must be a positive number of seconds", cfg.GapTimeout)
	}
	// A non-positive --write-timeout would make every index write's
	// context.WithTimeout fire immediately, turning each write into an instant
	// failure instead of bounding a genuine stall (#959).
	if indexer.WriteTimeout <= 0 {
		return fmt.Errorf("invalid --write-timeout %s: must be a positive duration", indexer.WriteTimeout)
	}
	// Zero is a setting (no look, see ResumeCleanupWait); negative is a typo.
	if ResumeCleanupWait < 0 {
		return fmt.Errorf("invalid --cleanup-wait-timeout %s: must be zero or a positive duration", ResumeCleanupWait)
	}
	// Fail fast on an unwired dependency (named field) before opening any
	// connection, rather than nil-panicking on first use further down.
	if err := cfg.Deps.validate(); err != nil {
		return err
	}

	// Validate the DECLARED flavor before any connection is opened. Empty
	// stays empty: the source is asked what it is in step 2, and nothing
	// before that point reads cfg.Flavor.
	declaredFlavor, err := metadata.NormalizeDeclaredFlavor(cfg.Flavor)
	if err != nil {
		return err
	}
	cfg.Flavor = declaredFlavor

	// Derived cancel: internal failures (e.g. the stream loop erroring) must
	// stop the parser goroutine even when the caller's ctx stays live.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// ── 1. Connect to index database ─────────────────────────────────────────
	// #946: the index write connection carries full row images (PII) and the
	// index credentials, so --ssl-mode must encrypt it too — not only the binlog
	// syncer.
	indexDB, err := connectHelper(cfg.IndexDSN, "index database", cfg.SSLMode, cfg.SSLCA, cfg.SSLCert, cfg.SSLKey)
	if err != nil {
		return err
	}
	defer indexDB.Close()

	if err := indexer.EnsureSchema(indexDB); err != nil {
		return fmt.Errorf("schema migration: %w", err)
	}
	// The event-type index is a build over every row the index keeps, not an
	// instant column: it runs in the background, online, once per process, on
	// a pool of its own (so this run closing indexDB on a restart never waits
	// for it), while capture starts now.
	indexer.StartTypeIndexBuild(cfg.IndexDSN, func() (*sql.DB, error) {
		return connectHelper(cfg.IndexDSN, "index database", cfg.SSLMode, cfg.SSLCA, cfg.SSLCert, cfg.SSLKey)
	}, slog.Default(), nil)

	// ── 2. Connect to source database: validate binlog_row_image ─────────────
	// #946: same --ssl-mode TLS for the source helper connection (schema reads +
	// source credentials) as for the binlog syncer built below.
	sourceDB, err := connectHelper(cfg.SourceDSN, "source MySQL", cfg.SSLMode, cfg.SSLCA, cfg.SSLCert, cfg.SSLKey)
	if err != nil {
		return &SourceConnectError{Err: err}
	}
	defer sourceDB.Close()

	// Ask the server what it is and capture as that. A declared flavor that
	// contradicts the server refuses: capturing a MariaDB as MySQL drops the
	// statement text in silence and, on 11.4+, skips the zero-position fix
	// (#1117); capturing a MySQL as MariaDB breaks the GTID handshake. A failed
	// detection is never guessed. From here on cfg.Flavor is concrete, which
	// the checkpoint writers and the --reset fresh state rely on. It runs
	// before the binlog preflight on purpose: the hook starts extension source
	// jobs, which do not depend on binlog settings and must not wait on them.
	detected, version, detectErr := cfg.Deps.DetectSourceFlavor(sourceDB)
	resolvedFlavor, flavorWarning, err := metadata.ResolveSourceFlavor(cfg.Flavor, detected, version, detectErr)
	if err != nil {
		return err
	}
	if flavorWarning != "" {
		slog.Warn(flavorWarning)
	} else if cfg.Flavor == "" {
		fmt.Printf("Source: flavor=%s (detected, VERSION()=%q) \u2713\n", resolvedFlavor, version)
	} else {
		fmt.Printf("Source: flavor=%s \u2713\n", resolvedFlavor)
	}
	cfg.Flavor = resolvedFlavor
	if cfg.Hooks != nil && cfg.Hooks.OnFlavorResolved != nil {
		cfg.Hooks.OnFlavorResolved(cfg.Flavor)
	}
	// The server whose binlog coordinates this run's checkpoints carry
	// (#2171): a later resume compares file numbers only against a
	// checkpoint written against the same one.
	srcIdentity, err := func() (string, error) {
		ctx, cancel := context.WithTimeout(ctx, time.Duration(cfg.GapTimeout)*time.Second)
		defer cancel()
		return sourceIdentity(ctx, sourceDB, cfg.Flavor)
	}()
	if err != nil {
		return fmt.Errorf("read the source's identity: %w (retry)", err)
	}

	if err := cfg.Deps.ValidateBinlogFormat(sourceDB); err != nil {
		return err
	}
	fmt.Println("Source: binlog_format=ROW \u2713")

	if err := cfg.Deps.ValidateBinlogRowImage(sourceDB); err != nil {
		return err
	}
	fmt.Println("Source: binlog_row_image=FULL \u2713")

	if err := cfg.Deps.ValidateNoFKCascades(sourceDB, cfg.Deps.ParseSchemaList(cfg.Schemas)); err != nil {
		if !errors.Is(err, metadata.ErrFKCascadesFound) {
			return err // genuine query/connection failure: abort as before
		}
		slog.Warn("source has foreign keys that cascade; streaming proceeds. "+fkCascadeConsequence,
			"detail", err.Error())
	} else {
		fmt.Println("Source: no FK cascades \u2713")
	}
	// Whether this start of the source logs the rows its foreign keys cascade
	// to (MySQL 9.6 and later with innodb_native_foreign_keys = OFF), kept
	// with the index for recover-cascade (metadata.DDLSourceFKLogging). Every
	// connect reads it: a restart (an upgrade among them) is the only time it
	// can change, and a restart always breaks this connection. Not fatal: a
	// missing record makes recover-cascade flag what it cannot attribute.
	//
	// A reading also proves that the start it finds was still running, so it
	// is repeated while capture runs (sourceFKLoggingEvery): a change is
	// credited to a start only between two readings of it, and the few
	// minutes before a restart that no reading covered stay unknown, which
	// recover-cascade flags instead of guessing.
	recordFKLogging := func(warn bool) bool {
		rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if _, rerr := metadata.RecordSourceFKLogging(rctx, sourceDB, indexDB); rerr != nil {
			if warn && ctx.Err() == nil {
				slog.Warn("could not record whether the source logs its foreign-key cascades; "+
					"recover-cascade flags the cascades of changes it cannot attribute", "error", rerr)
			}
			return false
		}
		return true
	}
	recordFKLogging(true)
	fkCtx, stopFKLogging := context.WithCancel(ctx)
	var fkLoggingDone sync.WaitGroup
	fkLoggingDone.Add(1)
	go func() {
		defer fkLoggingDone.Done()
		t := time.NewTicker(sourceFKLoggingEvery)
		defer t.Stop()
		failing := false
		for {
			select {
			case <-fkCtx.Done():
				return
			case <-t.C:
				// One warning per run of failures, not one a minute.
				ok := recordFKLogging(!failing)
				if ok && failing {
					slog.Info("recording whether the source logs its foreign-key cascades works again")
				}
				failing = !ok
			}
		}
	}()
	defer func() { stopFKLogging(); fkLoggingDone.Wait() }()

	if cfg.Hooks != nil && cfg.Hooks.OnSourceConnected != nil {
		cfg.Hooks.OnSourceConnected()
	}

	// ── 3. Resolve server identity ────────────────────────────────────────────
	bintrailID, err := cfg.Deps.ResolveServerIdentity(ctx, sourceDB, indexDB, cfg.SourceDSN)
	if err != nil {
		if errors.Is(err, serverid.ErrConflict) {
			return fmt.Errorf("cannot stream: %w", err)
		}
		slog.Warn("server identity resolution failed; proceeding without bintrail_id", "error", err)
	} else {
		slog.Info("server identity resolved", "bintrail_id", bintrailID)
	}

	// ── 3a. Prometheus series + optional metrics HTTP server ─────────────────
	// This sits HERE, not with the rest of the metrics wiring below, because of
	// #1690: the resume-time dedup between this point and the stream loop ran
	// for 28 minutes on a 48 GB index, and while it did, the bintrail_stream_*
	// series did not exist. A scrape found nothing — not a stale value, nothing
	// — so the only two readings available were "the daemon is starting up" and
	// "the daemon is gone", with no way to tell them apart. Registering the
	// series first means a restart is visible as a target that answers with
	// zeros instead of a target that vanished. (Gap detection also sits in this
	// span but is NOT part of the reason: it queries the SOURCE, not the index,
	// under --gap-timeout.)
	//
	// "Answers with zeros" is every handle ForSource builds with
	// WithLabelValues, which is all of them but one: Errors is curried, and
	// bintrail_stream_errors_total still appears only once something increments
	// it. That is the normal Prometheus treatment of an error counter and not
	// something this move changes.
	//
	// Alerting consequence, deliberate: a fresh process in this window used to
	// have no target at all, so `up == 0` fired. Now the target answers and
	// last_flush_timestamp reads 0. Alert on staleness of
	// bintrail_stream_last_flush_timestamp_seconds (docs/deployment.md §7
	// already does), never on the target's absence.
	//
	// It needs bintrailID, which is why it cannot move any earlier than this.
	//
	// Under `bintrail-console watch` the daemon serves one endpoint for all
	// streams instead (cfg.MetricsAddr is empty there) — the registry is
	// process-global, so one handler exposes every per-source series.
	if cfg.MetricsAddr != "" {
		stopMetrics, err := StartMetricsServer(cfg.MetricsAddr)
		if err != nil {
			return err
		}
		defer stopMetrics()
	}

	// All stream metrics carry a "source" label: the supervisor's entry ID
	// when monitored, else the resolved bintrail_id ("default" if unknown).
	metricsSource := cfg.MetricsSource
	if metricsSource == "" {
		metricsSource = bintrailID
	}
	metrics := observe.ForSource(metricsSource)
	if cfg.Hooks != nil && cfg.Hooks.OnMetricsSource != nil {
		// The label the series carry, "default" included when the server
		// identity could not be resolved: a status line keys on it.
		cfg.Hooks.OnMetricsSource(observe.SourceLabel(metricsSource))
	}

	// ── 4. Schema snapshot + resolver ─────────────────────────────────────────
	resolver, err := cfg.Deps.EnsureResolver(indexDB, sourceDB, cfg.Deps.ParseSchemaList(cfg.Schemas))
	if err != nil {
		return err
	}
	fmt.Printf("Snapshot: id=%d, tables=%d\n", resolver.SnapshotID(), resolver.TableCount())

	// ── 5. Filters ────────────────────────────────────────────────────────────
	filters := cfg.Deps.BuildIndexFilters(cfg.Schemas, cfg.Tables)

	// ── 6. Determine start position ───────────────────────────────────────────
	// One budget for every look of this pass: together they wait at most
	// --cleanup-wait-timeout, not that much each.
	looks := newLookBudget()
	// Wait first for statements an earlier run of this capture left executing
	// on the index (cleanupwait.go). A checkpoint write still waiting on a lock
	// would land AFTER this read, and the resume would then clean up past an
	// older checkpoint than the one that wins: the rows between the two are
	// lost for good. A batch INSERT still waiting would land after the replay
	// and index its rows twice.
	if stopped, err := looks.await(ctx, indexDB, cfg.Hooks); stopped || err != nil {
		return err
	}
	// Claimed before the saved position is read (capture_owner.go, #3393): a
	// save an earlier run sent and that lands after this changes nothing, so
	// what is read next stays the position until this run saves. Not by a run
	// that already lost its lock, which would take the capture from the run
	// that holds it.
	if stopWithoutFlush(ctx) {
		return ErrStopWithoutFlush
	}
	owner, saved, err := claimAndLoad(ctx, indexDB)
	if err != nil {
		return err
	}

	// --reset discards the saved checkpoint so start resolution runs as a
	// first run. The old state is kept aside instead of DELETEd here (#1079):
	// the discard is persisted only after the new start position is known, so
	// the jumped-over binlog range can be stamped as lost FIRST — and a
	// startup failure in between leaves the old checkpoint (and any prior
	// gap_lost record) intact.
	var resetDiscarded *streamState
	if cfg.Reset {
		if saved != nil {
			resetDiscarded = saved
			slog.Warn("discarding saved checkpoint (--reset)", "old_mode", saved.mode,
				"old_file", saved.binlogFile, "old_pos", saved.binlogPos)
			saved = nil
		} else {
			slog.Info("--reset specified but no saved checkpoint exists; ignoring")
		}
	}

	var anchor gtidStartAnchor
	currentPosition := func() (string, uint32, error) { return config.CurrentBinlogPosition(sourceDB) }
	mode, startFile, startGTIDStr, startPos, accGTID, err := resolveStartWithAutoDiscoverForFlavor(
		cfg.StartFile, cfg.StartGTID, cfg.StartPos, saved, cfg.Flavor,
		currentPosition,
		anchor.wrap(currentPosition, gtidAutoDiscoverFor(cfg.Flavor, sourceDB)))
	if err != nil {
		return err
	}
	// A fresh, auto-discovered GTID start: seed the checkpoint's binlog
	// coordinates (see gtidStartAnchor). Only here: with an explicit
	// --start-gtid the start set can be far behind the current position, and
	// seeding "now" would let the cleanup miss the rows replayed before it.
	if mode == "gtid" && saved == nil && cfg.StartFile == "" && cfg.StartGTID == "" {
		if f, p, ok := anchor.seed(); ok {
			startFile, startPos = f, p
		} else if anchor.read {
			slog.Warn("could not read the source's binlog position for a fresh GTID start; "+
				"until the first event arrives, a crash can leave that first batch indexed twice on restart",
				"error", anchor.err)
		}
	}
	// Surface the auto-discovered start point when this was a first-run,
	// no-flags invocation. Mirrors the agent BYOS startup checkmark style.
	if saved == nil && cfg.StartFile == "" && cfg.StartGTID == "" {
		switch mode {
		case "position":
			slog.Info("auto-discovered current binlog position", "file", startFile, "pos", startPos)
			fmt.Printf("Start position: auto-discovered %s:%d ✓\n", startFile, startPos)
		case "gtid":
			// The full set goes to the structured log; the terminal line is
			// truncated (a long-lived multi-source server's gtid_executed can
			// span many UUID blocks).
			fmt.Print(autoDiscoveredGTIDLine(cfg.Flavor, startGTIDStr))
		}
	}

	// A run with no checkpoint (first run or --reset) starts its dedup floor
	// above every row already in the index (see freshDedupFloor), so the
	// cleanup on its next resume can only touch rows it wrote.
	var freshFloor int64
	if saved == nil {
		if freshFloor, err = freshDedupFloor(indexDB); err != nil {
			return err
		}
	}

	// Persist the --reset discard now that the new start position is known
	// (#1079) — see persistResetDiscard for the jump/no-op semantics. The
	// counters restart with the stream: the in-memory streaming state below
	// starts from zero when saved is nil, so eventsIndexed/lastEventTime are
	// deliberately NOT carried from the discarded checkpoint (the first
	// checkpoint tick would overwrite a carried value anyway).
	if resetDiscarded != nil {
		fresh := &streamState{
			mode:           mode,
			binlogFile:     startFile,
			binlogPos:      uint64(startPos),
			safeFile:       startFile,
			safePos:        uint64(startPos),
			gtidSet:        startGTIDStr,
			flavor:         cfg.Flavor,
			serverID:       cfg.ServerID,
			bintrailID:     bintrailID,
			sourceIdentity: srcIdentity,
			dedupFloorID:   freshFloor,
			owner:          owner,
		}
		noop, detail := classifyResetDiscard(resetDiscarded, cfg.Flavor, mode, startFile, startPos, startGTIDStr,
			cfg.StartFile == "" && cfg.StartGTID == "",
			func() (string, uint32, error) { return config.CurrentBinlogPosition(sourceDB) })
		if err := persistResetDiscard(indexDB, fresh, noop, detail, cfg.Hooks); err != nil {
			return err
		}
	}

	// ── 6a. Binlog connection settings ───────────────────────────────────────
	// Built before the gap check: the position-mode check of the checkpoint's
	// file (#2172) opens a dump with the very same settings as the stream.
	host, port, user, password, err := cfg.Deps.ParseSourceDSN(cfg.SourceDSN)
	if err != nil {
		return err
	}

	tlsCfg, err := buildTLSConfig(cfg.SSLMode, cfg.SSLCA, cfg.SSLCert, cfg.SSLKey, host)
	if err != nil {
		return err
	}

	syncerCfg := replication.BinlogSyncerConfig{
		ServerID:                cfg.ServerID,
		Flavor:                  cfg.Flavor,
		Host:                    host,
		Port:                    port,
		User:                    user,
		Password:                password,
		HeartbeatPeriod:         SourceHeartbeatPeriod,
		MaxReconnectAttempts:    0, // infinite retry
		TLSConfig:               tlsCfg,
		TimestampStringLocation: time.UTC, // see internal/parser/parser.go (#757)
	}
	if cfg.Flavor == "mariadb" {
		// Ask the MariaDB source to send ANNOTATE_ROWS events (the original
		// SQL statement, MariaDB's sibling of MySQL's ROWS_QUERY_EVENT) over
		// the replication stream. Unlike MySQL — which sends ROWS_QUERY
		// unconditionally when binlog_rows_query_log_events=ON — MariaDB only
		// forwards ANNOTATE events to a replica that set this dump flag, even
		// when binlog_annotate_row_events=ON wrote them to the binlog (#699).
		// Harmless when the source has annotation off: no events, no cost.
		syncerCfg.DumpCommandFlag |= replication.BINLOG_SEND_ANNOTATE_ROWS_EVENT
		// MariaDB 11.4+ writes events that pass through the transaction or
		// statement cache (TABLE_MAP, row events, ANNOTATE) with LogPos=0 in
		// the binlog itself — only directly-written events (GTID, XID) carry a
		// real end position. Without this, every captured row stores
		// start_pos = 2^64-EventSize (underflow) and end_pos = 0, and the
		// resume-time dedup (deleteEventsSinceCheckpoint's start_pos >= pos
		// cut) then deletes every already-indexed row in the checkpoint's file
		// on every restart (#1117). FillZeroLogPos makes go-mysql recompute
		// LogPos for those events from the running position (exact, because it
		// also forces BINLOG_SEND_ANNOTATE_ROWS_EVENT so no in-file event is
		// missing from the wire). The option is library-gated to the MariaDB
		// flavor and inert elsewhere.
		syncerCfg.FillZeroLogPos = true
	}

	// ── 6b. Detect binlog gap ────────────────────────────────────────────
	// Only check for gaps when resuming from a saved checkpoint (not on first run).
	// gtidAdvanced tracks whether the GTID auto-advance branch below ran — see
	// the dedup-on-resume comment after this block for why it matters.
	gtidAdvanced := false
	// resumeFloor is the dedup floor this run carries forward: the saved one,
	// except after an advance into a numbering that started over, position
	// mode (#2170) or GTID mode (#2171), where it is replaced by a fresh
	// floor. ONE variable feeds both the advance's persisted checkpoint and
	// the running state, so the two can never disagree. positionRenumbered
	// and gtidRenumbered record that same decision for the resume cleanup
	// below, so the skip and the fresh floor come from ONE comparison and
	// cannot drift apart.
	var resumeFloor int64
	positionRenumbered := false
	positionPastEnd := false
	gtidRenumbered := false
	// posCheck is the #2172 verdict on the checkpoint's binlog file
	// (checkPositionCheckpointFile); positionPurgeAdvance marks an advance
	// past purged files that stays in the checkpoint's numbering as far as
	// anything here can tell, whose cleanup the residual limit below names.
	var posCheck positionFileCheck
	positionPurgeAdvance := false
	if saved != nil {
		resumeFloor = saved.dedupFloorID
	}
	if saved != nil {
		var gap *gapResult
		var gapErr error

		gapTimeout := time.Duration(cfg.GapTimeout) * time.Second

		// A GTID checkpoint names what capture has read only while the source's
		// GTID history is the one it was taken from (#2171). Checked before the
		// purge detection and before the resume cleanup: after a RESET the
		// cleanup would delete rows the source will never send again.
		var renum *gtidRenumbering
		if mode == "gtid" && saved.mode == "gtid" {
			var err error
			renum, err = detectGTIDRenumbering(sourceDB, cfg.Flavor, startGTIDStr, saved.binlogFile, saved.binlogPos,
				saved.sourceIdentity, srcIdentity, gapTimeout)
			if err != nil {
				slog.Error("GTID history check failed", "error", err)
				return fmt.Errorf("checking that the source's GTID history continues the checkpoint: %w "+
					"(nothing was changed; retry, the check runs again on the next start)", err)
			}
		}
		if renum != nil {
			slog.Warn(renum.Detail)
			if cfg.Flavor == gomysql.MariaDBFlavor {
				return mariadbRenumberedError(renum)
			}
			if cfg.NoGapFill {
				return &GapRefusedError{msg: renum.Detail + "; restart without --no-gap-fill to record the loss and capture " +
					"the source's binary log from its start, keeping every event already indexed"}
			}
			fresh, err := freshDedupFloor(indexDB)
			if err != nil {
				return err
			}
			resumeFloor = fresh
			startGTIDStr = renum.ResumeSet
			gs, parseErr := parseGTIDSetForFlavor(cfg.Flavor, startGTIDStr)
			if parseErr != nil {
				return fmt.Errorf("parse the GTID set to restart from after the source's numbering went backwards: %w", parseErr)
			}
			accGTID = gs
			startFile, startPos = "", 0
			if renum.EarliestFile != "" {
				startFile, startPos = renum.EarliestFile, 4
			}
			gtidRenumbered = true
			advancedState := &streamState{
				mode:           mode,
				binlogFile:     startFile,
				binlogPos:      uint64(startPos),
				safeFile:       startFile,
				safePos:        uint64(startPos),
				gtidSet:        startGTIDStr,
				flavor:         cfg.Flavor,
				serverID:       cfg.ServerID,
				bintrailID:     bintrailID,
				sourceIdentity: srcIdentity,
				eventsIndexed:  saved.eventsIndexed,
				lastEventTime:  saved.lastEventTime,
				// Every row already indexed belongs to the old numbering, whose
				// positions say nothing about the new one: a fresh floor keeps
				// every later resume cleanup off them.
				dedupFloorID: resumeFloor,
				owner:        owner,
			}
			if err := persistGapAutoAdvance(indexDB, advancedState, renum.Detail); err != nil {
				return err
			}
			fmt.Printf("Gap: UNFILLABLE — %s\n", renum.Detail)
			slog.Info("saved the restart checkpoint after the source's GTID numbering went backwards",
				"file", startFile, "pos", startPos, "gtid_set", startGTIDStr)
			if cfg.Hooks != nil && cfg.Hooks.OnGapAutoAdvance != nil {
				cfg.Hooks.OnGapAutoAdvance(renum.Detail)
			}
		}

		switch {
		case renum != nil:
			// Handled above; the purge check below would compare the old set.
		case mode == "position":
			gap, gapErr = detectPositionGap(sourceDB, startFile, startPos, gapTimeout)
			if gapErr == nil && saved.mode == "position" {
				// Is the file under the checkpoint's name the checkpoint's own
				// file, and the checkpoint this server's (#2172)? Before the
				// advance and the resume cleanup: on another file the cleanup
				// deletes rows the source will never send again.
				var checkErr error
				posCheck, checkErr = checkPositionCheckpointFile(gap, saved, srcIdentity, func(file string) (string, error) {
					probeCtx, cancel := context.WithTimeout(ctx, gapTimeout)
					defer cancel()
					return probeBinlogFileIdentity(probeCtx, syncerCfg, cfg.SSLMode, file)
				})
				if checkErr != nil {
					slog.Error("binlog file check failed", "error", checkErr)
					return fmt.Errorf("checking that binlog file %s on the source is the one the checkpoint was read from: %w "+
						"(nothing was changed; retry, the check runs again on the next start)", saved.binlogFile, checkErr)
				}
				gap = posCheck.gap
			}
		case mode == "gtid":
			// MySQL and MariaDB expose the purge boundary differently
			// (@@gtid_purged vs BINLOG_GTID_POS over the oldest surviving binlog),
			// so each flavor has its own detector; both return the same gapResult
			// and feed the shared auto-advance / gap_lost_at machinery below.
			if cfg.Flavor == gomysql.MariaDBFlavor {
				gap, gapErr = detectMariaDBGTIDGap(sourceDB, startGTIDStr, gapTimeout)
			} else {
				gap, gapErr = detectGTIDGap(sourceDB, startGTIDStr, gapTimeout)
			}
		default:
			slog.Warn("gap detection not implemented for mode", "mode", mode)
		}

		if gapErr != nil {
			// Gap detection failure means we cannot verify whether binlogs have
			// been purged. Fail hard — proceeding could mask data loss.
			slog.Error("gap detection failed", "error", gapErr)
			return fmt.Errorf("gap detection failed: %w (use --reset to skip gap detection and start from a new position)", gapErr)
		} else if gap != nil && gap.HasGap {
			if gap.Fillable {
				slog.Info(gap.Message)
				fmt.Println("Gap: fillable — replaying missed events before live tailing")
			} else {
				// Unfillable gap — binlogs/GTIDs have been purged.
				slog.Warn(gap.Message)

				if cfg.NoGapFill {
					return &GapRefusedError{msg: gap.Message}
				}

				// Auto-advance past the gap.
				switch mode {
				case "position":
					slog.Warn("auto-advancing to earliest available binlog",
						"old_file", startFile, "old_pos", startPos,
						"new_file", gap.EarliestFile, "new_pos", gap.EarliestPos)
					fmt.Printf("Gap: UNFILLABLE — advancing from %s:%d to %s:%d (events in between are permanently lost)\n",
						startFile, startPos, gap.EarliestFile, gap.EarliestPos)
					startFile = gap.EarliestFile
					startPos = gap.EarliestPos
					// A jump back to the oldest file of a numbering that
					// started over (#2170): every row already indexed belongs
					// to the old numbering, and its positions sort anywhere
					// against the new one. Carrying the saved floor would let
					// the NEXT ordinary cleanup read those rows as "after" a
					// position of the new numbering and delete them, so the
					// floor starts above every row already in the index,
					// exactly as a first run's does.
					// The same holds when the checkpoint's file turned out to be
					// another file, or another server's (#2172): its name may
					// even sort below the start.
					if positionAdvanceRenumbered(posCheck.kind, saved.binlogFile, saved.binlogPos, startFile, startPos) {
						fresh, err := freshDedupFloor(indexDB)
						if err != nil {
							return fmt.Errorf("binlog numbering started over (checkpoint %s:%d, oldest source file %s): %w",
								saved.binlogFile, saved.binlogPos, startFile, err)
						}
						resumeFloor = fresh
						positionRenumbered = true
						positionPastEnd = gap.CheckpointPastEnd
					} else if saved.mode == "position" {
						positionPurgeAdvance = true
					}

				case "gtid":
					slog.Warn("auto-advancing past purged GTIDs",
						"old_gtid_set", startGTIDStr,
						"purged_gtid_set", gap.PurgedGTIDSet)
					fmt.Printf("Gap: UNFILLABLE — checkpoint GTID set includes purged GTIDs; advancing past purged set (events are permanently lost)\n")
					// Adopt the purged set (MySQL: @@gtid_purged; MariaDB: the
					// BINLOG_GTID_POS purge floor) as the checkpoint — this tells the
					// source we have already seen everything up to the purge boundary,
					// so it sends only the surviving GTIDs that remain in the executed
					// set. Flavor-aware: for a MySQL source normalizeGTIDForFlavor /
					// parseGTIDSetForFlavor reduce to NormalizeGTIDSet /
					// ParseMysqlGTIDSet (byte-identical to the original), and a MariaDB
					// source parses domain-server-seq instead.
					startGTIDStr = normalizeGTIDForFlavor(cfg.Flavor, gap.PurgedGTIDSet)
					gs, parseErr := parseGTIDSetForFlavor(cfg.Flavor, startGTIDStr)
					if parseErr != nil {
						return fmt.Errorf("failed to parse purged GTID set for auto-advance: %w", parseErr)
					}
					accGTID = gs
					gtidAdvanced = true
				}

				// Durably record the loss and advance the checkpoint, in that order
				// (see persistGapAutoAdvance — the stamp must precede the advance so
				// the loss record can never desync from an advanced checkpoint, #402).
				advancedState := &streamState{
					mode:           mode,
					binlogFile:     startFile,
					binlogPos:      uint64(startPos),
					safeFile:       startFile,
					safePos:        uint64(startPos),
					gtidSet:        startGTIDStr,
					flavor:         cfg.Flavor,
					serverID:       cfg.ServerID,
					bintrailID:     bintrailID,
					sourceIdentity: srcIdentity,
					eventsIndexed:  saved.eventsIndexed,
					lastEventTime:  saved.lastEventTime,
					// Carried, unlike every other bare checkpoint writer. A
					// purge advance moves FORWARD past purged binlogs, so a
					// row at or beyond the advanced start was read after the
					// saved checkpoint and therefore inserted above its floor —
					// the bound still holds. Dropping it would hand a daemon
					// already recovering from a purge a full-table scan on top
					// (#1690). An advance into a numbering that started over
					// carries a fresh floor instead (resumeFloor, #2170).
					dedupFloorID: resumeFloor,
					owner:        owner,
				}
				if err := persistGapAutoAdvance(indexDB, advancedState, gap.Message); err != nil {
					return err
				}
				slog.Info("saved advanced checkpoint after gap auto-advance",
					"file", startFile, "pos", startPos, "gtid_set", startGTIDStr)
				// Tell the supervisor events were lost — without this the
				// auto-advance is only a log line and the console shows a
				// healthy RUNNING badge over a stream that silently skipped
				// data (#402).
				if cfg.Hooks != nil && cfg.Hooks.OnGapAutoAdvance != nil {
					cfg.Hooks.OnGapAutoAdvance(gap.Message)
				}
			}
		}

		// Position-mode resume cannot detect a source rebuild. When the checkpoint
		// file still exists and checkpointPos <= size (no gap, or a fillable gap),
		// detectPositionGap resumes reading from checkpointPos — but if the source
		// was rebuilt (RESET MASTER + restore) and a same-named binlog regrew past
		// that offset, we would silently index a DIFFERENT binlog history. GTID
		// mode detects this (the executed-set comparison in detectGTIDGap
		// diverges); position mode has no identity signal at gap-detection time.
		// Escalate loudly rather than resume silently. Non-blocking: a hard error
		// here would break every legitimate position-mode resume.
		if posCheck.verified {
			fmt.Printf("Source: binlog file %s has the identity the checkpoint recorded (%s: created at that time by that "+
				"server_id; the content is not compared) \u2713\n", saved.binlogFile, saved.fileIdentity)
		} else if gap != nil && gap.RebuildUndetectable {
			slog.Warn("position-mode resume cannot detect a source rebuild: if the source was "+
				"rebuilt (RESET MASTER + restore) and a same-named binlog regrew past the checkpoint "+
				"offset, streaming will silently index a divergent binlog history. GTID mode detects "+
				"this; position mode does not. To protect against rebuilds, run in GTID mode "+
				"(start with --start-gtid); if this source was already rebuilt, pass --reset to "+
				"discard the stale checkpoint before restarting.",
				"checkpoint_file", startFile, "checkpoint_pos", startPos)
			fmt.Printf("Warning: position-mode resume cannot verify the source was not rebuilt "+
				"(RESET MASTER + restore) at %s:%d; if it was, streaming will index a divergent "+
				"history. GTID mode (--start-gtid) detects this; pass --reset if the source was rebuilt.\n",
				startFile, startPos)
		}
	}

	// Dedup-on-resume (#759): batches flush to binlog_events independently of
	// the checkpoint ticker, so a crash between a flush and the next
	// checkpoint leaves already-indexed events beyond the durable checkpoint.
	// Streaming resumes from that stale (behind) position and MySQL re-sends
	// — and this process would re-insert — those same events under new
	// event_ids. Since this is the only writer for this index, it is safe to
	// delete anything at or beyond the actual replay start before streaming:
	// it will be re-received and re-inserted cleanly.
	//
	// This MUST run after 6b (not right on load): position mode's replay
	// start (startFile/startPos) only equals the saved checkpoint when no
	// gap auto-advance happened; on an unfillable-gap advance it moves
	// forward past purged binlogs, and events already captured in that
	// purged range must be kept, not deleted, because the source can never
	// re-send them. Keying the delete on the post-6b value handles both
	// cases with one comparison.
	//
	// GTID mode has no equivalent post-advance binlog coordinate (the purge
	// floor is a GTID set, not a (file,pos) tuple), so an advance there skips
	// the delete rather than risk deleting captured pre-floor rows; the
	// trade-off is a rare residual duplicate instead of destroyed data.
	//
	// That skip is a KNOWN AND ACCEPTED duplicate window, not an oversight
	// (#500): re-received events in the advanced-over range may be indexed
	// twice. Closing it would mean deleting on the stale checkpoint's
	// coordinates, which sit BELOW the purge floor — destroying rows the source
	// has already purged and can never re-send. A duplicate is visible and
	// repairable; a deleted pre-floor row is the only surviving copy. The
	// window is documented for operators in docs/streaming.md ("Known and
	// accepted: duplicate rows after a GTID-mode auto-advance") and announced
	// at runtime by the slog.Warn below — it is never silent.
	//
	// Guarded to same-mode resumes only (saved.mode == mode): an explicit
	// --start-file/--start-gtid mode switch is a deliberate one-off operator
	// action, not the crash-replay case this fix targets, and the saved
	// binlog coordinates don't correspond to the newly chosen start point.
	//
	// Both branches look first for a cleanup an earlier run left executing on
	// the index server, and wait for it (#1708). The look is ahead of
	// beginResumeCleanup on purpose: while it waits, no cleanup of this run has
	// started, and the phase says so.
	//
	// Position mode deletes only when the replay start continues the saved
	// checkpoint's numbering (#2170). After RESET MASTER the advance lands on
	// binlog.000001:4 of a NEW numbering: nothing indexed will be replayed
	// from there, and comparing old rows against that position deleted real
	// changes the source can never send again. Such a start deletes nothing;
	// the capture loss the advance stamped is what reports the jump.
	if saved != nil && saved.mode == mode && mode == "position" && positionRenumbered {
		// Still waits for a delete an earlier run left executing (#1708): it
		// can hold locks this run's first inserts would queue behind.
		if stopped, err := looks.await(ctx, indexDB, cfg.Hooks); stopped || err != nil {
			return err
		}
		warn, line := positionCleanupSkipNotice(positionPastEnd, saved.binlogFile, saved.binlogPos, startFile, startPos)
		if posCheck.kind != positionContinues {
			warn, line = positionCheckSkipNotice(posCheck.kind, saved.binlogFile, saved.binlogPos, startFile, startPos)
		}
		slog.Warn(warn,
			"checkpoint_file", saved.binlogFile, "checkpoint_pos", saved.binlogPos,
			"start_file", startFile, "start_pos", startPos)
		fmt.Println(line)
		warnLateIndexWrite()
	} else if saved != nil && saved.mode == mode && mode == "position" {
		if positionPurgeAdvance {
			warnPurgeAdvanceCleanup(saved.binlogFile, saved.binlogPos, startFile, startPos)
		}
		warnFloorlessCleanup(saved.dedupFloorID)
		if stopped, err := looks.await(ctx, indexDB, cfg.Hooks); stopped || err != nil {
			return err
		}
		done := beginResumeCleanup(cfg.Hooks, mode, "replay start", startFile, uint64(startPos))
		n, err := cleanupOwned(indexDB, owner, func(ex indexExecer) (int64, error) {
			return deleteEventsSinceCheckpoint(ex, startFile, uint64(startPos), saved.dedupFloorID)
		})
		done(n, err)
		if err != nil {
			return ownedCleanupFailure(err)
		}
	} else if saved != nil && saved.mode == mode && mode == "gtid" {
		if gtidRenumbered {
			// The source's GTID numbering went backwards (#2171): every indexed
			// row belongs to the old numbering, which the source will never send
			// again, and its positions say nothing about the new one. Nothing is
			// deleted; the capture loss stamped above reports the break. Still
			// waits for a delete an earlier run left executing (#1708).
			if stopped, err := looks.await(ctx, indexDB, cfg.Hooks); stopped || err != nil {
				return err
			}
			slog.Warn("dedup-on-resume: skipped; the source's GTID numbering went backwards, so every indexed "+
				"event is kept (none of them will be sent again)",
				"checkpoint_file", saved.binlogFile, "checkpoint_pos", saved.binlogPos,
				"start_file", startFile, "start_pos", startPos)
			fmt.Println("Cleanup: skipped, the source's GTID numbering started over; indexed events are kept")
			warnLateIndexWrite()
		} else if gtidAdvanced {
			slog.Warn("skipping dedup-on-resume after GTID gap auto-advance; " +
				"re-received events in this window may be duplicated — this is a known, " +
				"accepted trade-off (deleting on the pre-advance coordinates would destroy " +
				"already-captured rows below the purge floor); see docs/streaming.md")
		} else {
			warnFloorlessCleanup(saved.dedupFloorID)
			if stopped, err := looks.await(ctx, indexDB, cfg.Hooks); stopped || err != nil {
				return err
			}
			done := beginResumeCleanup(cfg.Hooks, mode, "saved checkpoint", saved.binlogFile, saved.binlogPos)
			n, err := cleanupOwned(indexDB, owner, func(ex indexExecer) (int64, error) {
				return deleteEventsSinceCheckpointGTID(ex, saved.binlogFile, saved.binlogPos, accGTID, cfg.Flavor, saved.dedupFloorID)
			})
			done(n, err)
			if err != nil {
				return ownedCleanupFailure(err)
			}
		}
	}

	state := &streamState{
		mode: mode,
		// Seed the position with the resolved start so the first ticker
		// checkpoint (which fires even before any event arrives) persists a
		// valid resume point instead of an empty file / position 0. safeFile/
		// safePos seed identically — the resolved start is always a boundary, and
		// this keeps the position-mode checkpoint at a valid resume point until the
		// first commit/DDL boundary advances it (#775, #2391).
		binlogFile:     startFile,
		binlogPos:      uint64(startPos),
		safeFile:       startFile,
		safePos:        uint64(startPos),
		flavor:         cfg.Flavor,
		serverID:       cfg.ServerID,
		accGTID:        accGTID,
		bintrailID:     bintrailID,
		sourceIdentity: srcIdentity,
		fileIdents:     runFileIdentities(posCheck, saved),
		owner:          owner,
	}
	if saved != nil {
		state.eventsIndexed = saved.eventsIndexed
		// Carry the floor across the restart. Valid because event_id only ever
		// grows (MySQL 8.0+ persists the AUTO_INCREMENT counter across server
		// restarts, and rotation drops the OLDEST partitions, which hold the
		// lowest ids) — so every row this run writes lands above it.
		//
		// Load-bearing, not tidiness: the ticker checkpoints even with zero
		// events, so without this the first checkpoint of a quiet resume would
		// persist a floor of 0 and throw away the one the previous run earned.
		// A crash right after that leaves the next resume scanning the whole
		// table, which is the outage this change exists to remove.
		// resumeFloor is the saved floor, or the fresh one an advance into a
		// numbering that started over took (#2170, #2171).
		state.dedupFloorID = resumeFloor
	} else {
		state.dedupFloorID = freshFloor
	}
	if startGTIDStr != "" {
		state.gtidSet = startGTIDStr
	}

	// Capture-skip counters (#1034): shared between the StreamParser (which
	// records each discarded event) and saveCheckpoint (which persists them).
	// Re-seeded from the previous run's persisted document so a restart never
	// silently zeroes the DEGRADED verdict `status` renders from them. Since
	// #999 the ledger is exit-code-bearing (--fail-on-gap), so an unreadable
	// document must not be laundered into fresh counters + a clean "{}" at the
	// next checkpoint: SeedPreserving records the failure itself under the
	// unreadable_previous_ledger meta-reason (#1206) — status stays non-clean
	// until the operator acknowledges. Never a startup abort either way.
	skips := parser.NewSkipCounters(nil)
	if raw, err := loadCaptureSkips(indexDB); err != nil {
		slog.Warn("could not load persisted capture-skip counters; starting from zero", "error", err)
	} else if err := skips.SeedPreserving(raw); err != nil {
		slog.Error("could not parse persisted capture-skip counters — the previous ledger may have recorded permanent loss; preserving the fact under reason unreadable_previous_ledger", "error", err)
	}
	state.skips = skips

	// startStreamer starts sync from the resolved position/GTID set.
	startStreamer := func(syncer *replication.BinlogSyncer) (*replication.BinlogStreamer, error) {
		switch mode {
		case "position":
			s, startErr := syncer.StartSync(gomysql.Position{Name: startFile, Pos: startPos})
			if startErr != nil {
				return nil, fmt.Errorf("StartSync(%s, %d): %w", startFile, startPos, parser.WrapReplicationError(startErr))
			}
			return s, nil
		case "gtid":
			gset, parseErr := gomysql.ParseGTIDSet(cfg.Flavor, startGTIDStr)
			if parseErr != nil {
				return nil, fmt.Errorf("parse start GTID set: %w", parseErr)
			}
			s, startErr := syncer.StartSyncGTID(gset)
			if startErr != nil {
				return nil, fmt.Errorf("StartSyncGTID: %w", parser.WrapReplicationError(startErr))
			}
			return s, nil
		default:
			return nil, fmt.Errorf("unexpected mode %q", mode)
		}
	}

	// ── 8. Start sync ───────────────────────────────────────────────────────────────
	// startBinlogSync carries the --ssl-mode preferred plaintext downgrade
	// (#947), shared with the #2172 file check so the two cannot differ.
	// The stream's own client keeps its last error, which says why when the
	// stream loses its source (#3549). Set here, not with the rest of
	// syncerCfg: the #2172 file check uses the same settings and its errors
	// belong to no outage of the stream.
	syncerErrs := newSyncerErrors()
	syncerCfg.Logger = syncerErrs.logger(slog.Default().Handler())
	syncer, streamer, startErr := startBinlogSync(syncerCfg, cfg.SSLMode, startStreamer)
	defer syncer.Close()
	if startErr != nil {
		return startErr
	}
	if cfg.Hooks != nil && cfg.Hooks.OnReplicationStarted != nil {
		cfg.Hooks.OnReplicationStarted()
	}

	// A run with no checkpoint writes its start point now, once the source
	// accepted the start and before a single event is read, instead of at the
	// first ticker tick. Until that tick a restart (a crash, or One restarting
	// itself after a cut transaction) would find no checkpoint and start over
	// at the source's CURRENT position: the rows captured so far would stay,
	// and whatever the source sent after them would be skipped. Not earlier:
	// a start the source refused must leave nothing behind, so a corrected
	// --start-* flag is honored on the next run.
	if saved == nil {
		// And before it, where this capture holds every event from (#2606):
		// the console vouches that a young index lacks nothing since a
		// snapshot only from the snapshot's coordinate on. In position mode
		// the start is exact. In GTID mode the start is a set, so the
		// coordinate is read now, after that set was: every transaction
		// written at or past it is missing from the set and streams (the
		// anchor seeded above is read BEFORE the set, which suits the dedup
		// it serves and would claim transactions the set already holds).
		// Not read, it is recorded as not known.
		fromFile, fromPos := state.safeFile, state.safePos
		if mode == "gtid" {
			fromFile, fromPos = "", 0
			if f, p, err := captureFromPosition(sourceDB); err != nil {
				slog.Warn("could not read the source's binlog position at a fresh GTID start; fresh mode will measure this index by its oldest partition",
					"error", err)
			} else {
				fromFile, fromPos = f, uint64(p)
			}
		}
		if err := indexer.RecordCaptureStart(ctx, indexDB, fromFile, fromPos); err != nil {
			return err
		}
		if err := saveCheckpoint(indexDB, state); err != nil {
			return fmt.Errorf("save the start checkpoint: %w", err)
		}
	}

	switch mode {
	case "position":
		fmt.Printf("Streaming from %s position %d\n", startFile, startPos)
	case "gtid":
		if startGTIDStr == "" {
			// Only a MariaDB that has written nothing yet starts here.
			fmt.Println("Streaming from GTID set: (empty, from the first transaction)")
		} else {
			fmt.Printf("Streaming from GTID set: %s\n", startGTIDStr)
		}
	}

	// (Signal handling lives in runStream — the process owner. One only
	// honors ctx, so a supervisor can run several instances under one
	// lifecycle without competing signal handlers.)

	// ── 9. Index-state gauges ──────────────────────────────────────────────
	// Index-state gauges (bintrail_index_*, #351): refresh periodically from a
	// status snapshot whenever metrics are exposed — standalone --metrics-addr,
	// a supervisor-launched stream (MetricsSource set), or the watch daemon's
	// own primary stream (IndexMetrics set, since it serves /metrics centrally
	// with MetricsAddr/MetricsSource both empty). The scraper stops with ctx.
	if cfg.MetricsAddr != "" || cfg.MetricsSource != "" || cfg.IndexMetrics {
		startIndexMetricsScraper(ctx, indexDB, cfg.IndexDSN, metricsSource, cfg.MetricsScrapeInterval)
	}

	// ── 10. StreamParser + its synchronous DDL hook ──────────────────────────
	sp := parser.NewStreamParser(resolver, filters, nil)
	// The period the syncer asked the source for (#2556): the parser needs it
	// to tell a heartbeat off the wire from one that waited in a queue.
	sp.SetHeartbeatPeriod(SourceHeartbeatPeriod)
	// Wire the shared capture-skip tally (#1034) before Run's goroutine spawns
	// (the SetFlavor happens-before contract).
	sp.SetSkipCounters(state.skips)
	// cfg.Flavor is the resolved flavor by this point (step 2 above); this
	// wires the source flavor into the live position-wraparound guard inside
	// Run (internal/parser/stream.go) so its GTID-mode remediation names the
	// right system variable (#845).
	sp.SetFlavor(cfg.Flavor)
	// Every file the stream enters reports its identity; the checkpoint
	// stores the one of the file it names (#2172).
	sp.SetFileOpenedHook(state.fileIdents.set)
	state.link = &sourceLink{waiting: sp.WaitingSince, errs: syncerErrs, dsn: cfg.SourceDSN}
	idx := indexer.New(indexDB, cfg.BatchSize)

	// ── 11. DDL auto-snapshot hook — registered BEFORE Run starts so even a
	// DDL arriving in the first events cannot miss it ─────────────────────────
	// Registered on the parser, not on streamLoop: the binlog is sequential
	// (`CREATE TABLE t; INSERT INTO t;`), so the resolver must be refreshed
	// before the parser decodes the events that FOLLOW the DDL — a
	// consumer-side handler ran too late and the trailing rows were skipped
	// as "table not in snapshot" (#396).
	// TRUNCATE does not change schema structure, so it only records the change.
	//
	// Fail-loud on snapshot/resolver failure (#760, same philosophy as the
	// #652 flush fix): a stale resolver here means every row event that
	// follows this DDL in the binlog gets silently skipped as "column count
	// mismatch" / "table not in snapshot" while streamLoop's checkpoint keeps
	// advancing past them — a permanent, unmarked loss, since the checkpoint
	// never revisits those events. Returning an error aborts sp.Run BEFORE it
	// even emits this DDL event (see SetSyncDDLHook — the hook now runs
	// before the DDL is sent, not after), so streamLoop never observes it and
	// the checkpoint stays exactly where it was before this DDL. The process
	// exits non-zero; a supervisor restart resumes from there, re-reads this
	// same DDL off the binlog, retries the snapshot, and only then decodes
	// the rows that follow — with a fresh resolver.
	//
	// One carve-out from fail-loud (#1051): VALIDATION failures. The strict
	// TakeSnapshot rejects the whole snapshot when any base table in scope is
	// non-InnoDB or PK-less — but here that table still exists on restart, so
	// the retry loop above never converges and one unrelated no-PK table turns
	// any DDL into an indefinite crash-loop. Since such tables' row events are
	// already skipped (they contribute no recoverable data), the hook uses
	// TakeSnapshotExcludingInvalid, which drops them from the snapshot and
	// reports them for the loud warning below. Real snapshot failures (source
	// unreachable, index write error, nothing valid left to capture) still
	// abort exactly as described above.
	schemas := cfg.Deps.ParseSchemaList(cfg.Schemas)
	// The cascading foreign keys capture last recorded, so a DDL that adds
	// one is said when it is captured, not only at the next start (#3757).
	cascades := newCascadeWatch(indexDB, schemas, metadata.CascadeEdgesOfSnapshot, metadata.NewestSnapshotID)
	// The definition after an ALTER TABLE, for a snapshot update (#3757).
	definitions := definitionRecorder{sourceDB: sourceDB, indexDB: indexDB, read: readTableDefinition, record: indexer.RecordTableDefinition}
	sp.SetSyncDDLHook(func(ev parser.Event) error {
		if ev.DDLType == parser.DDLTruncateTable {
			slog.Info("DDL detected (no snapshot needed)",
				"file", ev.BinlogFile, "pos", ev.EndPos,
				"ddl_type", ev.DDLType, "schema", ev.Schema, "table", ev.Table)
			if err := cfg.Deps.InsertSchemaChange(indexDB, ev, nil); err != nil {
				slog.Warn("failed to record schema change", "error", err)
			}
			return nil
		}

		slog.Info("DDL detected — taking auto-snapshot",
			"file", ev.BinlogFile, "pos", ev.EndPos,
			"ddl_type", ev.DDLType, "schema", ev.Schema, "table", ev.Table)

		// The statement can arrive here before the source has committed it,
		// and the snapshot would then read the schema from before it (#3732).
		// A table capture does not follow has no rows to lose.
		var stats metadata.SnapshotStats
		var snapErr error
		if schema, table, ok := ddlCommitTable(ev); ok && filters.Matches(schema, table) {
			snapErr = waitForDDLCommit(ctx, sourceDB, schema, table)
		}
		if snapErr == nil {
			stats, snapErr = metadata.TakeSnapshotExcludingInvalid(sourceDB, indexDB, schemas)
		}
		if snapErr != nil {
			// Best-effort history record of the attempt, then abort — see the
			// fail-loud rationale above.
			if err := cfg.Deps.InsertSchemaChange(indexDB, ev, nil); err != nil {
				slog.Warn("failed to record schema change", "error", err)
			}
			return fmt.Errorf("auto-snapshot after DDL on %s.%s: %w", ev.Schema, ev.Table, snapErr)
		}
		// #1051: prominent, so the operator learns these tables are invisible
		// to bintrail from the log rather than from a failed recovery attempt.
		// Each table with its reason (#3467).
		metadata.WarnDDLExclusions(stats)

		snapID := &stats.SnapshotID
		newResolver, resolverErr := metadata.NewResolver(indexDB, stats.SnapshotID)
		if resolverErr != nil {
			if err := cfg.Deps.InsertSchemaChange(indexDB, ev, snapID); err != nil {
				slog.Warn("failed to record schema change", "error", err)
			}
			return fmt.Errorf("load resolver after DDL snapshot on %s.%s: %w", ev.Schema, ev.Table, resolverErr)
		}

		// The snapshot shows the source as it is now; the rows that follow
		// this statement were written with the tables as they were at it
		// (#3851).
		newResolver = shapesAtStatement(indexDB, sp.Resolver(), newResolver, ev)
		sp.SwapResolver(newResolver)
		slog.Info("auto-snapshot taken; resolver updated",
			"snapshot_id", stats.SnapshotID,
			"tables", stats.TableCount,
			"columns", stats.ColumnCount)

		// Read as close to the statement as capture gets: right after the
		// snapshot, before anything is written.
		defs := definitions.readFor(ctx, ev, func(schema, table string) (bool, string) {
			if !filters.Matches(schema, table) {
				return false, ""
			}
			if _, err := newResolver.Resolve(schema, table); err != nil {
				return false, "not in the schema snapshot taken after the statement (renamed by it, or left out of capture)"
			}
			return true, ""
		})
		if err := cfg.Deps.InsertSchemaChange(indexDB, ev, snapID); err != nil {
			slog.Warn("failed to record schema change", "error", err)
		} else {
			definitions.store(ev, defs)
		}
		// After the schema change is recorded: a warning must not delay what
		// the copy's checks read.
		cascades.check(ev, int64(stats.SnapshotID))
		return nil
	})

	events := make(chan parser.Event, 1000)
	parseErrCh := make(chan error, 1)

	go func() {
		defer close(events)
		parseErrCh <- sp.Run(ctx, streamer, events)
	}()

	// ── 12. Run stream loop with checkpointing ──────────────────────────────────
	fmt.Printf("Streaming started (server-id=%d, checkpoint=%ds)\n", cfg.ServerID, cfg.Checkpoint)
	loopErr := streamLoop(ctx, events, idx, indexDB,
		time.Duration(cfg.Checkpoint)*time.Second, state, metrics, cfg.Hooks)

	parseErr := drainParser(cancel, parseErrCh)

	// ── 12. Summary ───────────────────────────────────────────────────────────────
	if loopErr != nil {
		return loopErr
	}
	if parseErr != nil && !errors.Is(parseErr, context.Canceled) {
		return notRestartableIfUnsaved(parseErr, state.lastSaveErr)
	}

	if cfg.Format == "json" {
		return cfg.Deps.OutputJSON(struct {
			EventsIndexed int64  `json:"events_indexed"`
			LastFile      string `json:"last_file"`
			LastPosition  uint64 `json:"last_position"`
		}{
			EventsIndexed: state.eventsIndexed,
			LastFile:      state.binlogFile,
			LastPosition:  state.binlogPos,
		})
	}

	fmt.Printf("\nEvents indexed: %d\n", state.eventsIndexed)
	fmt.Printf("Last position:  %s:%d\n", state.binlogFile, state.binlogPos)
	return nil
}

// StartMetricsServer binds the Prometheus /metrics endpoint and returns a
// shutdown func. The bind is SYNCHRONOUS so a bad --metrics-addr fails the
// command fast — the operator explicitly asked for metrics; silently running
// without them (scrapes getting connection-refused) is worse than refusing
// to start. Shared by `bintrail stream` (one endpoint per stream process)
// and the `bintrail-console watch` daemon (one endpoint for all supervised streams;
// the default registry is process-global).
func StartMetricsServer(addr string) (shutdown func(), err error) {
	return StartMetricsServerWith(addr, nil)
}

// StartMetricsServerWith is StartMetricsServer with more routes on the same
// listener, by ServeMux pattern ("GET /status"): for a process that has
// something of its own to say where its metrics are. Give no pattern for
// /metrics: the same one panics as a route registered twice, and one with a
// method ("GET /metrics") is taken as more specific and replaces the metrics.
func StartMetricsServerWith(addr string, more map[string]http.Handler) (shutdown func(), err error) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	// Go's profiles, only when BINTRAIL_DEBUG_PPROF is on (#3443).
	observe.MountDebugProfiles(mux, slog.Default())
	for pattern, h := range more {
		mux.Handle(pattern, h)
	}
	srv := &http.Server{Handler: mux}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("metrics server: cannot bind %s: %w", addr, err)
	}
	go func() {
		slog.Info("metrics server starting", "addr", addr)
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			slog.Error("metrics server error", "error", serveErr)
		}
	}()
	return func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}, nil
}

// GapRefusedError is the --no-gap-fill refusal: the checkpoint names a
// position the source can no longer serve (binlogs purged, GTIDs inside the
// source's purged set, or a same-named file regenerated after RESET MASTER)
// and the operator asked not to auto-advance past it. msg is
// the gap detector's human description, which names binlog files and GTIDs —
// operator-facing only; the type's usage-telemetry class is binlog_not_found,
// the same bucket as the server's own 1236 for the same condition.
type GapRefusedError struct{ msg string }

func (e *GapRefusedError) Error() string {
	return "binlog gap detected and --no-gap-fill is set: " + e.msg
}

// TelemetryClass implements telemetry.Classed.
func (e *GapRefusedError) TelemetryClass() string { return "binlog_not_found" }
