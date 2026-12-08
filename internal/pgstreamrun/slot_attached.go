package pgstreamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	drivermysql "github.com/go-sql-driver/mysql"
	"github.com/jackc/pglogrepl"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/streamrun"
)

// recordAttached runs once replication has started, before anything is
// received. It records a loss when the slot is not the one an earlier run of
// this capture was reading, and writes where the slot starts
// (stream_state.pg_slot_from_lsn) when there is no saved position or when it
// records a loss. saved is the saved position, 0 with none, or the saved sent
// position when that is further: a checkpoint acknowledges up to it when the
// publication is quiet (ackPosition, #3599). With no saved position, a slot
// between where it was first seen and pg_slot_acked_lsn, how far a run
// acknowledged it before its first save, is the same slot too.
// (Not one this run made: created.)
//
// Known limit: with a saved position there is no created check to lean on, so
// a slot made by someone else that happens to stand between the saved commit
// and the saved sent position, which takes the source's positions going back,
// is taken for the same slot and its loss is not recorded.
//
// A slot moves only when a position is acknowledged, and that comes after the
// save. So with a saved position, a slot that stands past it is another one
// (made by a snapshot, by hand, on another server), or one something else
// moved: what committed in between is not coming (#3469). With none, the slot
// is the same one exactly when it stands where it did.
//
// A run with no saved position is not a first run by that alone: an earlier
// one may have received changes and ended before its first save, which a
// transaction too large to hold back makes likely, since part of it is in the
// index before its commit arrives. With the same slot that is fine: nothing
// was acknowledged, the slot is where it was, and everything arrives again
// (firstRunResend). With another slot nothing arrives again, and the part that
// is in the index would stand there as the whole transaction (#3468).
//
// With no start on record either (an index an earlier version wrote, a reset)
// only a slot this run created says anything: what the index holds was read
// from another one. A slot someone else made may have been made for this
// capture's new start (a snapshot takes one before capture attaches), so it is
// taken as its first.
//
// A loss recorded for a slot that starts here is not recorded again: not when
// the snapshot that made the slot recorded it (RecordSlotCreated), and not by
// a run that starts again before its first save. Each record moves the end of
// the loss to now, over changes this slot delivers.
//
// An error ends the run before anything is received, so it starts again and
// asks again: going on would save a position and forget the loss.
func recordAttached(ctx context.Context, db *sql.DB, owner string, serverID uint32, slot string, saved, from uint64, created bool, logger *slog.Logger) error {
	if from == 0 {
		return nil // an unknown start: pgcapture ends the run before this
	}
	if saved != 0 && from <= saved {
		return nil
	}
	if lostCaptureLock(ctx) {
		return streamrun.ErrStopWithoutFlush
	}
	// Not cut short by a stop: the slot this run made is there, and a loss not
	// written now may have nothing left to show it.
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), indexer.WriteTimeout)
	defer cancel()
	var detail string
	err := withOwner(wctx, db, owner, "attached", "record where the replication slot starts", func(conn *sql.Conn) error {
		var recorded, acked sql.Null[uint64]
		err := conn.QueryRowContext(wctx, `SELECT pg_slot_from_lsn, pg_slot_acked_lsn FROM stream_state WHERE id = 1`).Scan(&recorded, &acked)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("pgstreamrun: read where the replication slot started: %w", err)
		}
		switch {
		case recorded.Valid && recorded.V == from:
			return nil
		case !created && saved == 0 && recorded.Valid && acked.Valid && recorded.V < from && from <= acked.V:
			// The same slot, moved by this capture before it saved a position
			// (pg_slot_acked_lsn, written before each acknowledgement, #3599).
			// Nothing of the publication committed in between. Never a slot
			// this run made: that one is new whatever its position, which
			// lands in the range when the source's positions went back (a
			// standby promoted while behind, a restored backup, the index
			// pointed at another server).
			return nil
		case saved != 0:
			detail = fmt.Sprintf("replication slot %q starts at %s, past %s, the last position saved: it is not the slot this capture was reading, or something else moved it", slot, pglogrepl.LSN(from), pglogrepl.LSN(saved))
		case recorded.Valid && recorded.V != 0:
			detail = fmt.Sprintf("replication slot %q, which this capture was reading from %s, was replaced by one that starts at %s before any position was saved", slot, pglogrepl.LSN(recorded.V), pglogrepl.LSN(from))
		case created:
			held, err := holdsChanges(wctx, conn)
			if err != nil {
				return err
			}
			if held {
				detail = fmt.Sprintf("replication slot %q was gone and no position was saved, though the history already holds changes; a new slot starts at %s", slot, pglogrepl.LSN(from))
			}
		}
		if detail == "" {
			return writeSlotFrom(wctx, conn, serverID, from)
		}
		detail += lossTail
		return stampSlotReplaced(wctx, conn, serverID, from, detail)
	})
	if err != nil {
		return err
	}
	if detail != "" {
		logger.Error("pgstreamrun: capture permanently lost changes; the loss is recorded", "detail", detail)
	}
	return nil
}

// lossTail ends every detail a replaced slot records.
const lossTail = ": changes committed before it were not captured, and the last transaction received before may be in the history only in part"

// RecordSlotCreated is for whoever made the replication slot of this index's
// capture without being the capture: a snapshot that found none. from is where
// the slot starts. If the capture had started (it saved a position, or where
// its slot stood) or the index holds changes, the slot it was reading is gone,
// and the loss is recorded, ending a second from now. To be called before
// anything is read from the source, so the loss ends about where that read
// starts: readers that allow for clocks that differ can still count that read
// as inside the loss, and another full read may be needed.
//
// It is not fenced by the capture's owner: the caller is not a capture run,
// and the row it writes is the one a lost slot is stamped in from anywhere.
func RecordSlotCreated(ctx context.Context, db *sql.DB, slot string, from uint64, logger *slog.Logger) error {
	ctx, cancel := context.WithTimeout(ctx, indexer.WriteTimeout)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("pgstreamrun: record a new replication slot: %w", err)
	}
	defer tx.Rollback()
	var flavor string
	var saved uint64
	var serverID uint32
	var recorded sql.Null[uint64]
	err = tx.QueryRowContext(ctx, `SELECT flavor, binlog_position, server_id, pg_slot_from_lsn FROM stream_state WHERE id = 1 FOR UPDATE`).
		Scan(&flavor, &saved, &serverID, &recorded)
	var my *drivermysql.MySQLError
	switch {
	case errors.As(err, &my) && my.Number == 1146: // ER_NO_SUCH_TABLE
		return nil // nothing was ever captured here
	case err != nil && !errors.Is(err, sql.ErrNoRows):
		return fmt.Errorf("pgstreamrun: record a new replication slot: read the capture's state: %w", err)
	case err == nil && flavor != pgFlavor:
		return fmt.Errorf("pgstreamrun: record a new replication slot: the index is of a %q source", flavor)
	}
	if recorded.Valid && recorded.V == from {
		// The capture attached to this slot before this call came.
		known, err := lossKnown(ctx, tx, from)
		if err != nil || known {
			return err
		}
	} else if saved == 0 && recorded.V == 0 {
		held, err := holdsChanges(ctx, tx)
		if err != nil || !held {
			return err
		}
	}
	detail := fmt.Sprintf("replication slot %q was gone, and a snapshot made a new one that starts at %s", slot, pglogrepl.LSN(from)) + lossTail
	if err := stampSlotReplaced(ctx, tx, serverID, from, detail); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("pgstreamrun: record a new replication slot: %w", err)
	}
	logger.Error("pgstreamrun: capture permanently lost changes; the loss is recorded", "detail", detail)
	return nil
}

// lossKnown reports whether there is nothing to record for a slot the capture
// is already reading from: it recorded the loss itself when it attached, or the
// index holds no change from before the slot. Left to record: a capture that
// had no start on record took the slot as its first one, over the changes of
// an earlier slot.
func lossKnown(ctx context.Context, tx indexTx, from uint64) (bool, error) {
	var known bool
	err := tx.QueryRowContext(ctx, `SELECT
		COALESCE((SELECT gap_lost_at FROM stream_state WHERE id = 1) >= (SELECT claimed_at FROM capture_owner WHERE id = 1), FALSE)
		OR NOT (COALESCE((SELECT start_pos FROM binlog_events FORCE INDEX (PRIMARY) ORDER BY event_id LIMIT 1) < ?, FALSE)
		     OR COALESCE((SELECT binlog_pos FROM schema_changes ORDER BY id LIMIT 1) < ?, FALSE))`, from, from).Scan(&known)
	if err != nil {
		return false, fmt.Errorf("pgstreamrun: read whether the loss before the new slot is recorded: %w", err)
	}
	return known, nil
}

// indexTx is the transaction these writes are made in: recordAttached's
// connection, or RecordSlotCreated's.
type indexTx interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// holdsChanges reports whether the index holds anything a capture wrote.
func holdsChanges(ctx context.Context, tx indexTx) (bool, error) {
	var held bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM binlog_events) OR EXISTS(SELECT 1 FROM schema_changes)`).Scan(&held); err != nil {
		return false, fmt.Errorf("pgstreamrun: read whether the index already holds changes: %w", err)
	}
	return held, nil
}

// writeSlotFrom records where the slot starts, and nothing else of the row.
func writeSlotFrom(ctx context.Context, tx indexTx, serverID uint32, from uint64) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint, pg_slot_from_lsn)
		VALUES (1, 'gtid', ?, ?, UTC_TIMESTAMP(), ?)
		ON DUPLICATE KEY UPDATE pg_slot_from_lsn = VALUES(pg_slot_from_lsn)`, pgFlavor, serverID, from); err != nil {
		return fmt.Errorf("pgstreamrun: record where the replication slot starts: %w", err)
	}
	return nil
}

// stampSlotReplaced records a loss that ends where the slot starts, and that
// start, in the caller's transaction. It is persistSlotLostPG's stamp with two
// differences:
//
//   - It ends one second after now: the slot already started when this runs,
//     and the column holds whole seconds, so now itself could name a moment
//     before a change lost in this same second.
//   - It starts no later than the newest change the index holds: every row of
//     a transaction carries its commit's time, so one that was cut is inside.
func stampSlotReplaced(ctx context.Context, tx indexTx, serverID uint32, from uint64, detail string) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint, gap_lost_at, gap_lost_detail, gap_lost_from, pg_slot_from_lsn)
		VALUES (1, 'gtid', ?, ?, UTC_TIMESTAMP(), UTC_TIMESTAMP() + INTERVAL 1 SECOND, ?, UTC_TIMESTAMP(), ?)
		ON DUPLICATE KEY UPDATE
			`+indexer.GapLostFromSQL+`,
			gap_lost_at     = VALUES(gap_lost_at),
			gap_lost_detail = VALUES(gap_lost_detail),
			gap_acked_at    = NULL,
			caught_up_at    = NULL,
			pg_caught_up_source_at = NULL,
			pg_slot_from_lsn = VALUES(pg_slot_from_lsn)`,
		pgFlavor, serverID, detail, from); err != nil {
		return fmt.Errorf("pgstreamrun: record a capture loss: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE stream_state SET gap_lost_from = LEAST(gap_lost_from, COALESCE(
			(SELECT event_timestamp FROM binlog_events FORCE INDEX (PRIMARY) ORDER BY event_id DESC LIMIT 1), gap_lost_from))
		WHERE id = 1`); err != nil {
		return fmt.Errorf("pgstreamrun: record where a capture loss starts: %w", err)
	}
	return nil
}
