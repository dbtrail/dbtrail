package pgstreamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pglogrepl"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/streamrun"
)

// recordAttached runs once replication has started on a run with no saved
// position, before anything is received. It writes where the slot starts
// (stream_state.pg_slot_from_lsn), and records a loss when that is not the
// slot an earlier run of this capture was reading.
//
// A run with no saved position is not a first run by that alone: an earlier
// one may have received changes and ended before its first save, which a
// transaction too large to hold back makes likely, since part of it is in the
// index before its commit arrives. With the same slot that is fine: nothing
// was acknowledged, the slot is where it was, and everything arrives again
// (firstRunResend). With another slot nothing arrives again, and the part that
// is in the index would stand there as the whole transaction (#3468).
//
// The slot is the same one exactly when it stands where it did: a slot moves
// only when a position is acknowledged, and that comes after the save. A slot
// of the same name on another server, or one dropped and created again, stands
// elsewhere.
//
// With no start on record (an index an earlier version wrote, a reset) only a
// slot this run created says anything: what the index holds was read from
// another one. A slot someone else made may have been made for this capture's
// new start (a snapshot takes one before capture attaches), so it is taken as
// its first.
//
// An error ends the run before anything is received, so it starts again and
// asks again: going on would save a position and forget the loss.
func recordAttached(ctx context.Context, db *sql.DB, owner string, serverID uint32, slot string, from uint64, created bool, logger *slog.Logger) error {
	if from == 0 {
		return nil // an unknown start: pgcapture ends a first run before this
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
		var recorded sql.Null[uint64]
		err := conn.QueryRowContext(wctx, `SELECT pg_slot_from_lsn FROM stream_state WHERE id = 1`).Scan(&recorded)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("pgstreamrun: read where the replication slot started: %w", err)
		}
		switch {
		case recorded.V == from && recorded.Valid:
			return nil
		case recorded.Valid && recorded.V != 0:
			detail = fmt.Sprintf("replication slot %q, which this capture was reading from %s, was replaced by one that starts at %s before any position was saved", slot, pglogrepl.LSN(recorded.V), pglogrepl.LSN(from))
		case created:
			var held bool
			if err := conn.QueryRowContext(wctx, `SELECT EXISTS(SELECT 1 FROM binlog_events) OR EXISTS(SELECT 1 FROM schema_changes)`).Scan(&held); err != nil {
				return fmt.Errorf("pgstreamrun: read whether the index already holds changes: %w", err)
			}
			if held {
				detail = fmt.Sprintf("replication slot %q was gone and no position was saved, though the history already holds changes; a new slot starts at %s", slot, pglogrepl.LSN(from))
			}
		}
		if detail == "" {
			return writeSlotFrom(wctx, conn, serverID, from)
		}
		detail += ": changes committed before it were not captured, and the last transaction received before may be in the history only in part"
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

// writeSlotFrom records where the slot starts, and nothing else of the row.
func writeSlotFrom(ctx context.Context, conn *sql.Conn, serverID uint32, from uint64) error {
	if _, err := conn.ExecContext(ctx, `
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
func stampSlotReplaced(ctx context.Context, conn *sql.Conn, serverID uint32, from uint64, detail string) error {
	if _, err := conn.ExecContext(ctx, `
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
	if _, err := conn.ExecContext(ctx, `
		UPDATE stream_state SET gap_lost_from = LEAST(gap_lost_from, COALESCE(
			(SELECT event_timestamp FROM binlog_events FORCE INDEX (PRIMARY) ORDER BY event_id DESC LIMIT 1), gap_lost_from))
		WHERE id = 1`); err != nil {
		return fmt.Errorf("pgstreamrun: record where a capture loss starts: %w", err)
	}
	return nil
}
