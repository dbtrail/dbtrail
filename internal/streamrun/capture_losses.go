package streamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	drivermysql "github.com/go-sql-driver/mysql"
)

// recordCaptureLossSQL adds a permanent capture loss to capture_losses, with
// the stretch of time its events can lie in. lost_from is read from the index
// as it is BEFORE the stamp, the advance and the start cleanup, and is the
// oldest of:
//
//   - last_event_time: the newest event capture had read;
//   - last_checkpoint: when the position was saved, for a capture that read
//     no event since (an advance leaves last_event_time NULL), and for a
//     source clock running ahead of the index's;
//   - the oldest event_timestamp the index holds at or above
//     dedup_floor_event_id: rows past the saved position. In GTID mode the
//     position is the last commit, while last_event_time keeps moving inside
//     the transaction that follows; those rows are that transaction, which a
//     resume would read again and which, after the loss, no resume can
//     finish. The floor is a lower bound, so this can only reach further
//     back. A NULL floor (an older build, or right after an advance or a
//     --reset) matches no row, and the PRIMARY KEY makes either case a range
//     read, not a scan.
//
// No stream_state row reads as NULL (the scalar subquery), which means the
// loss may reach back to the start of the index. The same detail over the same
// lost_from is the same incident (a gap detected again after the checkpoint
// save failed), so it extends lost_at on its row instead of adding one. The
// PostgreSQL capture keeps its own copy of this statement
// (pgstreamrun.RecordCaptureLoss).
const recordCaptureLossSQL = `
	INSERT INTO capture_losses (lost_from, lost_at, detected_at, detail, incident_key)
	SELECT src.f, UTC_TIMESTAMP(), UTC_TIMESTAMP(), ?,
	       SHA2(CONCAT(COALESCE(CAST(src.f AS CHAR), '-'), '|', ?), 256)
	FROM (SELECT (SELECT LEAST(COALESCE(ss.last_event_time, ss.last_checkpoint), ss.last_checkpoint,
	                           COALESCE((SELECT MIN(be.event_timestamp) FROM binlog_events be
	                                      WHERE be.event_id >= ss.dedup_floor_event_id), ss.last_checkpoint))
	              FROM stream_state ss WHERE ss.id = 1) AS f) AS src
	ON DUPLICATE KEY UPDATE lost_at = GREATEST(lost_at, UTC_TIMESTAMP())`

// recordCaptureLoss writes the loss row. It runs before the stream_state
// stamp and the checkpoint advance (persistGapAutoAdvance), and any failure
// of it stops both: an advanced checkpoint with no record of what it skipped
// is the silent loss the record exists to prevent.
//
// The exception is a capture_losses table this account cannot write
// (captureLossesUnwritable): unwritable comes back true and err nil.
// Stopping there would keep capture down while the source goes on purging,
// with gap_lost_* still empty, so status and the alarms would say nothing.
// The caller instead stamps gap_lost_* as every build before the table did,
// records the stretch in stream_state.loss_record_incomplete_* (which every
// window reader refuses as not evaluable), and only then advances. An ERROR is
// logged on every occurrence.
func recordCaptureLoss(ctx context.Context, db *sql.DB, detail string) (unwritable bool, err error) {
	if _, err := db.ExecContext(ctx, recordCaptureLossSQL, detail, detail); err != nil {
		if captureLossesUnwritable(err) {
			slog.Error("capture_losses could not be written, so this capture loss is recorded in stream_state.gap_lost_at only, and windows that overlap it are refused as not evaluable until the grant is fixed; "+captureLossesFix,
				"error", err, "detail", detail)
			return true, nil
		}
		return false, fmt.Errorf("record the capture loss in capture_losses: %w", err)
	}
	return false, nil
}

// lossStartSQL is where a loss that could not be written into capture_losses
// starts: the same lost_from recordCaptureLossSQL computes, read from the
// stream_state row as it is before the stamp and the advance. No row reads as
// sql.ErrNoRows: the start is unknown.
const lossStartSQL = `
	SELECT LEAST(COALESCE(ss.last_event_time, ss.last_checkpoint), ss.last_checkpoint,
	             COALESCE((SELECT MIN(be.event_timestamp) FROM binlog_events be
	                        WHERE be.event_id >= ss.dedup_floor_event_id), ss.last_checkpoint))
	FROM stream_state ss WHERE ss.id = 1`

// markLossRecordIncompleteSQL widens stream_state.loss_record_incomplete_*
// to cover a loss capture_losses could not take: the oldest start (NULL, an
// unknown start, stays NULL), the newest detection. Sticky: only an operator
// clears it (docs/streaming.md). The start is set before the end, so it reads
// the end as it was.
const markLossRecordIncompleteSQL = `
	UPDATE stream_state SET
		loss_record_incomplete_from  = IF(loss_record_incomplete_until IS NULL, ?, LEAST(loss_record_incomplete_from, ?)),
		loss_record_incomplete_until = GREATEST(COALESCE(loss_record_incomplete_until, UTC_TIMESTAMP()), UTC_TIMESTAMP())
	WHERE id = 1`

// lossStart reads lossStartSQL; invalid = unknown (no stream_state row).
func lossStart(ctx context.Context, db *sql.DB) (sql.NullTime, error) {
	var from sql.NullTime
	err := db.QueryRowContext(ctx, lossStartSQL).Scan(&from)
	if errors.Is(err, sql.ErrNoRows) {
		return sql.NullTime{}, nil
	}
	if err != nil {
		return sql.NullTime{}, fmt.Errorf("read where the unrecorded capture loss starts: %w", err)
	}
	return from, nil
}

// markLossRecordIncomplete runs markLossRecordIncompleteSQL. Its failure
// (the columns missing, or this account not allowed to write them either) is
// the last resort: the caller fails closed, since a loss in no record at all
// would let every reader take its window for complete.
func markLossRecordIncomplete(ctx context.Context, db *sql.DB, from sql.NullTime) error {
	var arg any
	if from.Valid {
		arg = from.Time
	}
	if _, err := db.ExecContext(ctx, markLossRecordIncompleteSQL, arg, arg); err != nil {
		return fmt.Errorf("record in stream_state that a capture loss could not be written to capture_losses, so this loss would be in no record a reader trusts; "+captureLossesFix+": %w", err)
	}
	return nil
}

// captureLossesUnwritable reports a capture_losses table this account cannot
// write: missing (1146 naming it) or refused (1142 naming it, or 1044). With
// grants per table, MySQL answers 1142, not 1146, for a table that does not
// exist, so both mean the same thing here.
func captureLossesUnwritable(err error) bool {
	var me *drivermysql.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	switch me.Number {
	case 1044:
		return true
	case 1142, 1146:
		return strings.Contains(me.Message, "capture_losses")
	}
	return false
}

// captureLossesFix is the remedy every unrecorded loss is logged with.
const captureLossesFix = "have an account that may CREATE tables in the index database run any capture command (or init) so the table exists, then grant SELECT, INSERT and UPDATE on capture_losses to the account that writes the index"
