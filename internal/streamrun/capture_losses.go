package streamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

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

// captureLossesWriteWarn keeps the "could not write capture_losses" warning
// to once per process: a supervisor restarts capture after every failure.
var captureLossesWriteWarn sync.Once

// recordCaptureLoss writes the loss row. It runs before the stream_state
// stamp and the checkpoint advance (persistGapAutoAdvance), and its failure
// stops both: an advanced checkpoint with no record of what it skipped is the
// silent loss the record exists to prevent.
//
// The exception is a table this account cannot write: missing (MySQL 1146;
// EnsureSchema skips creating it only when the account may not CREATE) or
// refused (1142 naming the table, a per-table grant that leaves it out; 1044,
// no access to the database). Refusing there would stop capture from ever
// restarting after a loss on such an index; the stream_state stamp that
// follows is then the whole record, exactly as before the table existed, and
// the readers still check it. Said once.
func recordCaptureLoss(ctx context.Context, db *sql.DB, detail string) error {
	if _, err := db.ExecContext(ctx, recordCaptureLossSQL, detail, detail); err != nil {
		if captureLossesUnwritable(err) {
			captureLossesWriteWarn.Do(func() {
				slog.Warn("capture_losses cannot be written on this index; recording capture losses in stream_state only, which keeps the newest loss and not each one's time window",
					"error", err, "detail", detail)
			})
			return nil
		}
		return fmt.Errorf("record the capture loss in capture_losses: %w", err)
	}
	return nil
}

// captureLossesUnwritable reports a capture_losses table that is missing or
// that this account may not write. 1146 and 1142 are taken only when they
// name capture_losses: the statement also reads stream_state and
// binlog_events, and a refusal on those is not this.
func captureLossesUnwritable(err error) bool {
	var me *drivermysql.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	switch me.Number {
	case 1044:
		return true
	case 1146, 1142:
		return strings.Contains(me.Message, "capture_losses")
	}
	return false
}
