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

// captureLossesMissingWarn keeps the "capture_losses does not exist" warning
// to once per process: a supervisor restarts capture after every failure.
var captureLossesMissingWarn sync.Once

// recordCaptureLoss writes the loss row. It runs before the stream_state
// stamp and the checkpoint advance (persistGapAutoAdvance), and its failure
// stops both: an advanced checkpoint with no record of what it skipped is the
// silent loss the record exists to prevent.
//
// The one exception is a table that does not exist (MySQL 1146): EnsureSchema
// creates it, and skips that only when the account may not CREATE, with a
// warning. Refusing there would stop capture from ever restarting after a loss
// on such an index; the stream_state stamp that follows is then the whole
// record, exactly as before the table existed, and the readers, which find no
// table either, check it. A REFUSED write (1142, 1044) is not that: the table
// is there and holds earlier losses, so a loss missing from it would vanish
// from every reader once a later loss replaces the register. It fails, like
// any other error, and says which grant is missing.
func recordCaptureLoss(ctx context.Context, db *sql.DB, detail string) error {
	if _, err := db.ExecContext(ctx, recordCaptureLossSQL, detail, detail); err != nil {
		if captureLossesMissing(err) {
			captureLossesMissingWarn.Do(func() {
				slog.Warn("capture_losses does not exist on the index; recording capture losses in stream_state only, which keeps the newest loss and not each one's time window",
					"error", err, "detail", detail)
			})
			return nil
		}
		return fmt.Errorf("record the capture loss in capture_losses"+captureLossesWriteHint+": %w", err)
	}
	return nil
}

// captureLossesMissing reports a capture_losses table that does not exist
// (MySQL 1146 naming it; the statement also reads stream_state and binlog_events,
// and a missing one of those is not this).
func captureLossesMissing(err error) bool {
	var me *drivermysql.MySQLError
	return errors.As(err, &me) && me.Number == 1146 && strings.Contains(me.Message, "capture_losses")
}

// captureLossesWriteHint is added to a refused write: the account the capture
// writes the index with needs these grants on the table, which an existing
// per-table grant list does not cover.
const captureLossesWriteHint = " (the account that writes the index needs SELECT, INSERT and UPDATE on capture_losses)"
