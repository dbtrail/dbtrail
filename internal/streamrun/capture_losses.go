package streamrun

import (
	"context"
	"database/sql"
	"fmt"
)

// recordCaptureLossSQL adds a permanent capture loss to capture_losses, with
// the stretch of time its events can lie in. lost_from is read from the
// stream_state row as it is BEFORE the stamp: the older of last_event_time
// and last_checkpoint, the newest time capture still had. No row reads as
// NULL (the scalar subquery), which means the loss may reach back to the
// start of the index. The same detail over the same lost_from is the same
// incident (a gap detected again after the checkpoint save failed), so it
// extends lost_at on its row instead of adding one. The PostgreSQL capture
// keeps its own copy of this statement (pgstreamrun.RecordCaptureLoss).
const recordCaptureLossSQL = `
	INSERT INTO capture_losses (lost_from, lost_at, detected_at, detail, incident_key)
	SELECT src.f, UTC_TIMESTAMP(), UTC_TIMESTAMP(), ?,
	       SHA2(CONCAT(COALESCE(CAST(src.f AS CHAR), '-'), '|', ?), 256)
	FROM (SELECT (SELECT LEAST(COALESCE(last_event_time, last_checkpoint), last_checkpoint)
	              FROM stream_state WHERE id = 1) AS f) AS src
	ON DUPLICATE KEY UPDATE lost_at = GREATEST(lost_at, UTC_TIMESTAMP())`

// recordCaptureLoss writes the loss row. It runs before the stream_state
// stamp and the checkpoint advance (persistGapAutoAdvance), and its failure
// stops both: an advanced checkpoint with no record of what it skipped is the
// silent loss the record exists to prevent.
func recordCaptureLoss(ctx context.Context, db *sql.DB, detail string) error {
	if _, err := db.ExecContext(ctx, recordCaptureLossSQL, detail, detail); err != nil {
		return fmt.Errorf("record the capture loss in capture_losses: %w", err)
	}
	return nil
}
