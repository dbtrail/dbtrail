package indexer

// GapLostFromSQL is the assignment every statement that stamps a capture loss
// carries, so stream_state.gap_lost_from holds where the FIRST loss on record
// started. Events are lost from the last change capture saved, not from the
// moment the loss is noticed, so the start is the older of last_event_time and
// last_checkpoint (last_event_time is NULL before the first change).
//
// It must come BEFORE the gap_lost_at assignment and before anything that
// rewrites last_event_time or last_checkpoint in the same statement: MySQL
// evaluates assignments left to right, against values already changed. With
// no loss on record it takes the new start. With one, it keeps the older of
// the recorded start (or, for a loss stamped before this column, its
// gap_lost_at) and the new one, so a second loss, or a lost slot stamped
// again on every retry, never moves the start later. In an ON DUPLICATE KEY
// UPDATE arm the bare column names read the row as it was, before the stamp.
const GapLostFromSQL = `gap_lost_from = IF(gap_lost_at IS NULL,
		LEAST(COALESCE(last_event_time, last_checkpoint), last_checkpoint),
		LEAST(COALESCE(gap_lost_from, gap_lost_at), COALESCE(last_event_time, last_checkpoint), last_checkpoint))`
