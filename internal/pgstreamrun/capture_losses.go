package pgstreamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
)

// recordCaptureLossSQL adds a permanent capture loss to capture_losses with
// the stretch of time its events can lie in. It is the PostgreSQL capture's
// own copy of the statement the MySQL stream writes (streamrun), kept apart so
// a change for one source family cannot change the other.
//
// lost_from is read from the stream_state row as it is BEFORE the stamp: the
// older of last_event_time and last_checkpoint, the newest time capture still
// had. No row reads as NULL, which means the loss may reach back to the start
// of the index. The same detail over the same lost_from is the same incident:
// a lost slot is detected again on every supervisor retry, and each retry
// extends lost_at on the one row instead of moving the loss forward.
const recordCaptureLossSQL = `
	INSERT INTO capture_losses (lost_from, lost_at, detected_at, detail, incident_key)
	SELECT src.f, UTC_TIMESTAMP(), UTC_TIMESTAMP(), ?,
	       SHA2(CONCAT(COALESCE(CAST(src.f AS CHAR), '-'), '|', ?), 256)
	FROM (SELECT (SELECT LEAST(COALESCE(last_event_time, last_checkpoint), last_checkpoint)
	              FROM stream_state WHERE id = 1) AS f) AS src
	ON DUPLICATE KEY UPDATE lost_at = GREATEST(lost_at, UTC_TIMESTAMP())`

// Execer is what RecordCaptureLoss writes through: a *sql.DB, or a *sql.Tx
// when the loss is recorded in the same transaction as the stamp that clears
// the checkpoint (bintrail-pg reset).
type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// RecordCaptureLoss writes the loss row. It must run before anything that
// rewrites stream_state's last_event_time or last_checkpoint, which are what
// the loss starts from.
//
// tableMissing reports a capture_losses table that does not exist (MySQL
// error 1146) on an index no migrating command has run against since it was
// added; bintrail-pg reset does not migrate. The caller still stamps the
// stream_state register, which is then the whole record, as it was before the
// table existed.
func RecordCaptureLoss(ctx context.Context, ex Execer, detail string) (tableMissing bool, err error) {
	if _, err := ex.ExecContext(ctx, recordCaptureLossSQL, detail, detail); err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1146 {
			return true, nil
		}
		return false, fmt.Errorf("record the capture loss in capture_losses: %w", err)
	}
	return false, nil
}
