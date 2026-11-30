package pgstreamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/go-sql-driver/mysql"
)

// recordCaptureLossSQL adds a permanent capture loss to capture_losses with
// the stretch of time its events can lie in. It is the PostgreSQL capture's
// own copy of the statement the MySQL stream writes (streamrun), kept apart so
// a change for one source family cannot change the other.
//
// lost_from is read from the stream_state row as it is BEFORE the stamp: the
// older of last_event_time and last_checkpoint (the second covers a source
// clock running ahead of the index's). A PostgreSQL position is saved only
// after a transaction ends, so last_event_time is the commit of a transaction
// the index holds whole. No row reads as NULL, which means the loss may reach back to the start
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
// 1146, an index no migrating command has run against since it was added;
// bintrail-pg reset does not migrate). The caller still stamps the
// stream_state register, which is then the whole record, as it was before the
// table existed, and the readers, which find no table either, check it. Said
// once per process. A refused write (1142, 1044) is an error like any other:
// the table is there and holds earlier losses, and a loss missing from it
// would vanish once a later loss replaces the register.
func RecordCaptureLoss(ctx context.Context, ex Execer, detail string) (tableMissing bool, err error) {
	if _, err := ex.ExecContext(ctx, recordCaptureLossSQL, detail, detail); err != nil {
		if captureLossesMissing(err) {
			captureLossesMissingWarn.Do(func() {
				slog.Warn("capture_losses does not exist on the index; recording capture losses in stream_state only, which keeps the newest loss and not each one's time window",
					"error", err, "detail", detail)
			})
			return true, nil
		}
		return false, fmt.Errorf("record the capture loss in capture_losses"+captureLossesWriteHint+": %w", err)
	}
	return false, nil
}

// captureLossesMissingWarn keeps the warning above to once per process: the
// supervisor restarts a capture whose slot is lost again and again.
var captureLossesMissingWarn sync.Once

// captureLossesMissing reports a capture_losses table that does not exist
// (MySQL 1146 naming it; the statement also reads stream_state,
// and a missing one of those is not this).
func captureLossesMissing(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1146 && strings.Contains(me.Message, "capture_losses")
}

// captureLossesWriteHint is added to a refused write: the account the capture
// writes the index with needs these grants on the table, which an existing
// per-table grant list does not cover.
const captureLossesWriteHint = " (the account that writes the index needs SELECT, INSERT and UPDATE on capture_losses)"

// ResetLossDetailPrefix starts the detail bintrail-pg reset records for the
// checkpoint it discards. extendResetLoss finds that row by it.
const ResetLossDetailPrefix = "checkpoint discarded via `bintrail-pg reset`"

// extendResetLossSQL moves the end of a reset's loss row to now. The reset
// records its loss when it runs, but the new capture starts reading the
// source only when it creates its slot, at the next start: what was committed
// in between was never delivered either. It applies to the NEWEST row only,
// and only while stream_state still has the shape the reset left (no saved
// position, flavor postgres, last_checkpoint no later than that row's end):
// after a first checkpoint the position is saved, and a start then is a
// resume, not the one that follows the reset.
const extendResetLossSQL = `
	UPDATE capture_losses cl
	JOIN stream_state ss ON ss.id = 1
	SET cl.lost_at = GREATEST(cl.lost_at, UTC_TIMESTAMP())
	WHERE cl.id = (SELECT m FROM (SELECT MAX(id) AS m FROM capture_losses) AS newest)
	  AND cl.detail LIKE CONCAT(?, '%')
	  AND ss.flavor = 'postgres'
	  AND ss.binlog_position = 0
	  AND ss.last_checkpoint <= cl.lost_at + INTERVAL 1 SECOND`

// extendResetLoss runs extendResetLossSQL. It runs twice on a capture with no
// saved position: before the capture starts (a lower bound), and again once
// replication has started on the new slot (pgcapture's AfterStarted), so the
// row ends after the slot's consistent point and nothing committed in between
// is left out. A table that does not exist has nothing to extend. Any other
// error is returned and fails the run: going on would leave changes committed
// since the reset outside every loss on record, and the supervisor starts the
// run again, which tries again.
var extendResetLoss = func(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, extendResetLossSQL, ResetLossDetailPrefix); err != nil && !captureLossesMissing(err) {
		return fmt.Errorf("pgstreamrun: extend the reset's capture loss to the start of this capture"+captureLossesWriteHint+": %w", err)
	}
	return nil
}
