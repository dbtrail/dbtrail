package pgstreamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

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
// unwritable reports a capture_losses table this account cannot write
// (captureLossesUnwritable; bintrail-pg reset does not migrate, so the table
// can be missing). The caller then does what every build before the table
// did, stamps the stream_state register and goes on, and an ERROR is logged
// on every occurrence: this loss is in the register only, and a later loss
// would replace it there. The readers stay fail-closed: one that may not read
// the table reports the window as not evaluable. Any other error is returned.
func RecordCaptureLoss(ctx context.Context, ex Execer, detail string) (unwritable bool, err error) {
	if _, err := ex.ExecContext(ctx, recordCaptureLossSQL, detail, detail); err != nil {
		if captureLossesUnwritable(err) {
			slog.Error("capture_losses could not be written, so this capture loss is recorded in stream_state.gap_lost_at only, and a later loss will replace it there; "+captureLossesFix,
				"error", err, "detail", detail)
			return true, nil
		}
		return false, fmt.Errorf("record the capture loss in capture_losses: %w", err)
	}
	return false, nil
}

// captureLossesUnwritable reports a capture_losses table this account cannot
// write: missing (1146 naming it) or refused (1142 naming it, or 1044). With
// grants per table, MySQL answers 1142, not 1146, for a table that does not
// exist, so both mean the same thing here.
func captureLossesUnwritable(err error) bool {
	var me *mysql.MySQLError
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

// ResetLossDetailPrefix starts the detail bintrail-pg reset records for the
// checkpoint it discards. extendResetLoss finds that row by it.
const ResetLossDetailPrefix = "checkpoint discarded via `bintrail-pg reset`"

// extendResetLossSQL moves the end of a reset's loss row to now. The reset
// records its loss when it runs, but the new capture starts reading the
// source only when it creates its slot, at the next start: what was committed
// in between was never delivered either. It applies to the NEWEST row only,
// only to a reset's row nothing closed yet, and only while stream_state still
// has the shape the reset left (no saved position, flavor postgres,
// last_checkpoint no later than that row's end). The second argument closes
// the row (closed_at): the run that extends it once replication has started on
// the new slot does, so a later start with nothing captured in between (a
// quiet source saves no position) is not taken for the start after the reset
// and does not stretch the loss to its own time.
const extendResetLossSQL = `
	UPDATE capture_losses cl
	JOIN stream_state ss ON ss.id = 1
	SET cl.lost_at = GREATEST(cl.lost_at, UTC_TIMESTAMP()),
	    cl.closed_at = IF(?, UTC_TIMESTAMP(), cl.closed_at)
	WHERE cl.id = (SELECT m FROM (SELECT MAX(id) AS m FROM capture_losses) AS newest)
	  AND cl.closed_at IS NULL
	  AND cl.detail LIKE CONCAT(?, '%')
	  AND ss.flavor = 'postgres'
	  AND ss.binlog_position = 0
	  AND ss.last_checkpoint <= cl.lost_at + INTERVAL 1 SECOND`

// extendResetLossTimeout bounds each extension: below startupTimeout and the
// source's wal_sender_timeout (60 s by default), which a lock held on
// capture_losses would otherwise run into while the new slot's connection
// waits. A variable so a test can shorten it.
var extendResetLossTimeout = 15 * time.Second

// extendResetLoss runs extendResetLossSQL. It runs twice on a capture with no
// saved position: before the capture starts (a lower bound, closeIt false),
// and again once replication has started on the new slot (pgcapture's
// AfterStarted, closeIt true), so the row ends after the slot's consistent
// point and nothing committed in between is left out. A table this account
// cannot write has no row of this reset to extend (RecordCaptureLoss logged
// that), so it is logged and skipped. Any other error, a timeout included, is
// returned and fails the run: going on would leave changes committed since
// the reset outside every loss on record, and the supervisor starts the run
// again, which tries again.
var extendResetLoss = func(ctx context.Context, db *sql.DB, closeIt bool) error {
	ctx, cancel := context.WithTimeout(ctx, extendResetLossTimeout)
	defer cancel()
	if _, err := db.ExecContext(ctx, extendResetLossSQL, closeIt, ResetLossDetailPrefix); err != nil {
		if captureLossesUnwritable(err) {
			slog.Error("capture_losses could not be written, so a bintrail-pg reset's loss does not reach the start of this capture; "+captureLossesFix,
				"error", err)
			return nil
		}
		return fmt.Errorf("pgstreamrun: extend the reset's capture loss to the start of this capture: %w", err)
	}
	return nil
}
