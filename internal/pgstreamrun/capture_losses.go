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

// Querier is Execer that can also read one row: a *sql.DB or a *sql.Tx.
type Querier interface {
	Execer
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// lossStartSQL is where a loss that could not be written into capture_losses
// starts: the lost_from recordCaptureLossSQL computes, read before the stamp.
const lossStartSQL = `SELECT LEAST(COALESCE(last_event_time, last_checkpoint), last_checkpoint) FROM stream_state WHERE id = 1`

// markLossRecordIncompleteSQL widens stream_state.loss_record_incomplete_*
// to cover a loss capture_losses could not take: the oldest start (NULL, an
// unknown start, stays NULL), the newest detection. Sticky: only an operator
// clears it (docs/streaming.md). The MySQL stream keeps its own copy.
const markLossRecordIncompleteSQL = `
	UPDATE stream_state SET
		loss_record_incomplete_from  = IF(loss_record_incomplete_until IS NULL, ?, LEAST(loss_record_incomplete_from, ?)),
		loss_record_incomplete_until = GREATEST(COALESCE(loss_record_incomplete_until, UTC_TIMESTAMP()), UTC_TIMESTAMP())
	WHERE id = 1`

// LossStart reads lossStartSQL; invalid = unknown (no stream_state row). Read
// it before the stamp that rewrites the checkpoint.
func LossStart(ctx context.Context, q Querier) (sql.NullTime, error) {
	var from sql.NullTime
	err := q.QueryRowContext(ctx, lossStartSQL).Scan(&from)
	if errors.Is(err, sql.ErrNoRows) {
		return sql.NullTime{}, nil
	}
	if err != nil {
		return sql.NullTime{}, fmt.Errorf("read where the unrecorded capture loss starts: %w", err)
	}
	return from, nil
}

// MarkLossRecordIncomplete records in stream_state that a loss could not be
// written into capture_losses: every window reader then refuses a window that
// overlaps it as not evaluable. Run it after the stamp, which guarantees the
// row. Its failure is the last resort: the caller fails closed.
func MarkLossRecordIncomplete(ctx context.Context, ex Execer, from sql.NullTime) error {
	var arg any
	if from.Valid {
		arg = from.Time
	}
	if _, err := ex.ExecContext(ctx, markLossRecordIncompleteSQL, arg, arg); err != nil {
		return fmt.Errorf("record in stream_state that a capture loss could not be written to capture_losses, so this loss would be in no record a reader trusts; "+captureLossesFix+": %w", err)
	}
	return nil
}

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
// did, stamps the stream_state register, then marks the loss with
// MarkLossRecordIncomplete (start read with LossStart before the stamp), and
// goes on. An ERROR is logged on every occurrence. Any other error is
// returned.
func RecordCaptureLoss(ctx context.Context, ex Execer, detail string) (unwritable bool, err error) {
	if _, err := ex.ExecContext(ctx, recordCaptureLossSQL, detail, detail); err != nil {
		if captureLossesUnwritable(err) {
			slog.Error("capture_losses could not be written, so this capture loss is recorded in stream_state.gap_lost_at only, and windows that overlap it are refused as not evaluable until the grant is fixed; "+captureLossesFix,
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
// cannot write is logged, and the stretch is marked in stream_state instead
// (MarkLossRecordIncomplete); if that fails too, the run fails. Any other error, a timeout included, is
// returned and fails the run: going on would leave changes committed since
// the reset outside every loss on record, and the supervisor starts the run
// again, which tries again.
var extendResetLoss = func(ctx context.Context, db *sql.DB, closeIt bool) error {
	ctx, cancel := context.WithTimeout(ctx, extendResetLossTimeout)
	defer cancel()
	if _, err := db.ExecContext(ctx, extendResetLossSQL, closeIt, ResetLossDetailPrefix); err != nil {
		if captureLossesUnwritable(err) {
			slog.Error("capture_losses could not be written, so a bintrail-pg reset's loss does not reach the start of this capture, and windows that overlap it are refused as not evaluable until the grant is fixed; "+captureLossesFix,
				"error", err)
			from, ferr := LossStart(ctx, db)
			if ferr != nil {
				return ferr
			}
			return MarkLossRecordIncomplete(ctx, db, from)
		}
		return fmt.Errorf("pgstreamrun: extend the reset's capture loss to the start of this capture: %w", err)
	}
	return nil
}

// newestResetClosedSQL reports whether the newest capture loss is a
// bintrail-pg reset's that a capture has already closed.
const newestResetClosedSQL = `
	SELECT closed_at IS NOT NULL FROM capture_losses
	WHERE id = (SELECT MAX(id) FROM capture_losses) AND detail LIKE CONCAT(?, '%')`

// recreatedSlotDetail is the loss recorded when a capture with no saved
// position has to create its slot again after a reset's capture had started.
const recreatedSlotDetail = "replication slot %q was created again by a capture with no saved position, after the capture that followed a bintrail-pg reset had already started on an earlier one; changes committed before it was created were not captured and are permanently lost"

// recordRecreatedSlot runs on a first run that CREATED its slot. A reset's
// loss ends where the capture after it starts on its new slot, and that
// capture closes the row. If the slot it started on is gone and this run had
// to create another, what was committed in between is lost too, and the
// closed row does not cover it: record it as a new loss, with the register
// stamp, and the incomplete-record mark when capture_losses cannot take it.
// A capture_losses this account may not read has no closed row to see; any
// other error fails the run.
var recordRecreatedSlot = func(ctx context.Context, db *sql.DB, slot string) error {
	ctx, cancel := context.WithTimeout(ctx, extendResetLossTimeout)
	defer cancel()
	var closed bool
	err := db.QueryRowContext(ctx, newestResetClosedSQL, ResetLossDetailPrefix).Scan(&closed)
	switch {
	case errors.Is(err, sql.ErrNoRows), err == nil && !closed:
		return nil
	case err != nil && captureLossesUnwritable(err):
		return nil
	case err != nil:
		return fmt.Errorf("pgstreamrun: check whether this capture's slot was created again after a reset: %w", err)
	}
	detail := fmt.Sprintf(recreatedSlotDetail, slot)
	from, err := LossStart(ctx, db)
	if err != nil {
		return err
	}
	unwritable, err := RecordCaptureLoss(ctx, db, detail)
	if err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, `UPDATE stream_state SET gap_lost_at = UTC_TIMESTAMP(), gap_lost_detail = ?, gap_acked_at = NULL WHERE id = 1`, detail); err != nil {
		return fmt.Errorf("pgstreamrun: record the slot created again: %w", err)
	}
	if unwritable {
		return MarkLossRecordIncomplete(ctx, db, from)
	}
	return nil
}
