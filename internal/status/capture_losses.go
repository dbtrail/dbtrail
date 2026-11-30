package status

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// ErrCaptureLossesUnreadable is a capture_losses read this account was
// refused (a per-table grant that leaves the table out, or no access to the
// database). The table may hold losses the stream_state register no longer
// names, so a reader must treat it as "cannot tell", never as "no losses" and
// never as the register alone.
var ErrCaptureLossesUnreadable = errors.New("this account may not read capture_losses, where every recorded capture loss is kept")

// isCaptureLossesDenied reports a refused read of capture_losses: MySQL 1142
// naming the table (a per-table grant that leaves it out), or 1044 (no
// access to the database at all).
func isCaptureLossesDenied(err error) bool {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	return me.Number == 1044 || (me.Number == 1142 && strings.Contains(me.Message, "capture_losses"))
}

// CaptureLoss is one row of capture_losses: a stretch of time in which
// capture permanently lost events.
//
// stream_state.gap_lost_at keeps one moment, the newest detection, and every
// new loss overwrites it. That moment is when the loss was NOTICED, so the
// events it stands for happened before it, and an earlier loss vanishes from
// the record the next time one is stamped. capture_losses keeps every loss,
// each with both ends of the time its events can lie in:
//
//   - From is where the lost events can start: the oldest of the
//     checkpoint's last_event_time, its last_checkpoint and (MySQL) the
//     oldest event the index holds past the saved position, when the loss
//     was recorded. Those rows are a transaction capture had started and not
//     finished; a resume would have read it again, and after the loss it
//     cannot. Invalid means nothing was known (no stream_state row yet), so
//     the loss may reach back to the start of the index.
//   - At is the newest detection of the loss. A capture that detects the same
//     loss again (a PostgreSQL source whose slot is gone, retried by the
//     supervisor) extends At and never moves From.
type CaptureLoss struct {
	From   sql.NullTime
	At     time.Time
	Detail string
}

// Overlaps reports whether the loss can hold events from the window
// (since, until], or [since, until] when includeSince is set (verify's
// fail-safe closed window).
//
// A loss whose events lie in [From, At] overlaps the window when it starts at
// or before until and ends after since. Both edges are inclusive on the loss
// side: From is the newest time capture still had, and an event lost in the
// same second carries the same timestamp. A loss with no known From reaches
// back indefinitely, so only its At decides. A loss stored as a single moment
// (From == At, the shape of a legacy gap_lost_at) gives exactly the old
// point check: since < At <= until.
func (l CaptureLoss) Overlaps(since, until time.Time, includeSince bool) bool {
	if l.From.Valid && l.From.Time.After(until) {
		return false
	}
	if includeSince {
		return !l.At.Before(since)
	}
	return l.At.After(since)
}

// LoadCaptureLosses reads every recorded capture loss, oldest detection
// first. present is false when the table does not exist: an index no build
// with capture_losses has migrated yet. A refused read returns an error
// wrapping ErrCaptureLossesUnreadable. Nothing has written a loss there
// either (every writer runs after the migration, or ignores the missing
// table), so stream_state.gap_lost_at is then the whole record, read the way
// it was read before this table existed. That is not "unevaluable": the
// register is still there.
//
// Any other error is returned. A failed read is not evidence that nothing was
// lost.
func LoadCaptureLosses(ctx context.Context, db *sql.DB) (losses []CaptureLoss, present bool, err error) {
	rows, err := db.QueryContext(ctx,
		`SELECT lost_from, lost_at, COALESCE(detail, '') FROM capture_losses ORDER BY lost_at, id`)
	if err != nil {
		if isMissingTableErr(err) {
			return nil, false, nil
		}
		// A refused read is NOT an absent table: the rows may be there, and
		// reading the register alone would forget every loss but the newest.
		// It is its own error, so every reader can report "cannot tell".
		if isCaptureLossesDenied(err) {
			return nil, true, fmt.Errorf("%w: %v", ErrCaptureLossesUnreadable, err)
		}
		return nil, false, fmt.Errorf("read capture_losses: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var l CaptureLoss
		if err := rows.Scan(&l.From, &l.At, &l.Detail); err != nil {
			return nil, true, fmt.Errorf("read capture_losses: %w", err)
		}
		losses = append(losses, l)
	}
	if err := rows.Err(); err != nil {
		return nil, true, fmt.Errorf("read capture_losses: %w", err)
	}
	return losses, true, nil
}

// LossesInWindow is the one rule every window reader applies: the recorded
// losses that can hold events from the window, plus the stream_state register
// read as a single moment. The register is still written next to every row of
// capture_losses, and it is the only record of a loss stamped by a build that
// did not have the table, so it is consulted too. A register stamp that a row
// already covers is dropped so a finding does not name the same loss twice.
//
// ss may be nil (an empty stream_state) or lack the gap columns; the caller
// decides what that means before calling, this only reads the register when
// it is there.
func LossesInWindow(ss *StreamStateInfo, losses []CaptureLoss, since, until time.Time, includeSince bool) []CaptureLoss {
	var out []CaptureLoss
	for _, l := range losses {
		if l.Overlaps(since, until, includeSince) {
			out = append(out, l)
		}
	}
	if ss != nil && ss.GapColumnsPresent && ss.GapLostAt.Valid {
		reg := CaptureLoss{
			From:   sql.NullTime{Time: ss.GapLostAt.Time, Valid: true},
			At:     ss.GapLostAt.Time,
			Detail: ss.GapLostDetail.String,
		}
		if reg.Overlaps(since, until, includeSince) && !registerCovered(reg, out) {
			out = append(out, reg)
		}
	}
	return out
}

// registerCovered reports whether a row already found describes the register
// stamp: the same detail, and a window that contains the register's moment.
// The two are written by separate statements, so their clocks can differ by a
// second; the row's window is what carries the loss, the register adds
// nothing to it.
func registerCovered(reg CaptureLoss, rows []CaptureLoss) bool {
	for _, r := range rows {
		if r.Detail != reg.Detail {
			continue
		}
		if r.From.Valid && r.From.Time.After(reg.At) {
			continue
		}
		if r.At.Add(time.Second).Before(reg.At) {
			continue
		}
		return true
	}
	return false
}

// LoadLossRecordIncomplete reads stream_state's record that capture lost
// events it could not write into capture_losses (an account without the
// grant): the stretch loss_record_incomplete_from .. _until, as a
// CaptureLoss (From invalid = unknown start). set is false when nothing was
// ever left out, when the columns do not exist yet (an index no build with
// them migrated, where nothing could have set them), or when there is no
// stream_state row. Any other error is returned: a failed read is not
// evidence that every loss was recorded.
//
// A reader refuses a window that overlaps the stretch as NOT EVALUABLE: a
// loss in it may be recorded nowhere, the register having been replaced by a
// later one. The stretch ends at the newest such detection, so a window that
// starts after it, once the grant is fixed, is not affected.
func LoadLossRecordIncomplete(ctx context.Context, db *sql.DB) (gap CaptureLoss, set bool, err error) {
	var from, until sql.NullTime
	err = db.QueryRowContext(ctx,
		`SELECT loss_record_incomplete_from, loss_record_incomplete_until FROM stream_state WHERE id = 1`).Scan(&from, &until)
	switch {
	case errors.Is(err, sql.ErrNoRows), isUnknownColumnErr(err), isMissingTableErr(err):
		return CaptureLoss{}, false, nil
	case err != nil:
		return CaptureLoss{}, false, fmt.Errorf("read stream_state.loss_record_incomplete_*: %w", err)
	case !until.Valid:
		return CaptureLoss{}, false, nil
	}
	return CaptureLoss{From: from, At: until.Time}, true, nil
}

// IncompleteLossRecordWhy is the finding for a window that overlaps the
// stretch LoadLossRecordIncomplete reports, for every surface.
func IncompleteLossRecordWhy(g CaptureLoss) string {
	at := g.At.UTC().Format(time.RFC3339)
	span := "at some point before " + at
	if g.From.Valid {
		span = "between " + g.From.Time.UTC().Format(time.RFC3339) + " and " + at
	}
	return "capture lost events " + span + " that it could not record in capture_losses (the account that writes the index may not write that table), " +
		"so a loss inside the window cannot be ruled out (grant SELECT, INSERT and UPDATE on capture_losses to that account; windows after " + at + " are not affected)"
}
