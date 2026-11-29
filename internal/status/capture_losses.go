package status

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// CaptureLoss is one row of capture_losses: a stretch of time in which
// capture permanently lost events.
//
// stream_state.gap_lost_at keeps one moment, the newest detection, and every
// new loss overwrites it. That moment is when the loss was NOTICED, so the
// events it stands for happened before it, and an earlier loss vanishes from
// the record the next time one is stamped. capture_losses keeps every loss,
// each with both ends of the time its events can lie in:
//
//   - From is the newest time capture still had: the older of the
//     checkpoint's last_event_time and last_checkpoint when the loss was
//     recorded. Events lost by this incident come after it. Invalid means
//     nothing was known (no stream_state row yet), so the loss may reach back
//     to the start of the index.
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
// with capture_losses has migrated yet. Nothing has written a loss there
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
