package pgstreamrun

import (
	"log/slog"
	"time"

	"github.com/dbtrail/dbtrail/internal/pgcapture"
)

// slotWALWarnEvery is how often the same warning about the slot's WAL is
// written while the slot stays at that risk. A var so tests can read it.
var slotWALWarnEvery = 15 * time.Minute

// slotWALWarner writes the log's warning when the replication slot holds WAL
// at risk (#3538): the doctor's slot check (slotHealthResult), said by the
// running capture, since nobody runs the doctor while capture falls behind.
//
// It warns when wal_status leaves reserved, at once when it gets worse
// (extended, then unreserved, then lost), and again every slotWALWarnEvery
// while it stays at risk. Back at reserved it says so once, at INFO, when it
// had warned. A reading that did not find the slot changes nothing; a
// reading that failed never reaches it.
type slotWALWarner struct {
	// warnedAt is the last warning; worst is the highest risk warned about
	// since then (walRisk). Neither is cleared when the slot is back at
	// reserved, so a slot going back and forth at the limit is held to one
	// warning per window.
	warnedAt time.Time
	worst    int
	// atRisk is set by a warning and cleared by the line saying the slot is
	// back, so that line follows a warning, once.
	atRisk bool
}

// walRisk orders wal_status by how close the slot is to being lost. 0 is
// healthy: reserved, or "" for a slot that has not reserved WAL yet, as the
// doctor reads them. A status this version does not know is a risk.
func walRisk(walStatus string) int {
	switch walStatus {
	case pgcapture.WalStatusReserved, "":
		return 0
	case pgcapture.WalStatusUnreserved:
		return 2
	case pgcapture.WalStatusLost:
		return 3
	default: // extended, or unknown
		return 1
	}
}

func (w *slotWALWarner) observe(h pgcapture.SlotHealth, slot string, now time.Time, logger *slog.Logger) {
	if !h.Exists {
		return
	}
	risk := walRisk(h.WalStatus)
	attrs := []any{"slot", slot, "wal_status", h.WalStatus, "retained_wal", formatBytes(h.RetainedBytes)}
	if risk == 0 {
		if w.atRisk {
			w.atRisk = false
			logger.Info("pgstreamrun: the replication slot's WAL is back within max_wal_size", attrs...)
		}
		return
	}
	windowOver := w.warnedAt.IsZero() || now.Sub(w.warnedAt) >= slotWALWarnEvery
	if !windowOver && risk <= w.worst {
		return
	}
	if windowOver {
		w.worst = risk
	} else {
		w.worst = max(w.worst, risk)
	}
	w.warnedAt, w.atRisk = now, true

	switch h.WalStatus {
	case pgcapture.WalStatusExtended:
		if !h.SafeWalSize.Valid {
			// safe_wal_size is NULL on a slot that is not lost only when
			// max_slot_wal_keep_size is -1: nothing removes the WAL.
			logger.Warn("pgstreamrun: the replication slot holds more WAL than max_wal_size. max_slot_wal_keep_size is -1 (no limit), so the slot is not lost, but the source keeps this WAL on its disk until capture catches up, and its disk can fill", attrs...)
			return
		}
		logger.Warn("pgstreamrun: the replication slot holds more WAL than max_wal_size. If capture does not catch up before the slot reaches max_slot_wal_keep_size, PostgreSQL removes that WAL, the slot is lost, and capture cannot resume without a new full read",
			append(attrs, "left_before_limit", formatBytes(h.SafeWalSize.Int64))...)
	case pgcapture.WalStatusUnreserved:
		logger.Warn("pgstreamrun: the replication slot is past max_slot_wal_keep_size. The next checkpoint on the source can remove the WAL it holds; then the slot is lost and capture cannot resume without a new full read", attrs...)
	case pgcapture.WalStatusLost:
		logger.Warn("pgstreamrun: the replication slot is lost: PostgreSQL removed the WAL it held, so capture cannot resume from it without a new full read", attrs...)
	default:
		logger.Warn("pgstreamrun: the replication slot reports a wal_status this version does not know, so it may be at risk; check pg_replication_slots on the source", attrs...)
	}
}
