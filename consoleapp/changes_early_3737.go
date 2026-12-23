package consoleapp

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// An update as soon as enough changes are recorded (#3737).
//
// In fresh mode the SQL port lays each table's changes since its snapshot
// over it (its tail), and a tail holds a bounded number of keys (500,000 by
// default): a table that changes more than that between two updates stops
// showing its newest changes until the next one. The schedule starts an
// update on a clock only, so on a source that writes fast the clock is what
// decides whether the port stays fresh. The schedule loop therefore also
// looks, once a minute, at how many changes capture has indexed since the
// server's last update, and starts one right away at half of that bound.
//
// The count is the index's own (every table of the server, every change of
// a key), so it is never below the keys any one tail holds: it can start an
// update a tail did not need yet, never miss one that did. What it costs is
// bounded by what follows:
//
//   - only an update, only when the server is idle, and only where the
//     slot's own choice (console.ChooseBackupMethod) would be an update: so
//     many changes that a full read is cheaper are the slot's;
//   - no full read in its place when it fails (scheduledStart.early): the
//     snapshot stays as it was and the slot's update is next, with the slot's
//     own handling of a failure;
//   - one per published snapshot, not another try every minute;
//   - not within earlyUpdateMinGap of the snapshot's instant;
//   - only from a base this daemon recorded itself for the newest snapshot
//     (its last update's mark): after a restart, and after a full read, whose
//     snapshot has no mark, the slot's update comes first.
//
// Not looked at: a server saved as Fast (no tails), a PostgreSQL server (its
// tails have another bound and another cut), a schedule with no updates,
// and a server that sends every update to S3 (an early one would be one more
// upload; with an upload interval the grid decides, as for any update).

// earlyUpdateChanges is the number of changes indexed since a server's last
// update at which the next one starts without waiting for its slot: half of
// the keys one table's tail holds by default (console's tailDefaultMaxKeys).
// The daemon's value of backupScheduler.earlyChanges.
const earlyUpdateChanges = 250_000

// earlyUpdateMinGap is the least time between a snapshot's instant and an
// early update over it.
const earlyUpdateMinGap = time.Minute

var (
	earlyUpdateMu sync.Mutex
	// earlyUpdateOver is, by server ID, the instant of the snapshot the last
	// early update was started over.
	earlyUpdateOver = map[string]time.Time{}
)

// earlyUpdateLook is what one look at a server finds.
type earlyUpdateLook struct {
	// base and cur are the index's event counter at the last update and now.
	base, cur uint64
	// published is the instant of the snapshot the last update published;
	// over, of the one the last early update was started over.
	published, over time.Time
	now             time.Time
	// atLeast is the number of changes that calls for an update; 0 for none.
	atLeast uint64
}

// earlyUpdateDue says whether l calls for an update now.
func earlyUpdateDue(l earlyUpdateLook) bool {
	if l.atLeast == 0 || l.published.IsZero() || l.published.Equal(l.over) || l.now.Sub(l.published) < earlyUpdateMinGap {
		return false
	}
	// A counter below the base is an index rebuilt or replaced since: the
	// slot's update finds that out, with its own words for it.
	return l.cur >= l.base && l.cur-l.base >= l.atLeast
}

// changesEarly starts an update of e now when enough changes were indexed
// since its last one; reports whether it started one. Asked by tick for a
// scheduled server whose slot did not come this minute.
func (b *backupScheduler) changesEarly(ctx context.Context, e console.ServerEntry, p console.ParsedBackupSchedule, now time.Time) bool {
	if b.earlyChanges == 0 || p.Every <= 0 || e.Flavor == console.FlavorPostgres || !e.SQLFreshOn() || (e.BaselineS3 != "" && p.UploadEvery <= 0) {
		return false
	}
	b.sup.mu.Lock()
	memo, seen := b.sup.foldedMarks[e.ID]
	busy := b.sup.busyLocked(e.ID)
	b.sup.mu.Unlock()
	if !seen || busy || memo.indexDSN != e.DSN {
		return false
	}
	earlyUpdateMu.Lock()
	over := earlyUpdateOver[e.ID]
	earlyUpdateMu.Unlock()
	l := earlyUpdateLook{base: memo.mark.events, cur: memo.mark.events, published: memo.publishedAt, over: over, now: now, atLeast: b.earlyChanges}
	// What needs no read of the index is asked first: with nothing indexed
	// since the update (cur == base) the answer is the clock's alone.
	l.cur += l.atLeast
	if !earlyUpdateDue(l) {
		return false
	}
	rctx, cancel := context.WithTimeout(ctx, windowProbeTimeout)
	cur, err := readIndexMark(rctx, probeDSN(e.DSN))
	cancel()
	if err != nil {
		slog.Debug("snapshot schedule: could not count the changes indexed since the last update", "server", e.Name, "error", err)
		return false
	}
	l.cur = cur.events
	if !earlyUpdateDue(l) {
		return false
	}
	gates := b.gates()
	if err := console.CheckBackupSchedule(e, *e.BackupSchedule, gates); err != nil {
		return false
	}
	// The mark counts from the snapshot the last update published. A full
	// read since published a newer one and left the mark as it was: what the
	// count holds is then in that snapshot already.
	newest, _, err := newestSnapshotTables(ctx, e.BaselineDir)
	if err != nil || reconstruct.SnapshotDirName(newest) != reconstruct.SnapshotDirName(memo.publishedAt) {
		slog.Debug("snapshot schedule: the newest snapshot is not the one the last update made here; the changes since it are not counted",
			"server", e.Name, "newest", newest, "last_update", memo.publishedAt, "error", err)
		return false
	}
	// Recorded before the choice and the start: neither a choice that is not
	// an update nor a start that fails is tried again over this snapshot.
	earlyUpdateMu.Lock()
	earlyUpdateOver[e.ID] = memo.publishedAt
	earlyUpdateMu.Unlock()
	method, choiceWhy, err := console.ChooseBackupMethodAt(ctx, e, gates, now)
	if err != nil {
		slog.Warn("snapshot schedule: many changes were recorded since the last update, and what the next slot would run could not be decided; the update waits for the slot",
			"server", e.Name, "id", e.ID, "changes", l.cur-l.base, "error", err)
		return false
	}
	if method != console.BackupMethodRefresh {
		slog.Info("snapshot schedule: many changes were recorded since the last update, and the next slot's choice is not an update; left to the slot",
			"server", e.Name, "id", e.ID, "changes", l.cur-l.base, "method", method, "reason", choiceWhy)
		return false
	}
	why := "many changes were recorded since the last update; the copy is updated now instead of at the next slot, so the SQL port keeps showing the newest ones"
	if err := b.startRebuild(e, p, now.Format(time.RFC3339), why); err != nil {
		slog.Warn("snapshot schedule: could not start the update for the changes recorded since the last one; it waits for the slot", "server", e.Name, "error", err)
		return false
	}
	b.mu.Lock()
	st := b.started[e.ID]
	st.early = true
	b.started[e.ID] = st
	b.mu.Unlock()
	b.watch(e, now.Format(time.RFC3339), console.BackupMethodRefresh)
	slog.Info("snapshot schedule: "+why, "server", e.Name, "id", e.ID, "changes", l.cur-l.base, "at_least", l.atLeast)
	return true
}
