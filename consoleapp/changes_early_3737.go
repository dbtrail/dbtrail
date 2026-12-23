package consoleapp

import (
	"context"
	"errors"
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
// A PostgreSQL server's tails hold 2,000,000 keys at the least where the
// router knows its memory, so its updates start at half of that.
//
// The count is the index's own (every table of the server, every change of
// a key), so it is never below the keys any one tail holds: it can start an
// update a tail did not need yet, never miss one that did. What it costs is
// bounded by what follows:
//
//   - an early update (startEarlyRebuild), as for a change of a table's
//     columns (#3533, #3750): tables created since are left to the slot,
//     and nothing reads the source between slots; only when the server is
//     idle, and only where the
//     slot's own choice (console.ChooseBackupMethod) would be an update: so
//     many changes that a full read is cheaper are the slot's;
//   - no full read in its place when it fails (scheduledStart.early): the
//     snapshot stays as it was and the slot's update is next, with the slot's
//     own handling of a failure. One that a slot found running is handled
//     as that slot's update would be;
//   - one per published snapshot, not another try every minute;
//   - not within earlyUpdateMinGap of the end of the server's last update,
//     so a source that writes faster than updates can follow gets them no
//     closer together than the shortest schedule would, and the server
//     stays free for a restore or an export in between;
//   - not while the schedule's last job has ended and its watcher has not
//     looked at it, which may owe that job a full read;
//   - not for a server pointed at another index since its last update, nor
//     while the schedule is refused (console.CheckBackupSchedule);
//   - only from a base this daemon recorded itself for the newest snapshot
//     (its last update's mark): after a restart, and after a full read, whose
//     snapshot has no mark, the slot's update comes first.
//
// Not looked at: a server saved as Fast (no tails), a schedule with no
// updates, and a server that sends every update to S3 (an early one would be one more
// upload; with an upload interval the grid decides, as for any update).

// earlyUpdateChanges is the number of changes indexed since a server's last
// update at which the next one starts without waiting for its slot: half of
// the keys one table's tail holds by default (console's tailDefaultMaxKeys).
// The daemon's value of backupScheduler.earlyChanges.
const earlyUpdateChanges = 250_000

// earlyUpdateChangesPG is earlyUpdateChanges for a PostgreSQL server: half
// of the least keys one of its tables' tails holds under a memory bound
// (console's pgTailDefaultMaxKeys). The daemon's value of
// backupScheduler.earlyChangesPG. Two routers freeze a tail before this
// many changes, and the slot's update is then what unfreezes it, as before:
// one with no memory bound (its memory unknown, or BINTRAIL_SQL_TAIL_MAX_BYTES
// off), which holds PostgreSQL tails to the common 500,000 keys, and one on
// a small machine (about 4 GiB or less), where the memory bound of all the
// tails together comes first. watch does not know the router's memory: in
// the compose stack it is another process.
//
// On PostgreSQL the count can be one transaction short of what a tail
// holds: an update leaves out the newest transaction while capture has not
// saved its position, and its rows were counted in the mark already.
const earlyUpdateChangesPG = 1_000_000

// earlyUpdateMinGap is the least time between the end of a server's last
// update and an early one: the shortest interval a schedule may have.
const earlyUpdateMinGap = console.BackupScheduleMinEvery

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
	// ended is when the server's last update ended; zero when unknown.
	ended time.Time
	now   time.Time
	// atLeast is the number of changes that calls for an update; 0 for none.
	atLeast uint64
}

// earlyUpdateDue says whether l calls for an update now.
func earlyUpdateDue(l earlyUpdateLook) bool {
	if l.atLeast == 0 || l.published.IsZero() || l.published.Equal(l.over) ||
		l.ended.IsZero() || l.now.Sub(l.ended) < earlyUpdateMinGap {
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
	atLeast := b.earlyChanges
	if e.Flavor == console.FlavorPostgres {
		atLeast = b.earlyChangesPG
	}
	if atLeast == 0 || p.Every <= 0 || !e.SQLFreshOn() || (e.BaselineS3 != "" && p.UploadEvery <= 0) {
		return false
	}
	b.sup.mu.Lock()
	memo, seen := b.sup.foldedMarks[e.ID]
	busy := b.sup.busyLocked(e.ID)
	var ended time.Time
	var updateSince, fullSince string
	if st := b.sup.refreshes[e.ID]; st != nil {
		ended, _ = time.Parse(time.RFC3339, st.FinishedAt)
		updateSince = st.Since
	}
	if st := b.sup.jobs[e.ID]; st != nil {
		fullSince = st.Since
	}
	b.sup.mu.Unlock()
	if !seen || busy || memo.indexDSN != e.DSN {
		return false
	}
	// The schedule's last job ended and its watcher has not looked yet (it
	// looks once a second): a failed one may be owed a full read, and a
	// start here would take the watcher off it. Only while the server still
	// shows that job: one whose cycle was skipped (nothing indexed at its
	// slot) or whose place another job took is never looked at as ended,
	// and is owed nothing.
	b.mu.Lock()
	last, started := b.started[e.ID]
	b.mu.Unlock()
	if started && last.last == nil && last.since != "" && (last.since == updateSince || last.since == fullSince) {
		return false
	}
	earlyUpdateMu.Lock()
	over := earlyUpdateOver[e.ID]
	earlyUpdateMu.Unlock()
	l := earlyUpdateLook{base: memo.mark.events, cur: memo.mark.events, published: memo.publishedAt, over: over, ended: ended, now: now, atLeast: atLeast}
	// What needs no read of the index is asked first: with nothing indexed
	// since the update (cur == base) the answer is the clock's alone.
	l.cur += l.atLeast
	if !earlyUpdateDue(l) {
		return false
	}
	gates := b.gates()
	if err := console.CheckBackupSchedule(e, *e.BackupSchedule, gates); err != nil {
		// The slot says why, where the page shows it.
		return false
	}
	// The mark counts from the snapshot the last update published. A full
	// read since published a newer one and left the mark as it was: what the
	// count holds is then in that snapshot already. Before the index is
	// read: after a full read this is the answer every minute until the slot.
	newest, _, err := newestSnapshotTables(ctx, e.BaselineDir)
	if err != nil {
		slog.Debug("snapshot schedule: the snapshots of this server could not be listed; the changes since the last update are not counted", "server", e.Name, "error", err)
		return false
	}
	if reconstruct.SnapshotDirName(newest) != reconstruct.SnapshotDirName(memo.publishedAt) {
		slog.Debug("snapshot schedule: the newest snapshot is not the one the last update made here; the changes since it are not counted",
			"server", e.Name, "newest", newest, "last_update", memo.publishedAt)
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
	stamp := now.Format(time.RFC3339)
	if err := b.startEarlyRebuild(e, p, stamp, why); err != nil {
		if errors.Is(err, console.ErrBaselineRunning) {
			// Another job took the server since the look: asked again
			// once it is free.
			earlyUpdateMu.Lock()
			earlyUpdateOver[e.ID] = over
			earlyUpdateMu.Unlock()
			return false
		}
		slog.Warn("snapshot schedule: could not start the update for the changes recorded since the last one; it waits for the slot", "server", e.Name, "error", err)
		return false
	}
	b.watch(e, stamp, console.BackupMethodRefresh)
	slog.Info("snapshot schedule: "+why, "server", e.Name, "id", e.ID, "changes", l.cur-l.base, "at_least", l.atLeast)
	return true
}
