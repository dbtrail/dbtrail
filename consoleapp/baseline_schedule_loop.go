package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/go-sql-driver/mysql"
)

// Per-server backup schedule (#1442). The loop ticks once a minute, reads the
// registry every tick (a schedule saved from the page applies without a
// restart, the way a rotation override does), and starts a job when a
// server's schedule crosses a slot boundary. It is EDGE-triggered on the slot
// grid:
//
//   - a slot that passed while the daemon was down never fires: cron
//     semantics, and the only ones that keep a restart from turning into a
//     surprise full dump of production at 09:00 on a Monday;
//   - a schedule is observed from the moment it is SAVED (the API tells the
//     loop) or from boot (the loop seeds every schedule it finds), keyed by
//     the schedule's identity, so an add and an edit are both silent for
//     the slot already in progress and fire at the next one. That next one
//     is exactly the next_run the page showed when the operator saved, even
//     when it falls inside the minute before the first tick.
//
// Isolation matches the refresh and rotation loops: one loop goroutine with
// a recover around each tick and around each server's fire, one watcher
// goroutine per started job (it follows the job to its end and, for a failed
// update, takes the full backup that stands in for it, minutes after the
// slot), and none of it touches the stream. A schedule that stopped is a
// degradation; a daemon that stopped capturing is an outage.

// backupScheduleTick is how often the loop looks at the clock. A slot fires
// within this much of its instant.
const backupScheduleTick = time.Minute

// backupScheduler is the loop's state and the console's view of it.
type backupScheduler struct {
	sup *baselineSupervisor
	reg *console.Registry
	// windows caches each server's last measured window (#1721) for
	// windowCacheFor, so the Snapshots page, which asks on every load, does
	// not open the index once per server per load.
	windows map[string]windowSample
	// window is the probe both the loop's and the API's gates carry:
	// measureWindow in the daemon; nil in the scheduler tests whose fixture
	// snapshot is dated weeks before their slots (with nothing indexed
	// since it and no source to ask, a measured zero would make their updates
	// full backups), set back by the tests OF the cut-over.
	window console.BackupWindowProbe
	// fullBackups: the daemon's baseline-creation opt-in. Without it a slot
	// whose chosen producer is a full backup is skipped and recorded as
	// such; an update from the recorded changes does not need it.
	fullBackups bool
	// carryDefault is the daemon's --baseline-carry-forward-unchanged, the
	// fallback when the console has not saved an override; a scheduled
	// rebuild honours the same setting the refresh loop and a restore do.
	carryDefault bool
	// earlyChanges is the number of changes indexed since a server's last
	// update at which the next one starts without waiting for its slot
	// (#3737, changesEarly): earlyUpdateChanges in the daemon; 0, never, in
	// the scheduler tests, whose slots are what they are about.
	earlyChanges uint64
	// earlyChangesPG is earlyChanges for a PostgreSQL server:
	// earlyUpdateChangesPG in the daemon.
	earlyChangesPG uint64

	mu sync.Mutex
	// seen is the latest slot observed per server, together with the
	// identity of the schedule it was observed under. A different identity
	// is a first observation: that is what makes an edit silent.
	seen map[string]seenSlot
	// seenFull is seen for the full-copy timetable (#1564): its own grid, so
	// its own observation, under the same identity rule. Kept apart from seen
	// rather than under a suffixed key, which the cleanup loops (live ids
	// only) would delete on every tick.
	seenFull map[string]seenSlot
	// started is the last job this schedule started per server: which
	// supervisor slot to look at, the exact stamp the supervisor gave it (so
	// a later manual job in the same slot is not mistaken for ours unless
	// it started in the same second, the stamp's resolution), and,
	// once observed, its terminal status, kept so a later manual job taking
	// the slot does not erase the schedule's last outcome from the page.
	started map[string]scheduledStart
	// skipped is the last slot this schedule could not start per server.
	// The history has the durable copy; this one is what the page gets when
	// the history is unavailable.
	skipped map[string]scheduledSkip
	// busySkipped: per server, when a slot of its ordinary timetable was
	// last skipped because another snapshot job was running. Only that
	// skip: slotSkippedSince reads it as "a slot an early update displaced".
	busySkipped map[string]time.Time
	// fullMissed is the last slot per server of the full-backup timetable
	// that did not start (#1564), for the page when the history is
	// unavailable; dropped when a full backup of the timetable starts.
	fullMissed map[string]scheduledSkip
	// fullOwed holds, per server, the identity of the schedule whose
	// full-backup slot found another job holding the server (#1564): the
	// next scheduled run takes the full backup instead of waiting a whole
	// FullEvery for the next slot. A collision is usually the previous run
	// still going, or the daemon-wide refresh loop, and on a weekly
	// timetable "skip it" meant a week with no independent read. Dropped
	// when a full backup of the timetable starts, when it cannot start at
	// all (a refusal is not retried every run), on any save of the schedule,
	// and with the schedule.
	fullOwed map[string]string
	// fallback is the last slot per server where the update from the
	// recorded changes failed and a full backup was STARTED instead, for
	// the page. Written only once the full backup's trigger returned nil:
	// a collision there records a skip, and the page must not say a full
	// backup was taken next to a line saying nothing ran.
	fallback map[string]scheduledFallback
	// emergency: per server, when this process last started an emergency
	// full read (a fallback for a refused or crashed update), for
	// emergencyCap. The
	// run history is the durable copy; this covers a read still running,
	// which has no record yet, and a daemon without a history.
	emergency map[string]time.Time
	// newTablesStarts: per server, when this process started full reads for
	// new tables, for newTablesHeld; the run history keeps the durable copy.
	newTablesStarts map[string][]time.Time

	// newTablesTried: per server, the tables an update left out that a full
	// read was started for, and when (#1993, includeNewTables). Memory only:
	// a restart forgets it; newTablesHeld, counted from the run history,
	// still bounds the reads.
	newTablesTried map[string]newTablesTry
	// newTablesPending: per server, the full read PlanNewTables promised and
	// the watcher has not started yet.
	newTablesPending map[string]newTablesTry
	// rereadTried: per server, the refused tables (rereadKey) read again
	// alone since the last ordinary update that went through (#2640). The
	// read's own bound: a table refused again after its read takes the full
	// read. Memory only: a restart allows one more read of each.
	rereadTried map[string]map[string]bool
	// fullWait: per server, the last full read the loop chose on its own
	// and the schedule's window held back (#3441), for the page and
	// `snapshot status` (console.BackupScheduleState.FullReadWait). Under
	// mu like every other map here. Set where a hold happens (fire,
	// fallBack, the new-tables planner and includeNewTables); deleted when a
	// full read starts (recordStart), when an update goes through
	// (watchScheduled), with the schedule (tick, Forget). Memory only: a
	// slot that comes after a restart decides again.
	fullWait map[string]console.FullReadWait
	// warned holds the servers whose unreadable schedule was already reported,
	// so the log says it once rather than every minute.
	warned map[string]bool
	// watchers counts the watchScheduled goroutines alive. Shutdown does not
	// wait on them (they leave within a poll of the cancel); tests do, so an
	// assertion about what the watcher did NOT start is made after it is
	// gone rather than racing its last poll.
	watchers sync.WaitGroup
}

type seenSlot struct {
	identity string
	slot     time.Time
}

type scheduledStart struct {
	method string
	// at is the loop's own stamp (RFC3339 UTC), reported as LastStartedAt.
	at string
	// since is the supervisor's Since for the job, read back right after
	// the trigger. Attribution compares on it exactly.
	since string
	// why is the reason a full backup was chosen (#1604); "" for an update.
	why string
	// updateWhy is why an update ran where the slot would have been
	// skipped (#2674, console.BackupScheduleState.LastUpdateWhy).
	updateWhy string
	// last is the job's status once it was observed in a terminal state,
	// nil until then.
	last *console.BaselineStatus
	// fallback: this is the full backup that stood in for a failed update.
	// Its success says nothing about the update path, so it does not end
	// the fallback alarm; any other scheduled job that succeeds does.
	fallback bool
	// standsInForFull: this is the update that stood in for a full read the
	// cut-over chose and that failed (#2586). Kept apart from fallback,
	// whose alarm and page lines are about the opposite direction. When it
	// fails too, no full read is started in its place: that is the read
	// that just failed.
	standsInForFull bool
	// fullCopy: this is a full copy the full-copy timetable asked for
	// (#1564). Same reason as fallback: a full backup that went through
	// proves nothing about updates, so it does not end their alarm either,
	// unless noUpdates.
	fullCopy bool
	// noUpdates: the schedule makes no updates at all (every run is a full
	// backup, FullEvery == Every), so an alarm about refused updates is
	// about a path this schedule no longer takes, and a full backup that
	// went through does end it; otherwise nothing ever would.
	noUpdates bool
	// rereadFor: this is the update that reads some tables again (#2640),
	// started for the update whose failed status it holds. When it fails,
	// that update's full read is taken, with that update's refusal.
	rereadFor *console.BaselineStatus
	// rereadTables are the tables it reads again, for the log.
	rereadTables []string
	// early: an update a look started between slots, for a change of a
	// table's columns (#3533, #3750) or for the changes recorded since the
	// last update (#3737). When it fails nothing stands in for
	// it, neither a read of some tables nor a full read: those read the
	// source, which is what starting early must never do. The table waits
	// for the slot, where the ordinary rules apply.
	early bool
}

type scheduledSkip struct {
	at     string
	reason string
}

type scheduledFallback struct {
	at     string
	reason string
	// What the failed update reported (#1653): its table count, how many
	// refused, and which. Copied here because the status slot they were
	// read from is overwritten by the next update.
	tables, refused int
	refusedTables   []console.RefusedTable
	refusedOmitted  int
	// fullReadOK: the full read this fallback started went through (#2006),
	// so the update after it starts from a snapshot the database was just
	// read into. Only then does a refusal of the same tables prove that a
	// full read does not fix it.
	fullReadOK bool
	// stoppedAt: when the loop stopped taking full reads for this refusal
	// because one did not fix it (#2006); "" while it still falls back.
	stoppedAt string
}

func newBackupScheduler(sup *baselineSupervisor, reg *console.Registry, fullBackups, carryDefault bool) *backupScheduler {
	b := &backupScheduler{
		sup: sup, reg: reg, fullBackups: fullBackups, carryDefault: carryDefault,
		seen:             make(map[string]seenSlot),
		seenFull:         make(map[string]seenSlot),
		started:          make(map[string]scheduledStart),
		skipped:          make(map[string]scheduledSkip),
		fullMissed:       make(map[string]scheduledSkip),
		fullOwed:         make(map[string]string),
		fallback:         make(map[string]scheduledFallback),
		emergency:        make(map[string]time.Time),
		newTablesStarts:  make(map[string][]time.Time),
		newTablesTried:   make(map[string]newTablesTry),
		newTablesPending: make(map[string]newTablesTry),
		rereadTried:      make(map[string]map[string]bool),
		busySkipped:      make(map[string]time.Time),
		fullWait:         make(map[string]console.FullReadWait),
		warned:           make(map[string]bool),
	}
	b.window = b.measureWindow
	b.earlyChanges, b.earlyChangesPG = earlyUpdateChanges, earlyUpdateChangesPG
	return b
}

// newBackupScheduleReporter is the watch daemon's wiring in one place: nil
// supervisor (no baseline feature on this daemon) means no loop, and the
// interface it returns is then a true nil rather than a typed nil, which the
// console would otherwise take for a running loop and dereference. The
// second value is the same object for startBackupScheduleLoop.
func newBackupScheduleReporter(sup *baselineSupervisor, reg *console.Registry, fullBackups, carryDefault bool) (console.BackupScheduleReporter, *backupScheduler) {
	if sup == nil {
		return nil, nil
	}
	s := newBackupScheduler(sup, reg, fullBackups, carryDefault)
	return s, s
}

// FullBackups implements console.BackupScheduleReporter: the opt-in, and the
// refusal a MySQL dump would hit right now (a lock-mode misconfiguration no
// saved setting has fixed) when there is one.
func (b *backupScheduler) FullBackups() (bool, error) {
	// The lock mode the next dump would really use (lockModeNow), not the
	// refusal this process started with: a bad lock mode fixed from the
	// Snapshots page lets dumps through again at once, and the
	// schedule's card, next-run prediction and gates must say so too rather
	// than wait for a restart.
	_, _, err := b.sup.lockModeNow()
	return b.fullBackups, err
}

// WindowProbe measures what an update would fold for one server (#1721).
func (b *backupScheduler) WindowProbe() console.BackupWindowProbe {
	return b.window
}

// windowProbeTimeout bounds the one index read the probe makes: it runs on
// every schedule decision AND every load of the Snapshots page, so an index
// that does not answer must cost a bounded wait and an "unknown", never a
// hung page.
const windowProbeTimeout = 3 * time.Second

// windowCacheFor is how long a measured window is reused before the index
// is read again: the loop ticks once a minute, and a page reloaded five
// times in that minute should cost one index read, not five.
const windowCacheFor = time.Minute

type windowSample struct {
	anchor time.Time
	at     time.Time
	w      console.BackupWindow
}

// measureWindow answers ChooseBackupMethod's question for e: how far the
// index has moved since the previous snapshot, how fast recent updates
// folded, and how long the last full backup took. Each part is unknown on
// its own terms, and the rule (console.CutoverToFull) says what it can
// decide with what it has:
//
//   - the events since the anchor need a base mark for THAT snapshot and
//     one read of the current mark: the base is this daemon's memo of its
//     fold of the snapshot (foldedMarks, in memory), or the mark the run
//     history recorded for the run that published it (see windowBase); no
//     base, a mark that went backwards (an index rebuilt) or an index that
//     did not answer all leave it unknown;
//   - the update model, what the history proves an update can do, the
//     last full backup's duration and whether an update was measured
//     after it come from the run history, and are unknown without one. The
//     history also keeps the mark each update and each full backup read,
//     so the count falls back to the record of the run that published the
//     anchor: after a restart, and after a full backup (#1737), which the
//     model then abstains on until an update is measured again.
func (b *backupScheduler) measureWindow(ctx context.Context, e console.ServerEntry, anchor time.Time) console.BackupWindow {
	b.mu.Lock()
	// Not across the cut-over age (#1791): a window cached just before the
	// anchor passed it carries no capture verdict, and reused past it would
	// take a full backup the source could have ruled out.
	if c, ok := b.windows[e.ID]; ok && c.anchor.Equal(anchor) && time.Since(c.at) < windowCacheFor &&
		!(c.w.Events == 0 && c.w.Capture == "" && c.w.CaptureDetail == "" && pastCutover(e, c.w, time.Now())) {
		b.mu.Unlock()
		return c.w
	}
	b.mu.Unlock()
	w := console.BackupWindow{Anchor: anchor, Events: -1}
	base, known, countUnknown := b.windowBase(e, anchor)
	if b.sup.history != nil {
		w.FoldFixed, w.FoldRate = b.sup.history.UpdateModel(e.ID)
		w.LastFull = b.sup.history.LastFullBackup(e.ID)
		if w.LastFull > 0 {
			w.Proven = b.sup.history.ProvenUpdate(e.ID, w.LastFull)
		}
		w.UnmeasuredSinceFull = !b.sup.history.MeasuredSinceFull(e.ID)
		if !anchor.IsZero() {
			w.AnchorFullFinished = b.sup.history.FullBackupFinished(e.ID, anchor.UTC().Format(time.RFC3339))
		}
	}
	if known {
		ctx, cancel := context.WithTimeout(ctx, windowProbeTimeout)
		defer cancel()
		cur, markErr := readIndexMark(ctx, probeDSN(e.DSN))
		b.reportWindowBlind(e, markErr)
		switch {
		case markErr != nil:
			// Said by reportWindowBlind.
		case cur.events < base:
			countUnknown = countUnknownWentBackwards
		default:
			w.Events = int64(cur.events - base)
		}
	}
	// No record names how far the index had been written for this snapshot
	// (a `bintrail baseline` run from a shell, another process, a lost
	// history): its own binary log coordinates can still say that capture
	// recorded nothing since it (#2674). Asked only where the zero changes
	// the decision, past the cut-over age.
	// against is the snapshot's GTID set when the zero came from it: the
	// source is then asked against what the snapshot holds (#2720 review).
	var against string
	if countUnknown == countUnknownNoBase && pastCutover(e, w, time.Now()) {
		if nothing, held := b.nothingCapturedSinceAnchor(ctx, e, anchor); nothing {
			w.Events, countUnknown, against = 0, "", held
		}
	}
	b.reportCountUnknown(e, anchor, countUnknown)
	if w.Events == 0 && pastCutover(e, w, time.Now()) {
		var sourceRead time.Time
		if b.sup.history != nil {
			sourceRead = b.sup.history.LastSourceRead(e.ID, anchor)
		}
		w.Capture, w.CaptureDetail = b.captureVerdict(ctx, e, anchor, sourceRead, against)
		if w.Capture == console.CaptureUnaskable {
			// The source cannot be asked, so the slot may be skipped
			// (#2659): only while the snapshot loses nothing by waiting.
			w.CanWait, w.CannotWaitWhy = b.sup.quietSnapshotCanWait(ctx, e, anchor, time.Now().UTC(), scheduleEvery(e))
		}
	}
	if ctx.Err() != nil {
		// The caller went away mid-probe (a page request aborted): what was
		// read is its timeout, not an answer, and cached it would decide the
		// loop's next slot for a minute.
		return w
	}
	b.mu.Lock()
	if b.windows == nil {
		b.windows = map[string]windowSample{}
	}
	b.windows[e.ID] = windowSample{anchor: anchor, at: time.Now(), w: w}
	b.mu.Unlock()
	return w
}

// pastCutover reports whether w's anchor is older than e's cut-over age
// (console.BackupCutoverAge), counted the way console.CutoverToFull counts
// it. With nothing indexed since the anchor that is the only case in which
// the capture verdict can change a decision, and so the only one in which
// the source is asked. A schedule that does not parse counts as no interval
// (the two-hour floor), which asks earlier, never later.
func pastCutover(e console.ServerEntry, w console.BackupWindow, now time.Time) bool {
	if w.Anchor.IsZero() {
		return false
	}
	since := w.Anchor
	if w.AnchorFullFinished.After(since) {
		since = w.AnchorFullFinished
	}
	return now.Sub(since) > console.BackupCutoverAge(scheduleEvery(e))
}

// scheduleEvery is the interval of e's schedule, zero without one or when
// it does not parse.
func scheduleEvery(e console.ServerEntry) time.Duration {
	if e.BackupSchedule != nil {
		if p, err := e.BackupSchedule.Parse(); err == nil {
			return p.Every
		}
	}
	return 0
}

// quietSnapshotCanWait reports whether the snapshot at anchor loses nothing
// by not being replaced now (#2659, console.BackupWindow.CanWait), and
// what stops it otherwise. It asks what the daemon-wide gate asks before it
// skips a quiet cycle (refreshCanSkip, #1689), with the same three reads:
//
//   - the snapshot's readers start safely inside the hours the index still
//     keeps (snapshotStillCovered over coverageRuleFor, the line the gate
//     and the fold share). Past that line the update has to run now: it is
//     the fold that re-anchors the snapshot, and once rotation drops those
//     hours the update is refused for them;
//   - no table was created since it (a CREATE TABLE moves no event mark,
//     #1993);
//   - no capture loss is on record since it, which moves no mark either:
//     the update then runs to be refused with that reason, and the schedule
//     answers the refusal.
//
// Anything that could not be read is "cannot wait": the update runs, which
// is what happened before the skip existed. The reads share one budget
// (windowProbeTimeout: this runs on page loads too), and each opens its own
// connection, so a healthy index that is slow can run out of it; the reason
// then says the index did not answer in time, not that something could not
// be read, which would point at a fault that is not there. Where the readers start is the
// daemon's memo of its fold of this snapshot, or read from the snapshot's
// files when the memo names another one or there is none (after a restart,
// or when a full backup published it).
func (s *baselineSupervisor) quietSnapshotCanWait(ctx context.Context, e console.ServerEntry, anchor, now time.Time, interval time.Duration) (ok bool, whyNot string) {
	ctx, cancel := context.WithTimeout(ctx, windowProbeTimeout)
	defer cancel()
	dsn := probeDSN(e.DSN)
	// unread words a read that gave no answer: out of time, or failed.
	unread := func(what string) string {
		if ctx.Err() != nil {
			return "the index did not answer within " + windowProbeTimeout.String() + ", so " + what + " is not known"
		}
		return what + " could not be read"
	}
	readsFrom, known := s.snapshotReadersStart(ctx, e, anchor)
	if !known {
		return false, unread("where the readers of the previous snapshot start")
	}
	rule := s.coverageRuleFor(ctx, refreshRequest{ServerID: e.ID, ServerName: e.Name, IndexDSN: dsn}, interval)
	switch covered, err := snapshotStillCovered(ctx, dsn, readsFrom, now, rule); {
	case err != nil:
		return false, unread("how far back the index still keeps changes")
	case !covered:
		return false, "the previous snapshot is close to the oldest change the index still keeps, and could not be updated once rotation drops those hours"
	}
	switch created, err := tablesCreatedSince(ctx, dsn, anchor); {
	case err != nil:
		return false, unread("whether a table was created since the previous snapshot")
	case created:
		return false, "a table was created since the previous snapshot"
	}
	switch lost, err := lossOnRecordSince(ctx, dsn, anchor); {
	case err != nil:
		return false, unread("whether capture lost changes since the previous snapshot")
	case lost:
		return false, "capture lost changes since the previous snapshot"
	}
	return true, ""
}

// snapshotReadersStart is where the readers of e's snapshot at anchor start
// their event fetch (#1904), and whether that is known.
func (s *baselineSupervisor) snapshotReadersStart(ctx context.Context, e console.ServerEntry, anchor time.Time) (time.Time, bool) {
	s.mu.Lock()
	memo, seen := s.foldedMarks[e.ID]
	s.mu.Unlock()
	if seen && memo.indexDSN == e.DSN && reconstruct.SnapshotDirName(memo.publishedAt) == reconstruct.SnapshotDirName(anchor) {
		return memo.readsFrom, memo.readsFromKnown
	}
	if e.IsPostgres() {
		// Each file's footer says where its reader starts, deltas or not.
		from, err := snapshotReadsFromPG(ctx, e.BaselineDir, anchor)
		if err != nil && ctx.Err() == nil && s.gateEdge.Fire("pg-reads-from:"+e.ID, err.Error()) {
			slog.Warn("backup schedule: cannot tell where the readers of the newest snapshot start, so it is updated instead of waiting",
				"server", e.Name, "id", e.ID, "error", err)
		}
		return from, err == nil
	}
	if !s.tableDeltas {
		return anchor, true
	}
	from, err := snapshotReadsFrom(ctx, e.BaselineDir, anchor)
	return from, err == nil
}

// captureVerdict asks whether the source wrote anything the capture has not
// recorded since anchor (#1791, probeCapture), for the servers it can be
// asked about, and says what it found in the log (reportCaptureProbe).
// sourceRead is when the newest full backup that read the source started,
// which the capture's dropped rows are dated against. A caller that went
// away mid-probe learned nothing about the source, so nothing is logged.
//
// against, when set, is the snapshot's GTID set, which the source is
// compared with instead of capture's (probeCaptureAgainst).
func (b *backupScheduler) captureVerdict(ctx context.Context, e console.ServerEntry, anchor, sourceRead time.Time, against string) (verdict, detail string) {
	var r captureProbeResult
	switch {
	case e.SourceDSN == "":
		r.detail = captureDetailNoSource
	case e.IsPostgres():
		// Its own probe and its own rule (capture_probe_pg.go).
		r = probeCapturePG(ctx, e.DSN, e.SourceDSN, anchor, sourceRead)
	case against != "":
		r = probeCaptureAgainst(ctx, e.DSN, e.SourceDSN, e.SourceSSL(), anchor, sourceRead, against)
	default:
		r = probeCapture(ctx, e.DSN, e.SourceDSN, e.SourceSSL(), anchor, sourceRead)
	}
	// What the schedule does with an answer that is neither caught up nor
	// behind is decided by its reason (captureClasses, #2659). A reason
	// that is not on that list stays an empty verdict: the full read.
	if r.verdict == "" {
		switch captureClassOf(r.detail) {
		case captureEvidence:
			r.verdict = console.CaptureSuspect
		case captureCannotAsk:
			r.verdict = console.CaptureUnaskable
		case captureIndexUnread:
			r.verdict = console.CaptureUnread
		}
	}
	detail = r.detail
	if detail == captureDetailNoCapture {
		// The one of these whose fix may be on the operator's side.
		detail += captureNoCaptureAdvice
	}
	if ctx.Err() != nil {
		return r.verdict, detail
	}
	b.reportCaptureProbe(e, anchor, r)
	return r.verdict, detail
}

// captureNoCaptureAdvice follows captureDetailNoCapture in the reason of a
// skipped slot. An index with no capture on record is two different
// servers: one whose streaming capture never ran, where the quiet index is
// not a quiet source and the slots stay skipped until capture runs, and one
// loaded from binary log files (bintrail index), where no streaming capture
// is expected and the record is empty by design. Worded for both.
const captureNoCaptureAdvice = ": no streaming capture has run against this index; if you expect one, check that it is running"

// reportCaptureProbe says, once per condition and server (gateEdge), what
// the source answered about a server that indexed nothing since an old
// snapshot, or that it now confirms capture is caught up. The window probe runs on page loads too, so an unlimited
// line would repeat every minute. Warn when a read failed, the source is
// ahead, a loss cannot be ruled out or no capture is on record at all, which
// is worth a look; Info when the reason is structural (a
// position-mode capture, a PostgreSQL source), since those hold for the
// server's lifetime and a daily warning about them would teach an operator
// to ignore the line.
func (b *backupScheduler) reportCaptureProbe(e console.ServerEntry, anchor time.Time, r captureProbeResult) {
	if r.detail == captureDetailPGAhead {
		// How a healthy PostgreSQL capture reads on a server that is not
		// idle, in turns with "caught up" from one probe to the next: said
		// on the page as the slot's reason, and not in the log, where the
		// two would alternate for as long as the server lives.
		return
	}
	quiet := "capture-caught-up:" + e.ID
	loud := "capture-probe:" + e.ID
	if r.verdict == console.CaptureCaughtUp {
		b.sup.gateEdge.Resolve(loud)
		if b.sup.gateEdge.Fire(quiet, anchor.UTC().Format(time.RFC3339)) {
			slog.Info("snapshot schedule: nothing was indexed since the previous snapshot, and the source confirms it wrote nothing the capture has not recorded",
				"server", e.Name, "id", e.ID, "previous_backup", anchor.UTC().Format(time.RFC3339))
		}
		return
	}
	b.sup.gateEdge.Resolve(quiet)
	if !b.sup.gateEdge.Fire(loud, r.detail) {
		return
	}
	args := []any{"server", e.Name, "id", e.ID, "reason", r.detail}
	if r.cause != "" {
		args = append(args, "error", r.cause)
	}
	// What was found, and no more: this runs wherever nothing was indexed
	// since an old snapshot, on a page load as well as at a slot, and on a
	// server whose measured rate makes the slot an update whatever the
	// source says. The line that takes a full read on it (fire) says so.
	msg := "snapshot schedule: nothing was indexed since the previous snapshot, and the source does not confirm that capture recorded everything it wrote, so the index may be missing changes"
	if r.cause != "" || captureClassOf(r.detail) != captureCannotAsk || r.detail == captureDetailNoCapture ||
		r.detail == captureDetailPGNotSaving || r.detail == captureDetailPGPast {
		slog.Warn(msg, args...)
		return
	}
	slog.Info(msg, args...)
}

// probeDSN bounds the DIAL of the probe's index connection too: the context
// above bounds the queries only, and config.Connect pings with the DSN's own
// dial budget (ten seconds by default), so a host that accepts the
// connection and goes silent would hold a page load for that long before
// the three seconds started. Same shape as the console's test-connection
// probe. A DSN that does not parse is handed on as is: the read then fails
// for its own reason.
func probeDSN(dsn string) string {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return dsn
	}
	if cfg.Timeout == 0 || cfg.Timeout > windowProbeTimeout {
		cfg.Timeout = windowProbeTimeout
	}
	return cfg.FormatDSN()
}

// windowBase is the index mark an update from anchor counts its events from:
// the in-memory memo of this daemon's fold that published it, or the mark
// the run history recorded for it (after a restart emptied the memo, or when
// a full backup published it, #1737). Like measuredEvents, a memo on another
// index means the server was re-pointed since this daemon's last fold, and
// no recorded mark can be trusted to come from the current one.
//
// Without a base, why says which of the count's causes for being unknown
// this is (reportCountUnknown); empty with no anchor, where there is no
// snapshot to count from and nothing to say.
func (b *backupScheduler) windowBase(e console.ServerEntry, anchor time.Time) (base uint64, known bool, why string) {
	if anchor.IsZero() {
		return 0, false, ""
	}
	b.sup.mu.Lock()
	memo, seen := b.sup.foldedMarks[e.ID]
	b.sup.mu.Unlock()
	if seen && memo.indexDSN != e.DSN {
		return 0, false, countUnknownOtherIndex
	}
	if seen && reconstruct.SnapshotDirName(memo.publishedAt) == reconstruct.SnapshotDirName(anchor) {
		return memo.mark.events, true, ""
	}
	if b.sup.history != nil {
		if mark, ok := b.sup.history.IndexMarkFor(e.ID, anchor.UTC().Format(time.RFC3339)); ok {
			return mark, true, ""
		}
	}
	return 0, false, countUnknownNoBase
}

// Why the number of changes since the previous snapshot is unknown, besides
// an index that did not answer (reportWindowBlind): the reason attribute of
// reportCountUnknown's line.
const (
	countUnknownNoBase        = "nothing on record says how far the index had been written when that snapshot was made: the run history does not hold it, another process made the snapshot, or an earlier version made it while the index held no event"
	countUnknownOtherIndex    = "this server was pointed at another index since the last update made here"
	countUnknownWentBackwards = "the index's event counter is below the one recorded when that snapshot was made: the index was rebuilt or replaced, or rotation dropped every hour it held"
)

// windowNoEstimateWords is what an unknown count means for the choice, in
// the two lines that report one. The age of the previous snapshot no longer
// chooses a full read (#2659), so the update is what runs, and nothing
// estimated its cost. The exception is console.CutoverToFull's fixed-cost
// rule, which needs no count, with or without a rate (#2674).
const windowNoEstimateWords = "the schedule's choice is the update, with no estimate of what it will cost; " +
	"the exception is a server whose cheapest update measured since its last full read took clearly longer than that read, where a full read is still chosen"

// reportCountUnknown says, once per cause and server, that the changes since
// the previous snapshot could not be counted, and what the schedule does
// without the count. Before #2659 an unknown count on an old snapshot was a
// full read whose reason said so; now the update runs, and without this line
// nothing would say its cost was never estimated. Warn for the two causes
// that mean the index is not the one the snapshot was made from; Info for a
// missing record, which the next update's own record ends. An empty why
// resolves the condition.
func (b *backupScheduler) reportCountUnknown(e console.ServerEntry, anchor time.Time, why string) {
	key := "window-count:" + e.ID
	if why == "" {
		b.sup.gateEdge.Resolve(key)
		return
	}
	if !b.sup.gateEdge.Fire(key, why) {
		return
	}
	msg := "snapshot schedule: the number of changes since the previous snapshot could not be established; " + windowNoEstimateWords
	args := []any{"server", e.Name, "id", e.ID, "previous_backup", anchor.UTC().Format(time.RFC3339), "reason", why}
	if why == countUnknownNoBase {
		slog.Info(msg, args...)
		return
	}
	slog.Warn(msg, args...)
}

// reportWindowBlind says once, at Warn, that the index stopped answering
// the window probe: from then on the size of an update is unknown, so the
// schedule takes the update whatever it would cost (#2659), and a long
// one would otherwise be diagnosed as the rule misfiring. Resolved when it
// answers.
func (b *backupScheduler) reportWindowBlind(e console.ServerEntry, cause error) {
	key := "window-probe:" + e.ID
	if cause == nil {
		b.sup.gateEdge.Resolve(key)
		return
	}
	if b.sup.gateEdge.Fire(key, "") {
		slog.Warn("snapshot schedule: the index did not answer the update-size probe in time, so the number of changes since the previous snapshot is unknown; "+windowNoEstimateWords,
			"server", e.Name, "id", e.ID, "timeout", windowProbeTimeout, "error", cause)
	}
}

// Observe implements console.BackupScheduleReporter: the API calls it when a
// schedule is saved, so the slot in progress at that instant is the one the
// loop treats as already seen. Without it the first TICK was the first
// observation, and a boundary between the save and that tick (up to a
// minute) was silently dropped while the page had just promised it as the
// next run. Cheap and lock-only; an unparseable schedule is ignored here and
// reported by the tick.
func (b *backupScheduler) Observe(serverID string, sched console.BackupSchedule, at time.Time) {
	p, err := sched.Parse()
	if err != nil {
		return
	}
	b.mu.Lock()
	b.seen[serverID] = seenSlot{identity: sched.Identity(), slot: p.SlotAtOrBefore(at.UTC())}
	// A save is a fresh start for the full-backup timetable: a debt from
	// before it is not carried into it, and a removed timetable leaves no
	// miss behind to come back if it is set again.
	delete(b.fullOwed, serverID)
	if p.FullEvery > 0 {
		b.seenFull[serverID] = seenSlot{identity: sched.Identity(), slot: p.FullSlotAtOrBefore(at.UTC())}
	} else {
		delete(b.seenFull, serverID)
		delete(b.fullMissed, serverID)
	}
	b.mu.Unlock()
}

// observeAll seeds the observation of every schedule in the registry at one
// instant: boot. A boundary in the first minute of uptime then fires (the
// daemon was up for it), and one before boot does not.
func (b *backupScheduler) observeAll(at time.Time) {
	for _, e := range b.reg.List() {
		if e.BackupSchedule != nil {
			b.Observe(e.ID, *e.BackupSchedule, at)
			if p, err := e.BackupSchedule.Parse(); err == nil {
				warnBackupScheduleRate(e, p)
				b.noteFullMissedWhileDown(e, p, at)
			}
		}
	}
}

// noteFullMissedWhileDown records the full-backup slot that passed while the
// daemon was not running (#1564). A missed slot is never made up (a full
// read of production at boot is a surprise nobody scheduled), but for the
// full-backup timetable it is not silent either: a weekly slot lost to a
// restart is a week with no independent read, and the page says so the way
// it says any other miss. Only the newest slot at or before boot, and only
// when it belongs to the timetable in force: after FullSince, and not
// already accounted for by a run or a skip of the timetable in the history.
// Without FullSince, or without a history, nothing is recorded: a slot from
// before the timetable existed must not be reported as its miss.
func (b *backupScheduler) noteFullMissedWhileDown(e console.ServerEntry, p console.ParsedBackupSchedule, boot time.Time) {
	if p.FullEvery <= 0 || b.sup == nil || b.sup.history == nil {
		return
	}
	since, err := time.Parse(time.RFC3339, e.BackupSchedule.FullSince)
	if err != nil {
		return
	}
	slot := p.FullSlotAtOrBefore(boot.UTC())
	if !slot.After(since) {
		return
	}
	stamp := slot.Format(time.RFC3339)
	run, skip := b.sup.history.LastFullCopy(e.ID)
	if (run != nil && run.StartedAt >= stamp) || (skip != nil && skip.FinishedAt >= stamp) {
		return
	}
	b.skip(e, slot, console.FullCopySkipReason("DBTrail was not running at the scheduled time, or stopped before the full read finished"))
}

// warnBackupScheduleRate is the schedule's version of the refresh loop's
// disk warning: every backup it publishes is a full-table snapshot, and
// what bounds them on this machine is the server's own count (Keep by count):
// a server saved without one keeps every snapshot. Logged at boot and
// at save, with the 30-day count, so the operator reads the rate before
// the disk does.
func warnBackupScheduleRate(e console.ServerEntry, p console.ParsedBackupSchedule) {
	slog.Warn("snapshot schedule: every run publishes a full-table snapshot",
		"server", e.Name, "every", p.Every, "backups_per_30d", p.BackupsPer30Days(),
		"local_only", e.BaselineS3 == "", "dir", e.BaselineDir,
		"full_every", p.FullEvery, "full_copies_per_30d", p.FullCopiesPer30Days())
}

// ScheduleState implements console.BackupScheduleReporter.
func (b *backupScheduler) ScheduleState(serverID string) console.BackupScheduleState {
	b.mu.Lock()
	st, started := b.started[serverID]
	sk, skipped := b.skipped[serverID]
	fm, fullMissed := b.fullMissed[serverID]
	_, owed := b.fullOwed[serverID]
	fb, fell := b.fallback[serverID]
	fw, waiting := b.fullWait[serverID]
	b.mu.Unlock()
	var out console.BackupScheduleState
	out.FullOwed = owed
	out.FullReadWait, out.FullReadWaiting = fw, waiting
	if skipped {
		out.LastSkippedAt, out.LastSkipReason = sk.at, sk.reason
	}
	if fullMissed {
		out.LastFullMissedAt, out.LastFullMissedReason = fm.at, fm.reason
	}
	if fell {
		out.LastFallbackAt, out.LastFallbackReason = fb.at, fb.reason
		out.LastFallbackTables, out.LastFallbackRefused = fb.tables, fb.refused
		out.LastFallbackRefusedTables, out.LastFallbackRefusedOmitted = fb.refusedTables, fb.refusedOmitted
		out.LastFallbackStoppedAt = fb.stoppedAt
	}
	if !started {
		return out
	}
	out.LastStartedAt, out.LastMethod, out.LastWhy, out.LastUpdateWhy = st.at, st.method, st.why, st.updateWhy
	var cur console.BaselineStatus
	if st.method == console.BackupMethodRefresh {
		cur = b.sup.RefreshStatus(serverID)
	} else {
		cur = b.sup.Status(serverID)
	}
	switch {
	case cur.Since == st.since:
		// The slot is shared with manual jobs of the same kind. Only the job
		// whose Since is exactly the one read back at trigger time is ours.
		out.Last = &cur
		// A full backup published locally while its copy to the destination
		// still runs (#1725) is in flight for the schedule too: the copy
		// below is taken once, so taking it now would freeze "uploaded: 0"
		// as the run's record, and the fallback alarm would end on a
		// backup the destination does not have yet.
		out.Running = cur.State == "running" || cur.Uploading
		if !out.Running {
			// Keep the outcome: a later manual job overwrites the slot, and
			// a job that panicked has no history record, so this copy is
			// the page's only evidence until the schedule's next run.
			b.mu.Lock()
			if cur2, ok := b.started[serverID]; ok && cur2.since == st.since {
				cur2.last = &cur
				b.started[serverID] = cur2
				if !st.fallback && (!st.fullCopy || st.noUpdates) && cur.State == "succeeded" {
					// The fallback line is an alarm about the update path.
					// A later scheduled job that went through, an update
					// or a full backup the rule picked (the server now
					// goes to S3, say), is the evidence the schedule is
					// producing backups again, so the alarm ends here
					// rather than at the next restart; only the fallback's
					// OWN full backup proves nothing. Inside the same
					// re-check as the copy above: a slot that fired,
					// failed and fell back between the status read and
					// this lock must not have its fresh alarm deleted by
					// a stale reader.
					delete(b.fallback, serverID)
					out.LastFallbackAt, out.LastFallbackReason, out.LastFallbackStoppedAt = "", "", ""
				}
			}
			b.mu.Unlock()
		}
	case st.last != nil:
		out.Last = st.last
	}
	return out
}

// startBackupScheduleLoop launches the loop. sched nil = no baseline features
// on this daemon = no loop; the console then refuses the schedule endpoints.
func startBackupScheduleLoop(ctx context.Context, sched *backupScheduler) {
	if sched == nil {
		return
	}
	sched.observeAll(time.Now().UTC())
	// Logged HERE and not only in the refresh loop: a daemon that runs backup
	// schedules and no refresh interval never reaches that other line, so
	// before #1681 flipped the default there was no surface at all naming
	// what this daemon does with a table that did not change.
	//
	// BOTH keys, because either one alone misleads: with table deltas on (the
	// default) an unchanged table keeps its file whatever the reuse flag
	// says, so a bare reuse_unchanged=false would read as "every table is
	// rewritten" on a daemon that rewrites nothing.
	slog.Info("snapshot schedule loop enabled", "tick", backupScheduleTick, "full_backups", sched.fullBackups,
		"reuse_unchanged_path", sched.carryDefault, "table_deltas", sched.sup.tableDeltas,
		"reread_refused_tables", sched.sup.rereadRefused)
	go func() {
		t := time.NewTicker(backupScheduleTick)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				sched.tick(ctx, now.UTC())
			}
		}
	}()
}

// tick is one look at the clock: for every scheduled server, record the
// current slot and fire when it moved.
func (b *backupScheduler) tick(ctx context.Context, now time.Time) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("snapshot schedule tick panicked; schedules continue next tick", "panic", r, "stack", string(debug.Stack()))
		}
	}()
	if ctx.Err() != nil {
		return
	}
	entries := b.reg.List()
	live := make(map[string]bool, len(entries))
	for _, e := range entries {
		if e.BackupSchedule == nil {
			continue
		}
		live[e.ID] = true
		p, err := e.BackupSchedule.Parse()
		if err != nil {
			// The API never saves one of these, so this is a hand-edited
			// file, or one written by a newer bintrail with a wider grammar.
			// The listing reports it as not runnable; the log says it once
			// per server, at a level the default configuration shows.
			b.mu.Lock()
			first := !b.warned[e.ID]
			b.warned[e.ID] = true
			b.mu.Unlock()
			if first {
				slog.Warn("snapshot schedule: this server's schedule cannot be read and will not run until it is fixed",
					"server", e.Name, "error", err)
			}
			continue
		}
		b.mu.Lock()
		delete(b.warned, e.ID)
		b.mu.Unlock()
		// Both grids are observed on every tick, whichever fires, so neither
		// one's edge is lost to the other's.
		regular := b.crossed(e.ID, e.BackupSchedule.Identity(), p.SlotAtOrBefore(now))
		full := b.crossedFull(e.ID, e.BackupSchedule.Identity(), p, now)
		if !regular && !full {
			// No slot this minute; a PostgreSQL table whose columns
			// changed (#3533), or a MySQL table with an added column
			// (#3750), is updated now anyway, and so is a server with many
			// changes indexed since its last update (#3737).
			if !b.pgShapeEarly(ctx, e, p, now) && !b.mysqlShapeEarly(ctx, e, p, now) {
				b.changesEarly(ctx, e, p, now)
			}
			continue
		}
		// A full backup a busy server kept from starting is taken by the
		// next run, not a whole FullEvery later.
		if regular && !full && b.owesFull(e.ID, e.BackupSchedule.Identity()) {
			full = true
		}
		b.fireGuarded(e, p, now, regular, full)
	}
	// Forget servers whose schedule is gone: a schedule removed and later
	// re-added starts silent again rather than firing on a stale slot, and
	// its last outcome is not reported under a schedule that no longer
	// exists.
	b.mu.Lock()
	for id := range b.seen {
		if !live[id] {
			delete(b.seen, id)
		}
	}
	for id := range b.seenFull {
		if !live[id] {
			delete(b.seenFull, id)
		}
	}
	for id := range b.warned {
		if !live[id] {
			delete(b.warned, id)
		}
	}
	for id := range b.started {
		if !live[id] {
			delete(b.started, id)
		}
	}
	for id := range b.skipped {
		if !live[id] {
			delete(b.skipped, id)
		}
	}
	for id := range b.fullMissed {
		if !live[id] {
			delete(b.fullMissed, id)
		}
	}
	for id := range b.fullOwed {
		if !live[id] {
			delete(b.fullOwed, id)
		}
	}
	for id := range b.fallback {
		if !live[id] {
			delete(b.fallback, id)
		}
	}
	for id := range b.rereadTried {
		if !live[id] {
			delete(b.rereadTried, id)
		}
	}
	for id := range b.fullWait {
		if !live[id] {
			delete(b.fullWait, id)
		}
	}
	b.mu.Unlock()
}

// crossed records slot for the server under the schedule's identity and
// reports whether it moved past the previously observed one. The first
// observation of an identity records and reports false, so an add and an
// edit are both silent (the API's Observe normally gets there first).
func (b *backupScheduler) crossed(serverID, identity string, slot time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	prev, ok := b.seen[serverID]
	b.seen[serverID] = seenSlot{identity: identity, slot: slot}
	return ok && prev.identity == identity && slot.After(prev.slot)
}

// crossedFull is crossed on the full-copy timetable (#1564), with the same
// rules: the first observation of an identity is silent, so adding or
// editing the full copy never starts one on the spot. A schedule without one
// forgets any observation, so one added later starts silent too.
func (b *backupScheduler) crossedFull(serverID, identity string, p console.ParsedBackupSchedule, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if p.FullEvery <= 0 {
		delete(b.seenFull, serverID)
		delete(b.fullMissed, serverID)
		delete(b.fullOwed, serverID)
		return false
	}
	slot := p.FullSlotAtOrBefore(now)
	prev, ok := b.seenFull[serverID]
	b.seenFull[serverID] = seenSlot{identity: identity, slot: slot}
	return ok && prev.identity == identity && slot.After(prev.slot)
}

// fireGuarded is fire with its own recover: a panic while firing one
// server's slot must not cost the other servers this tick, and the slot,
// already recorded as crossed, would otherwise vanish with no page
// evidence. It is noted as a skip naming the internal error, in memory
// and the log only: the history write is inside the region this recover
// guards, and re-entering it from here could panic a second time, which
// this recover could not catch (the same rule as recoverBaselineJob).
func (b *backupScheduler) fireGuarded(e console.ServerEntry, p console.ParsedBackupSchedule, now time.Time, regular, full bool) {
	// firingFull says which half panicked, so the skip lands on the line
	// that outlasts the next run (the full-backup timetable's) only when it
	// was the full backup that never started.
	firingFull := false
	defer func() {
		if r := recover(); r != nil {
			slog.Error("snapshot schedule: firing a slot panicked", "server", e.Name, "panic", r, "stack", string(debug.Stack()))
			reason := fmt.Sprintf("internal error: %v", r)
			if firingFull {
				reason = console.FullCopySkipReason(reason)
			}
			b.noteSkip(e, now, reason)
		}
	}()
	if full {
		firingFull = true
		if b.fireFullCopy(e, p, now) {
			// The full copy takes the slot: a run on the same instant is
			// served by it, not queued behind it (one job per server).
			return
		}
		firingFull = false
	}
	if regular {
		b.fire(e, p, now)
	}
}

// owesFull reports whether a full-backup slot of this schedule found the
// server busy and is still owed (see fullOwed).
func (b *backupScheduler) owesFull(serverID, identity string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	owed, ok := b.fullOwed[serverID]
	if ok && owed != identity {
		delete(b.fullOwed, serverID)
		return false
	}
	return ok
}

// fireFullCopy starts the full copy the full-copy timetable asks for at this
// slot (#1564), and reports whether the slot is taken care of: true when it
// started, and when it could not start because another job holds the server
// (a run at the same instant would hit the same wall). False when full
// backups cannot start here at all: that is recorded as a skip naming the
// reason, loudly, and the update a run on the same instant would make still
// runs, since losing the scheduled backup because its weekly full copy
// cannot start would be the wrong trade.
func (b *backupScheduler) fireFullCopy(e console.ServerEntry, p console.ParsedBackupSchedule, now time.Time) bool {
	gates := b.gates()
	// Every skip here carries the timetable's own prefix, so the page keeps
	// it on its own line until a full backup starts again (see
	// console.BackupSkipFullCopyPrefix).
	if err := console.CheckBackupSchedule(e, *e.BackupSchedule, gates); err != nil {
		b.dropFullDebt(e.ID)
		b.skip(e, now, console.FullCopySkipReason(console.RefusalReason(err)))
		return true
	}
	if err := console.CheckFullCopy(e, *e.BackupSchedule, gates); err != nil {
		// Not owed: a refusal would refuse the same way at every run, and
		// the page already says so in red until it changes.
		b.dropFullDebt(e.ID)
		b.skip(e, now, console.FullCopySkipReason(console.RefusalReason(err)))
		return false
	}
	why := console.FullCopyWhy(*e.BackupSchedule)
	slog.Info("snapshot schedule: taking the full read the schedule asks for", "server", e.Name, "id", e.ID, "reason", why)
	stamp := now.Format(time.RFC3339)
	if b.startFullCopy(e, stamp, now, why, p.FullEvery == p.Every) {
		b.watch(e, stamp, console.BackupMethodFull)
	}
	return true
}

func (b *backupScheduler) dropFullDebt(serverID string) {
	b.mu.Lock()
	delete(b.fullOwed, serverID)
	b.mu.Unlock()
}

// fire starts the scheduled job for e, or records why it could not. HOW is
// decided here per slot (console.ChooseBackupMethod): update the newest
// backup from the recorded changes when that is the right producer, a full
// backup from the source otherwise. Every started job is watched to its
// end (watchScheduled) so its outcome is in the loop's own view even when
// nobody loads the page; an update that fails falls back to a full backup
// at the same slot when the daemon may take one (fallBack).
func (b *backupScheduler) fire(e console.ServerEntry, p console.ParsedBackupSchedule, now time.Time) {
	gates := b.gates()
	if err := console.CheckBackupSchedule(e, *e.BackupSchedule, gates); err != nil {
		b.skip(e, now, console.RefusalReason(err))
		return
	}
	method, why, err := console.ChooseBackupMethodAt(b.sup.ctx, e, gates, now)
	if err != nil {
		b.skip(e, now, err.Error())
		return
	}
	b.reportUnconfirmed(e, method, why)
	// The window for full reads DBTrail starts on its own (#3441), judged on
	// the slot, as the page judged the next run: every full read the choice
	// names is one nobody asked for (the full-read timetable is fireFullCopy).
	if held, heldWhy, wait := console.HoldFullReadForWindow(p, p.SlotAtOrBefore(now), method, why); held != method {
		b.noteFullReadWait(e, wait, why)
		method, why = held, heldWhy
	}
	if method == console.BackupMethodSkip {
		// Nothing indexed since an old snapshot and a source that cannot be
		// asked (#2659): neither producer runs.
		b.skipQuietly(e, now, why)
		// The slot starts no cycle, and a cycle's quiet gate is what sends
		// a snapshot the upload interval kept on this machine once its slot
		// comes (#2596). Sent from here instead, the same way.
		b.sup.sendOwedForSkippedSlot(b.rebuildRequest(e, p), now)
		return
	}
	// A full backup chosen because the previous one could not be READ is not
	// the plan the operator set, and it is the expensive producer. Carried into
	// the run record so the history says why, and logged because the page's own
	// reason is recomputed live: by the time anyone looks, a transient bucket
	// error is gone and the page would show the cheap producer as if that is
	// what ran.
	degraded := ""
	if method == console.BackupMethodFull && strings.HasPrefix(why, console.BackupWhyUnreadablePrefix) {
		degraded = why
		slog.Warn("snapshot schedule: taking a full read because the previous one could not be read",
			"server", e.Name, "id", e.ID, "reason", why)
	}
	// The cut-over is the plan working as designed, not a degradation, but
	// it is the expensive producer replacing the cheap one, so it is said in
	// the log with what the decision was made on, before the run starts and
	// not only on the page afterwards.
	if method == console.BackupMethodFull {
		switch console.BackupWhyCode(why) {
		case "window_measured":
			args := append([]any{"server", e.Name, "id", e.ID, "reason", why}, b.modelLogArgs(e.ID, now)...)
			slog.Info("snapshot schedule: taking a full read instead of an update from the recorded changes; the update was measured to cost clearly more", args...)
		case "window_age":
			slog.Info("snapshot schedule: taking a full read instead of an update from the recorded changes; nothing was indexed since the previous snapshot "+
				"and the source does not confirm that capture is caught up, so the index may be missing changes",
				"server", e.Name, "id", e.ID, "reason", why)
		}
	}
	stamp := now.Format(time.RFC3339)
	if method == console.BackupMethodRefresh {
		// The why of an update is recorded only where it says something the
		// run history has to keep (#2674): the update that ran instead of a
		// skip. The plain update's why is the page's own wording.
		updateWhy := ""
		if console.IsUnconfirmedUpdate(why) || console.IsFullReadWaiting(why) {
			updateWhy = why
		}
		switch err := b.startRebuild(e, p, stamp, updateWhy); {
		case err == nil:
			b.watch(e, stamp, method)
		case errors.Is(err, console.ErrBaselineRunning):
			b.skipBusy(e, now, "another snapshot job was running for this server at the scheduled time")
		default:
			// TriggerRefresh has no other error today; defensive, so a
			// future one is a recorded skip rather than a silent miss.
			b.skip(e, now, err.Error())
		}
		return
	}
	if b.startFull(e, stamp, now, degraded, why) {
		b.watch(e, stamp, method)
	}
}

// modelLogArgs is what the log says about the update model next to a full
// backup it chose (#1737): the rate, the fixed cost, how many updates it was
// fitted from and how old the newest of them is, so a model that stopped
// learning is visible in the daemon log and not only in the reason on the
// Snapshots page. Read from the history again rather than carried from the
// decision: nothing is recorded between the two, one tick apart at most.
func (b *backupScheduler) modelLogArgs(serverID string, now time.Time) []any {
	h := b.sup.history
	if h == nil {
		return nil
	}
	fixed, rate := h.UpdateModel(serverID)
	n, newest := h.UpdateSample(serverID)
	// Unknown, not zero: the fixed-cost verdict chooses a full backup with
	// no rate at all, and a logged 0 would read as a measured one.
	var perSecond any = "unknown"
	if rate > 0 {
		perSecond = math.Round(rate*100) / 100
	}
	args := []any{"fold_rate_events_per_second", perSecond, "fold_fixed", fixed.Round(time.Second), "fold_samples", n}
	if !newest.IsZero() {
		args = append(args, "newest_sample_age", now.Sub(newest).Round(time.Second))
	}
	return args
}

// watch starts watchScheduled for the job at stamp, counted in watchers.
func (b *backupScheduler) watch(e console.ServerEntry, stamp, method string) {
	b.watchers.Add(1)
	go func() {
		defer b.watchers.Done()
		b.watchScheduled(e, stamp, method)
	}()
}

// gates is what the checker needs to know about this daemon.
func (b *backupScheduler) gates() console.BackupScheduleGates {
	enabled, refusal := b.FullBackups()
	g := console.BackupScheduleGates{LoopRunning: true, FullBackups: enabled, Window: b.window, WriteRefusal: b.reg.WriteRefusal}
	if refusal != nil {
		g.FullBackupsErr = refusal.Error()
	}
	return g
}

// rebuildRequestAs is rebuildRequest, for an early update when early.
func (b *backupScheduler) rebuildRequestAs(e console.ServerEntry, p console.ParsedBackupSchedule, early bool) refreshRequest {
	req := b.rebuildRequest(e, p)
	if early {
		// New tables it finds get no full read now: that would read the
		// source between slots. The slot's update finds them again and
		// decides there. Not a nil planner, which the page reads as "no
		// schedule".
		req.PlanNewTables = func([]string) (string, string) {
			return console.NewTablesActionNotPossible, console.EarlyUpdateNewTablesReason
		}
	}
	return req
}

// rebuildRequest is the fold a scheduled update dispatches for e.
func (b *backupScheduler) rebuildRequest(e console.ServerEntry, p console.ParsedBackupSchedule) refreshRequest {
	req := refreshRequest{
		ServerID: e.ID, ServerName: e.Name, IndexDSN: e.DSN, BaselineDir: e.BaselineDir,
		// The destination this server's backups already go to. Set ONLY here:
		// it is what lets the fold reach S3 (#1539), and the daemon-wide
		// interval loop must keep leaving it empty. See refreshRequest.
		BaselineS3:            e.BaselineS3,
		CarryForwardUnchanged: effectiveCarryForward(b.reg, b.carryDefault),
		Trigger:               console.BaselineRunTriggerScheduled,
		// The upload grid (#2596) shares the schedule's At, like the
		// full-copy one.
		UploadEvery: p.UploadEvery,
		UploadAt:    p.At,
	}
	withSource(&req, e)
	req.PlanNewTables = b.newTablesPlanner(e)
	return req
}

// startRebuild triggers the fold and records the job as the schedule's.
// updateWhy is console.BackupScheduleState.LastUpdateWhy for this job.
func (b *backupScheduler) startRebuild(e console.ServerEntry, p console.ParsedBackupSchedule, stamp, updateWhy string) error {
	return b.startRebuildAs(e, p, stamp, updateWhy, false)
}

// startEarlyRebuild is startRebuild for an update a look started between
// slots (scheduledStart.early).
func (b *backupScheduler) startEarlyRebuild(e console.ServerEntry, p console.ParsedBackupSchedule, stamp, updateWhy string) error {
	return b.startRebuildAs(e, p, stamp, updateWhy, true)
}

func (b *backupScheduler) startRebuildAs(e console.ServerEntry, p console.ParsedBackupSchedule, stamp, updateWhy string, early bool) error {
	req := b.rebuildRequestAs(e, p, early)
	req.UpdateWhy = updateWhy
	// The interval is what the overrun warning measures against and names;
	// for a scheduled rebuild that is the schedule's own `every`. Passing the
	// wrong one here does not only mislabel a log attribute: it decides
	// whether the warning fires at all, since every reading past
	// refreshOnTime is gated on took exceeding it. Note the remedy the
	// warning offers is NOT always this setting; a refresh whose cost is
	// rising with its window is not fixed by any `every`. See gradeRefresh.
	since, err := b.sup.TriggerRefresh(req, p.Every)
	if err != nil {
		return err
	}
	b.recordStart(e, scheduledStart{method: console.BackupMethodRefresh, at: stamp, since: since, updateWhy: updateWhy, early: early})
	return nil
}

// startFull triggers a full backup and records the job as the schedule's,
// or records the skip; reports whether the job started. because, when set,
// is the failed update this full backup stands in for, so a collision skip
// carries both facts. why is the reason a full backup was chosen at all
// (#1604), carried on the request so the run record keeps it.
func (b *backupScheduler) startFull(e console.ServerEntry, stamp string, now time.Time, because, why string) bool {
	return b.startFullBackup(e, stamp, now, because, why, false, false, nil)
}

// startFullCopy is startFull for the full-copy timetable (#1564). noUpdates:
// the schedule makes no updates at all (see scheduledStart).
func (b *backupScheduler) startFullCopy(e console.ServerEntry, stamp string, now time.Time, why string, noUpdates bool) bool {
	return b.startFullBackup(e, stamp, now, "", why, true, noUpdates, nil)
}

// startFullBackup starts the full read. fell is set by fallBack alone: the
// fallback line that goes with this start, recorded together with it (see
// recordStartWith).
func (b *backupScheduler) startFullBackup(e console.ServerEntry, stamp string, now time.Time, because, why string, fullCopy, noUpdates bool, fell *scheduledFallback) bool {
	// A full-copy slot's skip carries the timetable's prefix, so a collision
	// is recorded as the weekly full backup that did not happen, not as an
	// ordinary missed run the next hour makes up.
	skipText := func(s string) string {
		if fullCopy {
			return console.FullCopySkipReason(s)
		}
		return s
	}
	req := console.BaselineRequestFor(e)
	req.Trigger = console.BaselineRunTriggerScheduled
	req.Why = why
	prefix, when := "", "at the scheduled time"
	if because != "" {
		prefix, when = because+"; ", "when the full read was tried"
	}
	switch err := b.sup.Trigger(req); {
	case err == nil:
		b.recordStartWith(e, scheduledStart{method: console.BackupMethodFull, at: stamp, since: b.sup.Status(e.ID).Since,
			fallback: because != "", fullCopy: fullCopy, noUpdates: noUpdates, why: why}, fell)
		return true
	case errors.Is(err, console.ErrBaselineRunning):
		// The collision the issue names: a manual backup, restore or export
		// (or the previous scheduled run) holds the server. Skip, do not
		// queue: a queued dump would fire at an unscheduled moment. The
		// full-backup timetable's slot is owed to the next scheduled run
		// instead, which is a moment the operator did schedule.
		if fullCopy {
			b.mu.Lock()
			b.fullOwed[e.ID] = e.BackupSchedule.Identity()
			b.mu.Unlock()
			// The reason states only the collision. That the next run takes
			// the full backup is said by the page while the debt is live
			// (FullOwed): the debt is in memory, and a restart or a save
			// drops it, which a promise written into the history would outlive.
			b.skip(e, now, skipText(prefix+"another snapshot job was running for this server "+when))
			return false
		}
		b.skipBusy(e, now, skipText(prefix+"another snapshot job was running for this server "+when))
	default:
		b.skip(e, now, skipText(prefix+err.Error()))
	}
	return false
}

// record notes the job the schedule just started. The supervisor's own
// stamp is read back right after the trigger: it is the key ScheduleState
// attributes the slot by, and the trigger returned, so the slot is ours
// until the job finishes and something else claims it.
func (b *backupScheduler) record(e console.ServerEntry, method, stamp, since string, fallback bool, why string) {
	b.recordStart(e, scheduledStart{method: method, at: stamp, since: since, fallback: fallback, why: why})
}

func (b *backupScheduler) recordStart(e console.ServerEntry, st scheduledStart) {
	b.recordStartWith(e, st, nil)
}

// recordStartWith is recordStart for the full read that stands in for a
// failed update: fell is that fallback's line, written under the same lock
// as the start. Written after it, a reader of ScheduleState between the two
// saw the full read, finished even when it fails fast, with no fallback
// line: the page for a moment, and a test for good, since it keeps the
// state it read (#3819).
func (b *backupScheduler) recordStartWith(e console.ServerEntry, st scheduledStart, fell *scheduledFallback) {
	b.mu.Lock()
	b.started[e.ID] = st
	if fell != nil {
		b.fallback[e.ID] = *fell
	}
	if st.fullCopy {
		// The timetable's full backup started: its missed-slot line ends,
		// and whatever a busy server left owed is paid.
		delete(b.fullMissed, e.ID)
		delete(b.fullOwed, e.ID)
	}
	b.mu.Unlock()
	if st.method == console.BackupMethodFull {
		// A full read started: whatever one the window held back is served
		// by it, or decided again at the next slot.
		b.fullReadWaitServed(e.ID)
	}
	slog.Info("snapshot schedule: started", "server", e.Name, "method", st.method, "every", e.BackupSchedule.Every, "full_copy", st.fullCopy)
}

// fallbackPoll is how often watchScheduled looks at its job. A var so tests
// make the watcher instant instead of waiting real seconds.
var fallbackPoll = time.Second

// watchScheduled follows the job started at stamp until it is terminal.
// Two jobs: ScheduleState copies a terminal outcome into the loop's view on
// READ, and this is the read that is guaranteed to happen, so a scheduled
// full backup that panicked (no history record, by the guard's contract)
// is on the page even if a manual job takes the slot before anyone loads
// it. And for an update from the recorded changes that failed, it takes a
// full backup at the same slot (fallBack). Any failure that PUBLISHED
// NOTHING qualifies, a crash included: the output is the same as a full
// backup's, and a backup is what the operator scheduled. An update whose
// fold finished and whose upload failed is the exception and takes no
// fallback (see the Published check below). Nothing is started when the
// daemon is shutting down, when the schedule was forgotten or a newer
// scheduled slot superseded this one (logged), or when another job took the
// supervisor slot before this job's end was seen (a recorded skip: the
// run history has the outcome unless the job crashed, but no fallback is
// taken for a job whose end nobody saw).
func (b *backupScheduler) watchScheduled(e console.ServerEntry, stamp, method string) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("snapshot schedule: watching a scheduled job panicked", "server", e.Name, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	t := time.NewTicker(fallbackPoll)
	defer t.Stop()
	for {
		<-t.C
		// Checked on every tick rather than as a select arm beside it: with
		// both ready, select picks either, and a fold that failed BECAUSE
		// the daemon is shutting down is not a refusal. A full read of
		// production is not how to shut down. Shutdown does not wait on
		// this goroutine, so leaving within a poll of the cancel is enough.
		if b.sup.ctx.Err() != nil {
			return
		}
		st := b.ScheduleState(e.ID)
		if st.LastStartedAt != stamp {
			slog.Info("snapshot schedule: stopped watching a scheduled job; the schedule was removed or a newer slot started",
				"server", e.Name, "method", method, "started", stamp)
			return
		}
		if st.Last == nil {
			// A cycle the #1689 gate skipped leaves no outcome on the slot,
			// deliberately: it restores what it displaced rather than
			// reporting a run that never happened. To the branch below that
			// reads exactly like a job whose end nobody saw, and the skip it
			// files would name another job as the cause. The slot IS
			// unproduced and a skip is the right record; only the reason
			// differs, and on a quiet server this is the reason every period.
			b.mu.Lock()
			since := b.started[e.ID].since
			b.mu.Unlock()
			// Guarded on the method as well as the stamp. A scheduled FULL
			// backup reads a different slot, so a stale gate-skip entry could
			// otherwise explain a dump with "nothing had been indexed". Not
			// reachable today; it costs nothing to make it structural.
			if method == console.BackupMethodRefresh && b.sup.refreshSkippedAsUnchanged(e.ID, since) {
				b.skip(e, time.Now().UTC(), "nothing had been indexed since the last snapshot, so this "+
					"slot had nothing to add to it")
				return
			}
			b.mu.Lock()
			fullCopy := b.started[e.ID].fullCopy
			b.mu.Unlock()
			if fullCopy {
				b.skip(e, time.Now().UTC(), console.FullCopySkipReason("another snapshot job took the server before the full read was "+
					"seen finishing; its result is in the run history unless it crashed"))
				return
			}
			b.skip(e, time.Now().UTC(), "another snapshot job took the server before the scheduled "+jobNoun(method)+
				" was seen finishing, so no full read could stand in for it; its result is in the run history unless it crashed")
			return
		}
		if st.Running {
			continue
		}
		// Published, not State: an update whose fold finished and whose UPLOAD
		// failed already produced the snapshot a backup would have produced,
		// and a full backup would have to clear the same upload gate that just
		// refused it. Falling back there answers one S3 permission error with a
		// full lock-and-read of production that publishes nothing new (#1539).
		// DiskRefused too (#1614): a full backup stages its dump and then writes
		// the converted backup into the same directory that just refused the
		// update, so on that disk it would fail the same way, after reading the
		// source in full.
		// ForeignSource too (#1684): the update was refused because the
		// snapshot it builds on is another writer's, and a full read would
		// publish into that same shared location. The slot says why instead.
		if method == console.BackupMethodRefresh && st.Last.State == "failed" && st.Last.ForeignSource {
			b.skip(e, time.Now().UTC(), "the update was refused and no full read stands in for it, because it would publish into the same location: "+st.Last.LastError)
			return
		}
		b.mu.Lock()
		own := b.started[e.ID]
		b.mu.Unlock()
		if own.at != stamp {
			own = scheduledStart{}
		}
		if method == console.BackupMethodRefresh && own.standsInForFull {
			// The update standing in for a failed full read. Whatever it
			// did, nothing else is started in this slot: a full read in its
			// place would be the one that just failed (#2586). Both runs are
			// in the history with their errors, so no skip is recorded: a
			// record per slot would push the real runs out of it, and the
			// slot did start, twice.
			if st.Last.State == "failed" {
				slog.Warn("snapshot schedule: the full read failed and the update taken in its place failed too; nothing else is started in this slot",
					"server", e.Name, "id", e.ID, "update_error", st.Last.LastError)
				return
			}
			b.standInNewTables(e, *st.Last)
			return
		}
		if method == console.BackupMethodRefresh && own.early && st.Last.State == "failed" && !b.slotSkippedSince(e.ID, own.at) {
			// Warn for what the slot will hit again and an operator must
			// see; Info for a refusal of the fill, which the slot does not.
			level := slog.LevelInfo
			if strings.HasPrefix(st.Last.LastError, "internal error") || st.Last.DiskRefused {
				level = slog.LevelWarn
			}
			slog.Log(context.Background(), level, "snapshot schedule: the update started before its slot did not go through; nothing reads the source in its place, and the next slot runs as usual",
				"server", e.Name, "id", e.ID, "error", st.Last.LastError)
			return
		}
		// An early update that a slot found running, and that then failed,
		// goes on below as that slot's update would: otherwise the slot it
		// displaced is lost, with nothing in its place until the next one.
		if method == console.BackupMethodRefresh && own.rereadFor != nil {
			// The read of some tables (#2640): its own end, whatever it did.
			b.afterReread(e, own, *st.Last)
			return
		}
		if method == console.BackupMethodRefresh && fullReadStandsIn(*st.Last) {
			if !b.fullReadCannotCure(e, *st.Last) {
				b.fallBack(e, *st.Last, false)
			}
		}
		if method == console.BackupMethodFull && updateStandsIn(own, *st.Last) {
			b.updateInstead(e, *st.Last)
		}
		if method == console.BackupMethodFull && st.Last.State == "succeeded" {
			b.noteFallbackReadOK(e.ID, stamp)
			// A full read brings every table up to date, as an update that
			// goes through does: a table refused after it is read alone
			// again (#2640), instead of waiting for the daily cap.
			b.forgetRereads(e.ID)
		}
		if method == console.BackupMethodRefresh && st.Last.State == "succeeded" {
			// An update went through: a full read the window held back in
			// place of a failed one is no longer owed. Not when this update
			// IS the one the window put in a full read's place: that full
			// read still waits, and clearing here would log the hold again
			// at every slot of a five-minute schedule.
			if !console.IsFullReadWaiting(own.updateWhy) {
				b.fullReadWaitServed(e.ID)
			}
			b.forgetRereads(e.ID)
			b.includeNewTables(e, *st.Last)
		}
		return
	}
}

// slotSkippedSince reports whether a slot of serverID was skipped as busy
// after the job started at stamp: a slot that found that job running. A
// slot skipped for any other reason is not one the job displaced.
func (b *backupScheduler) slotSkippedSince(serverID, stamp string) bool {
	started, err := time.Parse(time.RFC3339, stamp)
	if err != nil {
		return false
	}
	b.mu.Lock()
	at, ok := b.busySkipped[serverID]
	b.mu.Unlock()
	return ok && at.After(started)
}

// skipBusy is skip for a slot of the ordinary timetable that found another
// snapshot job running (busySkipped).
func (b *backupScheduler) skipBusy(e console.ServerEntry, now time.Time, reason string) {
	b.mu.Lock()
	b.busySkipped[e.ID] = now
	b.mu.Unlock()
	b.skip(e, now, reason)
}

// fullReadStandsIn reports whether a failed update is one a full read can
// stand in for. Not when the update published a snapshot and only its upload
// failed (#1539), and not when the disk refused it (#1614).
func fullReadStandsIn(last console.BaselineStatus) bool {
	return last.State == "failed" && !last.Published && !last.DiskRefused
}

// updateStandsIn reports whether a failed scheduled full read is one an
// update from the recorded changes can stand in for (#2586): one the
// cut-over chose over a possible update because it was measured cheaper,
// and that failed without publishing anything. Not one chosen because the
// index may be missing writes of the source ("window_age"): an update over
// the same index cannot settle that. Not a first backup, a full read
// standing in for a
// failed update (that update is what just failed), a full copy the
// timetable asked for, or a read refused on the disk or the destination,
// which an update writing to the same place would meet too.
func updateStandsIn(own scheduledStart, last console.BaselineStatus) bool {
	if own.method != console.BackupMethodFull || own.fallback || own.fullCopy {
		return false
	}
	if console.BackupWhyCode(own.why) != "window_measured" {
		return false
	}
	return last.State == "failed" && !last.Published && !last.DiskRefused && !last.ForeignSource
}

// updateInstead takes the update that stands in for a failed full read, at
// the slot the full read was scheduled for (#2586). A full read fails while
// the source holds a statement older than mydumper's guard (60 s), and a
// source used for long reports may hold one all the time; the cut-over
// would choose the full read again at every slot while the changes behind
// it, and so the cost of the update, keep growing. The update is slower but
// needs nothing from the source. The same checks as fallBack: the schedule
// as it is now, and the server still observed.
func (b *backupScheduler) updateInstead(e console.ServerEntry, failed console.BaselineStatus) {
	reason := failed.LastError
	cur, ok := b.reg.Get(e.ID)
	if !ok || cur.BackupSchedule == nil || cur.BackupSchedule.Identity() != e.BackupSchedule.Identity() {
		slog.Warn("snapshot schedule: the full read failed, but the schedule was removed or changed meanwhile; no update taken in its place",
			"server", e.Name, "reason", reason)
		return
	}
	e = cur
	now := time.Now().UTC()
	because := "the full read failed (" + reason + ")"
	if err := console.RebuildPossible(e, b.gates()); err != nil {
		b.skip(e, now, because+" and no update can be taken in its place: "+err.Error())
		return
	}
	if err := b.reg.WriteRefusal(e); err != nil {
		b.skip(e, now, because+" and no update can be taken in its place: "+err.Error())
		return
	}
	p, err := e.BackupSchedule.Parse()
	if err != nil {
		b.skip(e, now, because+" and the schedule could not be read: "+err.Error())
		return
	}
	b.mu.Lock()
	_, observed := b.seen[e.ID]
	b.mu.Unlock()
	if !observed {
		slog.Warn("snapshot schedule: the full read failed, but the schedule was removed meanwhile; no update taken", "server", e.Name)
		return
	}
	slog.Warn("snapshot schedule: the full read failed; updating from the recorded changes instead, although the update costs more",
		"server", e.Name, "id", e.ID, "reason", reason)
	stamp := now.Format(time.RFC3339)
	switch err := b.startRebuild(e, p, stamp, ""); {
	case err == nil:
		b.mu.Lock()
		if st, ok := b.started[e.ID]; ok && st.at == stamp {
			st.standsInForFull = true
			b.started[e.ID] = st
		}
		b.mu.Unlock()
		b.watch(e, stamp, console.BackupMethodRefresh)
	case errors.Is(err, console.ErrBaselineRunning):
		b.skip(e, now, because+" and another snapshot job was running when the update was tried")
	default:
		b.skip(e, now, because+" and the update could not start: "+err.Error())
	}
}

// standInNewTables is includeNewTables for the update that stood in for a
// failed full read: the same bookkeeping, and no full read for tables the
// update left out, since that is the read that just failed. A promise the
// planner made on the update's status ("a full read is being started") is
// withdrawn, so the page does not say a read started that did not.
func (b *backupScheduler) standInNewTables(e console.ServerEntry, done console.BaselineStatus) {
	b.mu.Lock()
	_, promised := b.newTablesPending[e.ID]
	delete(b.newTablesPending, e.ID)
	if len(done.NewTables) == 0 && done.NewTablesOmitted == 0 && done.NewTablesUnchecked == "" {
		delete(b.newTablesTried, e.ID)
	}
	b.mu.Unlock()
	if done.NewTablesAction == console.NewTablesActionFullRead && promised {
		slog.Info("snapshot schedule: the update left out tables created after the previous snapshot; no full read is taken for them in this slot, since the full read just failed",
			"server", e.Name, "id", e.ID, "tables", strings.Join(done.NewTables, ","))
		b.sup.withdrawNewTablesPromise(e.ID)
	}
}

// fallBack takes the full backup that stands in for a failed update, at
// the slot the update was scheduled for. The entry is re-read first: the
// update ran for minutes, and an operator who removed or changed the
// schedule meanwhile, perhaps because backups were misbehaving, must not
// get a full read of production from a schedule that no longer exists.
//
// When the update was refused for tables a read of their own fixes, that read
// is taken instead (#2640, rereadInstead), unless afterReread is the one
// calling: the read of some tables already failed, and failed is the update
// it stood in for.
func (b *backupScheduler) fallBack(e console.ServerEntry, failed console.BaselineStatus, afterReread bool) {
	reason := failed.LastError
	cur, ok := b.reg.Get(e.ID)
	if !ok || cur.BackupSchedule == nil || cur.BackupSchedule.Identity() != e.BackupSchedule.Identity() {
		slog.Warn("snapshot schedule: the update from the recorded changes failed, but the schedule was removed or changed meanwhile; no full read taken",
			"server", e.Name, "reason", reason)
		return
	}
	e = cur
	how := console.BackupWhyFoldRefusedPrefix
	if strings.HasPrefix(reason, "internal error") {
		how = console.BackupWhyFoldCrashedPrefix
	}
	because := how + " (" + reason + ")"
	now := time.Now().UTC()
	// The window for full reads DBTrail starts on its own (#3441), before
	// anything else: before the read of the refused tables alone, which
	// takes the same global lock and would otherwise mark them tried, and
	// before the daily cap, which a held read must not use up. Said on the
	// card and in the log only, like the cap: the update's own failure is in
	// the history at every slot already.
	if wait, win, held := b.fullReadHeld(e, fullReadClock(), how); held {
		b.noteSkip(e, now, because+"; "+console.FullReadAllowedAfter(win, wait.Until))
		return
	}
	// Before the daily cap: the read of some tables is not a read of the
	// server, so the cap neither holds it back nor counts it.
	if !afterReread && b.rereadInstead(e, failed, now) {
		return
	}
	if next, held := b.emergencyHeld(e.ID, now); held {
		// Said on the card (the skipped line) and in the log, not in the
		// history: the update's own failure is recorded at every slot, and a
		// record per slot here would push the real runs out of it.
		b.noteSkip(e, now, because+" and no full read is taken in its place: "+emergencyHeldWords(next))
		return
	}
	if err := console.FullBackupPossible(e, b.gates()); err != nil {
		b.skip(e, now, because+" and a full read cannot start here: "+err.Error())
		return
	}
	slog.Warn("snapshot schedule: "+how+", trying a full read instead", "server", e.Name, "reason", reason)
	// Last look before the trigger: Forget landing between the registry
	// read above and here drops the observation, and a full read of
	// production for a schedule that was just removed is the thing this
	// whole function exists to avoid.
	b.mu.Lock()
	_, observed := b.seen[e.ID]
	b.mu.Unlock()
	if !observed {
		slog.Warn("snapshot schedule: the update failed, but the schedule was removed meanwhile; no full read taken", "server", e.Name)
		return
	}
	stamp := now.Format(time.RFC3339)
	fell := scheduledFallback{at: stamp, reason: reason,
		tables: failed.Tables, refused: failed.Refused,
		refusedTables: failed.RefusedTables, refusedOmitted: failed.RefusedTablesOmitted}
	if b.startFullBackup(e, stamp, now, because, because, false, false, &fell) {
		b.noteEmergency(e.ID, now)
		// Watched like any other scheduled job, so its outcome reaches the
		// loop's view without a page load.
		b.watch(e, stamp, console.BackupMethodFull)
	}
}

// Forget implements console.BackupScheduleReporter: the schedule for
// serverID was removed, so its observation, last outcome, skip and fallback
// are dropped now rather than at the next tick. A schedule re-added within
// the minute starts silent and reports nothing stale.
func (b *backupScheduler) Forget(serverID string) {
	b.mu.Lock()
	delete(b.newTablesTried, serverID)
	delete(b.newTablesPending, serverID)
	delete(b.seen, serverID)
	delete(b.seenFull, serverID)
	delete(b.warned, serverID)
	delete(b.started, serverID)
	delete(b.skipped, serverID)
	delete(b.fullMissed, serverID)
	delete(b.fullOwed, serverID)
	delete(b.fallback, serverID)
	delete(b.rereadTried, serverID)
	delete(b.fullWait, serverID)
	delete(b.busySkipped, serverID)
	delete(b.windows, serverID)
	b.mu.Unlock()
	// The schedule is gone, and so is the bound of its reads of some tables.
	if h := b.sup.history; h != nil {
		if err := h.SetRereadsTried(serverID, nil); err != nil {
			slog.Warn("snapshot schedule: could not clear the record of tables read again alone for a removed schedule", "id", serverID, "error", err)
		}
	}
	// A schedule set again starts silent: its first skipped slot is said.
	b.sup.gateEdge.Resolve(unconfirmedSkipKey + serverID)
	b.sup.gateEdge.Resolve(unconfirmedUpdateKey + serverID)
}

// The conditions reportUnconfirmed says once: a slot skipped because the
// source cannot confirm a quiet index (#2659), and the update taken where
// that skip would lose the snapshot's place in the index.
const (
	unconfirmedSkipKey   = "unconfirmed-skip:"
	unconfirmedUpdateKey = "unconfirmed-update:"
)

// reportUnconfirmed says in the log, once per condition and server
// (gateEdge: on the first slot, again when the reason changes, and once a
// day while it lasts), that the slot is skipped because nothing was indexed
// since an old snapshot and the source cannot be asked; and once that the
// skipping ended. A quiet server is in this state at every slot, for days
// on a source that can never be asked, so a line per slot would be 288 a
// day on a five-minute schedule. The skip is on the Snapshots page at every
// slot all the same (skipQuietly). Info: nothing is known to be wrong, and
// where a read of the source failed the capture probe already said so at
// Warn.
//
// The skipping ends two ways, and each is said as an end, so that the next
// "no snapshot is made" line is a new start and never a second start with
// no end between them: a slot the rule decides as usual (a change was
// indexed, or the source answered), and the update taken because the
// snapshot cannot wait. After that update the snapshot is new, the slots
// are decided as usual until it passes the cut-over age, and the skipping
// starts again then if nothing else changed; the line says so, and says
// what happens when that update publishes nothing.
func (b *backupScheduler) reportUnconfirmed(e console.ServerEntry, method, why string) {
	skipKey, updateKey := unconfirmedSkipKey+e.ID, unconfirmedUpdateKey+e.ID
	switch {
	case method == console.BackupMethodSkip:
		b.sup.gateEdge.Resolve(updateKey)
		if b.sup.gateEdge.Fire(skipKey, why) {
			slog.Info("snapshot schedule: no snapshot is made at this slot, nor at the following ones while this lasts; the copy keeps the data it has. This line repeats once a day while it lasts, not at every slot",
				"server", e.Name, "id", e.ID, "reason", why)
		}
	case method == console.BackupMethodRefresh && console.IsUnconfirmedUpdate(why):
		ended := b.sup.gateEdge.Resolve(skipKey)
		fresh := b.sup.gateEdge.Fire(updateKey, why)
		// What the update does is not known here: it publishes a snapshot
		// (the re-anchoring fold), or its own gate finds nothing to add and
		// publishes none (the usual outcome when the reason is an index
		// that did not answer this probe). The line is true of both.
		switch {
		case ended:
			slog.Info("snapshot schedule: scheduled slots are no longer skipped: an update runs at this slot instead. If it publishes a snapshot, slots are skipped again once that snapshot is old enough; if it finds nothing to add, from the next slot. Either way only while nothing is indexed and the source still cannot be asked",
				"server", e.Name, "id", e.ID, "reason", why)
		case fresh:
			slog.Info("snapshot schedule: an update runs at this slot instead of skipping it",
				"server", e.Name, "id", e.ID, "reason", why)
		}
	default:
		b.sup.gateEdge.Resolve(updateKey)
		if b.sup.gateEdge.Resolve(skipKey) {
			slog.Info("snapshot schedule: scheduled slots are no longer skipped; they were while nothing was indexed and the source could not confirm that capture recorded everything it wrote",
				"server", e.Name, "id", e.ID, "next", jobNoun(method))
		}
	}
}

// skipQuietly is skip without its log line: the in-memory copy and the
// history, for a skip that repeats at every slot of a quiet server and is
// logged once per condition instead (reportUnconfirmed). The history keeps
// one record for the whole stretch, whose time moves to the newest slot
// (AppendSkip), since the reason carries no time of its own.
func (b *backupScheduler) skipQuietly(e console.ServerEntry, now time.Time, reason string) {
	stamp := now.Format(time.RFC3339)
	b.mu.Lock()
	b.skipped[e.ID] = scheduledSkip{at: stamp, reason: reason}
	b.mu.Unlock()
	b.recordSkip(e, stamp, reason)
}

// noteSkip is skip without the history write: the log and the in-memory
// copy the page reads when the history is unavailable.
func (b *backupScheduler) noteSkip(e console.ServerEntry, now time.Time, reason string) string {
	stamp := now.Format(time.RFC3339)
	slog.Warn("snapshot schedule: scheduled snapshot did not start", "server", e.Name, "reason", reason)
	b.mu.Lock()
	if console.IsFullCopySkip(reason) {
		b.fullMissed[e.ID] = scheduledSkip{at: stamp, reason: reason}
	} else {
		b.skipped[e.ID] = scheduledSkip{at: stamp, reason: reason}
	}
	b.mu.Unlock()
	return stamp
}

// jobNoun is the page's word for a producer.
func jobNoun(method string) string {
	if method == console.BackupMethodRefresh {
		return "update from the recorded changes"
	}
	return "full read"
}

// skip records a slot that did not start: in memory (the page's view when
// the history is unavailable), in the history (so it survives a restart)
// and in the log.
func (b *backupScheduler) skip(e console.ServerEntry, now time.Time, reason string) {
	b.recordSkip(e, b.noteSkip(e, now, reason), reason)
}

// recordSkip writes a skipped slot to the run history, when there is one.
func (b *backupScheduler) recordSkip(e console.ServerEntry, stamp, reason string) {
	if b.sup.history == nil {
		return
	}
	// Filed under the dump kind whatever the producer would have been. The
	// history's LastFullBackup walks records by this kind and relies on its
	// SkipReason guard to pass these over (#1721): a skip must never read
	// as a full backup's duration.
	_, err := b.sup.history.AppendSkip(console.BaselineRunRecord{
		ServerID: e.ID, ServerName: e.Name, Kind: console.BaselineRunDump, SkipReason: reason,
		StartedAt: stamp, FinishedAt: stamp,
	})
	if err != nil {
		slog.Warn("snapshot schedule: could not record the skip in the history", "server", e.Name, "error", err)
	}
}

// noteFallbackReadOK records that the full read a fallback started at stamp
// went through. Called by that read's own watcher, which starts after the
// fallback is recorded, so the two cannot race.
func (b *backupScheduler) noteFallbackReadOK(serverID, stamp string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if fb, ok := b.fallback[serverID]; ok && fb.at == stamp {
		fb.fullReadOK = true
		b.fallback[serverID] = fb
	}
}

// fullReadCannotCure decides whether a refused update gets its full read
// (#2006, #2007). It does not when the last fallback's full read went
// through and the update right after it was refused again for the same
// tables: a full read did not fix that, and taking one at every slot would
// read the whole database every few minutes for as long as it lasts. The
// update itself keeps running at each slot (it reads only the recorded
// changes), so the first one that goes through ends this. In memory only: a
// restart forgets it, and the first refusal after the restart gets one full
// read again before it stops.
func (b *backupScheduler) fullReadCannotCure(e console.ServerEntry, failed console.BaselineStatus) bool {
	now := time.Now().UTC().Format(time.RFC3339)
	b.mu.Lock()
	prev, ok := b.fallback[e.ID]
	if !ok || !prev.fullReadOK || !sameIncurableRefusal(prev.refusedTables, prev.refusedOmitted, failed.RefusedTables, failed.RefusedTablesOmitted) {
		b.mu.Unlock()
		return false
	}
	// Stopped for a day: one full read again. The match is on the reason's
	// words, and a refusal a full read does cure can still read the same
	// twice (a second change of the same kind right after the first); this
	// bounds what such a case costs to one day without a snapshot.
	if at, err := time.Parse(time.RFC3339, prev.stoppedAt); err == nil && time.Since(at) >= stuckRetryEvery {
		b.mu.Unlock()
		slog.Info("snapshot schedule: updates have been refused for a day with no full read; trying one full read again", "server", e.Name)
		return false
	}
	first := prev.stoppedAt == ""
	if first {
		prev.stoppedAt = now
	}
	prev.reason = failed.LastError
	prev.tables, prev.refused = failed.Tables, failed.Refused
	prev.refusedTables, prev.refusedOmitted = failed.RefusedTables, failed.RefusedTablesOmitted
	b.fallback[e.ID] = prev
	b.mu.Unlock()

	names := make([]string, len(failed.RefusedTables))
	for i, t := range failed.RefusedTables {
		names[i] = t.Name
	}
	slog.Warn("snapshot schedule: the update was refused again for the same tables right after a full read, so a full read does not fix it and none is taken in its place; no snapshot is published until the update goes through",
		"server", e.Name, "tables", names, "reason", failed.LastError, "since", prev.stoppedAt)
	if !first || b.sup.history == nil {
		return true
	}
	// Once, when it stops: the update's own failure is recorded at every
	// slot already, and this is the one fact those records do not say.
	if _, err := b.sup.history.AppendSkip(console.BaselineRunRecord{
		ServerID: e.ID, ServerName: e.Name, Kind: console.BaselineRunDump, SkipReason: stuckReason(names),
		StartedAt: now, FinishedAt: now,
	}); err != nil {
		slog.Warn("snapshot schedule: could not record in the history that full reads stopped", "server", e.Name, "error", err)
	}
	return true
}

// stuckRetryEvery is how long a stop lasts before one full read is tried
// again (fullReadCannotCure).
var stuckRetryEvery = 24 * time.Hour

// stuckReason is the history's sentence for a stop: plain words, no
// command, and the tables COUNTED, not named: a history reason reaches
// sessions whose data profile hides table names, and the page names them
// from the fallback, where they are withheld for such a session.
func stuckReason(names []string) string {
	what := "1 table"
	if len(names) != 1 {
		what = fmt.Sprintf("%d tables", len(names))
	}
	return "no full read taken: the update from the recorded changes was refused for " + what +
		" again right after a full read, so a full read does not fix it. No snapshot is published until the update goes through; one full read is tried again a day later"
}

// sameIncurableRefusal reports whether an update refused cur after a full
// read for nothing a full read can fix: every table it refused was refused
// before that full read with the same verdict and the same reason. The
// reason counts: the catch-all verdict "refused" also covers causes a full
// read does cure (a primary-key change inside the window), and a new one of
// those reads differently. A schema change and a capture
// gap are about events inside the update's window, which a full read moves
// past, so seeing one again means a NEW one, and it gets its full read. A
// list cut short (omitted > 0) cannot be compared, and a new table in it is
// a new reason: both fall back.
func sameIncurableRefusal(prev []console.RefusedTable, prevOmitted int, cur []console.RefusedTable, curOmitted int) bool {
	if len(cur) == 0 || prevOmitted > 0 || curOmitted > 0 {
		return false
	}
	// A renumbering refusal (#2160) names the positions it compared, which
	// move on every run: the same refusal is the same table and verdict.
	key := func(t console.RefusedTable) console.RefusedTable {
		if t.Verdict == reconstruct.RefreshVerdictRefusedRenumbered {
			t.Reason = ""
		}
		return t
	}
	before := make(map[console.RefusedTable]bool, len(prev))
	for _, t := range prev {
		before[key(t)] = true
	}
	for _, t := range cur {
		switch t.Verdict {
		case reconstruct.RefreshVerdictRefusedDDL, reconstruct.RefreshVerdictRefusedGap:
			return false
		}
		if !before[key(t)] {
			return false
		}
	}
	return true
}

// emergencyCap is the most often the schedule reads a server in full in place
// of an update (#2006): a full read standing in for a refused or crashed
// update. At most one per this long, so a cause no full read cures costs one
// read of production a day, not one per slot. Full reads the operator asked
// for (the full-copy timetable, a schedule that always reads in full, "Read
// database now") are not emergency reads: they neither count nor wait. Nor
// are full reads that include new tables (#1993): a new table is not in the
// copy until one runs, so they have their own bound (newTablesHeld) and
// neither count toward this cap nor wait for it.
var emergencyCap = 24 * time.Hour

// emergencySlack is taken off the cap so a daily schedule gets its daily
// emergency read: the read starts after the update fails, and an update that
// takes a minute less tomorrow would otherwise land just inside the day and
// push the read to the day after.
const emergencySlack = time.Hour

// noteEmergency records that an emergency full read started now: in memory,
// and durably in the run history before the read runs, so a read the daemon
// dies in still counts after a restart.
func (b *backupScheduler) noteEmergency(serverID string, now time.Time) {
	b.mu.Lock()
	b.emergency[serverID] = now
	b.mu.Unlock()
	if b.sup.history != nil {
		if err := b.sup.history.NoteEmergencyStart(serverID, now.UTC().Format(time.RFC3339)); err != nil {
			slog.Warn("snapshot schedule: could not record the start of an emergency full read; after a restart the daily cap may allow one more", "id", serverID, "error", err)
		}
	}
}

// emergencyHeld reports whether the cap holds back an emergency full read at
// now, and when the next is allowed. The newest emergency read is the latest
// of this process's own start, the start the history recorded as it began,
// and the history's newest scheduled full read with an emergency reason,
// failed ones included (a read that fails every time is the loop the cap
// exists for).
func (b *backupScheduler) emergencyHeld(serverID string, now time.Time) (next time.Time, held bool) {
	b.mu.Lock()
	last := b.emergency[serverID]
	b.mu.Unlock()
	later := func(stamp string) {
		if at, err := time.Parse(time.RFC3339, stamp); err == nil && at.After(last) {
			last = at
		}
	}
	if h := b.sup.history; h != nil {
		later(h.EmergencyStarted(serverID))
		for _, r := range h.List(serverID) {
			if r.Kind == console.BaselineRunDump && r.SkipReason == "" && r.Trigger == console.BaselineRunTriggerScheduled && console.IsEmergencyWhyCode(r.WhyCode) {
				later(r.StartedAt)
			}
		}
	}
	if last.IsZero() || emergencyCap <= 0 {
		return time.Time{}, false
	}
	next = last.Add(emergencyCap - emergencySlack)
	return next, now.Before(next)
}

// emergencyHeldWords says the cap in the page's words.
func emergencyHeldWords(next time.Time) string {
	return "DBTrail reads this server in full in place of a failed update at most once a day, and the last such read was less than a day ago; " +
		"the next one is allowed after " + next.UTC().Format("2006-01-02 15:04") + " UTC"
}
