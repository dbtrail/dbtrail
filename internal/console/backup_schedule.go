package console

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// Backup schedule (#1442): a per-server timer for unattended backups. Stored
// on the server's registry entry, edited from the Snapshots page, and consumed
// by the watch daemon's schedule loop, which reads the registry every tick so
// a schedule saved from the page applies without a restart. (The registry is
// in memory once loaded: a schedule typed into the file by hand is seen after
// the next start.)
//
// The operator picks WHEN. HOW is the daemon's decision, made per slot
// (ChooseBackupMethod): the two producers this daemon has, a full backup from
// the source and a rebuild of the newest backup from the recorded change
// history, publish the same thing, a new backup in the list, and which one is
// right depends on facts the operator should not have to track: whether a
// previous backup exists to rebuild from, whether this server has a local
// directory for the fold to write into, whether the recorded history has a
// gap or a schema change in the window. The first cut put that choice in a dropdown; the
// product owner's verdict was that it asked the user to understand the fold
// to do something they think of as "snapshots every night".
//
// The grid is FIXED, not relative to the last run: slots sit at
// epoch + At + k*Every for every integer k. "every 1d at 03:00" is 03:00 UTC
// daily, "every 6h at 03:00" is 03:00/09:00/15:00/21:00, and the next run is
// computable from the clock alone, which is what lets the page show it and
// what keeps a restart from shifting the whole schedule to whenever the
// daemon happened to come back.

// BackupMethod values name the producer a scheduled run used. They are the
// wire format of a run's method on the Snapshots page, not an input.
const (
	// BackupMethodFull is a full backup from the source database (mydumper,
	// or pgbaseline for PostgreSQL): the same job the Create backup button
	// runs. It reads production and needs the console's baseline-creation
	// opt-in; when the server has an S3 destination it uploads there.
	BackupMethodFull = "backup"
	// BackupMethodRefresh rebuilds the newest backup from the recorded change
	// history alone (the same fold as --baseline-refresh-interval), reading
	// nothing from the source. It needs the server's own local directory to
	// write into; the previous backup it reads may be in the bucket, and on
	// a server whose backups go to S3 the scheduled path uploads its result
	// there afterwards (#1539).
	BackupMethodRefresh = "refresh"
	// BackupMethodSkip is no run at all: the slot makes neither a full
	// backup nor an update, and the previous snapshot stays the newest
	// (#2659). Chosen only by WindowChoice, for a quiet index the source
	// cannot vouch for; the reason travels as the choice's why.
	BackupMethodSkip = "skip"
)

// BackupScheduleMinEvery is the shortest interval a schedule accepts: a
// sanity bound a few ticks above the loop's one-minute clock, not a
// protection. It was 15m until #1620, when a server that folds from S3
// wanted the cadence of a reporting copy. The floor does NOT stop the two
// costs that number once guarded against: a server with no previous backup
// takes a FULL backup on its first slot (ChooseBackupMethod), a server whose
// snapshots go only to S3 downloads, rewrites and re-uploads every CHANGED
// table at every slot (#2212; unchanged ones are copied inside S3), and a
// local-only server keeps every snapshot it publishes. All are said out loud instead, at save and
// at boot (warnBackupScheduleRate and its twin in backup_schedule_api.go)
// and on the card as the 30-day count, so the operator reads the rate before
// the source or the disk does.
const BackupScheduleMinEvery = 5 * time.Minute

// backupScheduleMinEveryText is the floor as an operator types it, for the
// refusal message. Kept next to the constant so the two cannot drift apart
// unnoticed (a test pins them equal).
const backupScheduleMinEveryText = "5m"

// BackupSchedule is the per-server schedule as stored in the registry. The
// fields hold the operator-typed strings so they round-trip exactly; Parse
// turns them into durations with the same grammar as the daemon flags.
type BackupSchedule struct {
	// Every is the interval: Nm, Nh or Nd (cliutil.ParseInterval).
	Every string `yaml:"every"`
	// At is the UTC clock time the grid is aligned to, HH:MM. Empty means
	// 00:00. For whole days (1d, 7d) it is the time of day the backup runs;
	// for an interval that divides a day (6h, 15m) it is the alignment of the
	// slots; an interval that does not divide a day evenly (5h, 36h) drifts
	// through the day, and the page shows the next run so that is visible.
	At string `yaml:"at,omitempty"`
	// FullEvery is an optional second timetable (#1564), in the same grammar
	// as Every and on the same At: at each of its slots the run is a full
	// backup from the source, whatever ChooseBackupMethod would pick. The
	// automatic choice only takes a full backup when an update cannot serve
	// (a first backup, a gap, a schema change), which are faults or firsts;
	// this is the operator asking for one: a read of the database on a stated
	// cadence that does not rest on any earlier backup or on the recorded
	// changes, which cuts the chain of updates and whatever it inherited.
	// Empty for none. At least Every: a full copy takes a scheduled run's
	// place, so asking for more of them than runs is asking for every run to
	// be one, which Every already says.
	FullEvery string `yaml:"full_every,omitempty"`
	// FullSince is when the operator set FullEvery to its current value
	// (RFC3339 UTC), stamped by the API, never by the operator. It bounds what
	// the page reports about the timetable: a miss recorded under an earlier
	// timetable, or before one existed, is not this one's, and a slot before
	// it never belonged to it (the boot check that records a slot missed
	// while the daemon was down relies on that). Empty on a schedule saved
	// without it: nothing is bounded, and the boot check stays silent rather
	// than guess. Not part of Identity: saving the same timetable again does
	// not restart its grid.
	FullSince string `yaml:"full_since,omitempty"`
	// UploadEvery is how often a run sends its snapshot to the server's S3
	// destination (#2596), in the same grammar as Every. Empty means every
	// run, which is what a schedule saved before it did. Otherwise a run
	// sends only when the bucket holds no snapshot from the current slot of
	// this grid (UploadDue), and the snapshots in between stay on this
	// machine, marked as held there on purpose (baseline.MarkUploadHeld). At
	// least Every. Not part of Identity: where the snapshots go does not
	// move when they are made.
	UploadEvery string `yaml:"upload_every,omitempty"`
	// UploadEachUpdate records that an empty UploadEvery, each update, was
	// in force beside an S3 destination when the destination was removed
	// (#2675, rememberEachUpdate). Without a destination an empty interval
	// is no choice, since there is nothing to send, so a destination added
	// later starts the default interval (startUploadIntervalWithFirstDestination);
	// this keeps each update for a server that had it. Only meaningful with
	// UploadEvery empty: Normalized drops it otherwise.
	UploadEachUpdate bool `yaml:"upload_each_update,omitempty"`
	// FullReadsBetween is the stretch of the UTC day in which a full read
	// DBTrail decides on its own may start (#3441), HH:MM-HH:MM; empty for
	// any hour. See FullReadWindow. Not part of Identity: it moves no slot.
	FullReadsBetween string `yaml:"full_reads_between,omitempty"`
	// Extra preserves future keys the way ServerEntry.Extra does.
	Extra map[string]any `yaml:",inline"`
}

// Identity is the schedule as a comparable string (every|at, with the
// defaults resolved), for a consumer that must notice a CHANGED schedule: the
// loop treats an edit as a new schedule, so the "first observation is silent"
// rule covers edits the way it covers adds. Unparseable schedules identify
// by their raw fields.
func (b BackupSchedule) Identity() string {
	if n, err := b.Normalized(); err == nil {
		return n.Every + "|" + n.At + fullIdentity(n.FullEvery)
	}
	return b.Every + "|" + b.At + fullIdentity(b.FullEvery)
}

// fullIdentity is the full-copy half of Identity, empty without one so a
// schedule that never had a full copy keeps the identity it always had.
func fullIdentity(fullEvery string) string {
	if fullEvery == "" {
		return ""
	}
	return "|full " + fullEvery
}

// ParsedBackupSchedule is a validated schedule, ready for slot arithmetic.
type ParsedBackupSchedule struct {
	Every time.Duration
	At    time.Duration // offset from midnight UTC
	// FullEvery is the full-copy timetable (#1564); 0 for none.
	FullEvery time.Duration
	// UploadEvery is the upload grid (#2596); 0 sends at every run.
	UploadEvery time.Duration
	// FullReads is the window for full reads DBTrail starts on its own
	// (#3441); the zero value allows every hour.
	FullReads FullReadWindow
}

// BackupsPer30Days is how many backups this schedule publishes in 30 days:
// every one a full-table snapshot, and on a server without an S3
// destination none of them ever removed automatically. A full-backup
// timetable (#1564) adds the full backups that do not land on a run (the two
// grids share their anchor, so they coincide every lcm(Every, FullEvery)).
func (p ParsedBackupSchedule) BackupsPer30Days() int64 {
	if p.Every <= 0 {
		return 0
	}
	const month = 30 * 24 * time.Hour
	n := int64(month / p.Every)
	if p.FullEvery > 0 {
		n += int64(month/p.FullEvery) - int64(month/lcmDuration(p.Every, p.FullEvery))
	}
	return n
}

func lcmDuration(a, b time.Duration) time.Duration {
	x, y := a, b
	for y != 0 {
		x, y = y, x%y
	}
	return a / x * b
}

// Parse validates the schedule and resolves its defaults. Every error names
// the field and the accepted grammar, because the message is what the Backups
// page shows back.
func (b BackupSchedule) Parse() (ParsedBackupSchedule, error) {
	var p ParsedBackupSchedule
	every, err := cliutil.ParseInterval(strings.TrimSpace(b.Every))
	if err != nil {
		return p, fmt.Errorf("every: %w", err)
	}
	if every < BackupScheduleMinEvery {
		return p, fmt.Errorf("every: %s is too often; the shortest schedule is %s",
			strings.TrimSpace(b.Every), backupScheduleMinEveryText)
	}
	at, err := parseClockTime(b.At)
	if err != nil {
		return p, fmt.Errorf("at: %w", err)
	}
	var full time.Duration
	if raw := strings.TrimSpace(b.FullEvery); raw != "" {
		if full, err = cliutil.ParseInterval(raw); err != nil {
			return p, fmt.Errorf("full read every: %w", err)
		}
		if full < every {
			return p, fmt.Errorf("full read every: %s is more often than the schedule runs (every %s); set it to %s or more, or set every to %s",
				raw, strings.TrimSpace(b.Every), strings.TrimSpace(b.Every), raw)
		}
	}
	var upload time.Duration
	if raw := strings.TrimSpace(b.UploadEvery); raw != "" {
		if upload, err = cliutil.ParseInterval(raw); err != nil {
			return p, fmt.Errorf("send to S3 every: %w", err)
		}
		if upload < every {
			return p, fmt.Errorf("send to S3 every: %s is more often than the schedule runs (every %s); set it to %s or more",
				raw, strings.TrimSpace(b.Every), strings.TrimSpace(b.Every))
		}
	}
	win, err := ParseFullReadWindow(b.FullReadsBetween)
	if err != nil {
		return p, fmt.Errorf("full reads between: %w", err)
	}
	return ParsedBackupSchedule{Every: every, At: at, FullEvery: full, UploadEvery: upload, FullReads: win}, nil
}

// Normalized returns the schedule with its defaults spelled out, for storage:
// "" becomes "00:00", so the file says what runs.
func (b BackupSchedule) Normalized() (BackupSchedule, error) {
	p, err := b.Parse()
	if err != nil {
		return BackupSchedule{}, err
	}
	return BackupSchedule{
		Every:       strings.TrimSpace(b.Every),
		At:          formatClockTime(p.At),
		FullEvery:   strings.TrimSpace(b.FullEvery),
		FullSince:   b.FullSince,
		UploadEvery: strings.TrimSpace(b.UploadEvery),
		// The record that each update was chosen (#2675) means nothing
		// beside an interval.
		UploadEachUpdate: b.UploadEachUpdate && strings.TrimSpace(b.UploadEvery) == "",
		// Stored as the grammar spells it: " 2:00 - 5:00 " is 02:00-05:00.
		FullReadsBetween: p.FullReads.String(),
		Extra:            b.Extra,
	}, nil
}

// parseClockTime parses HH:MM (24h, UTC) into an offset from midnight. Empty
// is midnight.
func parseClockTime(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	hh, mm, ok := strings.Cut(s, ":")
	if !ok || len(hh) == 0 || len(hh) > 2 || len(mm) != 2 {
		return 0, fmt.Errorf("%q is not a time of day; use HH:MM in UTC, e.g. 03:00", s)
	}
	h, err1 := strconv.Atoi(hh)
	m, err2 := strconv.Atoi(mm)
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, fmt.Errorf("%q is not a time of day; use HH:MM in UTC, e.g. 03:00", s)
	}
	return time.Duration(h)*time.Hour + time.Duration(m)*time.Minute, nil
}

func formatClockTime(d time.Duration) string {
	return fmt.Sprintf("%02d:%02d", int(d.Hours()), int(d.Minutes())%60)
}

// scheduleEpoch anchors the slot grid. Any fixed instant at midnight UTC
// works; the Unix epoch is the one nobody has to look up.
var scheduleEpoch = time.Unix(0, 0).UTC()

// SlotAtOrBefore returns the latest slot at or before now.
func (p ParsedBackupSchedule) SlotAtOrBefore(now time.Time) time.Time {
	return gridSlotAtOrBefore(p.At, p.Every, now)
}

// NextRun returns the first slot strictly after now.
func (p ParsedBackupSchedule) NextRun(now time.Time) time.Time {
	return p.SlotAtOrBefore(now).Add(p.Every)
}

// FullSlotAtOrBefore and NextFullRun are SlotAtOrBefore and NextRun on the
// full-copy timetable (#1564): the same fixed grid, anchored on the same At,
// stepped by FullEvery. Zero without one. Because both grids share the
// anchor, a FullEvery that is a whole multiple of Every lands every full copy
// ON a scheduled run, and that run is the full copy; any other FullEvery puts
// some full copies between runs, as runs of their own.
func (p ParsedBackupSchedule) FullSlotAtOrBefore(now time.Time) time.Time {
	if p.FullEvery <= 0 {
		return time.Time{}
	}
	return gridSlotAtOrBefore(p.At, p.FullEvery, now)
}

func (p ParsedBackupSchedule) NextFullRun(now time.Time) time.Time {
	if p.FullEvery <= 0 {
		return time.Time{}
	}
	return p.FullSlotAtOrBefore(now).Add(p.FullEvery)
}

// UploadDue reports whether a run publishing the snapshot of instant at sends
// it to S3 (#2596). newest is the bucket's newest snapshot and listed whether
// the bucket could be listed at all.
//
// Due when the bucket holds nothing from the upload slot at or before at: a
// fixed grid on the schedule's At, like the full-copy one, so a 1h interval
// sends at the first run of each hour rather than an hour after the last
// send, which would slip by one update every time. Compared against the
// snapshot instant, not the clock, because that is what names the snapshot
// in the bucket. A bucket that could not be listed, or holds nothing, is due:
// the doubt goes to sending.
func (p ParsedBackupSchedule) UploadDue(at, newest time.Time, listed bool) bool {
	if p.UploadEvery <= 0 || !listed || newest.IsZero() {
		return true
	}
	return newest.Before(gridSlotAtOrBefore(p.At, p.UploadEvery, at))
}

// FullCopiesPer30Days is how many full copies the full-copy timetable asks
// for in 30 days: each one a full read of the source database.
func (p ParsedBackupSchedule) FullCopiesPer30Days() int64 {
	if p.FullEvery <= 0 {
		return 0
	}
	return int64(30 * 24 * time.Hour / p.FullEvery)
}

// gridSlotAtOrBefore is the latest instant epoch + at + k*every at or before now.
func gridSlotAtOrBefore(at, every time.Duration, now time.Time) time.Time {
	base := scheduleEpoch.Add(at)
	elapsed := now.UTC().Sub(base)
	k := elapsed / every
	if elapsed < 0 && elapsed%every != 0 {
		k-- // integer division truncates toward zero; the grid wants the floor
	}
	return base.Add(k * every)
}

// ErrBackupScheduleNotRunnable is the class of every "this schedule cannot run
// on this daemon as configured" refusal; errors.Is matches it. The reason is
// carried separately (ScheduleRefusal) because it is what the page shows.
var ErrBackupScheduleNotRunnable = errors.New("the schedule cannot run")

// ScheduleRefusal is CheckBackupSchedule's error: the class plus the reason.
type ScheduleRefusal struct{ Reason string }

func (r *ScheduleRefusal) Error() string {
	return ErrBackupScheduleNotRunnable.Error() + ": " + r.Reason
}

// Is makes errors.Is(err, ErrBackupScheduleNotRunnable) true.
func (r *ScheduleRefusal) Is(target error) bool { return target == ErrBackupScheduleNotRunnable }

func notRunnable(reason string) error { return &ScheduleRefusal{Reason: reason} }

// RefusalReason returns the reason inside a ScheduleRefusal, or the whole
// message for any other error.
func RefusalReason(err error) string {
	var r *ScheduleRefusal
	if errors.As(err, &r) {
		return r.Reason
	}
	return err.Error()
}

// The refusal texts the checker and the schedule endpoints share, so a saved
// schedule is reported with the same words a write is refused with.
const (
	scheduleRefusalReadOnly = "scheduled snapshots run in the DBTrail service (CLI: bintrail-console watch); this DBTrail is read-only"
	scheduleRefusalNoLoop   = "snapshot features are turned off here: BINTRAIL_CONSOLE_BASELINE_TRIGGER is not set to 1 and no refresh interval is set (CLI: --baseline-refresh-interval), so nothing can run a schedule"
	scheduleRefusalNoDumps  = "creating snapshots from the web interface is turned off here (BINTRAIL_CONSOLE_BASELINE_TRIGGER is not set to 1)"
)

// BackupScheduleGates is what the daemon can do, as the schedule checker
// needs to know it. Decided at boot, except FullBackupsErr, which follows the
// lock mode a dump would use each time the gates are built.
type BackupScheduleGates struct {
	// LoopRunning: this process runs the schedule loop at all (a watch daemon
	// with a baseline supervisor).
	LoopRunning bool
	// FullBackups: this process may take full backups from the source (the
	// baseline-creation opt-in). A rebuild does not need it.
	FullBackups bool
	// FullBackupsErr, when set, is why a full backup cannot START even with
	// the opt-in on: the lock-mode misconfiguration the supervisor refuses
	// every MySQL dump with. Read when the gates are built, so a lock mode
	// fixed from Backup settings clears it without a restart.
	FullBackupsErr string
	// ReadOnlyConsole: this process is the standalone `serve` console, which
	// runs no loop of any kind; names the daemon in the reason.
	ReadOnlyConsole bool
	// Window measures what an update would have to fold for one server, so
	// ChooseBackupMethod can cut over to a full backup when the update is
	// the dearer producer (#1721). Nil: never cut over (a process with no
	// measurements, or a test).
	Window BackupWindowProbe
	// WriteRefusal is why e may not write snapshots at all: its location is
	// one another server writes too (#1684, Registry.WriteRefusal). It beats
	// every producer, the update included. Nil: no such check (a test).
	WriteRefusal func(ServerEntry) error
}

// writeRefused applies gates.WriteRefusal, nil-safe.
func (g BackupScheduleGates) writeRefused(e ServerEntry) error {
	if g.WriteRefusal == nil {
		return nil
	}
	return g.WriteRefusal(e)
}

// BackupWindow is what a scheduled update would have to fold, as the daemon
// measured it. Every field may be unknown, and the rule (CutoverToFull)
// says which combinations it can decide on.
type BackupWindow struct {
	// Anchor is the previous snapshot's instant (the one an update would
	// start from); zero when unknown.
	Anchor time.Time
	// AnchorFullFinished is when the full backup that published Anchor
	// finished, when one did and this daemon recorded it; zero otherwise. A
	// full backup's snapshot is named for the instant its dump STARTED, so
	// its anchor is already as old as the backup took when the next slot
	// comes, and the anchor's age is counted from here instead (#1737): the
	// time a full backup took is not time the schedule fell behind.
	AnchorFullFinished time.Time
	// Capture says whether the source has written anything the capture has
	// not checkpointed (#1791): CaptureCaughtUp, CaptureBehind,
	// CaptureSuspect, CaptureUnaskable, or empty when the capture was not
	// confirmed and none of those was established. Empty is decided like
	// evidence, the full read: it is what a reason nobody classified gets.
	// The daemon asks only when it matters, nothing indexed since
	// the anchor (Events == 0) on an anchor past the cut-over age, because
	// from the index alone "the source wrote nothing" and "the capture
	// stopped" are the same observation (#1223): the binlog syncer retries
	// without limit and the checkpoint ticker keeps stamping while it does.
	// CaptureDetail says why, for the reason line, when not caught up.
	Capture       string
	CaptureDetail string
	// CanWait says that leaving the previous snapshot as it is costs
	// nothing later (#2659): its readers start safely inside the hours the
	// index still keeps, no table was created since it and no capture loss
	// is on record since it. The daemon establishes it only where the slot
	// could be skipped (nothing indexed since an anchor past the cut-over
	// age, and CaptureUnaskable). False when any of the three
	// fails or could not be read, with CannotWaitWhy saying which: the
	// update then runs, as it does under the daemon-wide refresh gate
	// (#1689), since a snapshot left to fall out of the index's retention
	// could not be updated when a change finally arrives.
	CanWait       bool
	CannotWaitWhy string
	// Events is how far the index's high-water mark has moved since the
	// anchor; negative when unknown (no mark on record for THIS anchor, or
	// the index did not answer). It counts every source writing to that
	// index and any rows a resumed capture re-inserted, not the rows this
	// server's fold would apply: the same over-count is in the rate, so the
	// two cancel while the traffic mix holds.
	Events int64
	// FoldFixed and FoldRate model what an update costs from the run
	// history: fixed seconds every update pays (starting DuckDB, reading
	// every table's previous Parquet, fetching it from the bucket) plus one
	// second per FoldRate events. Zero when unknown, which UpdateModel
	// decides five ways: fewer than two measured updates, or the runs'
	// times beyond the shortest under a tenth of their total (a quiet
	// server: every update costs the fixed cost), or their events beyond
	// the shortest under a tenth of a typical run's (a steady load: every
	// update applies the same), or a marginal rate under a tenth of the
	// shortest run's whole rate (noise in the denominator, #1736), or no
	// run that applied at least ten thousand events more than the shortest
	// (a quiet server whose one slightly larger update took a noisy while
	// longer, #1738). Those cover a flat axis, a noisy denominator and a
	// small one; they do not cover noise that happens to line up with a
	// wide spread of events, which only more samples dilute. A rate read
	// off any of them would be an artefact that cuts over on every burst,
	// or on every slot. FoldFixed alone still decides one thing without a
	// rate: an update whose cheapest measured run already took longer than
	// the last full backup.
	FoldFixed time.Duration
	FoldRate  float64
	// UnmeasuredSinceFull: no measured update was recorded after the newest
	// full backup, so the model (FoldFixed, FoldRate, Proven) is older than
	// it, and it may not choose a full backup (#1737); it may still say
	// "update". Without this, a full backup the model chose was followed by
	// one unmeasured update, and the slot after that chose a full backup on
	// the same numbers again: a rate that had gone wrong could never be
	// corrected. False (the zero value) when a measured update is newer, or
	// when there is no full backup on record.
	UnmeasuredSinceFull bool
	// Proven is the largest number of events one of the newest five
	// measured updates (the model's own sample) applied in less time than
	// the last full backup took. An update up to BackupProvenMargin times
	// that size is not cut over on the estimate: evidence beats the model,
	// with a margin for the few thousand events each window carries over
	// the last (#1736).
	Proven int64
	// LastFull is how long the last successful full backup took; zero when
	// there is none on record.
	LastFull time.Duration
}

// Capture values (BackupWindow.Capture).
const (
	// CaptureCaughtUp: the capture has checkpointed everything the source has
	// written, so an index that recorded nothing means the source changed
	// nothing.
	CaptureCaughtUp = "caught_up"
	// CaptureBehind: the source has written past the capture's checkpoint.
	CaptureBehind = "behind"
	// CaptureSuspect: the capture is not confirmed caught up, and something
	// on record says the index is missing changes: a capture loss since the
	// previous snapshot, rows the capture dropped that no full backup has
	// read since, or a capture holding transactions the source does not
	// have. Evidence like CaptureBehind, and decided like it.
	CaptureSuspect = "suspect"
	// CaptureUnaskable: the source cannot be asked whether the capture holds
	// everything it wrote, for one of the reasons the daemon lists for that
	// (a PostgreSQL or MariaDB source, a position-mode capture, an index on
	// the source server, a source that did not answer, an index with no
	// capture on record), and nothing says a change was missed. The one
	// state in which a slot is skipped (WindowChoice). Never the default:
	// the daemon sets it only for a reason on its list.
	CaptureUnaskable = "unaskable"
	// CaptureUnread: the index did not give the capture's record (it did
	// not answer, or the read failed), so nothing was learned about the
	// source, and the record is where a loss would show. The update runs,
	// as it did before the skip existed, and its why says it was the index
	// that was not read.
	CaptureUnread = "unread"
)

// BackupWindowProbe measures the window for e whose previous snapshot is
// anchor. It runs on every decision, page loads included, so it must be
// cheap and must answer "unknown" rather than block.
type BackupWindowProbe func(ctx context.Context, e ServerEntry, anchor time.Time) BackupWindow

// BackupCutoverMinAge is the floor of BackupCutoverAge: two hours, so a
// five-minute schedule is not asked about its capture at every quiet slot;
// six intervals above that, so a daily schedule's normal one-day window is
// never "old".
const BackupCutoverMinAge = 2 * time.Hour

// BackupCutoverAge is how old the previous snapshot has to be, on a schedule
// that fires every interval (zero interval: the floor), before an index that
// recorded nothing since it is doubted (CutoverToFull). It was once the age
// past which any unmeasured update became a full read (#1721); age alone no
// longer chooses one (#2659).
func BackupCutoverAge(interval time.Duration) time.Duration {
	return max(BackupCutoverMinAge, 6*interval)
}

// BackupProvenMargin is how far past the largest update proven cheaper
// than a full backup (BackupWindow.Proven) the count may go before the
// estimate is believed over that evidence (#1736). A strict "more events
// than ever proven" was passed by a few thousand events at every slot of a
// steady load, where each window carries slightly more than the last, and
// the estimate it then believed was an artefact; within this margin the
// proven cost is the better evidence.
const BackupProvenMargin = 1.5

// BackupFullCostFactor and BackupFullCostFloor are the margin by which an
// update must cost more than the last full read before a full read is taken
// on cost (#2181): more than BackupFullCostFactor times as long AND more than
// BackupFullCostFloor longer. A full read loads the production source and an
// update does not, so when the two cost about the same the update wins.
//
// The factor: both sides are single measurements that move with the network
// (an update on an S3 destination is a few dozen requests, measured at
// 190 ms each on one install and much less elsewhere), so only a doubling
// is a difference the next measurement will not erase. The floor: below
// 30 s the gap is a tenth of the shortest schedule interval (5 minutes) or
// less, so the update cannot be what makes a slot run late, and reading
// production to save it is the wrong trade. Measured on that source: 15 s
// against 6 s (2.5 times, 9 s more) is now an update; a two-minute update
// against a six-second full read is still a full read.
const (
	BackupFullCostFactor = 2.0
	BackupFullCostFloor  = 30 * time.Second
)

// backupFullCostMarginWords is the margin, said in the reason line.
const backupFullCostMarginWords = "more than twice and over 30s longer than"

// updateClearlyDearer reports whether an update of updateSec seconds costs
// clearly more than a full read of fullSec: past both halves of the margin.
func updateClearlyDearer(updateSec, fullSec float64) bool {
	return updateSec > BackupFullCostFactor*fullSec && updateSec > fullSec+BackupFullCostFloor.Seconds()
}

// CutoverToFull is the why for a FULL backup instead of an update, or "" to
// update. A full read reads every row of the source and takes a lock, so it
// is chosen on evidence only (#2659), and there are three kinds:
//
//   - the estimate (#1721): with the events since the anchor, a measured
//     fold rate and a last full backup on record, the update is cut over when
//     its estimate is clearly dearer than that full backup
//     (updateClearlyDearer, #2181) and no update of about this size was done
//     cheaper (BackupProvenMargin, #1736). The estimate is crude on purpose
//     (events x rate): it decides between two producers, not a schedule;
//   - the fixed cost (#1736): with no estimate (no rate, or a rate and an
//     unknown count, #2674), when even the cheapest measured update took
//     clearly longer than the last full backup;
//   - an index that is missing writes as far as the evidence goes (#1791):
//     nothing was indexed since an anchor older than
//     BackupCutoverAge(interval), counted from when the full backup that
//     published it finished when one did (AnchorFullFinished), and the
//     source reports transactions the capture has not recorded
//     (CaptureBehind) or the capture's own record says it lost some
//     (CaptureSuspect). This one is not about cost: an update over that
//     index would publish the previous snapshot's rows under a new date,
//     and only a read of the source settles what the capture missed. The
//     same goes for a capture that was not confirmed for a reason nobody
//     classified (Capture empty): a loss cannot be ruled out. A source that
//     cannot be asked for a listed reason (CaptureUnaskable) is no evidence
//     either way, and chooses no full read: that slot is skipped
//     (WindowChoice, #2659).
//     It is reached only where the estimate did not settle the slot first,
//     which narrows it to a server with no rate or no full backup on
//     record, and one whose fixed cost is over its last full backup but
//     within the margin. With a rate and a fixed cost under the last full
//     backup, zero events estimate at that fixed cost and the update runs
//     without the source being consulted here; this rule is not widened to
//     that server.
//
// Everything else is an update, however old the anchor: an estimate that
// cannot be made (no count, no rate, no full backup on record), one within
// the margin, and one made on numbers older than the last full backup. An
// unknown count (Events < 0) rules out the estimate and not the fixed-cost
// rule, which needs no count, with or without a rate (#2674). The age of the anchor says nothing about the
// size of the source, which is what a full read costs. An update that
// turns out wrong or too large refuses on its own terms (a capture gap, a
// schema change, too many changed rows), and the schedule answers a
// refusal with a full read through its fallback, which is capped at one a
// day: under the cap the slot is skipped.
//
// While no update has been measured since the last full backup
// (UnmeasuredSinceFull, #1737) neither measured rule may choose a full
// backup, since the numbers it would choose one on are the ones that chose
// the last. On a server whose updates really do cost more than a full
// backup that is one update after each full backup, the price of a model
// that can notice when they stop.
func CutoverToFull(w BackupWindow, interval time.Duration, now time.Time) string {
	if method, why := WindowChoice(w, interval, now); method == BackupMethodFull {
		return why
	}
	return ""
}

// WindowChoice is what a slot does with the window w, and why: a full
// backup (BackupMethodFull, on CutoverToFull's three kinds of evidence), no
// run at all (BackupMethodSkip), or the update (BackupMethodRefresh, with an
// empty why except in the one case below).
//
// The skip (#2659) is the index-doubt condition without the evidence:
// nothing was indexed since an anchor past BackupCutoverAge(interval), the
// estimate did not settle the slot, and the source cannot be asked whether
// the capture holds everything it wrote (CaptureUnaskable). A full read there
// would read every row of the source on no evidence, at every such slot of
// a quiet server; an update would publish the previous snapshot's rows
// under a new date, which says the copy is current when nobody checked. So
// neither runs, the previous snapshot stays the newest, and the reason says
// so. It ends by itself: the first indexed event makes Events non-zero, and
// a source that answers makes Capture a verdict.
//
// The skip gives way to the update when the snapshot cannot wait (CanWait
// false: it is close to the oldest hour the index keeps, a table was
// created, a capture loss is on record, or one of those could not be
// read). That update is the one the daemon-wide gate takes to re-anchor a
// quiet snapshot (#1689), or the one that finds the new table or is refused
// for the loss; its why says what stopped the skip. Skipping forever would
// let rotation drop the hours the snapshot reads from, and the update after
// the next change would be refused for them.
func WindowChoice(w BackupWindow, interval time.Duration, now time.Time) (method, why string) {
	if w.Events >= 0 && w.FoldRate > 0 && w.LastFull > 0 {
		// Compared in float seconds: a Duration conversion of a huge
		// estimate (a tiny rate, a long stop) overflows to a NEGATIVE
		// value, which would read as cheaper than any full backup.
		estSec := w.FoldFixed.Seconds() + float64(w.Events)/w.FoldRate
		if estSec <= w.LastFull.Seconds() {
			return BackupMethodRefresh, ""
		}
		if updateClearlyDearer(estSec, w.LastFull.Seconds()) {
			if float64(w.Events) <= BackupProvenMargin*float64(w.Proven) {
				// Evidence over the model, said so: the two disagree by a
				// lot here, and which one to believe is what an operator
				// reading the log would want to know.
				slog.Info("snapshot schedule: updating although the estimate exceeds the last full read; an update of about this size was done cheaper",
					"events", w.Events, "estimate", roundSeconds(estSec), "last_full", roundDuration(w.LastFull), "proven_events", w.Proven)
				return BackupMethodRefresh, ""
			}
			if !w.UnmeasuredSinceFull {
				return BackupMethodFull, fmt.Sprintf("%s: %s events since the previous snapshot would take about %s to apply at the measured rate, %s the last full read, which took %s",
					BackupWhyWindowPrefix, formatCount(w.Events), roundSeconds(estSec), backupFullCostMarginWords, roundDuration(w.LastFull))
			}
		}
		// Not a full read on cost: the estimate is dearer but within the
		// margin (#2181), about the cost of a full read, which would load
		// the source; or it rests on numbers older than the last full
		// backup (#1737).
	}
	// No estimate, but the fixed cost alone decides (#1736's review): when
	// even the cheapest measured update took longer than the last full
	// backup, no estimate is needed. That is a server with no rate, and one
	// with a rate whose count of changes is unknown (#2674): the estimate
	// above needs the count, this rule does not, and whatever the count is,
	// the update costs at least its fixed cost.
	// Only ever a full backup, so not on a model older than the last one.
	if !w.UnmeasuredSinceFull && w.Events != 0 && (w.FoldRate <= 0 || w.Events < 0) && w.FoldFixed > 0 && w.LastFull > 0 &&
		updateClearlyDearer(w.FoldFixed.Seconds(), w.LastFull.Seconds()) {
		return BackupMethodFull, fmt.Sprintf("%s: the cheapest recent update took %s, %s the last full read, which took %s",
			BackupWhyWindowPrefix, roundDuration(w.FoldFixed), backupFullCostMarginWords, roundDuration(w.LastFull))
	}
	// From here on only one thing chooses a full read: an index that
	// recorded nothing since an old anchor, with evidence that it is
	// missing changes. With events to apply, or a count that is unknown,
	// the update runs whatever the anchor's age (#2659).
	if w.Events != 0 || w.Anchor.IsZero() {
		return BackupMethodRefresh, ""
	}
	since := w.Anchor
	if w.AnchorFullFinished.After(since) {
		since = w.AnchorFullFinished
	}
	age := now.Sub(since)
	if age <= BackupCutoverAge(interval) {
		return BackupMethodRefresh, ""
	}
	// Nothing indexed since the anchor, and the source confirms it wrote
	// nothing the capture has not recorded (#1791): there is nothing to fold,
	// the #1689 gate skips the cycle while the snapshot is covered and
	// re-anchors it before retention drops its window. A full backup here
	// would read production to copy what the backup already holds.
	if w.Capture == CaptureCaughtUp {
		return BackupMethodRefresh, ""
	}
	switch w.Capture {
	case CaptureBehind:
		// The detail would only repeat this.
		return BackupMethodFull, fmt.Sprintf("%s: %s was taken %s ago, but the source reports transactions the capture's checkpoint does not include, so the capture may have stopped or fallen behind",
			BackupWhyIndexDoubtPrefix, BackupWhyNothingIndexedWords, roundDuration(age))
	case CaptureSuspect:
		// Evidence, said as what was found: here the capture's record, or
		// the source itself, did answer.
		what := "and the capture's own record says changes were lost"
		if w.CaptureDetail != "" {
			what = "and " + w.CaptureDetail
		}
		return BackupMethodFull, fmt.Sprintf("%s: %s was taken %s ago, %s",
			BackupWhyIndexDoubtPrefix, BackupWhyNothingIndexedWords, roundDuration(age), what)
	case CaptureUnaskable:
		// Below: no evidence that the index is missing anything, and none
		// that it is not (#2659).
	case CaptureUnread:
		return BackupMethodRefresh, IndexUnreadUpdateWhy(w.CaptureDetail)
	default:
		// Not confirmed, and not for a reason on the daemon's list of
		// sources that cannot be asked: a loss cannot be ruled out, so the
		// full read stays, as before the skip existed. What is in question
		// is whether "nothing" is true. Said as that.
		what := "and whether the source changed could not be checked"
		if w.CaptureDetail != "" {
			what += " (" + w.CaptureDetail + ")"
		}
		return BackupMethodFull, fmt.Sprintf("%s: %s was taken %s ago, %s",
			BackupWhyIndexDoubtPrefix, BackupWhyNothingIndexedWords, roundDuration(age), what)
	}
	if !w.CanWait {
		return BackupMethodRefresh, UnconfirmedUpdateWhy(w.CaptureDetail, w.CannotWaitWhy)
	}
	return BackupMethodSkip, SkipUnconfirmedReason(w.CaptureDetail)
}

// roundSeconds is roundDuration for a float second count, clamped so a
// value past what a Duration holds renders as the maximum instead of
// wrapping.
func roundSeconds(sec float64) string {
	const maxSec = float64(1<<63-1) / float64(time.Second)
	if sec >= maxSec {
		return roundDuration(time.Duration(1<<63 - 1))
	}
	return roundDuration(time.Duration(sec * float64(time.Second)))
}

// roundDuration renders a duration for a reason line: seconds under a
// minute, minutes under an hour, hours and minutes above.
func roundDuration(d time.Duration) string {
	switch {
	case d.Round(time.Second) < time.Minute:
		return fmt.Sprintf("%ds", int(d.Round(time.Second)/time.Second))
	case d.Round(time.Minute) < time.Hour:
		return fmt.Sprintf("%dm", int(d.Round(time.Minute)/time.Minute))
	}
	h := int(d / time.Hour)
	m := int((d - time.Duration(h)*time.Hour).Round(time.Minute) / time.Minute)
	if m == 60 {
		h, m = h+1, 0
	}
	if m == 0 {
		return fmt.Sprintf("%dh", h)
	}
	return fmt.Sprintf("%dh %02dm", h, m)
}

// formatCount renders an event count with thousands separators.
func formatCount(n int64) string {
	s := fmt.Sprintf("%d", n)
	if n < 0 {
		return s
	}
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// FullBackupPossible reports whether a full backup can start for e on a
// daemon with these gates, and why not. Exported for the loop's fallback
// decision, which needs exactly this half of ChooseBackupMethod.
func FullBackupPossible(e ServerEntry, gates BackupScheduleGates) error {
	if !gates.FullBackups {
		return errors.New(scheduleRefusalNoDumps)
	}
	if gates.FullBackupsErr != "" && !e.IsPostgres() {
		// Same scope as the supervisor's refusal: a PostgreSQL dump never
		// consults the MySQL lock mode.
		return errors.New(gates.FullBackupsErr)
	}
	if err := baselineTriggerPrecheck(e); err != nil {
		return err
	}
	return gates.writeRefused(e)
}

// BaselineFoldSource is where a fold for e reads its PREVIOUS snapshot from,
// which is not always where it writes the new one.
//
// The two diverge exactly when backups go to S3 (#1539): the previous snapshot
// lives in the bucket, so a fold that read the local directory would find an
// empty one on a server whose backups have only ever been uploaded, and report
// "no previous snapshot to update" while the bucket holds dozens. FindBaseline
// and ListBaselines both dispatch on the s3:// prefix, so the remote source
// needs no separate code path here.
//
// Note this is NOT how time-travel resolves a baseline: bundle.findBaseline
// prefers the local directory and treats the bucket only as a per-table
// fallback (#766), so on a server with both, a table whose local copy is
// stale is read stale by time-travel and fresh by the fold. The Backups
// listing merges both locations (#1571) and the point-in-time restore reads
// this same source (#1541); do not "fix" the divergence by making the fold
// read local. The daemon's refresh loop DOES read the local copy for one run
// when that copy is the bucket's newest snapshot, table for table
// (consoleapp resolveFoldSource, #1626): never a stale copy, only the same
// one, so unchanged tables can be carried forward by hard link.
//
// The OUTPUT stays local whatever this returns: the fold writes Parquet to a
// filesystem (the server's local directory: since #2431 every server that is
// written has one), and the upload is a separate step afterwards.
func BaselineFoldSource(e ServerEntry) string {
	if e.BaselineS3 != "" {
		return e.BaselineS3
	}
	return e.BaselineDir
}

// rebuildPossible reports whether a rebuild from the change history can be
// attempted for e (the fold itself may still refuse), and why not.
//
// The fold WRITES Parquet into the server's local folder. Since #2431 every
// server has one; one without it (an old entry the daemon could not give a
// folder) is updated by nothing, and is not read in full either: the
// precheck refuses it the same way.
func rebuildPossible(e ServerEntry, gates BackupScheduleGates) error {
	if e.DSN == "" {
		return errors.New(BackupWhyNoIndex)
	}
	if strings.TrimSpace(e.BaselineDir) == "" {
		return errors.New(BackupWhyNoLocalDir)
	}
	return nil
}

// RebuildPossible is rebuildPossible for the schedule loop, which asks it
// again before an update stands in for a full read that failed (#2586).
func RebuildPossible(e ServerEntry, gates BackupScheduleGates) error {
	return rebuildPossible(e, gates)
}

// BackupWhyNothingIndexedWords is in the reason of a full read taken when
// nothing was indexed since the previous snapshot: it was chosen because
// "nothing" could not be trusted (the capture may have stopped, or the
// source could not be checked), which only a read of the source settles.
// An update cannot stand in for that one (#2586).
const BackupWhyNothingIndexedWords = "nothing new was indexed since it"

// BackupSkipUnconfirmedPrefix starts the reason of a slot skipped because
// nothing was indexed since an old snapshot and the source cannot be asked
// whether capture recorded everything it wrote (#2659, WindowChoice). The
// same words start the why of the update taken in its place when the
// snapshot cannot wait. The page matches these words (unconfirmedSkipText in
// app.js, pinned by a test fed this text) so that it does not promise a
// retry at the next slot.
const BackupSkipUnconfirmedPrefix = "nothing was indexed since the previous snapshot, and the source cannot confirm that capture recorded everything it wrote"

// unconfirmedLead is the prefix with why the source cannot be asked.
func unconfirmedLead(detail string) string {
	if detail == "" {
		return BackupSkipUnconfirmedPrefix
	}
	return BackupSkipUnconfirmedPrefix + " (" + detail + ")"
}

// SkipUnconfirmedReason is the reason recorded for a slot WindowChoice
// skips; detail is why the source cannot be asked. It carries no age or
// time, so every slot of one quiet stretch records the same reason and the
// history keeps one record for it (AppendSkip).
func SkipUnconfirmedReason(detail string) string {
	return unconfirmedLead(detail) + ", so no snapshot is made at this slot; " +
		"the copy keeps the data it has until a change is indexed or the source can be asked"
}

// UnconfirmedUpdateWhy is the why of the update WindowChoice takes where it
// would have skipped the slot, when the snapshot cannot wait (whyNot).
func UnconfirmedUpdateWhy(detail, whyNot string) string {
	if whyNot == "" {
		whyNot = "whether the previous snapshot can stay as it is could not be established"
	}
	return unconfirmedLead(detail) + ", but " + whyNot + ", so the snapshot is updated from the recorded changes instead of the slot being skipped"
}

// BackupIndexUnreadPrefix starts the why of the update WindowChoice takes
// when the index did not give the capture's record (CaptureUnread).
const BackupIndexUnreadPrefix = "nothing was indexed since the previous snapshot, and the index did not give capture's record"

// IndexUnreadUpdateWhy is that why; detail is what the read of the index
// ran into. It names the index, not the source: the source was never asked.
func IndexUnreadUpdateWhy(detail string) string {
	lead := BackupIndexUnreadPrefix
	if detail != "" {
		lead += " (" + detail + ")"
	}
	return lead + ", so whether capture recorded everything the source wrote is not known; the snapshot is updated from the recorded changes instead of the slot being skipped"
}

// IsUnconfirmedUpdate reports whether why is the why of an update taken
// where the slot would otherwise have been skipped (UnconfirmedUpdateWhy,
// IndexUnreadUpdateWhy).
func IsUnconfirmedUpdate(why string) bool {
	return strings.HasPrefix(why, BackupIndexUnreadPrefix) ||
		(strings.HasPrefix(why, BackupSkipUnconfirmedPrefix) && !IsUnconfirmedSkip(why))
}

// IsUnconfirmedSkip reports whether a recorded skip reason is WindowChoice's.
func IsUnconfirmedSkip(reason string) bool {
	return strings.HasPrefix(reason, BackupSkipUnconfirmedPrefix) && strings.Contains(reason, "so no snapshot is made at this slot")
}

// The reasons a scheduled run takes a FULL backup instead of updating the
// previous one (#1604). They are persisted on the run record at run time,
// never recomputed for a past run: recomputed live, a bucket error that has
// since cleared shows the cheap producer for a run that read production in
// full. The first two are permanent until a setting changes, which is why
// the page turns them into the setting to change.
const (
	BackupWhyNoIndex = "this server has no index connection to read the recorded changes from"
	// BackupWhyNoLocalDir is kept for run records written before #2212,
	// when a server whose snapshots go only to S3 could not be updated at
	// all. A current daemon writes it only as the second half of a skip
	// reason, for a server with no local folder (#2431: an S3 location alone
	// is not one), whose full read is refused first.
	BackupWhyNoLocalDir = "an update from the recorded changes needs a local snapshot directory"
	// BackupWhyNoStagingPrefix started the reason a server whose snapshots
	// went only to S3 was read in full, when its update was built in a
	// working folder that could not be used. Recognized for run records
	// written before #2431, never written now.
	BackupWhyNoStagingPrefix = "an update for a server whose snapshots go only to S3 is built in the working folder, which cannot be used"
	// backupWhyNoStagingPrefixOld is the same reason as daemons before #1938
	// worded it, when the folder was called the staging folder. Recognized,
	// never written: a job journaled by such a daemon is classified again
	// after the upgrade, and must keep its code.
	backupWhyNoStagingPrefixOld = "an update for a server whose snapshots go only to S3 is built in the staging folder, which cannot be used"
	BackupWhyFirstBackup        = "no previous snapshot to update"
	// BackupWhyUnreadablePrefix starts the reason for a full backup taken
	// because the previous one could not be read (the rest names the error).
	BackupWhyUnreadablePrefix = "the previous snapshot could not be read"
	// BackupWhyFoldRefusedPrefix / BackupWhyFoldCrashedPrefix start the reason
	// for a full backup that stands in for an update the fold refused or that
	// crashed (the rest names the refusal or the panic).
	BackupWhyFoldRefusedPrefix = "the update from the recorded changes was refused"
	BackupWhyFoldCrashedPrefix = "the update from the recorded changes hit an internal error"
	// BackupWhyWindowPrefix starts the reason for a full backup chosen over
	// an update the daemon measured as clearly dearer (#1721). The rest
	// carries the numbers.
	BackupWhyWindowPrefix = "an update from the recorded changes would take longer than a full read"
	// BackupWhyIndexDoubtPrefix starts the reason for a full backup chosen
	// because nothing was indexed since an old snapshot and the source does
	// not confirm the capture holds everything it wrote (#1791). The rest
	// says how old and what the source answered.
	BackupWhyIndexDoubtPrefix = "the index may be missing changes made since the previous snapshot"
	// backupWhyStaleAnchorPrefixOld started the reason of a full backup
	// chosen on the previous snapshot's age, when age alone could choose one
	// (before #2659). Recognized for run records written then, never
	// written now.
	backupWhyStaleAnchorPrefixOld = "the previous snapshot is too old to update from"
	// BackupWhyFullCopyPrefix starts the reason for a full backup the
	// schedule's own full-copy timetable asked for (#1564); the rest names
	// the cadence. Not a fault, and the page does not treat it as one.
	BackupWhyFullCopyPrefix = "the schedule takes a full read"
	// BackupWhyNewTablesPrefix starts the reason for a full read taken
	// because an update left out tables created on the source after the
	// snapshot it started from (#1993); NewTablesWhy adds the count.
	BackupWhyNewTablesPrefix = "new tables were created on your database after the previous snapshot"
)

// What the daemon decided about tables a published update left out (#1993),
// recorded on the update as NewTablesAction.
const (
	// NewTablesActionFullRead: a full read is being started to include them.
	NewTablesActionFullRead = "full_read"
	// NewTablesActionNotPossible: a full read cannot start here
	// (FullBackupPossible refused; the reason is NewTablesActionReason).
	NewTablesActionNotPossible = "not_possible"
	// NewTablesActionGaveUp: full reads were started for them and kept
	// failing; no more are started on their own.
	NewTablesActionGaveUp = "gave_up"
	// NewTablesActionStillMissing: a full read went through after they were
	// first reported and still lacks them, so another would too.
	NewTablesActionStillMissing = "still_missing"
	// NewTablesActionNoSchedule: the update was the daemon-wide refresh,
	// which never takes a full read.
	NewTablesActionNoSchedule = "no_schedule"
)

// BackupWhyCodeNewTables is BackupWhyCode's code for NewTablesWhy.
const BackupWhyCodeNewTables = "new_tables"

// NewTablesHeldReason is the NewTablesActionNotPossible reason when the
// daemon's bound on full reads for new tables (max per day, counted per
// server) holds one back until next. The page keys on "the next one is
// allowed after" to say the tables join later on their own.
func NewTablesHeldReason(max int, next time.Time) string {
	return fmt.Sprintf("DBTrail starts at most %d full reads a day on its own to include new tables, and that many started in the last day; ", max) +
		"the next one is allowed after " + next.UTC().Format("2006-01-02 15:04") + " UTC"
}

// NewTablesWhy is the reason recorded on the full read a scheduled update
// starts to include the n tables it left out (#1993). A count, never the
// names: the reason is served to every session that can see the schedule,
// and a session with a data profile is not given table names (the run's own
// NewTables list is withheld from it, withholdScheduleTables).
func NewTablesWhy(n int) string {
	if n == 1 {
		return BackupWhyNewTablesPrefix + " (1 table)"
	}
	return fmt.Sprintf("%s (%d tables)", BackupWhyNewTablesPrefix, n)
}

// BackupWhyCodeFullCopy is BackupWhyCode's code for FullCopyWhy.
const BackupWhyCodeFullCopy = "full_copy"

// FullCopyWhy is the reason a scheduled full copy records (#1564).
func FullCopyWhy(sched BackupSchedule) string {
	return BackupWhyFullCopyPrefix + " every " + strings.TrimSpace(sched.FullEvery)
}

// BackupSkipFullCopyPrefix starts every skip recorded for a slot of the
// full-backup timetable (#1564), whatever stopped it (a refusal, a job
// holding the server). Its own prefix because the page keeps it apart from
// the schedule's other skips: a skipped run is made up by the next run an
// hour later, a skipped weekly full backup by nothing for a week, so its line
// stays until a full backup starts again rather than until the next run ends.
const BackupSkipFullCopyPrefix = "the full read the schedule asks for did not start"

// IsFullCopySkip reports whether a recorded skip reason is one of the
// full-backup timetable's (BackupSkipFullCopyPrefix).
func IsFullCopySkip(reason string) bool {
	return strings.HasPrefix(reason, BackupSkipFullCopyPrefix)
}

// FullCopySkipReason is reason as a full-backup timetable skip records it.
func FullCopySkipReason(reason string) string {
	return BackupSkipFullCopyPrefix + ": " + reason
}

// fullCopySkipCause is what stopped the full backup, without the prefix.
func fullCopySkipCause(reason string) string {
	return strings.TrimPrefix(strings.TrimPrefix(reason, BackupSkipFullCopyPrefix), ": ")
}

// BackupWhyCode classifies a persisted full-backup reason for the page, so
// the remedy is chosen by a stable code and not by matching prose that may
// be reworded later. Classified when the record is WRITTEN, so an old
// record keeps the code its wording had then; the loop's live view of a
// job classifies the same captured wording again in the same build, which
// is the only surface for a full backup that panicked and wrote no record.
// Empty for a reason this build does not know (an update, or a newer
// daemon's wording).
func BackupWhyCode(why string) string {
	switch {
	case why == "":
		return ""
	case why == BackupWhyNoIndex:
		return "no_index"
	case why == BackupWhyNoLocalDir:
		return "no_local_dir"
	case strings.HasPrefix(why, BackupWhyNoStagingPrefix), strings.HasPrefix(why, backupWhyNoStagingPrefixOld):
		return "no_staging"
	case why == BackupWhyFirstBackup:
		return "first_backup"
	case strings.HasPrefix(why, BackupWhyUnreadablePrefix):
		return "previous_unreadable"
	case strings.HasPrefix(why, BackupWhyFoldRefusedPrefix):
		return "fold_refused"
	case strings.HasPrefix(why, BackupWhyFoldCrashedPrefix):
		return "fold_crashed"
	case strings.HasPrefix(why, BackupWhyWindowPrefix):
		return "window_measured"
	case strings.HasPrefix(why, BackupWhyIndexDoubtPrefix), strings.HasPrefix(why, backupWhyStaleAnchorPrefixOld):
		return "window_age"
	case strings.HasPrefix(why, BackupWhyFullCopyPrefix):
		return BackupWhyCodeFullCopy
	case strings.HasPrefix(why, BackupWhyNewTablesPrefix):
		return BackupWhyCodeNewTables
	case strings.HasPrefix(why, FullReadWaitingPrefix):
		return BackupWhyCodeFullReadWaiting
	}
	return ""
}

// CheckBackupSchedule reports whether e's schedule can run on a daemon with
// these gates, and why not. Nil error means at least one producer can run.
// Called on PUT (so a schedule that could never run is refused with the
// reason instead of saved) and on every listing (so a schedule the
// environment later invalidated is reported, not silently skipped by the
// loop).
func CheckBackupSchedule(e ServerEntry, sched BackupSchedule, gates BackupScheduleGates) error {
	if _, err := sched.Parse(); err != nil {
		return notRunnable(err.Error())
	}
	if gates.ReadOnlyConsole {
		return notRunnable(scheduleRefusalReadOnly)
	}
	if !gates.LoopRunning {
		return notRunnable(scheduleRefusalNoLoop)
	}
	// Both producers write into the location, so a shared one refuses them
	// both (#1684).
	if err := gates.writeRefused(e); err != nil {
		return notRunnable(err.Error())
	}
	fullErr := FullBackupPossible(e, gates)
	if fullErr == nil {
		return nil
	}
	if rebuildErr := rebuildPossible(e, gates); rebuildErr != nil {
		return notRunnable(strings.TrimSuffix(fullErr.Error(), onPage(PageSnapshots)) + "; " + rebuildErr.Error() + onPage(PageSnapshots))
	}
	// Only a rebuild is possible. That is a runnable schedule (it is what
	// --baseline-refresh-interval does), but only once there is a backup to
	// rebuild from; the loop reports that per slot.
	return nil
}

// CheckFullCopy reports whether the full-copy timetable of e's schedule
// (#1564) can take its full backups on a daemon with these gates, and why not;
// nil without one. Separate from CheckBackupSchedule on purpose: a full copy
// that cannot start must not stop the scheduled updates, which is what a
// refusal there would do. It is REFUSED LOUDLY instead: a save is refused with
// this reason, and a saved schedule the environment later invalidated (the
// creation opt-in turned off at a restart) carries it on the page before the
// slot, and records a skip naming it at the slot. Silence would be an
// operator's weekly independent copy quietly never happening.
//
// A process that runs no loop is CheckBackupSchedule's refusal to report, and
// nil here, so the page does not say the same thing twice.
func CheckFullCopy(e ServerEntry, sched BackupSchedule, gates BackupScheduleGates) error {
	p, err := sched.Parse()
	if err != nil || p.FullEvery <= 0 || gates.ReadOnlyConsole || !gates.LoopRunning {
		return nil
	}
	if err := FullBackupPossible(e, gates); err != nil {
		return notRunnable("the full read every " + strings.TrimSpace(sched.FullEvery) + " reads your database, and " + err.Error())
	}
	return nil
}

// newestSnapshot is reconstruct.NewestSnapshot, indirected so the decision
// can be tested without a bucket: since #1539 the probe runs against
// BaselineFoldSource, which is an s3:// URL on an S3-backed server, and a unit
// test that reached the network would be neither hermetic nor offline-safe.
// Its instant is the anchor the #1721 window is measured from.
var newestSnapshot = reconstruct.NewestSnapshot

// heldLocalAnchor moves the method choice's anchor to the server's newest
// LOCAL snapshot when that one is newer than the bucket's and was held there
// by the upload interval (#2596). The update folds from it (consoleapp
// resolveFoldSource reads a newer local copy), so it is the snapshot whose
// age and event window decide update or full read. Anchored on the bucket,
// whose newest ages by up to a whole upload interval, a busy server would cut
// over to a full read of production about two hours after each upload.
// Only a HELD one: a newer local copy that is not held is a pending or failed
// upload, whose anchor stays the bucket as before. Any doubt keeps the bucket.
func heldLocalAnchor(ctx context.Context, e ServerEntry, source string, anchor time.Time, tables []string) (time.Time, []string) {
	if e.BaselineDir == "" || source == e.BaselineDir {
		return anchor, tables
	}
	localAt, localTables, err := newestSnapshot(ctx, e.BaselineDir)
	if err != nil || len(localTables) == 0 || !localAt.After(anchor) {
		return anchor, tables
	}
	if held, err := baseline.UploadHeld(e.BaselineDir, reconstruct.SnapshotDirName(localAt)); err != nil || !held {
		return anchor, tables
	}
	return localAt, localTables
}

// ChooseBackupMethod decides how the next scheduled run for e will be made,
// and why, on a daemon with these gates. The rule, in order:
//
//   - a server an update cannot serve (no index DSN, or no local folder,
//     which a full read refuses too since #2431) gets a FULL backup, with
//     that refusal as the why;
//   - a server with no previous backup gets a FULL backup: there is nothing
//     to update. A directory that does not exist yet is that case; one that
//     cannot be READ is its own error, never "no snapshot yet". The previous
//     backup is looked for where the fold would READ it (BaselineFoldSource),
//     which is the bucket on an S3-backed server;
//   - a server whose update the daemon measured as clearly dearer than a
//     full backup (#1721), or whose index recorded nothing since an old
//     snapshot while the source reports transactions the capture has not
//     recorded, or the capture's own record says it lost some (#1791), gets
//     a FULL backup with the numbers as the why (CutoverToFull), only when
//     a full backup can start; otherwise the update runs, slow as it may
//     be, because it is the producer that can. The previous backup's age
//     alone never chooses one (#2659);
//   - a server whose index recorded nothing since an old snapshot while the
//     source cannot be asked gets NO run (BackupMethodSkip, with the reason
//     as the why), whether or not a full backup could start, unless the
//     snapshot cannot wait, where the update runs and its why says so
//     (WindowChoice, #2659);
//   - otherwise the newest backup is UPDATED from the recorded changes, with
//     no load on the source. If that update fails (a capture gap, a schema
//     change, a crash), the loop takes a full backup at the same slot when
//     the daemon may take one, and records a skip naming both otherwise.
//
// A rule that picks a producer the daemon cannot run (the opt-in off, no
// source) is reported as such; the caller decides whether that is a skip.
func ChooseBackupMethod(ctx context.Context, e ServerEntry, gates BackupScheduleGates) (method, why string, err error) {
	return ChooseBackupMethodAt(ctx, e, gates, time.Now())
}

// ChooseBackupMethodAt is ChooseBackupMethod deciding for a slot at now: the
// loop passes its tick, so the previous snapshot's age is read on the slot's
// clock and a test can pin it.
func ChooseBackupMethodAt(ctx context.Context, e ServerEntry, gates BackupScheduleGates, now time.Time) (method, why string, err error) {
	if werr := gates.writeRefused(e); werr != nil {
		return BackupMethodFull, "", werr
	}
	fullErr := FullBackupPossible(e, gates)
	rebuildErr := rebuildPossible(e, gates)
	if rebuildErr != nil {
		if fullErr != nil {
			return BackupMethodFull, "", fmt.Errorf("%v; %v", fullErr, rebuildErr)
		}
		return BackupMethodFull, rebuildErr.Error(), nil
	}
	// An S3 destination used to force a full backup unconditionally, on the
	// reasoning that only a full backup can upload. That is no longer true
	// (#1539): the fold reads the previous snapshot straight from the s3://
	// source, writes the new one into the server's local directory, and the
	// scheduled path uploads it to the same destination a full backup would.
	// A server with NO local directory is refused above (#2431).
	source := BaselineFoldSource(e)
	anchor, tables, listErr := newestSnapshot(ctx, source)
	if listErr == nil && len(tables) > 0 {
		anchor, tables = heldLocalAnchor(ctx, e, source, anchor, tables)
	}
	if listErr != nil && errors.Is(listErr, fs.ErrNotExist) {
		// A directory the first full backup has not created yet IS "no
		// backup yet". Local sources only: an S3 listing answers with an
		// empty result or an S3 error, never fs.ErrNotExist, so an empty
		// bucket reaches the len(tables) == 0 branch below instead.
		listErr, tables = nil, nil
	}
	if listErr != nil {
		// Never "no snapshot yet" — that reason would be false, and it would
		// quietly turn a no-load update into a nightly full read of production
		// with the page naming a cause that did not happen.
		//
		// A REMOTE source must not cost the slot either: this probe reaches the
		// network on an S3-backed server (two S3 listing requests, #1679), and before
		// #1539 those servers were guaranteed a full backup every slot without
		// touching it. Losing the night's backup to a throttled ListObjectsV2
		// would be a worse trade than an expensive backup, so the producer that
		// does not need the previous snapshot takes over, saying exactly why.
		//
		// A LOCAL one still refuses, and the scope is the whole point: an
		// unreadable directory is a permission or IO fault that a full backup
		// writing into that same directory would hit too, and it is persistent
		// where a bucket error is usually not. Degrading there would trade a
		// precise red alarm for a full read of production that then fails on
		// the way out, reporting something else.
		if errors.Is(listErr, reconstruct.ErrUnreadableSnapshot) {
			// The location read; one folder inside it did not (#1639).
			return BackupMethodFull, "", fmt.Errorf("the newest snapshot under %s could not be checked: %w", source, listErr)
		}
		if fullErr != nil || !strings.HasPrefix(source, "s3://") {
			return BackupMethodFull, "", fmt.Errorf("the snapshot location %s could not be read: %w", source, listErr)
		}
		return BackupMethodFull, BackupWhyUnreadablePrefix + " from the snapshot destination (" +
			listErr.Error() + "), so a full read is taken instead", nil
	}
	if len(tables) == 0 {
		if fullErr != nil {
			return BackupMethodFull, "", fmt.Errorf("no previous snapshot to update under %s, and a full read cannot start: %w", source, fullErr)
		}
		return BackupMethodFull, BackupWhyFirstBackup, nil
	}
	if gates.Window != nil {
		var interval time.Duration
		if e.BackupSchedule != nil {
			// Both callers validated the schedule already; a parse failure
			// here is an error, not a silent fall to the two-hour floor
			// (which would cut a daily schedule over after two hours).
			p, err := e.BackupSchedule.Parse()
			if err != nil {
				return BackupMethodFull, "", fmt.Errorf("the snapshot schedule could not be read: %w", err)
			}
			interval = p.Every
		}
		switch choice, why := WindowChoice(gates.Window(ctx, e, anchor), interval, now); {
		case choice == BackupMethodFull && fullErr == nil:
			return BackupMethodFull, why, nil
		case choice == BackupMethodSkip:
			return BackupMethodSkip, why, nil
		case choice == BackupMethodRefresh && why != "":
			return BackupMethodRefresh, why, nil
		}
		// A full backup this daemon cannot start is the update, as before:
		// it is the producer that can.
	}
	return BackupMethodRefresh, "no load on your database", nil
}

// BackupScheduleState is the schedule loop's in-memory view of one server,
// for the Snapshots page: the job the schedule last started in this process,
// as the supervisor's slot reports it. The durable view (runs and skips
// across restarts) is the baseline run history; this one exists because the
// history can be unavailable (an unreadable file) or silent (a job that
// panicked writes no record), and a failed scheduled backup must reach the
// page either way.
type BackupScheduleState struct {
	// LastStartedAt is when the loop last started a job for this server
	// (RFC3339 UTC), empty if never in this process.
	LastStartedAt string
	// LastMethod is that job's producer (BackupMethodFull/Refresh).
	LastMethod string
	// LastWhy is why that job was a full backup (#1604), as decided when it
	// started; empty for an update.
	LastWhy string
	// LastUpdateWhy is why that job, an update, ran where the slot would
	// otherwise have been skipped (#2674, BaselineRunRecord.UpdateWhy).
	LastUpdateWhy string
	// Last is the supervisor's status for THAT job: live while it is in the
	// slot, afterwards the copy ScheduleState took when it saw the job
	// terminal (so a later manual job taking the slot does not erase it),
	// nil when nothing was started here. The copy is taken on READ; the
	// loop's watcher is the read that always happens, so it exists for
	// every scheduled job, not only the ones a page load caught in time.
	Last *BaselineStatus
	// Running: the job this schedule last started has not finished.
	Running bool
	// LastSkippedAt / LastSkipReason describe the last slot this process
	// could not start, empty if none. The history has the durable copy.
	LastSkippedAt  string
	LastSkipReason string
	// LastFullMissedAt / LastFullMissedReason describe the last slot of the
	// full-backup timetable that did not start (#1564), with the reason as
	// recorded (BackupSkipFullCopyPrefix). Kept apart from LastSkipped and
	// cleared only when a full backup of the timetable starts, not when the
	// next run ends: this process only; the history has the durable copy.
	LastFullMissedAt     string
	LastFullMissedReason string
	// FullOwed: a slot of the full-backup timetable found another job
	// holding the server, so the next scheduled run takes the full backup
	// instead of waiting a whole FullEvery for the next slot (#1564). This
	// process only: a restart drops the debt, and the recorded miss then
	// stays on the page until a full read of the database succeeds.
	FullOwed bool
	// LastFallbackAt / LastFallbackReason describe the last slot where the
	// update from the recorded changes failed and a full backup was STARTED
	// in its place (never a collision, which is a skip); cleared when a
	// later scheduled job other than that full backup succeeds. This
	// process only.
	LastFallbackAt     string
	LastFallbackReason string
	// What the failed update reported, kept with the fallback because the
	// status slot it was read from belongs to the next run (#1653).
	LastFallbackTables         int
	LastFallbackRefused        int
	LastFallbackRefusedTables  []RefusedTable
	LastFallbackRefusedOmitted int
	// LastFallbackStoppedAt: the update was refused again for the same
	// tables right after the fallback's full read went through, so the loop
	// takes no more full reads for it (#2006). Set from then until an update
	// goes through; the Refused* fields above then describe the newest
	// refusal. This process only.
	LastFallbackStoppedAt string
	// FullReadWait is the last full read the loop chose on its own and the
	// schedule's window held back (#3441): a slot's, one in place of a failed
	// update, or one to include new tables. Cleared when a full read starts
	// or an update goes through. This process only; Until zero when nothing
	// waits (or no slot of the schedule falls inside its window).
	FullReadWait    FullReadWait
	FullReadWaiting bool
}

// BackupScheduleReporter is the schedule loop as the console sees it. nil when
// this process runs no loop (the read-only console, or a watch daemon with
// every baseline feature off), which the schedule endpoints refuse on and
// the listing reports as not runnable.
type BackupScheduleReporter interface {
	ScheduleState(serverID string) BackupScheduleState
	// FullBackups reports whether the loop may run full backups (the
	// daemon's baseline-creation opt-in), and, when it may, whether the
	// supervisor would still refuse to start one (a lock-mode
	// misconfiguration): nil when full backups can start.
	FullBackups() (enabled bool, refusal error)
	// Observe tells the loop a schedule was saved at `at`, so the slot in
	// progress then counts as seen and the NEXT boundary fires, even one
	// that falls before the loop's next tick. Without it the next_run the
	// page showed at save time could be silently skipped.
	Observe(serverID string, sched BackupSchedule, at time.Time)
	// Forget tells the loop the schedule for serverID was removed, so its
	// observation and last outcome are dropped now, not at the next tick.
	Forget(serverID string)
	// WindowProbe measures what an update would fold (#1721), for
	// ChooseBackupMethod; nil when this process measures nothing.
	WindowProbe() BackupWindowProbe
}
