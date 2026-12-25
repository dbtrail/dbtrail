package rotation

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/indexer"
)

// Settings is the parsed configuration of `up`'s built-in rotation —
// the loop that keeps an unattended index from growing until the volume fills
// and takes the forensic record with it (#420).
type Settings struct {
	Enabled   bool
	Retain    time.Duration
	RetainRaw string
	Interval  time.Duration
	AddFuture int
	// Explicit records whether the operator configured --rotate-retain
	// themselves (flag or env — bindCommandEnv marks env-set flags Changed).
	// When false (running on the built-in default), the upgrade guard
	// refuses to drop pre-existing deep history: an operator who never chose
	// a retention must not lose months of forensic record to a binary
	// upgrade.
	Explicit bool
}

// ParseSettings validates the --rotate-* flag values and is the sole
// author of every Settings field. retain accepts the rotate
// command's Nd/Nh forms, plus "off", "0", or "" to disable the built-in
// rotation entirely. explicit is whether the operator set --rotate-retain
// themselves (cmd.Flags().Changed — true for flag and env alike).
func ParseSettings(retain, interval string, addFuture int, explicit bool) (Settings, error) {
	switch retain {
	case "off", "0", "":
		return Settings{}, nil
	}
	dur, err := cliutil.ParseRetain(retain)
	if err != nil {
		return Settings{}, fmt.Errorf("--rotate-retain: %w (or \"off\" to disable)", err)
	}
	iv, err := time.ParseDuration(interval)
	if err != nil {
		return Settings{}, fmt.Errorf("--rotate-interval: %w", err)
	}
	if iv <= 0 {
		return Settings{}, fmt.Errorf("--rotate-interval must be positive, got %q", interval)
	}
	if addFuture < 0 {
		return Settings{}, fmt.Errorf("--rotate-add-future cannot be negative, got %d", addFuture)
	}
	return Settings{
		Enabled:   true,
		Retain:    dur,
		RetainRaw: retain,
		Interval:  iv,
		AddFuture: addFuture,
		Explicit:  explicit,
	}, nil
}

// RotateTarget is one index database the loop rotates this cycle, plus its
// optional per-source archive config. ArchiveS3 == "" means drop-only (the
// historical behavior). When ArchiveS3 is set, the cycle archives each expired
// partition to ArchiveDir (a local staging dir) under bintrail_id=BintrailID,
// uploads it to ArchiveS3, then drops it — and prunes the local copy. The
// provider (cmd/bintrail-console) is responsible for only setting the archive
// fields once BintrailID is known (resolved from the source's stream_state).
type RotateTarget struct {
	DSN string
	// NoWriter: as far as this daemon knows, nothing streams into this
	// index (the boot index of a source-less `watch`, #1715). The daemon
	// cannot verify that — another process may point at the same DSN — which
	// is why the mark alone decides nothing: a per-cycle probe of the events
	// table does. While it holds no events its rotation is
	// housekeeping over empty partitions — still done, so the layout stays
	// current for the day a stream starts writing it and never grows toward
	// the partition cap — but logged as such (Options.QuietEmpty) instead of
	// as freed space. A per-source index always has a writer and never sets
	// this. Once such an index holds events (a source-ful era left them) it
	// is rotated and logged like any other.
	NoWriter           bool
	ArchiveDir         string
	ArchiveS3          string
	ArchiveS3Region    string
	BintrailID         string
	ArchiveCompression string
	// EarlyArchive: also copy each closed hour to ArchiveS3 while it is still
	// in the index (Options.EarlyArchive, #3748). Read only with ArchiveS3.
	EarlyArchive bool
}

// StartLoop announces and launches the built-in rotation loop: one
// cycle immediately, then one every interval, each cycle rotating every target
// the provider returns (the boot index plus the control plane's per-source
// databases). Rotation is the secondary job — failures are logged, never fatal
// to the stream. Returns immediately; the loop stops when ctx is cancelled, and
// the returned channel closes when it has fully exited (used by tests for
// deterministic shutdown; production callers may ignore it).
//
// settings is a PROVIDER, read fresh each cycle (mirroring the targets
// provider): the console can edit the global rotation policy at runtime, and an
// edit applies on the next tick — retain/add-future immediately, and a changed
// interval re-tunes the ticker. The enabled/disabled decision and the startup
// banner are taken once from the initial read: a daemon started with rotation
// off runs no loop (re-enabling needs a restart).
// onCycle callbacks (optional) observe each cycle's health — failed reports a
// rotation error, deferred counts the steps the cycle left undone: partitions
// it declined to drop, and an add of future partitions it skipped
// (Result.Deferred). They run inside the cycle's recover guard, so a panicking callback
// cannot take down the loop.
func StartLoop(ctx context.Context, settings func() Settings, targets func() []RotateTarget, onCycle ...func(failed bool, deferred int)) <-chan struct{} {
	done := make(chan struct{})
	s0 := settings()
	if !s0.Enabled {
		fmt.Fprintln(os.Stderr, "Built-in rotation: off — the index grows until you rotate it yourself (see `bintrail rotate`)")
		slog.Info("built-in rotation disabled")
		close(done)
		return done
	}
	// The window is per index when the operator set none: each index rotates
	// on the retention it was created under (#1709). Saying only the running
	// default would misdescribe every index created before it changed — which
	// is exactly the upgrade this banner is read during.
	perIndex := ""
	if !s0.Explicit {
		perIndex = fmt.Sprintf(
			"  An index created before %s became the default keeps the window it was created under (%s for one this build has no record of); each cycle says which it used.\n",
			s0.RetainRaw, LegacyRetain)
	}
	fmt.Fprintf(os.Stderr,
		"Built-in rotation: dropping index partitions older than %s every %s, keeping %d future partitions ready.\n"+
			"%s"+
			"  Tune with --rotate-retain / --rotate-interval (or BINTRAIL_ROTATE_RETAIN), or live from the web interface; disable with --rotate-retain off.\n",
		s0.RetainRaw, s0.Interval, futureHeadroom(s0), perIndex)
	slog.Info("built-in rotation enabled",
		"retain", s0.RetainRaw, "interval", s0.Interval.String(), "add_future", futureHeadroom(s0),
		"per_index_records", !s0.Explicit)

	go func() {
		defer close(done)
		// Consecutive-unhealthy-cycle streak for escalation: an hourly Warn
		// blends into noise, but a rotation that makes no progress it should
		// have — failing, deferring to a stalled archiving flow, or any
		// alternation of the two — for hours means the index is growing
		// unbounded, the exact condition this loop exists to detect. ONE
		// streak over (failed || deferred>0), not per-reason counters: split
		// counters each reset while the other condition fires, so an index
		// alternating defer/fail would never escalate.
		var unhealthyStreak int
		// rotated holds every index DSN a cycle has asked about since start.
		// The targets provider can return more later: the console's servers
		// come up after the first cycle, and one can be added at any time.
		// Waiting a whole interval for those leaves an index whose partitions
		// are behind the clock behind for that long (#2412), so a short poll
		// rotates each new one right away. A new index can fail its first try
		// because the console is still creating its database, which comes
		// with no partition ahead of the clock: the poll tries it again, up to
		// newTargetTries times, and leaves it to the full cycle after that.
		// It stays out of the escalation streak and the onCycle callbacks:
		// the next full cycle covers it again and reports its health.
		rotated := map[string]bool{}
		tries := map[string]int{}
		tracked := func() []RotateTarget {
			ts := dedupeTargets(targets())
			for _, t := range ts {
				rotated[t.DSN] = true
			}
			return ts
		}
		runNew := func() {
			defer func() {
				if r := recover(); r != nil {
					slog.Error("built-in rotation of a new index panicked; rotation continues next tick", "panic", r)
				}
			}()
			var s Settings
			read := false
			for _, t := range dedupeTargets(targets()) {
				if rotated[t.DSN] {
					continue
				}
				if !read {
					s, read = settings(), true
				}
				tries[t.DSN]++
				if _, err := rotateIndex(ctx, t, s); err == nil || tries[t.DSN] >= newTargetTries {
					rotated[t.DSN] = true
				}
			}
		}
		// runOne reads the current settings (the console may have edited them
		// since the last tick), rotates every target, and returns the interval
		// it saw so the caller can re-tune the ticker. The settings read is
		// outside the recover so a panicking cycle still reports the intended
		// interval; the rotation work itself is recover-guarded because a panic
		// here must never take down the stream (the primary forensic capture).
		runOne := func() time.Duration {
			s := settings()
			func() {
				defer func() {
					if r := recover(); r != nil {
						slog.Error("built-in rotation cycle panicked; rotation continues next tick", "panic", r)
					}
				}()
				deferred, failed := runCycle(ctx, s, tracked)
				if failed || deferred > 0 {
					unhealthyStreak++
				} else {
					unhealthyStreak = 0
				}
				if unhealthyStreak >= escalateAfter {
					slog.Error("built-in rotation made no progress for consecutive cycles — the index is growing unbounded (rotation is failing, deferring unarchived partitions to a stalled archiving flow, or waiting on an S3 upload that does not complete; archive the partitions, fix the failure or the upload, or set --rotate-retain off and rotate manually)",
						"consecutive_cycles", unhealthyStreak,
						"deferred_last_cycle", deferred,
						"failed_last_cycle", failed)
				}
				// Callbacks run LAST so a panicking callback (caught by the
				// guard above) can never skip the streak accounting or the
				// escalation log it exists to amplify.
				for _, cb := range onCycle {
					cb(failed, deferred)
				}
			}()
			return s.Interval
		}
		runOne()
		poll := time.NewTicker(newTargetPoll)
		defer poll.Stop()
		iv := s0.Interval
		ticker := time.NewTicker(iv)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-poll.C:
				runNew()
			case <-ticker.C:
				if newIV := runOne(); newIV > 0 && newIV != iv {
					ticker.Reset(newIV)
					iv = newIV
					slog.Info("built-in rotation interval changed", "interval", iv.String())
				}
			}
		}
	}()
	return done
}

// newTargetPoll is how often the loop looks for an index it has not rotated
// yet, and newTargetTries how many polls try one that fails (#2412). Vars so
// tests can shrink them.
var (
	newTargetPoll  = time.Minute
	newTargetTries = 3
)

// rotateIndex is rotateOneIndex; a var so tests can fail and count rotations
// without a database.
var rotateIndex = rotateOneIndex

// escalateAfter is how many consecutive unhealthy cycles (failed
// or deferring) the loop tolerates before escalating from Warn to Error. A
// var, not a const, so tests can shrink it.
var escalateAfter = 3

// runCycle rotates each index database once. Errors are logged and
// the cycle moves to the next target — a transient failure self-heals on the
// next tick. Returns the total number of partitions the cycle declined to
// drop (Result.Deferred, summed), and whether any database's rotation failed.
func runCycle(ctx context.Context, s Settings, targets func() []RotateTarget) (deferred int, failed bool) {
	for _, t := range dedupeTargets(targets()) {
		d, err := rotateIndex(ctx, t, s)
		deferred += d
		// A cycle skipped because another rotator holds the index is a step
		// left undone (counted in d), not a failure.
		if err != nil && !errors.Is(err, ErrBusy) {
			failed = true
		}
	}
	return deferred, failed
}

// dedupeTargets drops empty-DSN and duplicate-DSN targets, preserving order.
func dedupeTargets(in []RotateTarget) []RotateTarget {
	seen := make(map[string]bool, len(in))
	out := make([]RotateTarget, 0, len(in))
	for _, t := range in {
		if t.DSN == "" || seen[t.DSN] {
			continue
		}
		seen[t.DSN] = true
		out = append(out, t)
	}
	return out
}

// indexHoldsNoEvents reports whether binlog_events has no rows at all. One
// row is enough to answer, so this is an index probe, not a count.
func indexHoldsNoEvents(ctx context.Context, db *sql.DB, dbName string) (bool, error) {
	var one int
	err := db.QueryRowContext(ctx, "SELECT 1 FROM `"+dbName+"`.binlog_events LIMIT 1").Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("probe binlog_events: %w", err)
	}
	return false, nil
}

// futureHeadroom is how many future hourly partitions a cycle keeps ready:
// the operator's --rotate-add-future, but never fewer than the hours until
// the next cycle. Without the floor, a 6h interval with 3 future partitions
// would send hours four to six into p_future (the one-for-one replacement
// the loop no longer does used to cover that gap by accident).
func futureHeadroom(s Settings) int {
	hours := int((s.Interval + time.Hour - 1) / time.Hour)
	return max(s.AddFuture, hours)
}

// loopOptions builds the Perform Options for one built-in-rotation cycle. It
// ALWAYS arms ProtectUnarchived so the loop can never be the first to destroy
// data an external archiving flow would preserve; Format "json" suppresses
// per-partition stdout (slog carries the per-cycle signal). When the target
// carries an ArchiveS3 bucket, the cycle archives-then-drops (and prunes the
// local staging copy after upload); otherwise ArchiveDir is empty and it
// drops-and-tops-up only — the historical behavior.
func loopOptions(retain time.Duration, retainRaw string, s Settings, t RotateTarget, quietEmpty bool) Options {
	o := Options{
		RetainDur: retain,
		RetainRaw: retainRaw,
		AddFuture: futureHeadroom(s),
		// The loop tops up toward a target every cycle, so it never replaces
		// drops one for one: a cycle that drops a backlog at once (a retention
		// lowered from 48h to 12h, or the upgrade guard releasing days of
		// history) would otherwise add that many empty future partitions, and
		// the steady one-drop-one-add that follows keeps them forever.
		NoReplace:         true,
		Format:            "json",
		ProtectUnarchived: true,
		QuietEmpty:        quietEmpty,
		// An archived partition too large to count with the table locked is
		// deferred three cycles in a row, then dropped in two steps on the
		// fourth (about three hours at the default 1h interval): a passing
		// spike on the index server gets three more tries, a partition that
		// never fits does not fill the disk.
		SlowCountDeferrals: 3,
	}
	if t.ArchiveS3 != "" {
		o.ArchiveDir = t.ArchiveDir
		o.ArchiveS3 = t.ArchiveS3
		o.ArchiveS3Region = t.ArchiveS3Region
		o.BintrailID = t.BintrailID
		o.ArchiveCompression = t.ArchiveCompression
		o.Retry = true                 // skip re-archiving/re-uploading what a prior cycle already did
		o.PruneLocalAfterUpload = true // unattended daemon: don't grow the staging dir
		o.EarlyArchive = t.EarlyArchive
	}
	return o
}

// rotateOneIndex runs one Perform cycle against a single target's index DSN,
// returning the deferred partition count and any failure. A cycle skipped
// because another rotator holds the index's lock returns (1, a *BusyError):
// runCycle counts it as deferred, not failed, and the new-index probe tries
// the index again. Log messages
// are scrubbed: DSNs (and their passwords) never reach the log.
func rotateOneIndex(ctx context.Context, t RotateTarget, s Settings) (int, error) {
	dsn := t.DSN
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		slog.Warn("built-in rotation: skipping unparseable index DSN",
			"error", config.ScrubDSNText(err.Error(), dsn))
		return 0, fmt.Errorf("parse index DSN: %w", err)
	}
	if cfg.DBName == "" {
		slog.Warn("built-in rotation: skipping index DSN without a database name")
		return 0, fmt.Errorf("index DSN without a database name")
	}
	db, err := config.Connect(dsn)
	if err != nil {
		slog.Warn("built-in rotation: cannot connect to index database",
			"db", cfg.DBName, "error", config.ScrubDSNText(err.Error(), dsn))
		return 0, err
	}
	defer db.Close()

	// The probe runs BEFORE Perform on purpose: an index being drained by
	// retention logs its last real drops at Info only because it still held
	// events when it was asked. Probed after the drops, they would go to
	// Debug.
	quietEmpty := false
	if t.NoWriter {
		empty, err := indexHoldsNoEvents(ctx, db, cfg.DBName)
		if err != nil {
			if ctx.Err() != nil {
				// Shutdown mid-cycle: not a failure of this target, as the
				// Perform path below reads it.
				return 0, nil
			}
			slog.Warn("built-in rotation: could not tell whether the index holds events; counting this cycle as failed",
				"db", cfg.DBName, "error", config.ScrubDSNText(err.Error(), dsn))
			return 0, err
		}
		if empty {
			slog.Debug("built-in rotation: index holds no events and has no writer; rotating its empty partitions as housekeeping", "db", cfg.DBName)
			quietEmpty = true
		}
	}

	retain, retainRaw := s.Retain, s.RetainRaw
	if !s.Explicit {
		// No explicit choice: the index itself says which window it runs on
		// (#1709). The record is written when the index is CREATED, so an
		// index that predates the record — an older build's — is recognised
		// by its absence and keeps LegacyRetain, the window it has been
		// running on all along. Changing the default must never shorten an
		// existing index's window behind the operator's back.
		value, recordedAt, found, readErr := indexer.ReadInitialRetain(ctx, db, cfg.DBName)
		imp, err := implicitRetainFrom(value, recordedAt, found, readErr)
		if err != nil {
			if ctx.Err() != nil {
				return 0, nil // shutdown mid-cycle, not a failure
			}
			slog.Warn("built-in rotation: could not read which retention this index was created under; keeping "+LegacyRetain+", the window every index kept before that was recorded",
				"db", cfg.DBName, "error", config.ScrubDSNText(err.Error(), dsn))
		} else if imp.retain != s.Retain {
			noticeKeptRetain(dsn, cfg.DBName, imp.raw, s.RetainRaw)
		}
		retain, retainRaw = imp.retain, imp.raw

		// Upgrade guard: the operator never chose a retention, so history far
		// beyond the window — the signature of a deployment that predates
		// built-in rotation — is not dropped until they do choose.
		//
		// An index is exempt only while its history actually accumulated under
		// the window it records. Depth beyond the window is then the daemon
		// having been stopped, not an upgrade changing the rules, and guarding
		// it would turn any outage longer than the window into a refusal to
		// drop anything — while the catch-up that follows writes the fastest
		// the index ever grows.
		//
		// That is NOT the same as "the index carries a record". An index
		// created empty and then FILLED with older history — restore-index
		// rebuilding it from the archives, or `bintrail index` over months of
		// old binlog files — is new by schema and old by content, and its
		// record describes none of that history. Exempting it would let the
		// first cycle silently undo a restore the operator had just finished.
		// The record's own timestamp is the exact test.
		//
		// The decision itself is guardBlocks, shared with UpgradeGuard so the
		// surfaces that report this index's window (doctor, the console's
		// capacity card and rotation panel) can say when the loop is NOT
		// dropping on it (#2323).
		partitions, err := listPartitions(ctx, db, cfg.DBName)
		if err != nil {
			slog.Warn("built-in rotation: could not evaluate the upgrade guard; skipping drops this cycle",
				"db", cfg.DBName, "error", config.ScrubDSNText(err.Error(), dsn))
			return 0, err
		}
		if g := guardBlocks(partitions, retain, imp.recorded, imp.recordedAt, time.Now()); g.Blocked {
			slog.Error("built-in rotation: existing history extends far beyond the default retention — refusing to drop it without an explicit choice",
				"db", cfg.DBName,
				"oldest_partition", g.Oldest.UTC().Format("2006-01-02 15:04"),
				"default_retain", retainRaw,
				"history_predates_record", g.HistoryPredatesRecord,
				"action", "set --rotate-retain explicitly (e.g. 30d to confirm, 90d to keep more, off to disable) or BINTRAIL_ROTATE_RETAIN")
			retain = 0 // still top up future partitions; no drops
		}
	}

	res, err := Perform(ctx, db, cfg.DBName, loopOptions(retain, retainRaw, s, t, quietEmpty))
	if errors.Is(err, ErrBusy) && ctx.Err() == nil {
		// Another rotator is working on this index (an operator's rotate,
		// an archive repair, another daemon): this cycle changes nothing
		// and the next tick tries again. Counted as one step left undone,
		// not as a healthy cycle: a holder that never lets go keeps the
		// index from shrinking, and the escalation must see that.
		slog.Warn("built-in rotation: another rotation of this index is running; skipping this cycle, the next one tries again",
			"db", cfg.DBName, "detail", config.ScrubDSNText(err.Error(), dsn))
		// The error goes back too: the probe for new indexes (#2412) must
		// try this one again. runCycle does not count it as a failure.
		return 1, err
	}
	if err != nil && ctx.Err() == nil {
		slog.Warn("built-in rotation cycle failed",
			"db", cfg.DBName, "error", config.ScrubDSNText(err.Error(), dsn))
		return res.Deferred, err
	}
	return res.Deferred, nil
}

// guardTrips is the pure decision behind the upgrade guard: strict-> on twice
// the retain window, measured against the oldest named hourly partition.
// p_future and malformed names are ignored; no named partitions (a fresh
// install) never trips.
func guardTrips(partitions []partitionInfo, retain time.Duration, now time.Time) (bool, time.Time) {
	var oldest time.Time
	for _, p := range partitions {
		d, ok := indexer.PartitionDate(p.Name)
		if !ok {
			continue
		}
		if oldest.IsZero() || d.Before(oldest) {
			oldest = d
		}
	}
	if oldest.IsZero() {
		return false, time.Time{}
	}
	return now.Sub(oldest) > 2*retain, oldest
}
