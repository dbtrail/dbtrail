package baseline

import (
	"context"
	"fmt"
	"github.com/dbtrail/dbtrail/internal/carrystore"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/storage"
)

// baselinePruneMinAge is the floor of the AGE mode only (S3URL set, no
// count): a snapshot younger than this is never removed by its age, however
// short Retain is. Retain's smallest unit is already one hour
// (cliutil.ParseRetain), so it is a belt against a caller that passes a
// sub-hour Retain.
//
// The count modes have no time floor (#2678): the folder holds the newest
// KeepNewest, for real. What a just-made snapshot needs is already given by
// the count itself (it is the newest), and what a long reader of an older one
// needs is given by BeginRead, which stops the prune while it runs. An hour
// by the folder's NAME protected neither: it is the instant the snapshot is
// dated, not when it was written or when a reader opened it.
const baselinePruneMinAge = time.Hour

// pruningSuffix marks a snapshot directory that has been renamed aside for
// deletion. A ".<timestamp>.pruning" name does NOT parse via
// parseBaselineDirTimestamp, so it is invisible to every reader/discovery walk
// the instant it is renamed — a crash mid-delete therefore self-excludes the
// half-removed tree rather than leaving a _SUCCESS-marked directory with missing
// table files (which a reader would treat as complete and then get ErrNoBaseline).
const pruningSuffix = ".pruning"

// readDir is os.ReadDir, indirected ONLY so a test can force an enumeration
// failure for a specific snapshot directory and exercise the unreadable
// force-keep path deterministically — a chmod-based test is skipped under a
// root-running CI, where it would otherwise be the safety net. Used solely by
// listSnapshotTables (the per-snapshot enumeration that gates deletion); the
// top-level directory walks deliberately keep os.ReadDir.
var readDir = os.ReadDir

// PruneOptions configures a local baseline-snapshot prune (#616).
//
// Three modes, chosen by the destination and the count:
//
//   - S3URL set, KeepNewest zero: a snapshot is reclaimed only once its copy
//     is confirmed at the destination and it is older than Retain. This
//     mirrors rotation's archive invariant exactly — `PruneLocalAfterUpload
//     && ArchiveS3 != ""` (internal/rotation/rotation.go).
//   - S3URL empty, KeepNewest > 0 (#1681): the local snapshots ARE the only
//     copies, so the invariant is "never leave fewer than KeepNewest": the
//     newest KeepNewest complete snapshots are always kept and older ones are
//     reclaimed. Retain is optional here and, when set, only keeps more.
//   - S3URL set, KeepNewest > 0 (#2658): both invariants at once. The count
//     decides which snapshots are past it, exactly as with no destination,
//     and each of those goes only once its copy is confirmed at the
//     destination. Retain is optional and, when set, only keeps more. In
//     this mode a destination that fails to answer ANY question removes
//     nothing that needed its answer in that attempt
//     (PruneResult.DestinationSilent). A snapshot the upload interval held
//     on this machine on purpose needs no answer: past the count it goes by
//     the count alone, as with no destination.
//
// S3URL empty and KeepNewest zero is a deliberate no-op, logged loudly.
type PruneOptions struct {
	// LocalDir is the baseline output root pruned, laid out as
	// <LocalDir>/<timestamp>/<schema>/<table>.parquet. Required.
	LocalDir string
	// S3URL is the durable S3 prefix the snapshots were uploaded to
	// (s3://bucket/prefix/). Empty disables pruning entirely.
	S3URL string
	// S3Region is the optional AWS region for the durability probe; empty lets
	// the SDK resolve it from the ambient chain (AWS_REGION / ~/.aws / IAM role).
	S3Region string
	// Retain prunes COMPLETE snapshots older than this. Required (> 0) when
	// S3URL is set and KeepNewest is not; optional with KeepNewest, where a
	// snapshot younger than Retain is kept even outside the newest KeepNewest.
	Retain time.Duration
	// KeepNewest is the count retention (#1681, and with a destination since
	// #2658): keep, for every table, the newest KeepNewest complete snapshots
	// holding it, and reclaim snapshots outside all of those (with S3URL set,
	// only the ones the destination confirmed). Only complete, readable
	// snapshots dated at or before Now count as copies; everything else is
	// kept by its own rule and never displaces a real copy. 0 = no pruning by
	// count.
	KeepNewest int
	// S3Cut, when set, is the instant before which the destination's own
	// cleanup removes snapshots (the S3 age rule). The last restore's result
	// dated before it is not asked about and not listed as missing: it was
	// removed from the bucket on purpose and is not sent back, so asking
	// would have it reported as "to send" at every cleanup, for ever.
	S3Cut time.Time
	// CleanupEvery is how often the periodic cleanup of this folder runs,
	// for how long the "waiting for a job" record is believed (twice this).
	// Zero is one hour.
	CleanupEvery time.Duration
	// Now is an injectable clock for tests; the zero value means time.Now().UTC().
	Now time.Time
	// DryRun logs what would be pruned without deleting anything. NOTE: the zero
	// value deletes — set DryRun to preview (matches rotation's convention).
	DryRun bool
}

// PruneResult reports what a prune did, for the caller to log/surface.
//
// The Kept* counters are FIRST-MATCH reason codes, not independent set
// memberships: a snapshot that is both a keeper and recent counts once, as
// KeptKeeper (the order is incomplete > unreadable > keeper > newest > recent
// > not-durable; a pinned snapshot is counted as KeptPinned alone). Together
// with len(Pruned) and KeptUnasked they partition the
// enumerated snapshot set — every snapshot lands in exactly one bucket.
type PruneResult struct {
	// Pruned holds the snapshot directory names actually removed (or, under
	// DryRun, that would be removed). A snapshot counts as removed once it has
	// been renamed aside, because from that instant no listing shows it, even
	// if deleting the renamed tree then fails and is retried next cycle.
	Pruned []string
	// ReclaimedBytes is the disk the removals freed: files with no other link.
	// A carried-forward file is a hard link shared with a newer snapshot, and
	// deleting one of its names frees nothing, so it is not counted. Under
	// DryRun the count is a lower bound (a file shared only among snapshots
	// that would all be removed is not counted).
	ReclaimedBytes int64
	// KeptNewest counts snapshots retained because they are among the newest
	// KeepNewest and not already kept as a keeper.
	KeptNewest int
	// DestinationSilent reports that, in a prune by count against a
	// destination (#2658), the destination failed to answer at least one
	// question, so this attempt removed NOTHING that needed its answer: what
	// it had confirmed until then is counted in KeptUnasked instead of
	// removed. Snapshots held on purpose need no answer and still go. A
	// failure, recorded in words. Never set in the other two modes.
	DestinationSilent bool
	// KeptUnasked counts the snapshots such an attempt would have removed.
	KeptUnasked int
	// Busy reports that another prune held this directory's lock, so this one
	// did nothing. Not an error: the other prune is doing the same job.
	Busy bool
	// RestoredPastS3Age names the last restore's result when it is older
	// than the age the destination keeps (PruneOptions.S3Cut): kept here
	// only, not asked about, not sent.
	RestoredPastS3Age string
	// RestoredUnasked names the last restore's result when the question to
	// the destination about it FAILED: listed in NotAtDestination so it is
	// sent again, and the page says "could not be asked", not "S3 does not
	// have it".
	RestoredUnasked string
	// NotAsked names the snapshots among NotAtDestination that the
	// destination could not be ASKED about: the last restore's result whose
	// question failed, and the snapshots S3 refused (Denied). Not known to
	// be missing, so the page says "could not be asked" for them.
	NotAsked []string
	// Denied counts the snapshots S3 refused the question about (403,
	// storage.IsAccessDenied) while it answered for others (#2689): each is
	// kept, listed in NotAtDestination to be sent again, and not counted in
	// ProbeErrors, so it stops no other removal. Credentials without
	// s3:ListBucket refuse a HEAD of a key that does not exist instead of
	// answering 404, which is exactly a snapshot whose upload failed.
	Denied int
	// DestinationDenied reports that S3 refused every question the attempt
	// asked, the check of the newest snapshots included (#2689): nothing can
	// be confirmed, so the refusals count in ProbeErrors as any failure, and
	// none is listed as missing. A HEAD carries no error body, so expired,
	// invalid and unauthorized credentials all look like this.
	DestinationDenied bool
	// ReadRefused names the snapshots among Denied that the cleanup had sent
	// again, which S3 accepted, and that S3 refused again (#2696): it takes
	// uploads to them and refuses to read them back (no s3:GetObject). Kept,
	// listed, and not sent again: sending would succeed and change nothing,
	// at every cleanup, for ever.
	ReadRefused []string
	// restoredReadRefused: the last restore's result is among ReadRefused
	// (#2701). It was asked on its own rule, so it is not among Denied.
	restoredReadRefused bool
	// DestinationWriteOnly reports that every refused question was about such
	// a snapshot and that S3 confirmed none, the check of the newest included
	// (#2696): a destination that accepts uploads and refuses every read.
	// Nothing that needed its answer is removed, nothing is sent again.
	DestinationWriteOnly bool
	// KeptPinned counts snapshots kept because a reader is on that one
	// snapshot now: one of this process (PinSnapshot, #2678: a download, a
	// SQL statement, an Explain), or of any process that holds it
	// (HoldSnapshot, #2675: an Iceberg export, a verify run, a full-table
	// reconstruct, a cascade lookup). The rest of the folder is pruned as
	// usual.
	KeptPinned int
	// Reading names the job of this process that reads older snapshots of
	// this directory now (BeginRead, #2678), so this prune did nothing: a
	// snapshot is not removed under a reader. Not an error and not recorded
	// as one; the prune after the job ends does the work. Empty when none.
	Reading string
	// Unremoved counts snapshots the prune planned to remove and could not
	// move aside; they are still listed, and the attempt is recorded as a
	// failure (LastPruneFailureFile).
	Unremoved int
	// firstRemoveErr is the first of those errors, for the failure record.
	firstRemoveErr string
	// Undeleted counts snapshots that left the listing (renamed aside, so in
	// Pruned) whose files could not all be deleted: the disk they hold is
	// not back yet. A failure, recorded with the first error.
	Undeleted      int
	firstDeleteErr string
	// SweepFailures counts leftovers of earlier removals (".<ts>.pruning")
	// that still could not be deleted this cycle. Without it the cycle after
	// a failed delete plans nothing, counts as a success, and clears the
	// record while the disk stays full.
	SweepFailures int
	firstSweepErr string
	// firstUnreadable is the path and error of the first snapshot counted in
	// KeptUnreadable, for the failure record.
	firstUnreadable string
	// KeptKeeper counts snapshots retained because they are the newest snapshot
	// containing some table — reconstruct.FindBaseline's per-table target.
	KeptKeeper int
	// KeptNotDurable counts snapshots retained because no durable S3 copy was
	// confirmed (never delete the only copy).
	KeptNotDurable int
	// KeptHeld counts snapshots retained that the upload interval kept on this
	// machine on purpose (#2596, MarkUploadHeld) and that no newer snapshot
	// confirmed in S3 supersedes yet. Apart from KeptNotDurable: they are not
	// missing from the destination, so they are neither resent nor reported
	// as missing.
	KeptHeld int
	// NotAtDestination names the snapshots among KeptNotDurable that the
	// destination ANSWERED it does not have (a probe error is not an
	// answer): complete local snapshots whose upload never finished, which
	// sending again is what fixes. Oldest first.
	NotAtDestination []string
	// KeptRecent counts snapshots retained because they are within the retention
	// window or younger than the safety floor.
	KeptRecent int
	// KeptIncomplete counts snapshots skipped because they carry an _INCOMPLETE
	// marker (an in-progress write or a partial run resumable via --retry — never
	// our business).
	KeptIncomplete int
	// RemovedEmpty names the empty snapshot folders this cleanup removed
	// (#2691), or would remove in a dry run: folders named as a snapshot
	// that held no file at all, in them or below, for emptySnapshotDirAge.
	// Not counted in Pruned: no snapshot was in them.
	RemovedEmpty []string
	// KeptUnreadable counts complete snapshots kept because their directory could
	// not be fully enumerated (a transient os.ReadDir failure: fd exhaustion, an
	// NFS/permission blip). We cannot prove such a snapshot is redundant, so the
	// fail-safe direction for a delete is to keep it — reconstruct can still
	// os.Stat its table files even when the dir cannot be listed.
	KeptUnreadable int
	// ProbeErrors counts snapshots whose S3 durability could not be confirmed due
	// to a probe error (not a clean 404). It is a SUBSET of KeptNotDurable — those
	// kept because the probe errored rather than cleanly reported absence; the two
	// are different axes (where it landed vs why we couldn't confirm) and nothing
	// sums them. A nonzero value means retention is not reclaiming everything it
	// could because S3 was unreachable. A refusal about one snapshot while S3
	// answered for others is not counted here: see Denied.
	ProbeErrors int
}

// durableProbe reports whether a snapshot directory has a confirmed durable copy
// in S3. It is the testing seam: PruneLocal builds an S3 HeadObject probe;
// pruneWithProbe takes it so the invariant logic is exercised without a live
// client (mirrors upload.go's s3UploadOps seam).
type durableProbe func(ctx context.Context, snapshotName string) (bool, error)

// PruneLocal removes redundant local baseline snapshots under opts.LocalDir,
// honoring these invariants (#616), plus a recency floor and a force-keep for
// snapshots whose directory can't be enumerated — both of which only ever keep
// MORE:
//
//   - Never delete the only copy: a snapshot is pruned only when its _SUCCESS
//     marker is confirmed present in S3 at the exact same timestamp prefix.
//   - Never delete the newest usable snapshot: the newest COMPLETE snapshot
//     containing each table is kept, matching reconstruct.FindBaseline's
//     per-table selection — pruning it would break Time-travel for that table.
//     A snapshot whose directory can't be listed is also force-kept: it may be
//     the newest readable copy of a table (reconstruct os.Stats the file path).
//   - Respect markers: _INCOMPLETE snapshots are never touched (they may be an
//     in-progress write or a partial run resumable via --retry), and a complete
//     snapshot is renamed aside before deletion so a reader never sees a
//     half-removed one.
//
// Pruning only ever narrows how far back local Time-travel reaches; the present
// (an `at=now` reconstruct) always resolves to a kept keeper, never to a pruned
// snapshot — findBaselineLocal filters candidates to at-or-before `at`.
func PruneLocal(ctx context.Context, opts PruneOptions) (PruneResult, error) {
	if opts.LocalDir == "" {
		return PruneResult{}, fmt.Errorf("baseline prune: LocalDir is required")
	}
	if opts.KeepNewest < 0 {
		return PruneResult{}, fmt.Errorf("baseline prune: KeepNewest must not be negative")
	}
	if opts.S3URL == "" {
		if opts.KeepNewest > 0 {
			if opts.Retain < 0 {
				return PruneResult{}, fmt.Errorf("baseline prune: Retain must not be negative")
			}
			// Local-only retention (#1681): no durability probe, the floor is
			// the newest KeepNewest instead.
			return pruneWithProbe(ctx, opts, nil)
		}
		// No durable destination and no count to keep → every local snapshot
		// is the only copy. Refuse, loudly, so a retention setting on a
		// local-only deployment is not a silent no-op that looks like a bug
		// when the disk keeps filling.
		slog.Warn("baseline prune: no S3 destination configured and no number of local snapshots to keep; refusing to prune local snapshots (they are the only copy).",
			"dir", opts.LocalDir)
		return PruneResult{}, nil
	}
	if opts.Retain < 0 {
		return PruneResult{}, fmt.Errorf("baseline prune: Retain must not be negative")
	}
	if opts.Retain == 0 && opts.KeepNewest == 0 {
		// A destination with neither an age nor a count has no rule to
		// prune by.
		return PruneResult{}, fmt.Errorf("baseline prune: Retain must be positive")
	}

	bucket, prefix, err := storage.ParseS3URL(opts.S3URL)
	if err != nil {
		return PruneResult{}, fmt.Errorf("baseline prune: invalid S3 URL %q: %w", opts.S3URL, err)
	}
	client, err := storage.NewS3ClientForBucket(ctx, bucket, opts.S3Region)
	if err != nil {
		return PruneResult{}, fmt.Errorf("baseline prune: %w", err)
	}

	probe := func(ctx context.Context, snapshotName string) (bool, error) {
		// The exact key Upload published the _SUCCESS marker at:
		// <prefix>/<timestamp>/_SUCCESS. An exact HeadObject (not a glob/prefix
		// match) is the strongest "this snapshot is durable" signal — a loose
		// match could false-positive and prune the only copy.
		key, err := storage.BuildS3Key(opts.LocalDir, filepath.Join(opts.LocalDir, snapshotName, SuccessMarker), prefix)
		if err != nil {
			return false, err
		}
		return storage.S3ObjectExists(ctx, client, bucket, key)
	}
	return pruneWithProbe(ctx, opts, probe)
}

// PruneLocalAsking is PruneLocal with the question "does the destination
// hold this snapshot" answered by has instead of an S3 client: for a caller
// that proves a snapshot durable some other way, and for tests outside this
// package that drive a prune against a destination with real files. has
// returns an error when the destination could not be asked, never false.
// opts.S3URL must be set: with none, there is nobody to ask and PruneLocal
// is the call.
func PruneLocalAsking(ctx context.Context, opts PruneOptions, has func(ctx context.Context, snapshotName string) (bool, error)) (PruneResult, error) {
	if opts.LocalDir == "" || opts.S3URL == "" || has == nil {
		return PruneResult{}, fmt.Errorf("baseline prune: a folder, a destination and a way to ask it are required")
	}
	if opts.KeepNewest < 0 || opts.Retain < 0 || (opts.Retain == 0 && opts.KeepNewest == 0) {
		return PruneResult{}, fmt.Errorf("baseline prune: a count or an age is required, neither negative")
	}
	return pruneWithProbe(ctx, opts, has)
}

// pruneWithProbe runs one prune attempt and records its outcome beside the
// snapshots (#1681): a failed attempt writes .last-prune-failure.json (when,
// and why), a successful one removes it. A dry run and a prune that stepped
// aside for another touch neither. Recording is best-effort and logged: the
// attempt's own result is returned unchanged.
func pruneWithProbe(ctx context.Context, opts PruneOptions, probe durableProbe) (PruneResult, error) {
	res, err := pruneAttempt(ctx, opts, probe)
	if !opts.DryRun && !res.Busy {
		// For the page: a folder over its count because the cleanup waits
		// for a job says so, and stops saying so at the first cleanup that
		// ran.
		noteCleanupWaiting(opts.LocalDir, res.Reading, opts.CleanupEvery)
	}
	if opts.DryRun || res.Busy || (res.Reading != "" && len(res.Pruned) == 0) {
		return res, err
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if reason := pruneFailureReason(res, err); reason != "" {
		if werr := writeFailureRecord(opts.LocalDir, PruneFailure{At: now, Reason: reason}); werr != nil {
			slog.Error("baseline prune: the attempt failed and the record of the failure could not be written either; the page will not say it",
				"dir", opts.LocalDir, "reason", reason, "error", werr)
		}
	} else if rerr := removeRecord(filepath.Join(opts.LocalDir, LastPruneFailureFile)); rerr != nil && !os.IsNotExist(rerr) {
		slog.Error("baseline prune: the attempt succeeded but the record of an earlier failure could not be removed; the page will go on showing it",
			"dir", opts.LocalDir, "error", rerr)
	}
	recordNotInDestination(opts, res, err, now)
	return res, err
}

// recordNotInDestination keeps NotInDestinationFile in step with a completed
// attempt: the snapshots the destination answered it does not have (kept
// minus the ones that could not be checked, which the failure record names).
// An attempt that returned an error leaves the record as it was: its counts
// are partial. With no destination the record is stale (the server stopped
// sending to S3) and goes.
func recordNotInDestination(opts PruneOptions, res PruneResult, err error, now time.Time) {
	if err != nil {
		return
	}
	if res.DestinationSilent {
		// The destination did not answer: what it lacked at the last
		// attempt that asked is still the newest answer there is. Removing
		// the record would read as "S3 has them all" (#2658).
		return
	}
	path := filepath.Join(opts.LocalDir, NotInDestinationFile)
	n := res.KeptNotDurable - res.ProbeErrors
	if opts.S3URL == "" || n <= 0 {
		if rerr := removeRecord(path); rerr != nil && !os.IsNotExist(rerr) {
			slog.Error("baseline prune: every old snapshot is at the destination, but the record saying some were not could not be removed; the page will go on showing it",
				"dir", opts.LocalDir, "error", rerr)
		}
		return
	}
	names := res.NotAtDestination
	if len(names) > notInDestinationNamesKept {
		names = names[:notInDestinationNamesKept]
	}
	if werr := writeNotInDestRecord(opts.LocalDir, NotInDestination{At: now, Count: n, Names: names, NotAsked: res.NotAsked, ReadRefused: res.ReadRefused}); werr != nil {
		slog.Error("baseline prune: snapshots the destination does not have were kept, and the record of them could not be written; the page will not say it",
			"dir", opts.LocalDir, "kept", n, "error", werr)
	}
}

// pruneFailureReason is why an attempt counts as failed, in words the page
// can show, or "" when it did everything it planned. Snapshots kept for lack
// of a confirmed S3 copy are policy, not failure; snapshots that could not be
// CHECKED are a failure, because retention stalls while the page would say
// it runs.
func pruneFailureReason(res PruneResult, err error) string {
	if err != nil {
		return err.Error()
	}
	var why []string
	if res.Unremoved > 0 {
		why = append(why, fmt.Sprintf("%s could not be removed: %s.", snapshotsWord(res.Unremoved), res.firstRemoveErr))
	}
	if res.Undeleted > 0 {
		why = append(why, fmt.Sprintf("%s left the list, but their files could not all be deleted, so the disk space is not free yet: %s. DBTrail tries again at the next cleanup; check that it may delete files in that folder.",
			snapshotsWord(res.Undeleted), res.firstDeleteErr))
	}
	if res.SweepFailures > 0 {
		why = append(why, fmt.Sprintf("Files of %s removed earlier could not be deleted: %s. Check that DBTrail may delete files in that folder.",
			snapshotsWord(res.SweepFailures), res.firstSweepErr))
	}
	if res.KeptUnreadable > 0 {
		why = append(why, fmt.Sprintf("%s could not be read, so they are kept and never removed: %s. Check that DBTrail may read that folder.",
			snapshotsWord(res.KeptUnreadable), res.firstUnreadable))
	}
	switch {
	case res.DestinationSilent:
		why = append(why, "The S3 destination could not be asked, so no snapshot that was sent to S3 was removed from this folder in this cleanup. DBTrail asks again at the next one.")
	case res.ProbeErrors > 0:
		why = append(why, fmt.Sprintf("%s could not be checked at the S3 destination, so they were kept.", snapshotsWord(res.ProbeErrors)))
	}
	if res.DestinationDenied {
		why = append(why, "S3 refused every question about these snapshots (access denied), so DBTrail cannot tell which ones it has. Check that the credentials are valid and that they have s3:GetObject on this S3 prefix.")
	}
	deniedRead := len(res.ReadRefused)
	if res.restoredReadRefused {
		deniedRead-- // not among Denied
	}
	if n := res.Denied - deniedRead; n > 0 {
		itIs, it := "it is", "it"
		if n > 1 {
			itIs, it = "they are", "them"
		}
		why = append(why, fmt.Sprintf("%s could not be checked at the S3 destination: S3 refused the question (access denied), so %s kept here until S3 confirms it has %s. "+
			"S3 answers that way about a copy it does not have when the credentials lack s3:ListBucket, and about every copy when they lack s3:GetObject.",
			snapshotsWord(n), itIs, it))
	}
	// Refused after a send S3 took (#2696): S3's 403 does not say whether
	// s3:GetObject is missing or the credentials stopped working (#2701),
	// so both are named.
	const readCauses = "either the credentials lack s3:GetObject on this prefix, or they are no longer valid; check both."
	switch n := len(res.ReadRefused); {
	case res.DestinationWriteOnly:
		why = append(why, "S3 refuses to read back what it accepted: "+readCauses+
			" DBTrail cannot confirm any snapshot is there, so it keeps them here, and it does not send them again: S3 took each one and then refused to read it.")
	case n == 1:
		why = append(why, "1 snapshot was sent again, and S3 took it but refuses to read it back: "+readCauses+" It is kept here and not sent again.")
	case n > 1:
		why = append(why, fmt.Sprintf("%d snapshots were sent again, and S3 took them but refuses to read them back: %s They are kept here and not sent again.", n, readCauses))
	}
	// One cause per line, and "\n" only: the page renders them line by line,
	// and a path or an error can itself contain "; " or ", ".
	return strings.Join(why, "\n")
}

// snapshotsWord is "1 snapshot" or "n snapshots".
func snapshotsWord(n int) string {
	if n == 1 {
		return "1 snapshot"
	}
	return fmt.Sprintf("%d snapshots", n)
}

// pathErr names the path an error is about, once: an os error already
// carries it, an injected one may not.
func pathErr(path string, err error) string {
	if strings.Contains(err.Error(), path) {
		return err.Error()
	}
	return path + ": " + err.Error()
}

// pruneAttempt is PruneLocal's IO body with the durability check injected, so
// the keeper/marker/age invariants are testable without S3. With no S3URL it
// is the local-only keep-newest mode (#1681): there is nothing to confirm
// durable, probe is unused, and the newest opts.KeepNewest snapshots take the
// probe's place as the floor. The mode is decided by S3URL, never by the
// probe, so a destination always means "delete only what it confirmed". With
// a destination AND a count (#2658) the newest opts.KeepNewest are a floor
// too, on top of the confirmation.
func pruneAttempt(ctx context.Context, opts PruneOptions, probe durableProbe) (PruneResult, error) {
	now := opts.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	localOnly := opts.S3URL == ""
	if localOnly && opts.KeepNewest <= 0 {
		// Defensive: no destination and no floor would reclaim every
		// non-keeper. PruneLocal never builds this; refuse rather than trust it.
		return PruneResult{}, fmt.Errorf("baseline prune: local-only pruning needs KeepNewest > 0")
	}
	if !localOnly && probe == nil {
		return PruneResult{}, fmt.Errorf("baseline prune: a destination needs a durability probe")
	}

	// One prune per directory at a time (#1681): `bintrail baseline
	// --baseline-retain`, which prunes after its upload, and the daemon's loop
	// can meet on one root, and each decides from its own listing. A missing directory has nothing to prune and nothing to
	// lock.
	if _, err := os.Stat(opts.LocalDir); os.IsNotExist(err) {
		return PruneResult{}, nil
	}
	// A snapshot is not removed under a reader (#2678): while a job of this
	// process reads older snapshots of this folder, nothing is removed from
	// it, in any mode. A dry run removes nothing and still says its plan.
	if !opts.DryRun {
		what, _, stuck := readingNow(opts.LocalDir, time.Now())
		if stuck > 0 {
			slog.Warn("baseline prune: a job has been reading this folder's older snapshots for longer than any such job runs, so the cleanup no longer waits for it",
				"dir", opts.LocalDir, "jobs", stuck, "waited", readHoldLimit)
		}
		if what != "" {
			slog.Info("baseline prune: a job is reading this folder's older snapshots; nothing is removed from it until the job ends",
				"dir", opts.LocalDir, "job", what)
			return PruneResult{Reading: what}, nil
		}
	}
	unlock, busy, err := lockPrune(opts.LocalDir)
	if err != nil {
		return PruneResult{}, fmt.Errorf("baseline prune: %w", err)
	}
	if busy {
		slog.Info("baseline prune: another prune is running on this directory; skipping this cycle", "dir", opts.LocalDir)
		return PruneResult{Busy: true}, nil
	}
	defer unlock()

	// Sweep any ".<ts>.pruning" leftovers from a previous crashed cycle first —
	// they are already invisible to discovery, but they still occupy disk.
	sweepFailures, firstSweepErr := sweepPruningLeftovers(opts.LocalDir)
	if !opts.DryRun {
		// Records of reads whose snapshot is gone (#2675).
		sweepHoldRecords(opts.LocalDir)
	}
	removedEmpty := sweepEmptySnapshotDirs(opts.LocalDir, pinnedNow(opts.LocalDir, time.Now()), time.Now(), opts.DryRun)

	snaps, err := enumerateLocalSnapshots(opts.LocalDir)
	if err != nil {
		return PruneResult{}, fmt.Errorf("baseline prune: %w", err)
	}
	// What a reader is on now is neither planned nor asked about: taken out
	// of the list the plan is made from, after the keepers and the newest N
	// were worked out from all of it, so a pin never changes which
	// snapshots are the count's.
	//
	// The last restore's result is outside the count altogether (#2678): it
	// is named for a past moment, and when that moment falls among the newest
	// N it would take one of their places and push a real snapshot out. So
	// the keepers and the newest N are worked out WITHOUT it (countable), and
	// it is kept by its own rule below (restoredKept).
	all := snaps
	restored, _ := lastRestored(opts.LocalDir, opts.DryRun, opts.S3Cut)
	var countable []localSnapshot
	var restoredSnap *localSnapshot
	for i := range all {
		if all[i].name == restored && all[i].complete && !all[i].unreadable {
			restoredSnap = &all[i]
			continue
		}
		countable = append(countable, all[i])
	}
	var keptPinned int
	pinned := map[string]string{}
	if !opts.DryRun {
		pinned = pinnedNow(opts.LocalDir, time.Now())
	}
	snaps = nil
	for _, s := range countable {
		if what, ok := pinned[s.name]; ok {
			keptPinned++
			slog.Info("baseline prune: a reader is on this snapshot; it stays until the reader ends", "dir", opts.LocalDir, "snapshot", s.name, "reader", what)
			continue
		}
		snaps = append(snaps, s)
	}
	// Carried on the result whatever the plan says: a leftover that cannot be
	// deleted is a failure even in a cycle that has nothing new to remove.
	withSweep := func(res PruneResult) PruneResult {
		res.SweepFailures, res.firstSweepErr = sweepFailures, firstSweepErr
		res.RemovedEmpty = removedEmpty
		res.KeptPinned += keptPinned
		for _, s := range all {
			if s.unreadable {
				res.firstUnreadable = s.readErr
				break
			}
		}
		return res
	}
	keepers := computeKeepers(countable, now)
	keepPointerTarget(opts.LocalDir, keepers)
	// restoredKept adds the last restore's result to a plan's tally: always
	// kept. With a destination it is asked about like a snapshot that could
	// go, so one whose upload failed is listed as missing there and sent
	// again (resendLacking) instead of staying on this disk alone for good.
	restoredKept := func(res PruneResult, probeErrors *int) PruneResult {
		if restoredSnap == nil {
			return res
		}
		if localOnly {
			res.KeptKeeper++
			return res
		}
		past := !opts.S3Cut.IsZero() && restoredSnap.ts.Before(opts.S3Cut)
		if !opts.DryRun {
			noteRestoredLocalOnly(opts.LocalDir, restoredSnap.name, past)
		}
		if past {
			// Past the age S3 keeps: on this machine only, by that rule.
			res.KeptKeeper++
			res.RestoredPastS3Age = restoredSnap.name
			return res
		}
		ok, perr := probe(ctx, restoredSnap.name)
		_, resent := resentMarks(opts.LocalDir)[restoredSnap.name]
		if perr == nil && resent && !opts.DryRun {
			// S3 answered about it: the mark's evidence is spent (#2701).
			forgetResent(opts.LocalDir, restoredSnap.name)
		}
		// Refused after a send S3 took: a read it refuses, whether for a
		// missing s3:GetObject or for credentials that stopped working; S3's
		// 403 does not say which (a HEAD needs s3:GetObject, so without it
		// every key answers 403, one that does not exist included).
		refusedRead := perr != nil && resent && storage.IsAccessDenied(perr)
		switch {
		case refusedRead:
			// Sent again by the cleanup, taken by S3, and refused since
			// (#2701, as #2696 for the others): S3 takes uploads here and
			// refuses to read them, so sending it again changes nothing.
			// Kept, listed as refused to read, and not sent again.
			slog.Warn("baseline prune: S3 took the last restore's snapshot when it was sent again and refuses to read it back; it is kept, and not sent again",
				"snapshot", restoredSnap.name, "error", perr)
			res.KeptNotDurable++
			res.NotAtDestination = append(res.NotAtDestination, restoredSnap.name)
			res.NotAsked = append(res.NotAsked, restoredSnap.name)
			res.ReadRefused = append(res.ReadRefused, restoredSnap.name)
			res.restoredReadRefused = true
			res.RestoredUnasked = restoredSnap.name
		case perr != nil:
			// NOT counted in probeErrors. This snapshot is never removed, so
			// the answer about it decides no removal; counted, one failed
			// question about it stopped every other removal of the cycle
			// (the silent-destination guard), and with an error that does
			// not pass (a policy without s3:ListBucket answers 403 for a
			// missing object) the folder grew without bound. It is not known
			// to be in the bucket, so it is listed as to send.
			slog.Warn("baseline prune: could not confirm that the last restore's snapshot is in S3; it is kept either way, and listed as to send",
				"snapshot", restoredSnap.name, "error", perr)
			res.KeptNotDurable++
			res.NotAtDestination = append(res.NotAtDestination, restoredSnap.name)
			res.NotAsked = append(res.NotAsked, restoredSnap.name)
			res.RestoredUnasked = restoredSnap.name
		case !ok:
			res.KeptNotDurable++
			res.NotAtDestination = append(res.NotAtDestination, restoredSnap.name)
		default:
			res.KeptKeeper++
		}
		return res
	}
	// Read in both modes, so a mark whose snapshot is gone is swept in both.
	held := heldSnapshots(opts.LocalDir, opts.DryRun)

	if localOnly {
		newest := computeNewestN(countable, opts.KeepNewest, now)
		// The pair a check compares, which only this folder holds (#2691).
		keepCheckPair(opts.LocalDir, keepers)
		pruneNames, res := planPruneKeepNewest(snaps, keepers, newest, opts.Retain, 0, now)
		res = restoredKept(res, nil)
		why := "no external destination; keeping the newest " + fmt.Sprint(opts.KeepNewest)
		return withSweep(removePlanned(opts, now, pruneNames, res, func(string) string { return why })), nil
	}

	// A count beside the destination (#2658): the newest KeepNewest holding
	// each table are a floor here as in the local-only mode, whatever the
	// destination says about them. nil without a count.
	counted := opts.KeepNewest > 0
	var newest map[string]bool
	// The hour is the age mode's alone (#2678): with a count, the count
	// decides, and a set Retain still keeps what is younger than it.
	minAge := baselinePruneMinAge
	if counted {
		newest = computeNewestN(countable, opts.KeepNewest, now)
		minAge = 0
	}

	// Confirm durability only for snapshots that could actually be pruned —
	// complete, readable, not a keeper, not one of the newest N, and already
	// past the retention/min-age floor. Keepers and recent snapshots are kept
	// regardless of S3, so probing them would waste HeadObject calls. A probe
	// error is fail-safe: treat as NOT durable (keep), never as durable (which
	// could delete the only copy).
	durable := make(map[string]bool)
	// byCount are the held snapshots past the count, which go without the
	// destination's answer (counted mode only).
	byCount := map[string]bool{}
	var probeErrors int
	// denied are the snapshots S3 refused the question about (#2689); asked
	// is every snapshot asked, for the check below; answered reports that
	// at least one question got an answer.
	var denied []string
	asked := map[string]bool{}
	answered, confirmed := false, false
	// The snapshots sent again and not confirmed since (#2696), and those S3
	// answered about in this cycle, whose marks go.
	marks := resentMarks(opts.LocalDir)
	answeredNames := map[string]bool{}
	var heldCandidates []localSnapshot
	for _, s := range snaps {
		if !s.complete || s.unreadable || keepers[s.name] || newest[s.name] {
			continue
		}
		age := now.Sub(s.ts)
		if age < opts.Retain || age < minAge {
			continue // too recent to prune → no need to confirm durability
		}
		if held[s.name] {
			if counted {
				// Held on this machine on purpose (#2596), so by its own
				// definition not meant to be in the bucket: removing it
				// loses nothing that was meant to be durable. Past the
				// count it goes by the count alone, as on a server with no
				// destination (#2658): not asked about, and waiting for
				// nothing newer in S3. The bucket keeps the last snapshot
				// that was sent; the disk keeps the newest N. A snapshot
				// whose upload was TRIED and failed carries no mark, and is
				// kept until the bucket has it.
				byCount[s.name] = true
				continue
			}
			// Not in S3 by design, so not probed: decided below against the
			// newest snapshot that is.
			heldCandidates = append(heldCandidates, s)
			continue
		}
		asked[s.name] = true
		ok, perr := probe(ctx, s.name)
		if perr != nil && storage.IsAccessDenied(perr) {
			// Decided once every question is in: about this one snapshot
			// when S3 answers others, the general failure when it answers
			// none.
			slog.Warn("baseline prune: S3 refused the question whether it has this snapshot (access denied); keeping it",
				"snapshot", s.name, "error", perr)
			denied = append(denied, s.name)
			continue
		}
		if perr != nil {
			slog.Warn("baseline prune: could not confirm S3 durability; keeping snapshot",
				"snapshot", s.name, "error", perr)
			probeErrors++
			continue // absent from `durable` → planPrune keeps it
		}
		answered = true
		confirmed = confirmed || ok
		answeredNames[s.name] = true
		durable[s.name] = ok
	}
	// A refusal is about one snapshot only when S3 answers for others
	// (#2689). In a cycle where it answered none, the newest snapshots, which
	// were sent, are asked as the check. A failure that is not a refusal
	// means the bucket cannot be asked at all, and then a refusal is one
	// more question it did not answer.
	//
	// A refused snapshot the cleanup had sent again (#2696) is a write S3
	// accepted and a read it refuses: listed, never sent again. When every
	// refusal is one of those and S3 confirms nothing, the check included,
	// the destination takes uploads and refuses reads, which is said as such.
	var deniedAll, writeOnly bool
	var readRefused []string
	if len(denied) > 0 {
		for _, name := range denied {
			if _, sent := marks[name]; sent {
				readRefused = append(readRefused, name)
			}
		}
		perObject := false
		switch {
		case probeErrors > 0:
		case len(readRefused) == len(denied) && !confirmed:
			answers, ok, failed := bucketAnswers(ctx, snaps, held, asked, probe, now)
			perObject = !failed
			writeOnly = !failed && !(answers && ok)
		case answered:
			perObject = true
		default:
			answers, _, failed := bucketAnswers(ctx, snaps, held, asked, probe, now)
			perObject = answers
			deniedAll = !answers && !failed
		}
		if perObject {
			for _, name := range denied {
				durable[name] = false // kept, and listed
			}
		} else {
			probeErrors += len(denied)
			denied, readRefused = nil, nil
		}
	}
	if !opts.DryRun {
		forgetAnsweredResends(opts.LocalDir, marks, answeredNames, all)
	}
	// Without a count, a held snapshot waits for a newer one confirmed in
	// S3 (#2596). With one there are no such candidates: byCount took them.
	superseded, _ := supersededHeld(ctx, snaps, held, heldCandidates, durable, probe, now)
	for name := range superseded {
		durable[name] = true
	}
	for name := range byCount {
		durable[name] = true
	}

	pruneNames, res := planPruneHeld(snaps, keepers, newest, durable, held, opts.Retain, minAge, now)
	res.NotAsked, res.Denied, res.DestinationDenied = denied, len(denied), deniedAll
	res.ReadRefused, res.DestinationWriteOnly = readRefused, writeOnly
	res = restoredKept(res, &probeErrors)
	res.ProbeErrors = probeErrors
	if counted && probeErrors > 0 {
		// By count, a destination that cannot be asked removes nothing that
		// needed its answer (#2658), not even what it confirmed before the
		// question that failed: the count runs every cycle on every new
		// server, and a bucket that answers some questions and fails others
		// is not one to delete against. The held snapshots needed no answer
		// and still go. The attempt is recorded as failed, in words.
		var free []string
		for _, name := range pruneNames {
			if byCount[name] {
				free = append(free, name)
			}
		}
		slog.Warn("baseline prune: the S3 destination could not be asked, so no snapshot that was sent to it is removed from this folder in this cycle",
			"dir", opts.LocalDir, "held_back", len(pruneNames)-len(free), "unchecked", probeErrors)
		res.DestinationSilent = true
		res.KeptUnasked = len(pruneNames) - len(free)
		pruneNames = free
	}
	if probeErrors > 0 {
		// One aggregate signal so a systemic S3 outage reads as "retention stalled
		// because S3 is unreachable", not just a scatter of per-snapshot warns.
		slog.Warn("baseline prune: S3 durability could not be confirmed for some snapshots; retention is not reclaiming all eligible disk",
			"unconfirmed", probeErrors)
	}

	return withSweep(removePlanned(opts, now, pruneNames, res, func(name string) string {
		if superseded[name] {
			return "kept on this machine by the upload interval, and a newer snapshot is in S3"
		}
		if byCount[name] {
			return "kept on this machine by the upload interval, and past the newest " + fmt.Sprint(opts.KeepNewest)
		}
		if counted {
			return "past the newest " + fmt.Sprint(opts.KeepNewest) + ", and its copy is in S3"
		}
		return "durable copy in S3"
	})), nil
}

// bucketChecks bounds the snapshots bucketAnswers asks about.
const bucketChecks = 3

// bucketAnswers reports whether S3 answers questions at all, in a cycle where
// every question it was asked was refused (#2689): it asks about the newest
// complete, readable snapshots not held on this machine, dated at or before
// now and not asked already, newest first, at most bucketChecks of them. Those
// were sent, so S3 should have them. Any answer, "here" or "not here", means
// it answers, and the refusals are about those snapshots alone; confirmed is
// that the answer was "here" (S3 reads at least that one, #2696). A refusal
// of each, or nothing to ask, means it does not; failed reports a failure
// that is not a refusal, which ends the check.
func bucketAnswers(ctx context.Context, snaps []localSnapshot, held, asked map[string]bool, probe durableProbe, now time.Time) (answers, confirmed, failed bool) {
	var check []localSnapshot
	for _, s := range snaps {
		if s.complete && !s.unreadable && !held[s.name] && !asked[s.name] && !s.ts.After(now) {
			check = append(check, s)
		}
	}
	sort.Slice(check, func(i, j int) bool { return check[i].ts.After(check[j].ts) })
	for i, s := range check {
		if i == bucketChecks {
			break
		}
		ok, err := probe(ctx, s.name)
		switch {
		case err == nil:
			return true, ok, false
		case !storage.IsAccessDenied(err):
			slog.Warn("baseline prune: could not ask S3 about a newer snapshot to tell whether it answers at all",
				"snapshot", s.name, "error", err)
			return false, false, true
		}
	}
	return false, false, false
}

// forgetAnsweredResends removes from the record of snapshots sent again
// (ResentFile) the ones S3 answered about in this cycle and the ones no
// longer on disk: the evidence is about a refusal that followed a send.
func forgetAnsweredResends(dir string, marks map[string]time.Time, answered map[string]bool, all []localSnapshot) {
	if len(marks) == 0 {
		return
	}
	present := map[string]bool{}
	for _, s := range all {
		present[s.name] = true
	}
	changed := false
	for name := range marks {
		if answered[name] || !present[name] {
			delete(marks, name)
			changed = true
		}
	}
	if !changed {
		return
	}
	if err := writeResent(dir, marks); err != nil {
		slog.Warn("baseline prune: the record of snapshots sent again could not be updated", "dir", dir, "error", err)
	}
}

// supersededHeldProbes bounds the extra probes supersededHeld makes looking
// for a newer snapshot in S3. The newest snapshot not held back is normally
// the one the last due upload sent, so the first probe usually answers.
const supersededHeldProbes = 3

// supersededHeld returns the held candidates a NEWER snapshot confirmed in S3
// supersedes (#2596): those the prune may remove past retention. Decided on
// purpose: a snapshot the upload interval kept on this machine is an
// in-between point, and once a newer one is in S3 it goes with retention like
// any other, instead of being kept forever as "the only copy" while the disk
// fills. A held snapshot with nothing newer in S3 is kept.
//
// The newest confirmed copy starts as the newest the candidate probes found;
// then complete, readable, unheld snapshots newer than it are probed newest
// first (keepers and recent ones included: being kept does not stop them
// being the proof; one dated after now is not a copy, as in computeNewestN).
// The newer one need not hold every table: the newest copy of each table is
// protected by computeKeepers whatever happens here, so what goes is only an
// in-between point. A probe error stops the search, so an unreachable bucket
// keeps every held snapshot; probeFailed reports it.
func supersededHeld(ctx context.Context, snaps []localSnapshot, held map[string]bool, candidates []localSnapshot,
	durable map[string]bool, probe durableProbe, now time.Time) (superseded map[string]bool, probeFailed bool) {
	if len(candidates) == 0 {
		return nil, false
	}
	var newestDurable time.Time
	for _, s := range snaps {
		if durable[s.name] && s.ts.After(newestDurable) {
			newestDurable = s.ts
		}
	}
	var newer []localSnapshot
	for _, s := range snaps {
		if !s.complete || s.unreadable || held[s.name] || s.ts.After(now) {
			continue
		}
		if _, probed := durable[s.name]; probed || !s.ts.After(newestDurable) {
			continue
		}
		newer = append(newer, s)
	}
	sort.Slice(newer, func(i, j int) bool { return newer[i].ts.After(newer[j].ts) })
	for i, s := range newer {
		if i == supersededHeldProbes {
			break
		}
		ok, err := probe(ctx, s.name)
		if err != nil {
			slog.Warn("baseline prune: could not confirm a newer snapshot in S3; keeping the snapshots the upload interval kept on this machine",
				"snapshot", s.name, "error", err)
			probeFailed = true
			break
		}
		if ok {
			newestDurable = s.ts
			break
		}
	}
	out := map[string]bool{}
	for _, c := range candidates {
		if c.ts.Before(newestDurable) {
			out[c.name] = true
		}
	}
	return out, probeFailed
}

// removePlanned deletes the planned snapshots, tallies what left the listing,
// and records the prune beside the snapshots when anything did (#1681). why is
// the reason each removal is logged under.
func removePlanned(opts PruneOptions, now time.Time, pruneNames []string, res PruneResult, whyFor func(string) string) PruneResult {
	for _, name := range pruneNames {
		why := whyFor(name)
		size := reclaimableSize(filepath.Join(opts.LocalDir, name))
		if opts.DryRun {
			slog.Info("baseline prune (dry-run): would remove redundant local snapshot",
				"snapshot", name, "bytes", size, "reason", why)
			res.Pruned = append(res.Pruned, name)
			res.ReclaimedBytes += size
			continue
		}
		// Looked at again right before each removal (#2678): the plan was
		// made from the readers and the pins as they were then, and with a
		// destination the bucket was asked in between, which takes seconds.
		// A reader that registered meanwhile is honoured: a job on the
		// folder stops the rest of this cleanup, a pin keeps its snapshot.
		if what, _, _ := readingNow(opts.LocalDir, time.Now()); what != "" {
			slog.Info("baseline prune: a job started reading this folder's older snapshots during the cleanup; the rest stay until it ends",
				"dir", opts.LocalDir, "job", what)
			res.Reading = what
			break
		}
		if what, ok := pinnedNow(opts.LocalDir, time.Now())[name]; ok {
			slog.Info("baseline prune: a reader took this snapshot during the cleanup; it stays until the reader ends",
				"dir", opts.LocalDir, "snapshot", name, "reader", what)
			res.KeptPinned++
			continue
		}
		// A reader of any process that holds this snapshot (HoldSnapshot,
		// #2675) keeps it. The marker stays locked until the snapshot is out
		// of its path, so a reader that comes after finds it gone.
		unlock, held := lockForRemoval(filepath.Join(opts.LocalDir, name))
		if held {
			slog.Info("baseline prune: another reader, in this process or another one, is on this snapshot; it stays until that reader ends",
				"dir", opts.LocalDir, "snapshot", name)
			res.KeptPinned++
			continue
		}
		staged, err := removeSnapshot(opts.LocalDir, name, unlock)
		if !staged {
			slog.Warn("baseline prune: could not remove snapshot; it will be retried next cycle",
				"snapshot", name, "error", err)
			res.Unremoved++
			if res.firstRemoveErr == "" {
				res.firstRemoveErr = err.Error()
			}
			continue
		}
		// Renamed aside = gone from every listing, so it counts as removed
		// even when the delete below it failed: leaving it out would make a
		// copy vanish from the page with a count that does not include it.
		res.Pruned = append(res.Pruned, name)
		// Its held mark (#2596) goes with it. One left behind is swept by the
		// next prune (heldSnapshots), so a failure here costs nothing.
		_ = ClearUploadHeld(opts.LocalDir, name)
		if err != nil {
			// Still a failure: the disk it holds is not back, and the record
			// says so until a cycle deletes the leftover (the sweep).
			slog.Warn("baseline prune: snapshot removed from the listing, but its files could not all be deleted yet; the disk is reclaimed next cycle",
				"snapshot", name, "error", err)
			res.Undeleted++
			if res.firstDeleteErr == "" {
				res.firstDeleteErr = err.Error()
			}
			continue
		}
		slog.Info("baseline prune: removed redundant local snapshot",
			"snapshot", name, "bytes", size, "reason", why)
		res.ReclaimedBytes += size
	}
	if !opts.DryRun && len(res.Pruned) > 0 {
		// Files carried forward through the store (carrystore, #3747) that
		// no snapshot names any more: their bytes come back here, not when
		// a snapshot's link to them was removed above. Only after a
		// removal, which is what leaves a stored file without a name, so a
		// cycle that removes nothing does not walk the folder. A folder
		// with no store costs one failed directory read.
		if n, bytes, err := carrystore.Sweep(opts.LocalDir); n > 0 || err != nil {
			res.ReclaimedBytes += bytes
			if err != nil {
				slog.Warn("baseline prune: could not finish removing stored files that no snapshot names any more; retried next cycle",
					"dir", opts.LocalDir, "removed", n, "error", err)
			} else {
				slog.Info("baseline prune: removed stored files that no snapshot names any more",
					"dir", opts.LocalDir, "files", n, "bytes", bytes)
			}
		}
	}
	if !opts.DryRun && len(res.Pruned) > 0 {
		if err := writeRecord(opts.LocalDir, LastPrune{At: now, Removed: len(res.Pruned)}); err != nil {
			// The prune happened; only the record of it failed. Loud, because
			// that record is what tells the operator why copies are gone. The
			// PREVIOUS record is removed too: left in place it would show an
			// older date and count as the latest, which is worse than none.
			slog.Error("baseline prune: snapshots were removed but the record of it could not be written; the page will not say why they are gone",
				"dir", opts.LocalDir, "removed", len(res.Pruned), "error", err)
			if rerr := removeRecord(filepath.Join(opts.LocalDir, LastPruneFile)); rerr != nil && !os.IsNotExist(rerr) {
				slog.Error("baseline prune: the previous prune record could not be removed either; the page may show an older prune as the latest",
					"dir", opts.LocalDir, "error", rerr)
			}
		}
	}
	return res
}

// planPruneKeepNewest is the local-only decision (#1681): planPrune's order
// with the newest-N floor in place of the durability check. No IO.
func planPruneKeepNewest(snaps []localSnapshot, keepers, newest map[string]bool, retain, minAge time.Duration, now time.Time) ([]string, PruneResult) {
	var prune []string
	var res PruneResult
	for _, s := range snaps {
		switch {
		case !s.complete:
			res.KeptIncomplete++
		case s.unreadable:
			res.KeptUnreadable++
		case keepers[s.name]:
			res.KeptKeeper++
		case newest[s.name]:
			// One of the newest N: the only copies there are, never fewer.
			res.KeptNewest++
		case now.Sub(s.ts) < minAge || (retain > 0 && now.Sub(s.ts) < retain):
			res.KeptRecent++
		default:
			prune = append(prune, s.name)
		}
	}
	return prune, res
}

// computeNewestN returns, for EVERY table, the newest n snapshots holding it
// that count as copies: complete, readable (an unreadable one lists no
// tables) and dated at or before now. The union is kept. Counting per table
// rather than per snapshot is what stops runs over a few tables from using up
// the places of the tables they leave out: three runs over one table would
// otherwise push out an older full snapshot and leave every other table with
// a single copy. For snapshots that all hold every table the two are the
// same thing, the newest n. Snapshots that are not copies are kept (or not)
// by their own rules and never take a place.
func computeNewestN(snaps []localSnapshot, n int, now time.Time) map[string]bool {
	byTable := map[string][]localSnapshot{}
	for _, s := range snaps {
		// Only complete, readable snapshots list tables (enumerate leaves
		// s.tables empty otherwise), so they are the only ones counted here.
		if s.ts.After(now) {
			continue
		}
		for _, tbl := range s.tables {
			byTable[tbl] = append(byTable[tbl], s)
		}
	}
	out := map[string]bool{}
	for _, list := range byTable {
		sort.Slice(list, func(i, j int) bool { return list[i].ts.After(list[j].ts) })
		for i := 0; i < len(list) && i < n; i++ {
			out[list[i].name] = true
		}
	}
	return out
}

// planPrune is the pure prune decision: given the enumerated snapshots, the
// keeper set, and the confirmed-durable set, it returns the names to prune and a
// per-reason tally of what was kept. No IO — every invariant lives here so a unit
// test pins it without a filesystem or S3.
func planPrune(snaps []localSnapshot, keepers, durable map[string]bool, retain, minAge time.Duration, now time.Time) ([]string, PruneResult) {
	return planPruneHeld(snaps, keepers, nil, durable, nil, retain, minAge, now)
}

// planPruneHeld is planPrune with the snapshots the upload interval kept on
// this machine (#2596): one not confirmed durable is counted as KeptHeld, and
// never as missing from the destination. The caller has already marked as
// durable the held snapshots a newer copy in S3 supersedes. newest is the
// count's floor beside a destination (#2658, computeNewestN), nil without a
// count: one of the newest N is kept whatever the destination holds.
func planPruneHeld(snaps []localSnapshot, keepers, newest, durable, held map[string]bool, retain, minAge time.Duration, now time.Time) ([]string, PruneResult) {
	var prune []string
	var res PruneResult
	for _, s := range snaps {
		switch {
		case !s.complete:
			// _INCOMPLETE: an in-progress write or a partial run resumable via --retry.
			res.KeptIncomplete++
		case s.unreadable:
			// Could not enumerate the directory → cannot prove it is redundant.
			// Force-keep (reconstruct can still os.Stat its table files).
			res.KeptUnreadable++
		case keepers[s.name]:
			// Newest snapshot for some table — FindBaseline's target.
			res.KeptKeeper++
		case newest[s.name]:
			// One of the newest N: the count's floor, never fewer.
			res.KeptNewest++
		case now.Sub(s.ts) < retain || now.Sub(s.ts) < minAge:
			res.KeptRecent++
		case held[s.name] && !durable[s.name]:
			res.KeptHeld++
		case !durable[s.name]:
			// No confirmed durable S3 copy → never delete the only copy.
			res.KeptNotDurable++
			if have, probed := durable[s.name]; probed && !have {
				res.NotAtDestination = append(res.NotAtDestination, s.name)
			}
		default:
			prune = append(prune, s.name)
		}
	}
	return prune, res
}

// localSnapshot is one snapshot directory under a baseline root, classified for
// pruning. tables is populated only for complete snapshots ("schema/table").
// unreadable is set when a complete snapshot's directory could not be fully
// enumerated; such a snapshot is force-kept (we cannot prove it is redundant).
type localSnapshot struct {
	name       string
	ts         time.Time
	complete   bool
	tables     []string
	unreadable bool
	// readErr is why an unreadable snapshot could not be listed: the path
	// and the error, for the failure record.
	readErr string
}

// enumerateLocalSnapshots lists the snapshot directories under dir. Entries whose
// name does not parse as a baseline timestamp are skipped (this also excludes any
// ".<ts>.pruning" staging dirs). A missing dir is "nothing to prune", not an
// error — the daemon may run before any baseline has been created.
func enumerateLocalSnapshots(dir string) ([]localSnapshot, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read baseline directory %q: %w", dir, err)
	}
	var out []localSnapshot
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		ts, ok := parseBaselineDirTimestamp(e.Name())
		if !ok {
			continue
		}
		snapDir := filepath.Join(dir, e.Name())
		s := localSnapshot{name: e.Name(), ts: ts, complete: SnapshotComplete(snapDir)}
		if s.complete {
			tables, readErr := listSnapshotTables(snapDir)
			s.tables = tables
			s.unreadable = readErr != ""
			s.readErr = readErr
			// A folder with neither marker and no table yet is one a writer
			// has just created: every producer makes the folder and then
			// writes _INCOMPLETE into it. Between the two it reads as a
			// complete snapshot that holds nothing, which no rule keeps now
			// that the count has no time floor (#2678), and removing it would
			// fail that run. Not a copy of anything: left alone.
			if readErr == "" && len(tables) == 0 && !hasSuccessMarker(snapDir) {
				s.complete = false
			}
		}
		out = append(out, s)
	}
	return out, nil
}

// listSnapshotTables returns the "schema/table" pairs present in a snapshot
// directory, mirroring the <timestamp>/<schema>/<table>.parquet layout that
// DiscoverBaselines and reconstruct.ListBaselines both walk. ok is false when the
// directory (or a schema subdir) could not be listed — a transient os.ReadDir
// failure (fd exhaustion on a busy daemon, an NFS/permission blip).
//
// This is the fail-safe seam for the prune (the sibling LISTING walks Warn-and
// -skip because under-reporting a listing is harmless). reconstruct selects a
// table's baseline by os.Stat-ing the exact <schema>/<table>.parquet path, which
// needs only search permission and survives a listing failure — so a snapshot we
// CANNOT enumerate may still be the newest readable copy of a table. Reporting
// such a snapshot as "contains no tables" would drop it from every table's keeper
// set and make it prunable: a delete of data reconstruct can still read. So on
// any enumeration failure we return ok=false, and the caller force-keeps the
// snapshot rather than risk deleting a usable baseline. readErr is "" when the
// listing worked, else the path and error, for the failure record.
func listSnapshotTables(snapDir string) (tables []string, readErr string) {
	dbDirs, err := readDir(snapDir)
	if err != nil {
		slog.Warn("baseline prune: unreadable snapshot directory; keeping it (cannot prove it is redundant)",
			"path", snapDir, "error", err)
		return nil, pathErr(snapDir, err)
	}
	for _, dbDir := range dbDirs {
		if !dbDir.IsDir() {
			continue
		}
		schemaDir := filepath.Join(snapDir, dbDir.Name())
		files, err := readDir(schemaDir)
		if err != nil {
			slog.Warn("baseline prune: unreadable schema directory; keeping the snapshot",
				"path", schemaDir, "error", err)
			return nil, pathErr(schemaDir, err) // a table here could be this snapshot's unique copy
		}
		for _, f := range files {
			if f.IsDir() || !strings.HasSuffix(f.Name(), ".parquet") {
				continue
			}
			tables = append(tables, dbDir.Name()+"/"+strings.TrimSuffix(f.Name(), ".parquet"))
		}
	}
	return tables, ""
}

// computeKeepers returns the set of snapshot directory names that must never be
// pruned to keep Time-travel intact: for every table, the newest COMPLETE
// snapshot AT-OR-BEFORE now that contains it. This is exactly what
// reconstruct.findBaselineLocal selects for an `at=now` reconstruct (newest
// complete snapshot containing the table, filtered to `!t.After(at)`) — deleting
// any member would make at least one table's present-time reconstruct return
// ErrNoBaseline.
//
// The `now` filter matters: a future-dated snapshot (clock skew on the dump host,
// or an explicit --timestamp) is invisible to findBaselineLocal for at=now, so it
// must NOT be allowed to shadow the real present keeper here — otherwise the
// genuine newest-at-or-before-now snapshot would look non-keeper and get pruned,
// stranding the table (the future snapshot itself is kept by the recency floor).
func computeKeepers(snaps []localSnapshot, now time.Time) map[string]bool {
	newestName := make(map[string]string)  // table → snapshot dir name
	newestTS := make(map[string]time.Time) // table → snapshot timestamp
	for _, s := range snaps {
		if !s.complete || s.ts.After(now) {
			continue
		}
		for _, tbl := range s.tables {
			if cur, ok := newestTS[tbl]; !ok || s.ts.After(cur) {
				newestTS[tbl] = s.ts
				newestName[tbl] = s.name
			}
		}
	}
	keepers := make(map[string]bool, len(newestName))
	for _, name := range newestName {
		keepers[name] = true
	}
	return keepers
}

// keepPointerTarget adds the snapshot <root>/current names to keepers, so
// retention can never leave the pointer dangling.
//
// Usually redundant: the pointer follows the newest complete snapshot, which is
// already the keeper for every table it holds. It stops being redundant exactly
// when publication FAILED -- a read-only root, a `current` an operator replaced
// with a real directory -- because the pointer then lags behind the newest
// snapshot, and a lagging snapshot whose tables all appear in a newer one is
// prunable. Deleting it would turn a quiet staleness into every followed views
// file failing at once, on a deployment where nothing else had gone wrong.
func keepPointerTarget(dir string, keepers map[string]bool) {
	if name, ok := ResolveCurrentPointer(dir); ok {
		keepers[name] = true
	}
}

// renameAside and removeAll are os.Rename and os.RemoveAll, indirected only so
// a test can fail either half of removeSnapshot deterministically (a chmod
// cannot, under a root-running CI).
var (
	renameAside = os.Rename
	removeAll   = os.RemoveAll
)

// removeSnapshot deletes a snapshot directory atomically-then-lazily: it renames
// <dir>/<name> to <dir>/.<name>.pruning (an atomic same-filesystem rename that
// instantly hides the tree from discovery), then RemoveAll's the staged path. If
// the rename succeeds but RemoveAll partially fails, the leftover ".pruning" dir
// is harmless (invisible to readers) and swept next cycle.
//
// staged reports whether the rename happened, which is what decides whether
// the snapshot left the listing; err may still be set when it did. afterRename
// runs once the rename has been tried, either way.
func removeSnapshot(dir, name string, afterRename func()) (staged bool, err error) {
	src := filepath.Join(dir, name)
	stagedPath := filepath.Join(dir, "."+name+pruningSuffix)
	err = renameAside(src, stagedPath)
	// The marker lock (lockForRemoval) is let go as soon as the folder has
	// moved or failed to: holding it through the delete below would keep a
	// reader waiting only to learn the snapshot is gone.
	afterRename()
	if err != nil {
		return false, fmt.Errorf("stage snapshot %q for removal: %w", name, err)
	}
	if err := removeAll(stagedPath); err != nil {
		return true, fmt.Errorf("remove staged snapshot %q: %w", stagedPath, err)
	}
	return true, nil
}

// sweepPruningLeftovers removes ".<ts>.pruning" staging directories left by a
// crashed prune or a delete that failed. Failures are logged and returned
// (how many, and the first error): not fatal to the prune, but a failure of
// it, because the disk those leftovers hold is not back.
func sweepPruningLeftovers(dir string) (failures int, firstErr string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, "" // the enumeration right after reports this
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		n := e.Name()
		if strings.HasPrefix(n, ".") && strings.HasSuffix(n, pruningSuffix) {
			p := filepath.Join(dir, n)
			if err := removeAll(p); err != nil {
				slog.Warn("baseline prune: could not sweep leftover staging dir", "path", p, "error", err)
				failures++
				if firstErr == "" {
					firstErr = pathErr(p, err)
				}
			}
		}
	}
	return failures, firstErr
}

// emptySnapshotDirAge is how long a folder named as a snapshot must have held
// no file at all before the cleanup removes it (#2691). Every writer creates
// the folder and writes _INCOMPLETE into it in the next statement
// (internal/baseline, internal/pgbaseline, reconstruct's fold), so a folder
// still empty after a few seconds is one whose writer stopped in between.
// The hour is margin, not a measured run time: it is the age mode's floor
// (baselinePruneMinAge), and an empty folder takes no disk while it waits.
// The age is the folder's own modification time, and that of every
// directory under it, never the time in its name: a restore's folder is
// named for a past moment and created now.
const emptySnapshotDirAge = time.Hour

// emptyDirRemoveHook runs between finding a folder empty and removing it. A
// no-op, replaced only by the test that writes into the folder in that gap.
var emptyDirRemoveHook = func(string) {}

// sweepEmptySnapshotDirs removes the folders under dir that are named as a
// snapshot and hold no file, in them or below, and whose directories have
// not changed for emptySnapshotDirAge, and returns their names. The
// `current` target and a pinned snapshot are left alone. The removal is one
// rmdir per directory, the deepest first, never a recursive delete: a
// directory that is not empty refuses it, so a file a writer puts in the
// folder meanwhile stays, with the folder. A dry run removes nothing and
// returns what it would remove.
func sweepEmptySnapshotDirs(dir string, pinned map[string]string, now time.Time, dryRun bool) (removed []string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil // the enumeration right after reports this
	}
	current, _ := ResolveCurrentPointer(dir)
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() || name == current || pinned[name] != "" {
			continue
		}
		if _, ok := parseBaselineDirTimestamp(name); !ok {
			continue
		}
		p := filepath.Join(dir, name)
		dirs, newest, empty := emptyTree(p)
		if !empty || now.Sub(newest) < emptySnapshotDirAge {
			continue
		}
		if dryRun {
			removed = append(removed, name)
			continue
		}
		emptyDirRemoveHook(p)
		gone := true
		for i := len(dirs) - 1; i >= 0; i-- {
			if err := os.Remove(dirs[i]); err != nil {
				// Not empty any more (a writer came back), or not removable:
				// it is kept, and asked about again at the next cleanup.
				slog.Info("baseline prune: an empty snapshot folder was not removed; it is kept",
					"dir", dir, "snapshot", name, "error", err)
				gone = false
				break
			}
		}
		if gone {
			slog.Info("baseline prune: removed an empty snapshot folder; the run that created it stopped before writing anything in it",
				"dir", dir, "snapshot", name, "empty_since", newest.UTC().Format(time.RFC3339))
			removed = append(removed, name)
		}
	}
	return removed
}

// emptyTree walks root and reports its directories in walk order (parents
// first), the newest modification time among them, and whether it holds no
// entry other than directories. A walk that fails reports not empty.
func emptyTree(root string) (dirs []string, newest time.Time, empty bool) {
	empty = true
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			empty = false
			return filepath.SkipAll
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
		dirs = append(dirs, p)
		return nil
	})
	if err != nil {
		return nil, time.Time{}, false
	}
	return dirs, newest, empty
}

// hasSuccessMarker reports whether snapDir carries _SUCCESS itself, which
// SnapshotComplete does not tell apart from a folder with no marker at all.
func hasSuccessMarker(snapDir string) bool {
	_, err := os.Stat(filepath.Join(snapDir, SuccessMarker))
	return err == nil
}
