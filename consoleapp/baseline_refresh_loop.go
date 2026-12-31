package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/rotation"
	"github.com/dbtrail/dbtrail/internal/status"
)

// refreshRequest is one server's periodic baseline refresh.
type refreshRequest struct {
	ServerID    string
	ServerName  string
	IndexDSN    string
	BaselineDir string
	// CarryForwardUnchanged is the setting for this cycle: the daemon's own
	// flag, which since #1681 is the only source (on by default). Still
	// resolved per cycle rather than cached at boot, so the value each request
	// carries is the one in force when it was built.
	CarryForwardUnchanged bool
	// TableDeltas is the daemon's --baseline-table-deltas (#1638), stamped onto
	// the request by TriggerRefresh (and again by executeRefresh, for a cycle
	// run without it). Not resolved per server and not read by a
	// restore: it changes how a REFRESH stores a table, nothing else.
	TableDeltas bool
	// KeepDeletedRows says this cycle keeps the rows its window deleted
	// (#3935): the daemon's --baseline-keep-deleted-rows, for a MySQL server
	// with an S3 destination whose kept rows are known to be all on this
	// machine (prepareKeptRows). Stamped by executeRefresh only.
	KeepDeletedRows bool
	// KeptS3 is the server's S3 destination on a request that leaves
	// BaselineS3 empty: the daemon-wide interval loop neither reads nor
	// uploads snapshots there, and still has to keep and send the rows its
	// window deleted, since no later refresh folds that window again (#3935).
	KeptS3 string
	// RereadStoredValues is --baseline-reread-stored-values (#3836).
	RereadStoredValues []string
	// Trigger is stamped onto the history record: BaselineRunTriggerScheduled
	// when the per-server backup schedule started this fold, empty for the
	// daemon-wide interval loop.
	Trigger string
	// UpdateWhy is stamped onto the history record (BaselineRunRecord.
	// UpdateWhy, #2674): why the schedule updated where it would otherwise
	// have skipped the slot. Empty for every other update.
	UpdateWhy string
	// BaselineS3, when set, is the destination the finished snapshot is
	// uploaded to, and the source the fold reads its previous snapshot from.
	//
	// This field is what decides whether this loop uploads at all, and that is
	// deliberate (#1539). The daemon-wide --baseline-refresh-interval leaves it
	// EMPTY and keeps the original behaviour, because that flag names no
	// destination and a loop uploading on the operator's behalf would be
	// deciding something it was not told. The per-server schedule sets it from
	// the server's own configured backup destination, which IS a destination
	// the operator named. The gate is therefore data rather than a mode flag:
	// there is no way to reach the upload without a destination to reach.
	BaselineS3 string
	// UploadEvery and UploadAt are the server's upload grid (#2596,
	// console.BackupSchedule.UploadEvery), stamped by the backup schedule.
	// Zero sends every run's snapshot, which is also what the daemon-wide
	// loop gets: it leaves BaselineS3 empty and uploads nothing anyway.
	UploadEvery time.Duration
	UploadAt    time.Duration
	// HoldFromS3 is set by the daemon-wide interval loop (baselineRefreshTargets)
	// for a server whose folder is pruned to its count, that has an S3
	// destination and a schedule of its own (#2675): the snapshot this loop
	// publishes there is marked as kept on this machine on purpose
	// (baseline.MarkUploadHeld). The loop names no destination and uploads
	// nothing (BaselineS3 stays empty); unmarked, the cleanup took it for a
	// failed upload and sent it, up to three per cleanup. Marked, the count
	// removes it, and the schedule's next due upload sends the newest one.
	// A server with no schedule is not held: nothing else would send it.
	HoldFromS3 bool
	// FoldSource, when set, is where THIS run reads its previous snapshot
	// from, resolved by resolveFoldSource just before the fold. Empty means
	// the standing rule (baselineFoldSource): the bucket when the server has
	// one, else the local directory. It is per run on purpose: whether the
	// local copy IS the bucket's newest snapshot is only true at the moment
	// it was checked.
	FoldSource string
	// ChainStartFloor is reconstruct.FullTableConfig.ChainStartFloor for this
	// cycle (#1904), stamped by runRefresh when table deltas are on. Zero for
	// a restore, which writes no chain.
	ChainStartFloor time.Time
	// MaxChainUpserts is reconstruct.FullTableConfig.MaxChainUpserts for this
	// cycle: half the console's fold line, read live (#2210).
	MaxChainUpserts int64
	// MaxResolvedChainUpserts is FullTableConfig.MaxResolvedChainUpserts for
	// this cycle: half the console's refusal line, read live (#2261).
	MaxResolvedChainUpserts int64
	// ChainResolved is FullTableConfig.ChainResolved for this cycle
	// (baselineSupervisor.chainResolved).
	ChainResolved func(string, *baseline.TableDeltaChain) bool
	// StagedRoot and RewriteMaxLag are FullTableConfig's for this cycle
	// (#3681): where a table rewritten outside the refresh waits to be taken,
	// and how old its pair may be. Set by runRefresh only, with table deltas
	// and --baseline-rewrite-job on (rewriteStaging): a restore and an SQL
	// export build no such request, and rewriteStaging sets none for a read
	// of some tables again (Reread).
	StagedRoot    string
	RewriteMaxLag time.Duration
	// SourceDSN, Schemas and SourcePostgres are the server's source and its
	// snapshot scope, which the update asks for the tables created after
	// the snapshot it starts from (#1993, checkNewTables). Empty SourceDSN:
	// no source is known, and no check is made or claimed.
	SourceDSN      string
	SourceSSL      config.SSL // the entry's SourceSSL, as the full read uses (#1996)
	Schemas        []string
	SourcePostgres bool
	// SourcePublication is a PostgreSQL server's publication, whose tables
	// are what its source "has" for that check (#2759).
	SourcePublication string
	// pgSourceShapes is what a PostgreSQL source says its tables' columns are
	// now, read by this run's checkNewTables and handed to the fold (#3112).
	// nil for a restore, and when the source was not asked or did not answer.
	pgSourceShapes map[reconstruct.PGTableName]reconstruct.PGSourceShape
	// laneWait, when set, adds up the time the fold waited for the snapshot
	// lane (#2385). runRefresh takes it off the run's measured time: a wait
	// behind another server is not what an update costs, and UpdateSeconds
	// feeds the #1721 model that picks between an update and a full read.
	laneWait *time.Duration
	// rewriteOut, when set, receives what runRefresh decided for the
	// rewrite job that runs after it (rewriteCycle); TriggerRefresh sets it.
	rewriteOut *rewriteCycle
	// PlanNewTables, set by the backup schedule, decides what happens to the
	// tables a published update left out (#1993): it is handed every one of
	// them and returns a console.NewTablesAction* value and, for a refusal,
	// the reason. Asked once the snapshot reached its destination, before the
	// run is recorded, so the record says what is coming. Nil: the
	// daemon-wide loop, which never takes a full read.
	PlanNewTables func(all []string) (action, reason string)
	// Reread, when set, makes this update read those tables from the source
	// and fold them from that read (#2640, prepareReread). Nil is every
	// update today: nothing sets it yet.
	Reread *rereadOrder
	// baselineOverride is FullTableConfig.BaselineOverride for this run: the
	// staged files of Reread, once capture has reached them.
	baselineOverride map[string]string
}

// TriggerRefresh starts a periodic baseline refresh for a server, sharing the
// supervisor's single-flight with the manual dump path.
//
// The shared lock is the point, not an implementation detail: a refresh folds
// the newest snapshot forward while a dump writes a new one, and letting them
// overlap on the same server would have the refresh anchored on a snapshot that
// is being written underneath it. ErrBaselineRunning here means "something else
// is already producing this server's baseline" — the loop skips this tick and
// tries again at the next one, which is exactly right for a periodic job.
// It returns the Since stamp it claimed the slot with, which is how a caller
// identifies the job it just started. Returned rather than read back off the
// slot afterwards: the cycle runs in its own goroutine and a cycle the #1689
// gate skips RESTORES the slot, so by the time a caller looked the stamp could
// already be the previous job's — and which one it saw would depend on how
// long the gate's index read took. The empty string comes back with an error.
//
// It does NOT choose the instant the cycle folds to. That is taken inside the
// cycle, after the gate has read the index marks (#1705); see anchorRefresh.
// The claim therefore carries no At until the cycle has one.
func (s *baselineSupervisor) TriggerRefresh(req refreshRequest, interval time.Duration) (string, error) {
	// The belt for #2431, before the slot is taken: rebuildPossible refuses a
	// server with no local folder first.
	if strings.TrimSpace(req.BaselineDir) == "" {
		return "", console.NoLocalFolderError()
	}
	// Here, on the request every step of the cycle is handed, and not only
	// inside the fold: the staging sweep at the top of the cycle and the
	// compaction after it read it too. Stamped only in executeRefresh, on
	// that function's own copy, it reached neither, so the sweep removed the
	// staging directory on every cycle and the compaction job (#1723)
	// returned before looking at a chain, in every daemon.
	req.TableDeltas = s.tableDeltas
	req.RereadStoredValues = s.rereadStoredValues
	s.mu.Lock()
	if s.busyLocked(req.ServerID) {
		s.mu.Unlock()
		return "", console.ErrBaselineRunning
	}
	since := nowStamp()
	// Saved before it is overwritten, so a cycle the #1689 gate skips can put
	// it back exactly. It can never itself be "running": busyLocked above just
	// refused this trigger if it were, so restoring it cannot leave the slot
	// claimed. See releaseRefreshSlot.
	s.refreshPrior[req.ServerID] = s.refreshes[req.ServerID]
	// A new cycle, so any earlier gate skip stops speaking for this server.
	delete(s.refreshGateSkips, req.ServerID)
	next := &console.BaselineStatus{State: "running", Since: since}
	carryNewTables(next, s.refreshes[req.ServerID])
	s.refreshes[req.ServerID] = next
	s.mu.Unlock()

	slog.Info("baseline refresh: starting", "server", req.ServerName, "id", req.ServerID)
	s.postRefresh.Add(1)
	// The merge that follows the update reads the snapshot BEFORE the newest,
	// which a count of 1 does not keep. Registered here, before the
	// goroutine and so before the publish, the upload and the compaction:
	// registered only inside the merge, an hourly cleanup falling in that
	// gap removed that snapshot, and the merge then wrote each table in
	// full instead of linking to it (#2678).
	endRead := baseline.BeginRead(req.BaselineDir, "an update and the merge of its changes")
	go func() {
		defer s.postRefresh.Done()
		// Runs before Done (deferred later), after everything below.
		defer s.pruneAfterPublish(req.BaselineDir)
		defer endRead()
		// Once per server and process, before the fold: a daemon stopped
		// between a refresh and the pass that follows it left the newest
		// snapshot with no resolved pairs, and this refresh would hold
		// every table of it to the short line and write each one past it
		// in full (#2261). Pairs that are there cost a look at their
		// footers.
		s.mu.Lock()
		first := !s.resolvedSinceStart[req.ServerID]
		s.resolvedSinceStart[req.ServerID] = true
		s.mu.Unlock()
		if first {
			s.maybeResolve(req)
		}
		// What the cycle decides for the rewrite job that runs after it.
		req.rewriteOut = &rewriteCycle{}
		// The zero instant: the cycle stamps its own, after the mark read.
		s.runRefresh(req, time.Time{}, interval)
		// After the refresh has released its slot: a chain that grew long
		// is merged by the compaction job, which claims the slot for itself
		// (#1723). Never inside the refresh's own time.
		s.maybeCompact(req)
		// And the chains of the snapshot just published are merged into the
		// pairs the console's statements read (#2231), in no slot at all.
		s.maybeResolve(req)
		// And a table whose chain grew near the line where the next refresh
		// would write it in full is written outside the refresh (#3681), in
		// no slot either; the refresh after takes it.
		s.maybeRewrite(req)
	}()
	return since, nil
}

// RefreshStatus reports the last periodic refresh for a server.
//
// CheckedAt is laid over the copy handed out and never written on the slot
// (#1705): a cycle the gate skips puts the slot back exactly as it found it,
// and the last run it names did not happen any later because the loop looked
// again.
func (s *baselineSupervisor) RefreshStatus(serverID string) console.BaselineStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := console.BaselineStatus{State: "idle"}
	if cur, ok := s.refreshes[serverID]; ok {
		st = *cur
	}
	st.CheckedAt = s.refreshChecked[serverID]
	return st
}

// busyLocked reports whether any of the four baseline job kinds (dump,
// refresh, restore, sql export) is in flight for a server. Callers must
// hold s.mu.
func (s *baselineSupervisor) busyLocked(serverID string) bool {
	if st, ok := s.jobs[serverID]; ok && st.State == "running" {
		return true
	}
	if st, ok := s.refreshes[serverID]; ok && st.State == "running" {
		return true
	}
	if st, ok := s.restores[serverID]; ok && st.State == "running" {
		return true
	}
	if st, ok := s.exports[serverID]; ok && st.State == "running" {
		return true
	}
	if st, ok := s.compacts[serverID]; ok && st.State == "running" {
		return true
	}
	return false
}

// runRefresh is one refresh cycle: the gate, and the fold when the gate does
// not skip it.
//
// at is the instant the cycle folds to, and the daemon passes the ZERO instant,
// which means "take it after the index marks are read". A caller that passes a
// real instant gets that one; only tests do, to fix the snapshot directory's
// name. Either way the cycle has no instant until anchorRefresh runs.
func (s *baselineSupervisor) runRefresh(req refreshRequest, at time.Time, interval time.Duration) {
	// The cycle's own recover in runBaselineRefreshCycle cannot reach here: it
	// sits on the near side of the `go` in TriggerRefresh, so it guards the
	// dispatch and not the fold. See recoverBaselineJob.
	defer s.recoverBaselineJob(baselineJobRefresh, req.ServerID, req.ServerName)
	// Every cycle, even one the gate below is about to skip: a staging
	// directory a killed daemon left behind is invisible to every listing, so
	// nothing else will ever mention it, and a server whose cycles all skip
	// would keep it forever. Moved above the gate for exactly that reason.
	sweepDiscardedSnapshots(req)
	sweepCompactStaging(req)
	s.sweepRewriteStaging(req, interval)

	// A read of some tables (#2640) comes before the mark and the instant
	// below, so the fold's target is after the read. It is journaled by this
	// run's job, which therefore starts here. The discard is deferred after
	// the job's release, so it runs first: a kill before it leaves the folder
	// in the journal for the next start.
	var job *jobRun
	jobBegun := false
	var rereadErr error
	var rereadStarted time.Time
	if req.Reread != nil {
		rereadStarted = time.Now().UTC()
		job = s.beginJob(console.BaselineRunRefresh, req.ServerID, req.ServerName, req.Trigger, "", rereadStarted)
		jobBegun = true
		defer job.release()
		// Resolved first: the read is checked against the snapshot the fold
		// will read, which may be the local copy and not the bucket's.
		req.FoldSource = resolveFoldSource(s.ctx, req)
		var discard func()
		req.baselineOverride, discard, rereadErr = s.prepareReread(req, job)
		defer discard()
	}

	// #1689: a cycle with nothing to fold does not start.
	//
	// Asked before anything that leaves a trace of THIS cycle: a claimed
	// directory, a pace sample taken, a run recorded, a status written. A quiet
	// cycle leaves none of them, which is why no surface has to learn about a
	// third kind of outcome. The sweep just above is the deliberate exception —
	// it reclaims a PREVIOUS run's leftovers, so it has to run even on a cycle
	// that will not.
	//
	// Not folding is the only thing this decides. It publishes nothing and
	// refuses nothing, and the next cycle with something in it behaves exactly
	// as before. It does SAY so: at Info here, and as the schedule's own skip
	// reason.
	mark, markErr := readIndexMark(s.ctx, req.IndexDSN)
	known := markErr == nil
	s.reportGateBlind("mark", markErr, req,
		"cannot tell whether anything has been indexed, so every cycle folds; this server is not "+
			"being skipped and will not be until the index answers")
	// Never for a read of some tables: the read is done, and a table it cures
	// may have no new change for the gate to see.
	if known && req.Reread == nil && s.refreshCanSkip(s.ctx, req, mark, time.Now().UTC(), interval) {
		// FIRST, before the log line and before anything can return early
		// around it: until this runs, this server's dump, restore and SQL
		// export are all refused as well.
		// Every cycle, deliberately NOT rate-limited like the two lines the gate
		// uses to describe conditions. A skipped cycle writes no run record, no
		// status and no history entry — that invisibility is the design — so on
		// the daemon-wide interval loop this line is the only evidence the loop
		// is alive at all. Silence it and "this server has nothing to do" and
		// "the refresh loop died three weeks ago" become the same picture, with
		// the Snapshots page showing a successful run from before either.
		slog.Info("baseline refresh: nothing has been indexed since the last fold; skipping this cycle",
			"server", req.ServerName, "id", req.ServerID)
		// Still holding the slot, so no other job can touch the snapshot it
		// may send. See sendOwedHeldUpload.
		s.sendOwedHeldUpload(req, time.Now().UTC())
		// LAST, so that releasing the slot is the last thing this cycle does.
		// The slot going terminal is what every observer waits on — the backup
		// schedule's watcher, the console's poll, the next tick's busyLocked —
		// and anything after it means a cycle can still be writing output, or
		// still reading a seam, after it has announced it is finished. It cost
		// a day of flaky tests to learn that the announcement has to come last.
		// The delay this adds to the release is one log line.
		s.releaseRefreshSlot(req.ServerID)
		return
	}
	// The newest change the index holds, read BEFORE the fold like the mark
	// (#2201): it dates the data of the copy this cycle publishes.
	newest, newestKnown := readNewestIndexed(s.ctx, req.IndexDSN)
	// BELOW the mark read, and the order is the point (#1705). See
	// anchorRefresh.
	at = s.anchorRefresh(req.ServerID, at)
	// A PostgreSQL table carried forward unchanged keeps its file's start as
	// a chain of deltas keeps its own (#2757), so its fold needs the same
	// line, deltas or not.
	if s.tableDeltas || (req.SourcePostgres && req.CarryForwardUnchanged) {
		req.ChainStartFloor = s.chainStartFloor(req, at, interval)
	}
	if s.tableDeltas {
		req.MaxChainUpserts, req.MaxResolvedChainUpserts, req.ChainResolved = s.chainLines(req)
		req.StagedRoot, req.RewriteMaxLag = s.rewriteStaging(req, interval)
	}
	if req.rewriteOut != nil {
		// For the rewrite job that runs right after this cycle (#3681): the
		// same chain start line, so it does not stage a chain this rule
		// ends, and the same lag bound the fold adopts by.
		*req.rewriteOut = rewriteCycle{lag: req.RewriteMaxLag, floor: req.ChainStartFloor}
	}

	// Read and REMOVED in one step, before anything below can fail. Every exit
	// that FOLDED and published nothing has to leave no sample behind, and the
	// refusal branch is not the only such exit: the deferred recover above
	// catches a panic in THIS goroutine's own frames (#1472) and unwinds past
	// the store at the end of this function, which would leave the previous
	// run's sample standing. The next published run would then compare against
	// it over a window that grew because something crashed. Taking the sample
	// out here and putting one back only on publish means no exit has to
	// remember.
	//
	// The #1689 gate's early return is deliberately NOT one of those exits, and
	// that is why this sits below it rather than above: a skipped cycle never
	// folded, so the standing sample still describes the last real fold and is
	// the right thing to compare the next one against. It does mean the older
	// invariant — that the only way a sample survives is for a run to publish —
	// no longer holds.
	//
	// A panic inside one of the fold's per-table goroutines is a different
	// shape and needs nothing here: recoverTableFold turns it into an ordinary
	// table failure, so it arrives as an error and leaves by the refusal
	// branch. See recoverBaselineJob's own note on how far a recover reaches.
	prevPace := s.takeRefreshPace(req.ServerID)
	started := time.Now().UTC()
	// A run with a read of some tables started at the read. Its measured time
	// below does not: UpdateSeconds is what the #1721 model compares with a
	// full read, and a read and a wait for capture are not what the events
	// of this update cost to apply.
	if !rereadStarted.IsZero() {
		started = rereadStarted
	}
	// Separate capture for the ELAPSED time, and the duplication is not
	// redundant: t.UTC() strips the monotonic reading, so time.Since(started)
	// would subtract wall clocks. A daemon whose folds run for minutes to
	// hours is exactly where an NTP step lands mid-measurement, and it would
	// move the number this change exists to get right, in either direction.
	// started stays for the RFC3339 stamp, which wants the wall clock.
	elapsed := time.Now()
	// Over the same span as took, upload included: what the published line
	// says the process spent stalled during the run (refreshStallArgs).
	stallBefore := refreshPressure()
	integrityBefore := snapshotIntegrityCounts()
	req.laneWait = new(time.Duration)
	// Journaled from here (#2180), below the #1689 gate so a skipped cycle
	// still leaves no trace, and the snapshot directory only when it was
	// proven this run's own: a kill must never make somebody else's files
	// reclaimable.
	var unclaimed string
	var noFolder error
	if strings.TrimSpace(req.BaselineDir) == "" {
		// Every server that is written keeps a local folder (#2431), and
		// TriggerRefresh refuses one without: this is the belt for a caller
		// that reaches the run another way. Nothing is folded.
		noFolder = console.NoLocalFolderError()
		if !jobBegun {
			job = s.beginJob(console.BaselineRunRefresh, req.ServerID, req.ServerName, req.Trigger, "", started)
			defer job.release()
		}
	} else {
		// Asked BEFORE the fold, and it has to be: the question is whether
		// the snapshot directory holds anything this run did not write, and
		// once the fold has run its own files are in there too. See
		// claimSnapshotDir.
		unclaimed = claimSnapshotDir(refreshSnapshotDir(req, at))
		if !jobBegun {
			job = s.beginJob(console.BaselineRunRefresh, req.ServerID, req.ServerName, req.Trigger, "", started)
			defer job.release()
		}
		if unclaimed == "" {
			job.Created(req.BaselineDir, reconstruct.SnapshotDirName(at))
		}
	}
	req.FoldSource = resolveFoldSource(s.ctx, req)
	var prev time.Time
	var tables, refused int
	var reuse reuseTally
	var gap newTablesCheck
	var err error
	if noFolder != nil {
		err = noFolder
	} else if rereadErr != nil {
		// No read to fold from: the tables are NOT folded from the snapshot
		// that was refused, and nothing is published.
		err = rereadErr
	} else {
		prev, tables, refused, reuse, gap, err = s.executeRefresh(req, at)
	}
	if !foldPublished(err) {
		gap = newTablesCheck{}
	}
	// Publishing is not finished until the snapshot is where this server's
	// backups live. A fold that wrote a perfect local snapshot for a server
	// whose destination is S3 has produced a copy on one box, which is not
	// what "the snapshots go to S3" promises: it is outside retention (a prune
	// confirms the S3 copy), outside anything reading the bucket, and gone
	// with the host. Reporting that as published would be reporting a backup
	// the destination does not have.
	//
	// Ordered AFTER the fold and gated on its success: there is nothing to
	// upload otherwise, and an incomplete snapshot must never reach the
	// destination. baseline.Upload writes the _INCOMPLETE marker first and
	// _SUCCESS last, so a crash mid-upload leaves the remote copy excluded from
	// discovery rather than half-visible.
	var uploaded int
	// Timed apart from the run (#1693). The overrun reading compares the WHOLE
	// run against the window, because the single-flight means the next refresh
	// cannot start until the upload has finished either. But the advice that
	// comes with that reading points at the fold, so an operator whose time is
	// actually going to the destination has to be able to see that on the same
	// line. Measured AROUND the upload rather than as the difference between
	// two whole-run readings: as a difference it is never exactly zero, and a
	// server with no destination would report a few nanoseconds of upload it
	// never performed.
	var uploadTook time.Duration
	var uploadHeld bool
	if err == nil && req.BaselineS3 != "" {
		uploadHeld = holdUpload(s.ctx, req, at)
	}
	if err == nil && req.BaselineS3 == "" && req.HoldFromS3 {
		markLoopSnapshotHeld(req, at)
	}
	if err == nil && req.BaselineS3 != "" && !uploadHeld {
		uploadStarted := time.Now()
		// Marked in flight so a full backup's sweep (#1725) does not send
		// this snapshot a second time; released by defer so a panic here
		// cannot leave the mark behind.
		uploaded, err = func() (int, error) {
			release := s.markUploading(req.ServerID, reconstruct.SnapshotDirName(at))
			defer release()
			return uploadRefreshedSnapshot(s.ctx, req, at)
		}()
		uploadTook = time.Since(uploadStarted)
	}
	// Measured HERE, on the far side of the `go` in TriggerRefresh, because
	// this is where the fold actually happens. Timing the dispatch loop
	// instead measures how long it takes to spawn a goroutine, which is
	// microseconds no matter what the refresh costs.
	took := time.Since(elapsed)
	stallAfter := refreshPressure()
	reportIntegrityChecks(req.ServerName, integrityBefore)
	if err == nil {
		gap.action, gap.reason = planNewTables(req, gap.all)
	}
	rec := console.BaselineRunRecord{
		Kind: console.BaselineRunRefresh, Trigger: req.Trigger, StartedAt: started.Format(time.RFC3339),
		SnapshotTime: publishedSnapshotTime(at, err),
		// Zero means "nothing was sent" for a server with no destination AND
		// "these files reached the bucket" otherwise, so the count is what
		// makes a successful upload visible at all: without it the only
		// evidence the snapshot got there is the absence of a failure line.
		Uploaded:   uploaded,
		UploadHeld: uploadHeld,
		UpdateWhy:  req.UpdateWhy,
	}
	if err == nil {
		// What the #1721 cut-over estimates from: the events this update
		// applied, the whole run's time (upload included, like the full
		// backup it is compared against), and the mark the next update's
		// count starts from.
		rec.Events = s.measuredEvents(req, mark, known, prev)
		rec.UpdateSeconds = (took - *req.laneWait).Seconds()
		if known {
			rec.IndexMark, rec.IndexMarkKnown = mark.events, true
		}
	}
	if rec.SnapshotTime != "" && !prev.IsZero() {
		ancestor, ancestorKnown := s.history.DataAsOfFor(req.ServerID, prev.UTC().Format(time.RFC3339))
		if asOf, ok := foldDataAsOf(ancestor, ancestorKnown, newest, newestKnown, at); ok {
			rec.DataAsOf = asOf.UTC().Format(time.RFC3339)
		}
	}
	rec.NewTables, rec.NewTablesOmitted, rec.NewTablesUnchecked = gap.tables, gap.omitted, gap.unchecked
	rec.NewTablesAction, rec.NewTablesActionReason = gap.action, gap.reason
	s.recordJobRun(job, req.ServerID, req.ServerName, foldRunCounts(rec, tables, refused, reuse), err)
	s.reportNewTables(req, gap)
	// Where the readers of what this cycle published start (#1904), for the
	// gate to grade next. Outside s.mu: it reads the snapshot's files.
	var readsFrom time.Time
	var readsFromKnown bool
	if err == nil && known {
		readsFrom, readsFromKnown = s.publishedReadsFrom(req, at, reuse.pg || req.SourcePostgres)
	}
	if err != nil {
		// Reported and reclaimed OUTSIDE s.mu. Deleting a directory is
		// filesystem work of unbounded duration, and s.mu is the lock every
		// baseline job takes to start: holding it across a delete would make a
		// slow disk block the next dump, restore or export.
		reportRefusedRefresh(req, at, refused, unclaimed, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Runs after this cycle's terminal status is written, still under the
	// lock, on every exit below: what a test observes "at the moment the
	// status turns terminal".
	defer refreshStatusWritten(req)
	st := s.refreshes[req.ServerID]
	if st == nil { // defensive; the single-flight means this cycle's own claim is still here
		st = &console.BaselineStatus{}
		s.refreshes[req.ServerID] = st
	}
	// This cycle is writing its own terminal status, so the one it displaced is
	// of no further use. Dropped under the same lock that stored it.
	delete(s.refreshPrior, req.ServerID)
	s.refreshChecked[req.ServerID] = nowStamp()
	if err == nil && known {
		// Memoized under the same lock that publishes the status, and only on
		// the branch where the fold succeeded. The mark stored is the one read
		// BEFORE the fold: an event indexed WHILE it ran was not folded, and
		// storing the later value would skip it forever.
		//
		// The other end is closed by where `at` is taken: after this mark was
		// read, so what the mark counts was indexed before the instant the
		// fold targets (#1705, anchorRefresh).
		//
		// at, not time.Now(): it is the instant that NAMES the published
		// snapshot directory, and the directory instant is the one the next
		// fold's window starts from.
		s.foldedMarks[req.ServerID] = foldMemo{mark: mark, publishedAt: at,
			destination: refreshDestination(req), indexDSN: req.IndexDSN,
			readsFrom: readsFrom, readsFromKnown: readsFromKnown}
	}
	applyFoldStatus(st, tables, refused, reuse, err)
	applyNewTables(st, gap, foldPublished(err), at)
	if err != nil {
		// The refusal itself was already reported above, before this lock was
		// taken. What happens HERE is almost nothing: no duration report. Every
		// remediation reportRefreshDuration offers is about scheduling and
		// cost, and none of them is the fix for a run that published nothing:
		// a capture gap, a schema change or a shutdown mid-fold are not fixed
		// by an interval. The fan-out runs every table to completion before it
		// reports a refusal, so a refusal costs about what a success costs and
		// WOULD trip the overrun threshold, printing that advice above the
		// actual cause.
		//
		// No pace sample is put back either. A refused run publishes nothing,
		// so the NEXT run folds a window that reaches back past it, and that
		// window grew for a reason which is not the fold's cost. Comparing
		// across the gap would read the refusal as the source outrunning the
		// fold (#1693). takeRefreshPace already removed the old one.
		return
	}
	pub := []any{"server", req.ServerName, "id", req.ServerID, "tables", tables,
		"reused", reuse.reused, "reused_copied", reuse.copied}
	// A reused count of zero reads as "nothing happened to be unchanged", which
	// is indistinguishable from "this path cannot reuse anything" — and on an
	// S3 source it is always the second (carryForwardEligible refuses any
	// s3:// previous snapshot, since carrying a file forward means hard-linking
	// it). Reuse is on and the card says unchanged tables keep their file, so
	// a count that CANNOT be nonzero here has to say so.
	switch {
	case req.CarryForwardUnchanged && strings.HasPrefix(baselineFoldSource(req), "s3://"):
		pub = append(pub, "reuse_unchanged", "not applicable: the previous snapshot is read from S3, and reusing a file means linking it on disk")
	}
	if reuse.stagedAdopted > 0 {
		// Tables written from a rewrite the job staged outside the refresh
		// (#3681), in place of a rewrite inside it.
		pub = append(pub, "staged_rewrites_taken", reuse.stagedAdopted)
	}
	pub = append(pub, refreshStallArgs(took, *req.laneWait, stallBefore, stallAfter)...)
	slog.Info("baseline refresh: published", pub...)
	// ONE value for both, deliberately. Built twice, the sample this run leaves
	// and the run it reports could disagree, and the disagreement would only
	// ever show up a run later, in a reading nobody could reproduce.
	finished := refreshRun{
		interval: interval, took: took, upload: uploadTook, window: foldWindow(prev, at), cost: reuse,
		reuseEnabled: req.CarryForwardUnchanged,
	}
	reportRefreshDuration(req.ServerName, finished, prevPace)
	s.refreshPaces[req.ServerID] = refreshSample(finished)
}

// refreshPressure samples this process's stall counters; tests replace it.
var refreshPressure = console.ReadPressure

// refreshStallArgs is where a published run's time went, for the line every
// published run prints: the whole run, the part of it spent waiting for the
// snapshot lane (behind another server's fold or a check), and the share of
// it during which the process had a task ready to run but no core to run it
// on, or waiting on storage.
//
// The per-table lines already split each table's own time between reading
// the index and folding; these say whether the machine let it go faster.
// They are the whole cgroup's, over the whole of took: capture and the
// console share it, so does another server's refresh running at the same
// time, and so does the fold this run waited behind in the lane, whose stall
// lands in this run's share while lane_wait says how long that was. A fold
// blocked on a starved index MySQL in another container waits on a socket,
// which neither counts (one in the same container, as in the demo image, is
// counted), so a slow run with both low points away from this cgroup: to the
// index, or to the source of its baseline.
func refreshStallArgs(took, laneWait time.Duration, before, after console.PressureSample) []any {
	cpu, disk := console.StallWords(before, after, took)
	return []any{"took", took, "lane_wait", laneWait,
		"process_waiting_for_cpu", cpu, "process_waiting_for_disk", disk}
}

// refreshStatusWritten is called once a cycle's terminal status is written.
// A no-op; tests replace it (and restore it only after the cycle ends).
var refreshStatusWritten = func(refreshRequest) {}

// chainStartFloor is the line this cycle's fold ends chains of table deltas
// on (#1904, reconstruct.FullTableConfig.ChainStartFloor): coverageRule's, drawn
// at the instant the fold targets, so the fold ends every chain whose start the
// gate would no longer call covered.
//
// Zero when the index's floor cannot be read, and said so once a day. Ending
// chains on a guess would rewrite every table of every cycle; not ending them
// early leaves the day cap, which is today's behaviour, and the gate, blind on
// the same read, folds every cycle and says so too.
func (s *baselineSupervisor) chainStartFloor(req refreshRequest, at time.Time, interval time.Duration) time.Time {
	floor, err := readLiveFloor(s.ctx, req.IndexDSN)
	rule := s.coverageRuleFor(s.ctx, req, interval)
	line, ok := rule.reanchorBy(floor, at)
	if s.tableDeltas && !req.SourcePostgres {
		s.reportNoRoomForChains(req, rule)
	}
	if err == nil && !ok {
		err = errNoLiveFloor
	}
	consequence := "cannot tell how far back the index keeps events, so this cycle ends no chain of table deltas " +
		"early: a table is written in full only when its chain is a day old, and a restore of a quiet " +
		"table can come to need events the index has already dropped"
	if req.SourcePostgres {
		consequence = "cannot tell how far back the index keeps events, so this cycle carries no unchanged " +
			"table forward: every table is written in full, as before, until the index can be read"
	}
	s.reportGateBlind("chain-floor", err, req, consequence)
	if err != nil {
		return time.Time{}
	}
	return line
}

// reportNoRoomForChains says, at most once a day per server and cadence, that
// the retention in force ends every chain of table deltas at the cycle after the
// one that began it (#2959, coverageRule.chainOutlivesCycle), and resolves the
// condition once it no longer does. The rotation panel refuses to save such a
// retention, and this is every other way to arrive at one: the daemon's own
// --rotate-retain, a policy saved before the refusal existed, a schedule made
// longer, deltas turned on over a short retention. Until this line the only
// trace was one Info line per table per cycle.
func (s *baselineSupervisor) reportNoRoomForChains(req refreshRequest, rule coverageRule) {
	if s.gateEdge == nil {
		return
	}
	// Per cadence: a server can be updated by its own schedule and by the
	// daemon-wide interval, and the verdict of one must not resolve, or fire
	// again, the other's.
	key := noRoomForChainsKey(req.ServerID, rule.interval)
	if !rule.retentionEndsEveryChain() {
		s.gateEdge.Resolve(key)
		return
	}
	if s.gateEdge.Fire(key, rule.dropsOn().String()) {
		must, comfortable, _ := minRetainForTableDeltas(rule.interval)
		slog.Warn("snapshot refresh: table deltas are on and the index retention leaves no room for them, so every update "+
			"writes its tables in full. Set a longer retention (Settings, Retention in the web interface, or --rotate-retain), "+
			"or turn table deltas off (baseline-table-deltas = false in dbtrail.cnf)",
			"server", req.ServerName, "id", req.ServerID, "retention", rule.dropsOn().String(),
			"update_every", rule.interval.String(), "retention_must_exceed", must.String(),
			"retention_works_well_from", comfortable.String())
	}
}

func noRoomForChainsKey(serverID string, interval time.Duration) string {
	return "no-room-for-chains:" + serverID + ":" + interval.String()
}

// publishedReadsFrom is where the readers of the snapshot this cycle just
// published start their event fetch (#1904), and whether that is known.
//
// With table deltas off no chain can be in it (the fold writes none and
// carries none), so its readers start at its own instant and nothing is read.
// With them on, the snapshot's files are read, once, since a published
// snapshot never changes. A PostgreSQL source's snapshot (pg) is read either
// way: each file's footer says where its reader starts, and a table carried
// forward unchanged keeps an older one (#2757).
// A failed read is known=false and the gate folds,
// rather than vouching for the directory's instant, which is exactly the
// instant #1904 is about.
func (s *baselineSupervisor) publishedReadsFrom(req refreshRequest, at time.Time, pg bool) (time.Time, bool) {
	if !s.tableDeltas && !pg {
		return at, true
	}
	read := snapshotReadsFrom
	if pg {
		read = snapshotReadsFromPG
	}
	from, err := read(s.ctx, req.BaselineDir, at)
	s.reportGateBlind("reads-from", err, req,
		"cannot tell where the readers of the snapshot just published start, so the next cycle folds "+
			"instead of skipping; this repeats until a snapshot whose table deltas can all be read is published")
	if err != nil {
		return time.Time{}, false
	}
	return from, true
}

// anchorRefresh fixes the instant this cycle folds to, and writes it on the
// cycle's claim. The instant names the snapshot directory, bounds the fold's
// window, and is what the memo dates the published snapshot by.
//
// It runs AFTER the gate has read the index marks, and that order is the whole
// reason it exists (#1705). The marks are what a clean fold remembers as done,
// so everything they count has to be inside the window that fold looked at.
// Taken before the read, the instant left a sliver: a statement indexed after
// the instant and before the read was past the window and inside the mark, so
// the gate counted it as folded. Row events were never lost to that, because
// the next fold's window starts at this snapshot's instant. What waited was
// the refusal a TRUNCATE raises, which is the only notice of one (it writes a
// schema_changes row and no row event), and on a server where nothing else is
// indexed it waited until the coverage question opened the gate.
//
// Taken after the read, the error points the safe way: something indexed
// between the read and the fold is folded and not remembered, which costs one
// more fold that applies nothing.
//
// What this does NOT change is which events a fold takes. That is decided by
// position inside the fold (reconstruct.ResolveSnapshotCut), from whatever
// instant it is handed, and this hands it one that is a few milliseconds later
// than before: the same as the cycle having been triggered that much later.
//
// What it cannot close: the order is between two readings of THIS host's
// clock, and a statement carries the SOURCE's. A source whose clock runs ahead
// of this host can still stamp a statement past the instant. That case is
// bounded the way the sliver was, by the next fold, and is not made worse.
//
// fixed is the instant a caller chose; the zero instant means now.
func (s *baselineSupervisor) anchorRefresh(serverID string, fixed time.Time) time.Time {
	at := fixed
	if at.IsZero() {
		at = time.Now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// On the claim, because the status names the snapshot by this instant and
	// the backup schedule reads that name off it once the run has published.
	if st := s.refreshes[serverID]; st != nil {
		st.At = at.Format(time.RFC3339)
	}
	return at
}

// takeRefreshPace hands this run the previous published run's sample and takes
// it out of the map in the same critical section, so the only way a sample
// survives a run is for that run to publish and store a new one. See the call
// in runRefresh for why removing it up front beats clearing it on each exit.
func (s *baselineSupervisor) takeRefreshPace(serverID string) refreshPace {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.refreshPaces[serverID]
	delete(s.refreshPaces, serverID)
	return p
}

// foldWindow is how much time this refresh folded forward: from the snapshot
// it read to the instant it anchored at. Zero when the previous snapshot's
// instant is unknown or not before this one, and zero means "cannot tell",
// never "instant".
//
// It is a LOWER bound on what some tables folded, not an exact span for all of
// them. A snapshot's directory timestamp is not necessarily every table's
// anchor: carrying a table forward reuses its previous file and keeps that
// file's OLDER anchor (carryForward, internal/reconstruct/carryforward.go), and
// FindBaseline falls back to an older snapshot for a table the newest one does
// not carry. Either way the table's real window reaches further back than this
// number. So a run this says is past its window may not be past every table's,
// which is one more reason a single run is not enough to call anything a
// runaway. See gradeRefresh.
func foldWindow(prev, at time.Time) time.Duration {
	if prev.IsZero() || !prev.Before(at) {
		return 0
	}
	return at.Sub(prev)
}

// baselineFoldSource is where this request's fold reads the PREVIOUS snapshot
// from. Mirrors console.BaselineFoldSource, on the loop's own request type,
// unless resolveFoldSource already settled it for this run.
func baselineFoldSource(req refreshRequest) string {
	if req.FoldSource != "" {
		return req.FoldSource
	}
	if req.BaselineS3 != "" {
		return req.BaselineS3
	}
	return req.BaselineDir
}

// resolveFoldSource decides where one run reads its previous snapshot from.
//
// The standing rule (#1539) reads the bucket whenever the server has one,
// because the local directory may hold less than the bucket: what this daemon
// folded since it started, minus what retention reclaimed. That rule has a
// cost on a server with BOTH: carrying an unchanged table forward means
// hard-linking its previous file (carryForwardEligible refuses an s3://
// source), so every table was rewritten and re-uploaded at every slot even
// when the local directory held the very snapshot the bucket had (#1626), and
// after the first fold it always does: the fold writes locally and uploads,
// and retention never removes the newest snapshot.
//
// So: when the local directory's newest complete snapshot is the SAME one the
// bucket reports (same instant) and holds every table the bucket's copy
// holds, read the local copy. Anything else (no local copy, an older one, a
// listing that failed, a local copy missing a table) keeps the bucket, so a
// stale local directory can never be folded from — the hazard the standing
// rule exists to avoid. The upload is unaffected either way.
func resolveFoldSource(ctx context.Context, req refreshRequest) string {
	standing := baselineFoldSource(req)
	if req.FoldSource != "" || req.BaselineS3 == "" || req.BaselineDir == "" {
		return standing
	}
	// The local listing goes first: it is a directory read, and an empty or
	// unreadable directory settles the answer without a bucket listing, which
	// is two globs over S3. The #1539 shape this does not apply to (a bucket
	// server whose directory holds nothing yet) then costs no extra S3 work.
	local, err := listBaselines(ctx, req.BaselineDir)
	if err != nil || len(local) == 0 {
		return standing
	}
	remote, err := listBaselines(ctx, req.BaselineS3)
	if err != nil || len(remote) == 0 {
		return standing
	}
	remoteAt, remoteTables := newestSnapshotOf(remote)
	localAt, localTables := newestSnapshotOf(local)
	// #1639: a local folder the listing skipped at or after that snapshot may
	// be a newer one, and the fold would refuse over the local directory.
	// The bucket has no such folder, so it stays the source.
	if unreadable, err := listLocalUnreadable(ctx, req.BaselineDir); err != nil || reconstruct.UnreadableAtOrAfter(unreadable, localAt, time.Time{}) != nil {
		slog.Debug("baseline refresh: a local snapshot folder could not be read, reading the bucket",
			"server", req.ServerName, "dir", req.BaselineDir)
		return standing
	}
	if localAt.After(remoteAt) {
		// A full backup published locally whose upload is still in flight, or
		// failed (#1725): the local copy is AHEAD of the bucket, and folding
		// from the bucket's older snapshot would redo work the local one has.
		// Or the upload interval held it there (#2596), which is said as that:
		// on such a server this is nearly every run, and the general line
		// would read as an upload failing every five minutes.
		if held, _ := baseline.UploadHeld(req.BaselineDir, reconstruct.SnapshotDirName(localAt)); held {
			slog.Debug("snapshot refresh: reading the newest local snapshot, kept on this machine by the upload interval",
				"server", req.ServerName, "local", localAt.UTC().Format(time.RFC3339), "bucket", remoteAt.UTC().Format(time.RFC3339))
			return req.BaselineDir
		}
		slog.Info("baseline refresh: the local copy is newer than the bucket's newest snapshot (its upload is pending or failed); reading it instead of the bucket",
			"server", req.ServerName, "local", localAt.UTC().Format(time.RFC3339), "bucket", remoteAt.UTC().Format(time.RFC3339), "dir", req.BaselineDir)
		return req.BaselineDir
	}
	if !localAt.Equal(remoteAt) {
		slog.Debug("baseline refresh: local copy is not the bucket's newest snapshot, reading the bucket",
			"server", req.ServerName, "local", localAt.UTC().Format(time.RFC3339), "bucket", remoteAt.UTC().Format(time.RFC3339))
		return standing
	}
	for t := range remoteTables {
		if _, ok := localTables[t]; !ok {
			slog.Debug("baseline refresh: local copy of the newest snapshot is missing a table, reading the bucket",
				"server", req.ServerName, "table", t)
			return standing
		}
	}
	slog.Info("baseline refresh: the local copy is the bucket's newest snapshot, reading it instead of the bucket",
		"server", req.ServerName, "snapshot", localAt.UTC().Format(time.RFC3339), "dir", req.BaselineDir)
	return req.BaselineDir
}

// newestSnapshotOf returns the newest snapshot time in a ListBaselines result
// (newest first) and the schema.table set of that snapshot.
// The newest instant is computed over the whole listing rather than read
// off files[0]: ListBaselines sorts newest-first today, but this helper
// serves BOTH sides of the comparison, so trusting the order would make an
// older instant the two sides share look like a match, and that is the one
// error this comparison exists to refuse.
func newestSnapshotOf(files []reconstruct.BaselineFile) (time.Time, map[string]struct{}) {
	var newest time.Time
	for _, f := range files {
		if f.SnapshotTime.After(newest) {
			newest = f.SnapshotTime
		}
	}
	tables := map[string]struct{}{}
	for _, f := range files {
		if f.SnapshotTime.Equal(newest) {
			tables[f.Schema+"."+f.Table] = struct{}{}
		}
	}
	return newest, tables
}

// errSnapshotNotUploaded marks the ONE failure that leaves a complete snapshot
// behind: the fold finished and marked it, and only sending it to the backup
// destination failed.
//
// It exists because the scheduled watcher takes a FULL backup whenever an
// update fails (backup_schedule_loop.go, fallBack), on the reasoning that the
// update produced nothing so a backup is still owed. That reasoning does not
// survive this failure: the update DID produce a snapshot, and a full backup
// would have to clear the very upload gate that just refused it. Falling back
// here would answer one S3 permission error with a full lock-and-read of
// production that publishes nothing new, which is the exact cost #1539 exists
// to remove.
//
// A sentinel, not a message match: the verdict must not depend on wording that
// an edit to a string can change.
var errSnapshotNotUploaded = errors.New("the snapshot was not sent to the snapshot destination")

// refreshCanSkip reports whether this cycle can be skipped in its entirety
// (#1689). Both questions have to answer yes:
//
//  1. Nothing has been indexed since the last fold, so no table has anything to
//     apply. A server with no remembered mark fails this one — the daemon may
//     have restarted, and what the index holds relative to the newest snapshot
//     is unknown here.
//  2. The snapshot that fold published is still inside the window the index can
//     fold from, so not republishing it costs nothing later.
//
// Two things move neither mark and are asked for after those: a table created
// since the snapshot (#1993), and a capture loss on record since it. Either
// one runs the cycle.
//
// The order is the cheap question first: the second one goes back to the index,
// and it is only worth asking about a cycle that would otherwise be skipped.
//
// Not folding is the only thing this decides. It publishes nothing and refuses
// nothing — the cycle produces no snapshot, no run record and no status — and
// the next cycle that answers no to either question behaves exactly as it did
// before this gate existed. It does say so: at Info below, and as the backup
// schedule's own skip reason.
func (s *baselineSupervisor) refreshCanSkip(ctx context.Context, req refreshRequest, mark indexMark, now time.Time, interval time.Duration) bool {
	s.mu.Lock()
	prev, seen := s.foldedMarks[req.ServerID]
	s.mu.Unlock() // released BEFORE the index read below: s.mu is the lock every baseline job takes to start.
	if !seen || prev.indexDSN != req.IndexDSN || prev.destination != refreshDestination(req) ||
		!mark.unchangedSince(prev.mark) {
		return false
	}
	// #1904: graded where the snapshot's readers start, which with table
	// deltas is the start of its oldest chain. When that could not be read
	// after the fold, the snapshot cannot be vouched for, and the cycle folds;
	// the fold that published it already said why (reportGateBlind
	// "reads-from").
	if !prev.readsFromKnown {
		return false
	}
	// Two bounds, answering the same question from opposite ends: the observed
	// one asks what the index still HOLDS, the policy one (the rule's retain)
	// what the operator has told it to hold. A skip needs both. The rule is
	// the one the fold ends chains with, so the fold this releases moves the
	// instant graded here.
	covered, err := snapshotStillCovered(ctx, req.IndexDSN, prev.readsFrom, now,
		s.coverageRuleFor(ctx, req, interval))
	s.reportGateBlind("coverage", err, req,
		"cannot tell how far the index still reaches, so every cycle folds; this server is not "+
			"being skipped and will not be until the index answers")
	if err != nil {
		return false
	}
	if !covered {
		// Said out loud, because an operator who was told this daemon skips
		// quiet servers has to be able to see why this one did not — otherwise
		// a fold on an idle server reads as the gate being broken. Behind an
		// edge because it is a CONDITION: the memo only advances on a fold that
		// finishes clean, so a re-anchoring fold that keeps refusing leaves this
		// true every cycle, forever, and the line would say "folding to
		// re-anchor it" while the re-anchoring fails each time.
		//
		// Deliberately not "aging out": this fires on every verdict that is not
		// OK, which includes a backup already PAST the floor and one that could
		// not be graded at all.
		if s.gateEdge.Fire("reanchor:"+req.ServerID, prev.readsFrom.UTC().Format(time.RFC3339)) {
			slog.Info("baseline refresh: nothing has been indexed, but the last snapshot is no longer "+
				"safely inside the window the index still covers; folding to re-anchor it",
				"server", req.ServerName, "id", req.ServerID,
				"last_backup", prev.publishedAt.UTC().Format(time.RFC3339),
				"reads_from", prev.readsFrom.UTC().Format(time.RFC3339))
		}
		return false
	}
	s.gateEdge.Resolve("reanchor:" + req.ServerID)
	// A CREATE TABLE writes no row, so it does not move the mark: a table
	// created on a quiet server would otherwise never be looked for (#1993).
	created, err := tablesCreatedSince(ctx, req.IndexDSN, prev.publishedAt)
	// Blind like the questions above, and said the same way (#2669): a
	// failing read here folds every cycle too.
	s.reportGateBlind("tables-created", err, req,
		"cannot tell whether a table was created since the last snapshot, so every cycle folds; this server is not "+
			"being skipped and will not be until the index answers")
	if err != nil || created {
		if err == nil {
			slog.Info("snapshot refresh: nothing has been indexed, but a table was created since the last snapshot; folding to look for it",
				"server", req.ServerName, "id", req.ServerID)
		}
		return false
	}
	// A capture loss writes no row and no schema change either, so it moves
	// neither mark: capture that lost events and has indexed nothing since
	// would be skipped here as "nothing indexed since the last snapshot",
	// which is true and is not the news. With a loss on record at or after
	// the snapshot the update would start from, the cycle runs: the fold
	// refuses with the capture-gap verdict, the run is recorded with that
	// reason, and the schedule takes a full read in its place where it may.
	// Acknowledged or not: an acknowledgement silences the alarm, and the
	// copy is as far behind the source as before.
	lost, err := lossOnRecordSince(ctx, req.IndexDSN, prev.publishedAt)
	// Blind like the mark and coverage questions above, and said the same
	// way (#2664): with stream_state unreadable every cycle folds, and at
	// Debug nothing told the operator why a quiet server is never skipped.
	s.reportGateBlind("loss", err, req,
		"cannot tell whether capture lost events since the last snapshot, so every cycle folds; this server is not "+
			"being skipped and will not be until the index answers")
	if err != nil || lost {
		if err == nil && s.gateEdge.Fire("loss:"+req.ServerID, prev.publishedAt.UTC().Format(time.RFC3339)) {
			// Behind an edge, like the re-anchor line above: the condition
			// holds every cycle until a full read is taken after the loss,
			// and each of those cycles records its own refused run.
			slog.Info("snapshot refresh: nothing has been indexed, but capture lost events since the last snapshot; not skipping, so the update is refused with that reason",
				"server", req.ServerName, "id", req.ServerID,
				"last_backup", prev.publishedAt.UTC().Format(time.RFC3339))
		}
		return false
	}
	s.gateEdge.Resolve("loss:" + req.ServerID)
	return true
}

// lossOnRecordSince asks the index whether a permanent capture loss is on
// record at or after since. Indirected for tests, like tablesCreatedSince.
// An error means the question could not be asked, and the caller folds.
var lossOnRecordSince = func(ctx context.Context, indexDSN string, since time.Time) (bool, error) {
	db, err := config.Connect(indexDSN)
	if err != nil {
		return false, err
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(ctx, sourceTablesTimeout)
	defer cancel()
	st, err := status.LoadStreamState(ctx, db)
	if err != nil {
		return false, err
	}
	return lossSince(st, since), nil
}

// lossSince is the rule behind lossOnRecordSince: a loss stamped at or after
// since. It reads GapLostAt and never the acknowledgement, like every reader
// that decides whether a window is complete.
//
// False for an index with no capture on record (no row) and for one that
// predates the loss record (GapColumnsPresent false). Neither can say a loss
// happened, and this gate only ADDS a reason to run: for those two it changes
// nothing, and a cycle that does run still meets the fold's own check, which
// refuses an index that cannot rule a loss out.
//
// At or after, where the fold's window is (since, until]: a loss in the very
// second the snapshot is named for is not skipped here and is not refused
// there, so that cycle runs once, publishes, and moves since past the loss.
func lossSince(st *status.StreamStateInfo, since time.Time) bool {
	return st != nil && st.GapColumnsPresent && st.GapLostAt.Valid && !st.GapLostAt.Time.Before(since)
}

// retainPolicy is the retention the operator has CONFIGURED, or zero when
// rotation is off or the setting cannot be read: nothing is then dropped on a
// clock, and the observed floor is the whole answer. Why the policy is asked
// at all, beside the partitions that exist: coverageRule.reanchorBy.
func (s *baselineSupervisor) retainPolicy() time.Duration {
	if s.retainInForce == nil {
		return 0
	}
	return max(s.retainInForce(), 0)
}

// coverageRuleFor is the rule for one index, and the ONLY place one is built:
// the gate and the fold have to draw the same line (coverageRule.reanchorBy),
// so neither assembles its own.
//
// An index whose own retention had to be asked and did not answer keeps the
// rule's full margin, which is safe and is also #2121's symptom on a new
// index, so it is said (reportGateBlind) rather than left to a Debug line.
func (s *baselineSupervisor) coverageRuleFor(ctx context.Context, req refreshRequest, interval time.Duration) coverageRule {
	rule, asked, unreadable, readErr := s.buildCoverageRule(interval, func() rotation.Effective {
		return readIndexRetention(ctx, req.IndexDSN)
	})
	if asked {
		why := "cannot read the retention this index was created under, so a snapshot that reads from within " +
			"an hour and a cycle of the oldest events the index keeps is replaced as a precaution"
		if s.tableDeltas {
			why += "; on an index that new, every update writes its tables in full"
		}
		var cause error
		if unreadable {
			cause = readErr
			if cause == nil {
				cause = errors.New("the index did not say")
			}
		}
		s.reportGateBlind("retention", cause, req, why)
	}
	return rule
}

// buildCoverageRule is coverageRuleFor without the report: the rule, and
// whether the index's own retention had to be asked (readRetention, called
// only then) and could not be read. The Snapshots page builds its rule with
// it too (refreshLineSource), on the page's own index connection.
func (s *baselineSupervisor) buildCoverageRule(interval time.Duration, readRetention func() rotation.Effective) (rule coverageRule, asked, unreadable bool, readErr error) {
	rule = coverageRule{retain: s.retainPolicy(), interval: interval}
	if s.rotationInForce == nil {
		return rule, false, false, nil
	}
	rule.dropsAfter, _ = rotation.DropWindow(s.rotationInForce(), func() rotation.Effective {
		e := readRetention()
		asked, unreadable, readErr = true, e.Source == rotation.RetainUnreadable, e.Err
		return e
	})
	return rule, asked, unreadable, readErr
}

// followRotation points the supervisor at the settings the rotation loop
// reads, fresh per call, so an edit in the console's rotation panel bounds the
// very next refresh cycle rather than only taking effect once partitions have
// already been dropped.
//
// Called at boot, before rotation.StartLoop, and it reads the settings once
// as StartLoop does: whether this daemon's rotation loop runs is decided there
// and then, and the live settings cannot say it afterwards. A retention saved
// in the panel of a daemon started with rotation off reads as enabled and
// drops nothing until a restart. Such a daemon's index is rotated, if at all,
// on a schedule nothing here can read, so the settings still cap how long a
// snapshot goes unreplaced (retainInForce) and vouch for nothing about when
// the floor moves (rotationInForce stays nil).
func (s *baselineSupervisor) followRotation(settings func() rotation.Settings) {
	s.retainInForce = func() time.Duration { return settings().Retain }
	s.rotationInForce = nil
	if settings().Enabled {
		s.rotationInForce = settings
	}
}

// reportGateBlind says, at most once a day per server, that the gate cannot
// answer one of its questions, with the cause (#2669), and resolves the
// condition when it can again. A nil cause is an answered question.
//
// At Warn, and this is the whole point of it. Failing toward folding is safe,
// so nothing is lost; what IS lost is the feature, permanently and with no
// symptom. Several of the reads that produce this are permanent rather than
// transient — a missing SELECT grant, an index too old to have the table, an
// unparseable archive row — and the operator was told this daemon skips quiet
// servers. Folding every cycle on an idle one then reads as the gate being
// broken, and the one line that explains it would be at Debug, which the
// default log level does not print.
//
// The cause rides as the line's error and never in the edge's detail: a
// timeout's text differs from read to read, and as a detail it would make
// every cycle a new condition.
func (s *baselineSupervisor) reportGateBlind(question string, cause error, req refreshRequest, why string) {
	key := "gate-blind:" + question + ":" + req.ServerID
	if cause == nil {
		s.gateEdge.Resolve(key)
		return
	}
	if s.ctx.Err() != nil {
		// The daemon is stopping, and that is why the read failed (#1705).
		// Nothing is wrong with the index, so there is nothing to tell the
		// operator to fix. The condition is neither raised nor resolved: a
		// blindness that was standing before the shutdown is still standing.
		return
	}
	if s.gateEdge.Fire(key, "") {
		slog.Warn("baseline refresh: "+why, "server", req.ServerName, "id", req.ServerID,
			"question", question, "error", cause)
	}
}

// refreshDestination names where a cycle would put what it publishes: the local
// directory and the bucket together. It is the memo's identity alongside the
// index, because a fold that reached one destination says nothing about another.
//
// Two spellings of one place are one destination (#1705): a trailing slash
// added in the settings panel moved nothing, and comparing the raw text cost a
// fold that applied nothing. Each half is normalised by the rule the cycle
// itself WRITES by, and by nothing wider, because the dangerous direction is
// calling two places one: the gate would then skip the cycle whose job was to
// put a copy in the second. The directory goes through filepath.Join
// (refreshSnapshotDir), which cleans it. The bucket has ONE trailing slash
// trimmed before the snapshot name is appended (uploadRefreshedSnapshot), so
// two trailing slashes are a different key and stay a different destination.
// An empty directory stays empty: cleaned, it would read as the working
// directory.
func refreshDestination(req refreshRequest) string {
	dir := req.BaselineDir
	if dir != "" {
		dir = filepath.Clean(dir)
	}
	bucket := strings.TrimSuffix(req.BaselineS3, "/")
	if bucket == "" {
		// A bucket that is nothing but a slash is not "no bucket": the cycle
		// would still try to upload. Left as written, so it compares different.
		bucket = req.BaselineS3
	}
	return dir + "\x00" + bucket
}

// releaseRefreshSlot puts a server's refresh status back the way TriggerRefresh
// found it, for a cycle that decided not to run (#1689).
//
// This is what lets the gate live inside the cycle's own goroutine. The slot is
// claimed as "running" before the gate can ask its question, and "running" is
// what busyLocked reads to refuse a SECOND baseline job on that server — not
// just the next refresh, but the manual backup, the point-in-time restore and
// the SQL export, which all share one single-flight. A cycle that returns
// without writing a terminal status leaves that claim standing for the life of
// the process: every baseline job on that server stops, and nothing but a
// daemon restart clears it. That is a worse outage than the wasted fold this
// gate exists to avoid, and it is invisible — the next tick reports only that a
// refresh is already running, which reads as a refresh that is taking too long.
//
// It RESTORES rather than invents. Writing "succeeded" would mark a run that
// never happened as published (applyFoldStatus sets Published, which suppresses
// the schedule's fall-back), and any new value would be the third outcome this
// whole design exists to avoid. The previous status is the truthful answer:
// nothing has happened since the last run, so the last run is still the news.
//
// With nothing remembered the slot is CLEARED, which reads as idle — the state
// a server that has never refreshed is already in. The fallback is deliberately
// not "leave it alone": the invariant is that no exit from here leaves
// "running" standing, and it has to hold on every path that reaches this
// function, including one that did not come through TriggerRefresh.
func (s *baselineSupervisor) releaseRefreshSlot(serverID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Read off the claim BEFORE it is replaced: it is what identifies this
	// cycle to the backup schedule, which dispatched it and is watching.
	if claim := s.refreshes[serverID]; claim != nil {
		s.refreshGateSkips[serverID] = claim.Since
	}
	// The one thing a skipped cycle leaves on the wire: that the loop looked.
	// It is not an outcome, and the status below is still put back untouched.
	s.refreshChecked[serverID] = nowStamp()
	if prior := s.refreshPrior[serverID]; prior != nil {
		s.refreshes[serverID] = prior
	} else {
		delete(s.refreshes, serverID)
	}
	delete(s.refreshPrior, serverID)
}

// refreshSkippedAsUnchanged reports whether the cycle claimed at this exact
// Since was the one the gate skipped for having nothing to fold.
//
// By the claim's own stamp, not just by server: the slot is shared with manual
// jobs, and answering "yes" about a DIFFERENT cycle would attribute one job's
// silence to another's.
func (s *baselineSupervisor) refreshSkippedAsUnchanged(serverID, since string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	got, ok := s.refreshGateSkips[serverID]
	return ok && since != "" && got == since
}

// foldPublished reports whether a finished fold left a complete snapshot in the
// server's local directory, which is true both when the run fully succeeded and
// when only the upload failed. Callers that ask "is a snapshot owed?" must use
// this rather than err == nil.
func foldPublished(err error) bool {
	return err == nil || errors.Is(err, errSnapshotNotUploaded)
}

// uploadRefreshedSnapshot copies the snapshot this cycle just published to the
// server's configured S3 destination.
//
// The URL is the destination root joined with the snapshot's OWN directory
// name, and baseline.Upload builds its keys relative to the directory it is
// given. Passing the destination root and the local ROOT instead would upload
// every snapshot on disk on every cycle; passing the destination root and the
// SNAPSHOT directory would drop the timestamp level and write one table's
// Parquet where the snapshot directory belongs, which discovery reads as a
// snapshot with no tables.
func uploadRefreshedSnapshot(ctx context.Context, req refreshRequest, at time.Time) (int, error) {
	name := reconstruct.SnapshotDirName(at)
	dest := strings.TrimSuffix(req.BaselineS3, "/") + "/" + name
	n, err := uploadSnapshot(ctx, refreshSnapshotDir(req, at), dest, "", false)
	if err != nil {
		// Names the local path on purpose: the snapshot itself is intact and
		// complete, and an operator reading this needs to know the run's work
		// still exists rather than that a backup was lost.
		return 0, fmt.Errorf("%w: it was written to %s but could not be uploaded to %s. The next update folds a NEW "+
			"snapshot rather than re-sending this one; the next full read sends every local snapshot the destination "+
			"lacks, so it sweeps this one up: %w",
			errSnapshotNotUploaded, refreshSnapshotDir(req, at), dest, err)
	}
	return n, nil
}

// holdUpload decides whether the upload interval keeps the snapshot this run
// published at `at` on this machine (#2596), and marks it held when it does.
// It returns false, and the run uploads as before, whenever the answer is
// not a clear "the bucket already has this slot": no interval, a bucket that
// could not be listed, an empty one, or a mark that could not be written
// (without the mark the snapshot would read as a failed upload and be sent
// later by the sweep anyway, so sending it now is the same outcome, sooner).
func holdUpload(ctx context.Context, req refreshRequest, at time.Time) bool {
	if req.UploadEvery <= 0 {
		return false
	}
	newest, listed := bucketNewest(ctx, req)
	grid := console.ParsedBackupSchedule{At: req.UploadAt, UploadEvery: req.UploadEvery}
	if grid.UploadDue(at, newest, listed) {
		return false
	}
	name := reconstruct.SnapshotDirName(at)
	if err := baseline.MarkUploadHeld(req.BaselineDir, name); err != nil {
		slog.Warn("snapshot refresh: could not mark the snapshot as kept on this machine; sending it to S3 now instead",
			"server", req.ServerName, "snapshot", name, "error", err)
		return false
	}
	slog.Info("snapshot refresh: snapshot kept on this machine; the upload interval already sent one for this slot",
		"server", req.ServerName, "snapshot", name, "upload_every", req.UploadEvery,
		"bucket_newest", newest.UTC().Format(time.RFC3339))
	return true
}

// markLoopSnapshotHeld marks the snapshot the daemon-wide interval loop just
// published at `at` as kept on this machine on purpose (refreshRequest.
// HoldFromS3, #2675). A mark that cannot be written is said: the snapshot
// then reads as a failed upload, and the cleanup sends it to S3, as before.
func markLoopSnapshotHeld(req refreshRequest, at time.Time) {
	name := reconstruct.SnapshotDirName(at)
	if err := baseline.MarkUploadHeld(req.BaselineDir, name); err != nil {
		slog.Warn("snapshot refresh: could not mark the snapshot of the refresh interval as kept on this machine; the cleanup will send it to S3 instead",
			"server", req.ServerName, "snapshot", name, "error", err)
	}
}

// bucketNewest is the newest complete snapshot in the server's destination,
// and whether the destination could be listed at all. Through the same
// process-wide inventory resolveFoldSource reads, which every upload from
// this process invalidates; a stale answer can only be OLDER than the
// bucket, which makes an upload due, never skipped.
func bucketNewest(ctx context.Context, req refreshRequest) (time.Time, bool) {
	files, err := listBaselines(ctx, req.BaselineS3)
	if err != nil {
		slog.Warn("snapshot refresh: could not list the S3 destination to apply the upload interval; sending this snapshot",
			"server", req.ServerName, "destination", req.BaselineS3, "error", err)
		return time.Time{}, false
	}
	newest, _ := newestSnapshotOf(files)
	return newest, true
}

// sendOwedHeldUpload is the upload interval's answer to the #1689 gate
// (#2596). A run that held its snapshot and was followed only by cycles with
// nothing to fold would leave that snapshot, the newest state there is, off
// the bucket for as long as the source stays quiet: no later run publishes
// one to send. So a skipped cycle sends the newest local snapshot when it is
// held and the upload slot has moved on since the bucket's newest. Called
// with the refresh slot still claimed, so no other baseline job runs
// meanwhile. Failures are logged and left for the next cycle: the snapshot
// stays held, and therefore out of every resend.
//
// Also with NO interval: one cleared after a snapshot was held leaves that
// snapshot, on a quiet source, as the newest state and out of every resend.
// UploadDue answers "due" without an interval, so it goes at the next
// skipped cycle.
func (s *baselineSupervisor) sendOwedHeldUpload(req refreshRequest, now time.Time) {
	if req.BaselineS3 == "" || req.BaselineDir == "" {
		return
	}
	local, err := listBaselines(s.ctx, req.BaselineDir)
	if err != nil {
		slog.Warn("snapshot refresh: could not list the local snapshots to check for one the upload interval still owes S3",
			"server", req.ServerName, "dir", req.BaselineDir, "error", err)
		return
	}
	if len(local) == 0 {
		return
	}
	at, _ := newestSnapshotOf(local)
	name := reconstruct.SnapshotDirName(at)
	held, err := baseline.UploadHeld(req.BaselineDir, name)
	if err != nil {
		slog.Warn("snapshot refresh: could not tell whether the newest local snapshot is held for the upload interval; not sending it this cycle",
			"server", req.ServerName, "snapshot", name, "error", err)
		return
	}
	if !held {
		return
	}
	newest, listed := bucketNewest(s.ctx, req)
	if listed && !newest.Before(at) {
		// The bucket already has it, or something newer: only the mark is
		// stale, and the prune treats it as held, which is harmless.
		return
	}
	grid := console.ParsedBackupSchedule{At: req.UploadAt, UploadEvery: req.UploadEvery}
	if !grid.UploadDue(now, newest, listed) {
		return
	}
	// After a send that failed, the next try waits an hour (#2675), as a
	// failed re-send does: the cycles that call this follow the schedule
	// (every 5 minutes by default), and each try sends the whole snapshot
	// again and logs a warning. It is the newest snapshot, which the count
	// never removes, so nothing is lost by waiting; only how soon S3 has it.
	s.mu.Lock()
	retryAt := s.owedRetryAt[req.ServerID]
	s.mu.Unlock()
	if now.Before(retryAt) {
		slog.Debug("snapshot refresh: the last send of the snapshot the upload interval owes S3 failed; trying again after the wait",
			"server", req.ServerName, "snapshot", name, "next_try", retryAt)
		return
	}
	dest := strings.TrimSuffix(req.BaselineS3, "/") + "/" + name
	// Said on the slot for as long as the upload takes: what holds the
	// server is this send, not an update. The claim is replaced when the
	// caller gives the slot back, and the mark goes with it.
	s.mu.Lock()
	if claim := s.refreshes[req.ServerID]; claim != nil && claim.State == "running" {
		claim.SendingHeld = true
	}
	s.mu.Unlock()
	n, err := s.uploadMarked(req.ServerID, name, filepath.Join(req.BaselineDir, name), dest, false)
	if err != nil {
		s.mu.Lock()
		if s.owedRetryAt == nil {
			s.owedRetryAt = map[string]time.Time{}
		}
		s.owedRetryAt[req.ServerID] = now.Add(owedRetryWait)
		s.mu.Unlock()
		slog.Warn("snapshot refresh: could not send the newest snapshot the upload interval kept on this machine; it stays here, and sending it is tried again in an hour",
			"server", req.ServerName, "snapshot", name, "destination", dest, "error", err)
		return
	}
	s.mu.Lock()
	delete(s.owedRetryAt, req.ServerID)
	s.mu.Unlock()
	if err := baseline.ClearUploadHeld(req.BaselineDir, name); err != nil {
		slog.Warn("snapshot refresh: sent a held snapshot but could not remove its mark; it is in S3 all the same",
			"server", req.ServerName, "snapshot", name, "error", err)
	}
	slog.Info("snapshot refresh: nothing new to fold, so sent the newest snapshot the upload interval had kept on this machine",
		"server", req.ServerName, "snapshot", name, "uploaded", n)
}

// owedRetryWait is how long the owed upload waits after a send that failed
// (#2675): the hourly pace of the cleanup's failed re-sends (resendBackoff).
const owedRetryWait = resendBackoff

// sendOwedForSkippedSlot is sendOwedHeldUpload for a slot the snapshot
// schedule skips before any cycle starts (#2659: nothing indexed since an old
// snapshot and a source that cannot be asked). The gate's own skip is the
// only other caller, and that slot never reaches the gate: without this, a
// quiet server whose source cannot be asked would keep its newest snapshot
// off the bucket for as long as the skipping lasts, with nothing said.
//
// It takes the refresh slot exactly as a cycle does (TriggerRefresh: the
// same single-flight, the same saved status) and gives it back the way a
// cycle the gate skips does (releaseRefreshSlot), so no other snapshot job
// runs while it sends, a job already running is left alone (the next slot
// looks again), and no run that did not happen is reported. In its own
// goroutine, like a cycle: an upload can take minutes and the schedule's
// tick serves every server. Reports whether it took the slot.
func (s *baselineSupervisor) sendOwedForSkippedSlot(req refreshRequest, now time.Time) bool {
	if req.BaselineS3 == "" || strings.TrimSpace(req.BaselineDir) == "" {
		return false
	}
	s.mu.Lock()
	if s.busyLocked(req.ServerID) {
		s.mu.Unlock()
		slog.Debug("snapshot schedule: another snapshot job holds the server; a snapshot the upload interval owes S3 waits for the next slot",
			"server", req.ServerName, "id", req.ServerID)
		return false
	}
	s.refreshPrior[req.ServerID] = s.refreshes[req.ServerID]
	delete(s.refreshGateSkips, req.ServerID)
	next := &console.BaselineStatus{State: "running", Since: nowStamp()}
	carryNewTables(next, s.refreshes[req.ServerID])
	s.refreshes[req.ServerID] = next
	s.mu.Unlock()
	s.postRefresh.Add(1)
	go func() {
		defer s.postRefresh.Done()
		// LAST, for the reason the gate's skip releases last: the slot going
		// terminal is what every observer waits on.
		defer s.releaseRefreshSlot(req.ServerID)
		defer func() {
			if r := recover(); r != nil {
				slog.Error("snapshot schedule: sending a snapshot the upload interval owes S3 panicked",
					"server", req.ServerName, "panic", r, "stack", string(debug.Stack()))
			}
		}()
		s.sendOwedHeldUpload(req, now)
	}()
	return true
}

// refreshSnapshotDir names the directory one refresh cycle folds into: the
// snapshot directory reconstruct derives from the instant the cycle targets.
//
// The loop knows both halves, which is why the cleanup can live here at all.
// Deriving it a second time is also what makes a mistake harmless rather than
// dangerous: DiscardUnpublishedSnapshot refuses any directory that does not
// carry the incomplete marker, so a path that does not match the fold's own
// deletes nothing.
func refreshSnapshotDir(req refreshRequest, at time.Time) string {
	return filepath.Join(req.BaselineDir, reconstruct.SnapshotDirName(at))
}

// claimSnapshotDir establishes, before the fold starts, that the snapshot
// directory holds nothing this run did not put there. It returns "" when the
// directory is this run's to reclaim, or the reason it is not.
//
// A refresh runs unattended every interval, so the directory it is about to
// write into is normally absent. It can legitimately hold the incomplete marker
// a previous failed run of the same instant left, which is why that one entry
// does not disqualify it (the fold applies the same rule before it writes).
// Anything else means another writer got there first, and a same-second
// collision with a `bintrail baseline` run is the one case where a directory
// carrying an incomplete marker is somebody else's live output.
func claimSnapshotDir(dir string) string {
	vacant, err := reconstruct.SnapshotDirVacant(dir)
	switch {
	case err != nil:
		// Not swallowed and not duplicated: this same unreadable directory
		// makes the fold itself fail, and that failure is reported as the run's
		// own error on the line below. What this branch decides is only whether
		// the cleanup may run, and the answer is no, which is reported as the
		// reason the directory was kept.
		return fmt.Sprintf("the directory could not be read before the refresh started: %v", err)
	case !vacant:
		return "the directory already held files before this refresh started, so they are not all this run's"
	}
	return ""
}

// reportRefusedRefresh reports a refresh cycle that published nothing, and
// reclaims the partial snapshot the cycle wrote.
//
// Warn, never Error: a refusal is the fail-closed contract working, and the
// next tick retries. Nothing about the daemon is unhealthy.
//
// The message is kept byte-stable because operators grep and alert on it; what
// happened to the files is carried in the attributes.
func reportRefusedRefresh(req refreshRequest, at time.Time, refused int, unclaimed string, err error) {
	args := []any{"server", req.ServerName, "id", req.ServerID, "refused", refused, "error", err}
	if req.BaselineDir != "" {
		args = append(args, reclaimPartialSnapshot(refreshSnapshotDir(req, at), refused, unclaimed)...)
	}
	// (No folder at all: a run refused for having none has no path to name.)
	if errors.Is(err, errSnapshotNotUploaded) {
		// A different headline, because operators alert on this one. Saying
		// "published nothing" over a finished snapshot sends them looking for
		// a fold problem that did not happen, and the remedy (the credentials
		// or the bucket policy) is not where that message points.
		slog.Warn("baseline refresh: the snapshot was written but not sent to the snapshot destination", args...)
		return
	}
	slog.Warn("baseline refresh: published nothing", args...)
}

// reclaimPartialSnapshot deletes the partial snapshot a refused cycle wrote and
// returns the attributes describing what it did, for the caller's log line.
//
// This is the whole point of #1473. A refresh that refuses still folds every
// table that CAN fold, and each one writes its Parquet into the snapshot
// directory as it finishes; only the completeness marker at the end says the
// result is unusable. On a server where one table carries a permanent capture
// gap, every cycle therefore leaves a near-complete snapshot that discovery
// correctly ignores and that retention cannot reclaim, because a prune needs a
// confirmed S3 copy and a refused cycle never reaches the upload (which is
// gated on the fold succeeding). At a one-hour interval that is 24 a day; at
// the one-minute floor it is 1440.
//
// Only the LOOP does this. The CLI and the operator-triggered point-in-time
// restore share the same fold and keep their fragments: someone who typed a
// command is watching its output and may want to look at what came out. An
// unattended job that will repeat in a minute is the case where nobody will.
func reclaimPartialSnapshot(dir string, refused int, unclaimed string) []any {
	published := snapshotPublished(dir)
	if reason := keepPartialSnapshotBecause(refused, unclaimed, holdsTableData(dir), published); reason != "" {
		if !dirExists(dir) {
			// The run failed before it created the directory (no snapshot to
			// fold, an unreachable index). Naming a path that is not there
			// would send an operator looking for it.
			return nil
		}
		if unclaimed != "" {
			// A DIFFERENT key, because this directory may not be a partial
			// snapshot at all: the reason it was refused is that somebody else's
			// files are in it, and one of the shapes that produces is a real
			// backup published into the same second. Calling that
			// partial_snapshot invites a cleanup script to delete it.
			return []any{"unclaimed_dir", dir, "kept_because", reason}
		}
		if published {
			// Its own key for the same reason, and a stronger one (#1539):
			// this directory is a FINISHED, marked snapshot whose upload
			// failed, which makes it the operator's whole remaining result. A
			// cleanup script keyed on partial_snapshot would delete exactly
			// the thing this branch exists to preserve.
			return []any{"published_snapshot", dir, "kept_because", reason}
		}
		return []any{"partial_snapshot", dir, "kept_because", reason}
	}
	discarded, err := reconstruct.DiscardUnpublishedSnapshot(dir)
	switch {
	case discarded && err != nil:
		// Renamed out of every discovery path but not fully deleted, so the disk
		// is leaking. Its own line, at Error, because this Warn is the expected
		// one an operator with a permanent capture gap has already learned to
		// skip past, and burying a leak in it is how the leak is never seen.
		slog.Error("baseline refresh: could not delete the partial snapshot it moved aside, so that disk is not "+
			"reclaimed. Nothing can read it and the next cycle sweeps it, but if this repeats, delete it by hand "+
			"and check the filesystem.", "dir", dir, "error", err)
		return []any{"removed_partial_snapshot", dir, "cleanup_error", err}
	case discarded:
		return []any{"removed_partial_snapshot", dir}
	case errors.Is(err, reconstruct.ErrSnapshotNotDiscardable):
		// The guard declining, which is it working. An attribute on the refusal
		// line is the right weight for that.
		return []any{"partial_snapshot", dir, "kept_because", err.Error()}
	case err != nil:
		// Tried and could not. Same class as the delete failure above: the
		// reclaim cannot run for this directory, so it accumulates.
		slog.Error("baseline refresh: could not reclaim the partial snapshot this run left behind, so that disk "+
			"is not reclaimed and the directory will accumulate at every interval.", "dir", dir, "error", err)
		return []any{"partial_snapshot", dir, "kept_because", err.Error()}
	default:
		return nil
	}
}

// sweepDiscardedSnapshots clears staging directories a killed daemon left in
// this server's baseline root.
//
// Silent when there is nothing to do, which is every cycle on a healthy host.
// It speaks only when it actually reclaimed something, because that means a
// previous delete did not finish and the operator has no other way to learn it
// happened: a staging directory is skipped by every listing by design.
func sweepDiscardedSnapshots(req refreshRequest) {
	if strings.TrimSpace(req.BaselineDir) == "" {
		return // a run refused for having no folder (#2431)
	}
	removed, err := reconstruct.SweepDiscardedSnapshots(req.BaselineDir)
	if err != nil {
		slog.Warn("baseline refresh: could not clear a leftover staging directory from an interrupted cleanup; "+
			"it holds disk that nothing else will reclaim or report", "server", req.ServerName, "error", err)
	}
	if removed > 0 {
		slog.Info("baseline refresh: cleared staging directories left by an interrupted cleanup",
			"server", req.ServerName, "dirs", removed, "baseline_dir", req.BaselineDir)
	}
}

// holdsTableData reports whether the snapshot directory holds anything beyond
// the incomplete marker. It is the difference between a fold that wrote tables
// and one that never got that far, and it decides whether the refused == 0
// guard has anything to protect.
func holdsTableData(dir string) bool {
	vacant, err := reconstruct.SnapshotDirVacant(dir)
	if err != nil {
		// Cannot see inside, so assume there is something worth keeping. The
		// conservative answer is the one that keeps the directory.
		return true
	}
	return !vacant
}

// keepPartialSnapshotBecause states why a refused cycle's snapshot directory
// must be left alone, or "" when it may be reclaimed.
//
// unclaimed comes first because it is the earlier and more specific fact: a
// directory that already held files is refused by the fold at its own leftovers
// check, which returns before a single table folds, so it also arrives here
// with refused == 0. Reporting that as "the fold reported no table failure"
// would name the wrong reason for the right decision.
//
// refused == 0 is the guard that keeps a COMPLETE snapshot out of the delete.
// foldOutcome sets refused to the number of tables that failed, so the case
// this exists for (one table with a permanent capture gap out of twelve)
// arrives with refused > 0, while three paths fail a run whose tables all
// folded: the integrity manifest could not be written, the _SUCCESS marker
// could not be written, or the daemon was cancelled after the last table
// finished. In all three the bytes on disk are a whole snapshot that only
// failed to be MARKED, and deleting one would destroy work that is complete.
//
// holdsData is what stops that guard from protecting nothing. A run that failed
// BEFORE the first table folded (an unreachable index, a missing schema
// snapshot, archive discovery refusing) has already created the directory and
// stamped the incomplete marker, and it also arrives with refused == 0, so
// without this the whole failure family accumulated one empty directory per
// interval: the same symptom, minus the bytes, plus a "skipping incomplete
// snapshot" warning on every later listing. A directory holding nothing but the
// marker cannot be a complete snapshot, so the guard has nothing to protect and
// stands down.
//
// The residual cost is a shutdown that lands BETWEEN tables. A table already
// folding propagates the cancellation as an ordinary table error (carryForward
// returns ctx.Err(); an in-flight fetch returns context.Canceled), so a
// shutdown mid-fold usually arrives with refused > 0 and IS reclaimed; it is
// only a cancellation observed while no table is in flight that returns with no
// failure recorded and keeps its fragment. Rare, bounded by restarts rather
// than by the interval, and the direction to be wrong in.
func keepPartialSnapshotBecause(refused int, unclaimed string, holdsData, published bool) string {
	if unclaimed != "" {
		return unclaimed
	}
	if published {
		// The only way to reach the refusal path with the completeness marker
		// already written is an upload that failed after a fold that did not
		// (#1539). Saying so beats the heuristic below, which would report a
		// finished, marked snapshot as one that "may be complete" and "failed
		// to be marked" — both halves false, on the one shape where the local
		// copy is the operator's whole remaining result.
		return "the fold finished and marked the snapshot; only sending it to the snapshot destination failed"
	}
	if refused == 0 && holdsData {
		return "the fold reported no table failure, so what is on disk may be a complete snapshot that only " +
			"failed to be marked"
	}
	return ""
}

// snapshotPublished reports whether dir carries the completeness marker the
// fold writes last.
//
// Deliberately NOT baseline.SnapshotComplete, which answers true for a
// directory carrying NEITHER marker (legacy snapshots are complete by
// default). Here the question is whether THIS run finished and marked it, and
// a markerless directory is the shape a killed daemon leaves, which the
// caller must keep for a different reason and under a different key.
func snapshotPublished(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, baseline.SuccessMarker))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		// Not "not published": an unreadable marker is a real IO answer, and
		// answering false would send a finished snapshot down the heuristic
		// below, which reports it as possibly-partial under the key a cleanup
		// script deletes. Same treatment as snapshotDirsWithSuccess, which
		// refuses the same swallow for the same reason.
		slog.Warn("baseline refresh: could not read the completeness marker, so the snapshot is kept rather than "+
			"judged", "dir", dir, "error", err)
		return true
	}
	return err == nil
}

// dirExists reports whether path is an existing directory.
func dirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

// foldRunCounts writes a finished fold's counts onto its history record —
// applyFoldStatus's sibling for the DURABLE copy, and split out for the same
// reason stated on it below: both callers (runRefresh, runRestore) sit behind
// a `go` and a live fold, so zeroing CarriedCopied in either record literal
// compiled and passed the whole suite while the run-history note quietly went
// back to rendering copied reuses as disk savings (#1578).
func foldRunCounts(rec console.BaselineRunRecord, tables, refused int, reuse reuseTally) console.BaselineRunRecord {
	rec.Tables, rec.Refused = tables, refused
	rec.Carried, rec.CarriedCopied = reuse.reused, reuse.copied
	rec.ChainFaults = reuse.chainFaults
	rec.StoredValueTables, rec.StoredValueTablesOmitted = console.StoredValueTablesOf(reuse.storedValues)
	return rec
}

// measuredEvents is how many row events a fold that started from prev applied,
// as far as the index marks can tell: the mark read before this fold against
// the one read before prev was published. That base is this daemon's memo of
// its fold of prev when the memo names prev, and then only on the same index
// and destination. When the memo names another snapshot, or there is none,
// it is the mark the run history recorded for prev: a full backup's, read
// before its dump (#1737; without it the update after every full backup went
// unmeasured, and a rate the model had fitted could never be corrected), or
// an update's from before a restart. The history does not record which index
// a mark came from, so that path trusts it the way the window probe's does
// (measureWindow), except when the memo shows the index was re-pointed since
// this daemon's last fold. Zero ("not measured") without a base, or when the
// mark went backwards (an index rebuilt). A full backup's mark over-counts by
// whatever the capture had not indexed when its dump started; see
// dumpIndexMark.
func (s *baselineSupervisor) measuredEvents(req refreshRequest, mark indexMark, known bool, prev time.Time) int64 {
	if !known || prev.IsZero() {
		return 0
	}
	s.mu.Lock()
	memo, seen := s.foldedMarks[req.ServerID]
	s.mu.Unlock()
	var base uint64
	switch {
	case seen && reconstruct.SnapshotDirName(memo.publishedAt) == reconstruct.SnapshotDirName(prev):
		if memo.indexDSN != req.IndexDSN || memo.destination != refreshDestination(req) {
			return 0
		}
		base = memo.mark.events
	case seen && memo.indexDSN != req.IndexDSN, s.history == nil:
		return 0
	default:
		recorded, ok := s.history.IndexMarkFor(req.ServerID, prev.UTC().Format(time.RFC3339))
		if !ok {
			return 0
		}
		base = recorded
	}
	if mark.events < base {
		return 0
	}
	return int64(mark.events - base)
}

// applyFoldStatus writes a finished fold's outcome onto the status the console
// polls. Shared by the refresh and the restore, which had byte-identical copies
// of it.
//
// Split out for the reason the rest of this file keeps splitting things out:
// both callers sit behind a `go` and a live fold, so nothing at the unit tier
// could reach them, and dropping the reused count from either copy compiled and
// passed the whole suite. It is also the deduplication: two copies of a
// five-count assignment is exactly how one of them silently loses a field.
func applyFoldStatus(st *console.BaselineStatus, tables, refused int, reuse reuseTally, err error) {
	st.FinishedAt = nowStamp()
	st.Tables = tables
	st.Refused = refused
	// Set on BOTH branches, like the flags below: the slot is reused, and a
	// list left from the run before would name tables this run never refused.
	st.RefusedTables, st.RefusedTablesOmitted = refusedTablesIn(err)
	st.Carried = reuse.reused
	st.CarriedCopied = reuse.copied
	st.ChainFaults = reuse.chainFaults
	st.StagedRewrites = reuse.stagedAdopted
	// On both branches too: a list left from the run before would name
	// tables this run did not find.
	st.StoredValueTables, st.StoredValueTablesOmitted = console.StoredValueTablesOf(reuse.storedValues)
	// Set on BOTH branches, never left from a previous run: this is what the
	// scheduled watcher reads to decide whether a full backup is still owed,
	// and a stale true there is a skipped backup.
	st.Published = foldPublished(err)
	st.TooManyChanges = errors.Is(err, reconstruct.ErrTouchedRowBudget)
	st.DiskRefused = foldDiskRefused(err)
	st.ForeignSource = errors.Is(err, errForeignSource)
	if err != nil {
		st.State = "failed"
		st.LastError = err.Error()
		return
	}
	st.State = "succeeded"
	st.LastError = ""
}

// executeRefresh folds the newest snapshot forward. Returns the table count and
// the number of tables that refused.
//
// RESOURCE POSTURE — read before changing. Every DuckDB budget here is left at
// its zero value on purpose, which resolves to the snapshot lane's budget
// (heavybudget.go: memory from the host's, threads from its cores so the
// fold's tables never add up to more than half of them, #2385/#2491) or,
// where the host's memory is unknown, duckdbutil.DefaultTuning (2 threads /
// 4 GB), and the container-safe archive fetcher. This is a long-lived
// daemon that is also streaming replication and serving a console; --ultrafast
// exists for offline commands that own the machine (#510), and letting a
// background refresh self-tune to ~80% of host RAM would starve the capture path
// it depends on. If this ever needs to go faster, it needs its own bounded knob,
// not the offline one.
//
// The zero value is NOT uniformly the safe choice on that struct, which is the
// trap this note used to leave open. It is safe for the DuckDB budgets and the
// archive fetcher, where zero resolves to the snapshot lane's budget on the
// fold's context (laneCtx, #2385), or the container-safe default. It is the
// OPPOSITE for Parallelism (zero means runtime.NumCPU()) and for
// WarnEventThreshold (zero means the volume warning never fires). Those two are
// therefore set explicitly in refreshFoldConfig; see the constants above it.
// Returns, in order: the instant of the snapshot the fold READ (zero on every
// error, and the anchor the overrun reading measures its window from), the
// table count, the number of tables that refused, the reuse and cost tally,
// and the error.
func (s *baselineSupervisor) executeRefresh(req refreshRequest, at time.Time) (prev time.Time, tables, refused int, reuse reuseTally, gap newTablesCheck, err error) {
	// Listed where the fold READS (refreshFoldConfig's BaselineSrc), not where
	// it writes. On an S3-backed server those differ, and listing the local
	// directory here would refuse with "no baseline snapshot" on exactly the
	// server the scheduler just picked this producer for: its previous
	// snapshots live in the bucket, and the local directory holds only what
	// this daemon has folded since it started.
	src := baselineFoldSource(req)
	prev, tableList, err := newestSnapshotTables(s.ctx, src)
	if err != nil {
		// Zero prev on every error path, here and at the fold below, even
		// where a real instant was read. Zero is this return's word for "no
		// window", and a caller handed an error alongside a usable-looking
		// instant has to decide which of the two conventions holds. Today the
		// only caller returns before it would ask; that is not a reason to
		// make it answerable later.
		return time.Time{}, 0, 0, reuseTally{}, newTablesCheck{}, fmt.Errorf("list the snapshot to refresh: %w", err)
	}
	if len(tableList) == 0 {
		return time.Time{}, 0, 0, reuseTally{}, newTablesCheck{}, fmt.Errorf("no baseline snapshot to refresh under %s", src)
	}
	// Another writer's snapshot is never folded (#1684, foldSourceRefusal).
	if err := foldSourceRefusal(req.IndexDSN, src, prev); err != nil {
		return time.Time{}, 0, 0, reuseTally{}, newTablesCheck{}, err
	}
	// Before the fold, against the very list the fold is handed: a table
	// missing from it is a table this snapshot will not hold (#1993).
	gap = s.checkNewTables(req, tableList)
	// And the columns the source has now for each of them (#3112): a table
	// that changed with no write after it refuses in the fold.
	req.pgSourceShapes = gap.pgShapes
	req.TableDeltas = s.tableDeltas
	req.RereadStoredValues = s.rereadStoredValues
	req.KeepDeletedRows = s.prepareKeptRows(req)
	tables, refused, reuse, err = s.foldSnapshot(req, at, tableList)
	if foldPublished(err) {
		s.sendKeptRows(req)
		s.startKeptFill(req, tableList)
	}
	if err != nil {
		// The fold's own refusals (a capture gap, a schema change, the touched
		// row budget) are the COMMON error here, and they arrive with a real
		// listed instant in hand. Zeroed like the two listing errors above, so
		// the convention holds on every path and not on most of them: an
		// instant beside an error is a value a caller has to have a rule for,
		// and the rule is cheaper than the rule.
		prev = time.Time{}
	}
	return prev, tables, refused, reuse, gap, err
}

// The bounded knobs EVERY in-daemon fold shares: the periodic refresh, the
// point-in-time restore, and the SQL export build. All three fold inside the
// process that is also capturing, so they get one posture rather than three
// opinions. Both are spelled out rather than left at zero because, unlike
// every other budget on FullTableConfig, their zero values mean the opposite
// of conservative.
const (
	// daemonFoldWarnEventThreshold is the same RAW value every CLI path ships
	// (internal/cli/reconstruct.go, cliapp/baseline_refresh.go, the hardcoded
	// one in internal/cli/drill.go, and the config init template in
	// cliapp/config.go). Zero DISABLES the warning outright: shouldWarnEvents is
	// `threshold > 0 && n > threshold`. Silence is backwards here, because the
	// operator who typed a command is watching its output and this job has
	// nobody reading it.
	//
	// Do NOT read "same raw value" as "warns at the same point per table". The
	// threshold reported is scaledEventThreshold(raw, effectiveParallelism),
	// so the per-table trigger here is 5M/2 = 2.5M against an attended run's
	// 5M/NumCPU. What the shared raw value actually equalizes is the TOTAL
	// concurrent event volume at which either warns, which is the quantity #842
	// scaling exists to hold steady and the one that tracks RAM. Note also that
	// effectiveParallelism clamps to len(Tables): a SINGLE-table refresh divides
	// by 1, so the full 5M applies there whatever this constant's sibling says.
	//
	// The bound below is what protects the process; this threshold is only what
	// tells someone it happened.
	daemonFoldWarnEventThreshold = 5_000_000

	// daemonFoldParallelism bounds how many tables fold concurrently. Zero means
	// runtime.NumCPU(), and peak resident memory is the SUM of the
	// concurrently-folding tables' change maps (the reason scaledEventThreshold
	// divides by parallelism at all, #842), each holding one entry per distinct
	// touched primary key (#1107). Inheriting the core count therefore ties this
	// daemon's peak memory to the size of the host it happens to run on, inside
	// the process that is also capturing. Two lets a slow table overlap with the
	// next one without letting the peak track the hardware; lower it before
	// raising it.
	//
	// It is not only a memory knob: fulltable.go sizes the index connection
	// pool as SetMaxOpenConns(2 * Parallelism), so moving this also moves the
	// fold's share of the index server's connections (4 here, against 2*NumCPU
	// before). Anyone tuning it is tuning both.
	daemonFoldParallelism = 2

	// daemonFoldMaxTouchedRows caps the distinct changed rows one daemon fold
	// may hold in memory, per run, divided by daemonFoldParallelism (#1107):
	// 1,000,000 per table here. Measured on TPC-C, a five-minute window touched
	// at most 898,655 rows of one table (3.6 GB of resident memory at about
	// 4 KB a row) and folded fine, while a two-hour window after a capture
	// outage grew past a 16 GB host. Rows are a proxy for bytes: at the widest
	// measured row (about 19 KB) the same cap is about four times the memory.
	// Past it a fold writes that table's changes to disk and merges them in
	// passes (internal/reconstruct/changespill.go), so this bounds memory, not
	// the window; a fold over a backup refuses only at about 64 times its per-table
	// share (a table with no backup still refuses at the share).
	daemonFoldMaxTouchedRows = 2_000_000

	// daemonFoldMaxChangeBytes is the same cap by estimated heap (#2207),
	// divided the same way: 1 GiB per table. Rows alone let a table of
	// 2.2 KB rows hold 2.2 GB live at the row cap, about twice that with the
	// collector's headroom, and two tables fold at once; this daemon shares
	// its host with capture. Past it a table's changes go to disk and its
	// merge runs in passes of about this size. It never refuses.
	daemonFoldMaxChangeBytes = 2 << 30

	// daemonFoldRemediation replaces the volume warning's default advice, which
	// names --at, --parallelism and --warn-event-threshold. bintrail-console
	// registers none of the three: its only persistent flags are --log-level and
	// --log-format, and these folds' budgets are the constants above. Telling an
	// operator to lower a flag their binary does not have is worse than saying
	// nothing, so this names what they CAN actually reach.
	daemonFoldRemediation = "shorten the window this fold covers: for the scheduled refresh, " +
		"lower --baseline-refresh-interval so each fold starts from a fresher snapshot; " +
		"for a restore or a SQL export, pick a moment closer to an existing snapshot"
)

// refreshFoldConfig is the configuration one refresh cycle folds with.
//
// Split out of foldSnapshot so the settings it carries are checkable without
// standing up an index and a baseline: this is the last hop of the chain that
// starts at a console toggle, and it was the only one nothing could observe.
func refreshFoldConfig(req refreshRequest, at time.Time, tableList []string) reconstruct.FullTableConfig {
	return reconstruct.FullTableConfig{
		IndexDSN: req.IndexDSN,
		// Read from the bucket when there is one, write to the filesystem
		// always. On an S3-backed server the previous snapshot may exist ONLY
		// in the bucket, so folding from the local directory would find nothing
		// to fold from; BaselineSrc takes an s3:// URL and FindBaseline
		// dispatches on the prefix. The one exception is resolved per run by
		// resolveFoldSource: a local copy that IS the bucket's newest snapshot
		// is read locally so unchanged tables can be hard-linked (#1626).
		// OutputDir cannot follow it: the Parquet writer needs a real
		// directory, and the upload below is what moves the finished snapshot
		// to the destination.
		BaselineSrc:             baselineFoldSource(req),
		Tables:                  tableList,
		At:                      at,
		OutputDir:               req.BaselineDir,
		OutputFormat:            reconstruct.OutputFormatParquet,
		CarryForwardUnchanged:   req.CarryForwardUnchanged,
		TableDeltas:             req.TableDeltas,
		KeepDeletedRows:         req.KeepDeletedRows,
		ChainStartFloor:         req.ChainStartFloor,
		MaxChainUpserts:         req.MaxChainUpserts,
		MaxResolvedChainUpserts: req.MaxResolvedChainUpserts,
		ChainResolved:           req.ChainResolved,
		StagedRoot:              stagedRootFor(req),
		RewriteMaxLag:           req.RewriteMaxLag,
		CompactDir:              compactDirFor(req.BaselineDir),
		Parallelism:             daemonFoldParallelism,
		WarnEventThreshold:      daemonFoldWarnEventThreshold,
		MaxTouchedRows:          daemonFoldMaxTouchedRows,
		MaxChangeBytes:          daemonFoldMaxChangeBytes,
		RemediationHint:         daemonFoldRemediation,
		SpaceCheck:              newDiskSpaceCheck(),
		BaselineOverride:        req.baselineOverride,
		RereadStoredValues:      req.RereadStoredValues,
		// AllowGaps stays FALSE. An unattended job must never publish a
		// knowingly-incomplete baseline: accepting a permanent capture loss is a
		// decision with consequences for every future reconstruct, and nobody is
		// watching this one to make it.
	}
}

// reuseTally counts one fold's carried tables, split by whether the bytes
// were actually shared (#1578). reused is every table published by reuse
// (the fold and the source read were saved either way); copied is the subset
// written as a full copy because the file could not be hard linked — no disk
// was saved for those, and a surface that renders "reused" as a disk saving
// must subtract them or it confirms a saving the daemon log denies.
type reuseTally struct {
	// storedValues is, per table whose copy may hold a value of an added
	// column as the index stores it (#3836), its name and what was found.
	storedValues [][2]string

	reused int
	copied int
	// chainFaults counts the tables written row by row because the delta
	// beside their file held keys wrongly or could not be checked.
	chainFaults int
	// The four below are the fold's measured cost, carried on the same value
	// because it already travels from the per-table reports to the call site
	// that reports the run, and they are what the overrun warning names
	// instead of guessing (#1693). The three below the count are zero when no
	// report carried a duration, which is what the equality checks in the
	// reuse tests rely on; events is summed unconditionally, so a report
	// carrying events and no duration does leave a non-zero tally.
	events      int64         // events applied across every folded table
	slowest     string        // schema.table that took longest
	slowestTook time.Duration // how long that one table took
	// slowestCarried says the slowest table was carried forward, so its time
	// went to reading the events that showed it had none (#1689: the scan runs
	// before the carry decision), to copying the previous file, or to both.
	// Not "to nothing": carrying forward hard-links where it can and COPIES
	// byte for byte when the previous snapshot is on another device, which is
	// what the copied count beside it exists to distinguish. Either way the
	// table was not REBUILT, which is the part the advice about a table's
	// cost gets wrong if nobody says so.
	slowestCarried bool
	// pg: a table of a PostgreSQL source was published (TableReport.PG).
	pg bool
	// stagedAdopted counts the tables whose base was a rewrite staged outside
	// the refresh (#3681, TableReport.DeltaStagedAdopted).
	stagedAdopted int
}

// countReuse tallies the tables a fold published by reusing the previous
// snapshot's file, and, on the same pass, what the fold cost: the events it
// applied, and the slowest table with its duration and whether it was carried
// forward. The cost half is tallied here because this is the last place the
// per-table reports exist as reports; past it they are counts, and the overrun
// warning would have nothing measured to name (#1693).
//
// A separate function for the same reason refreshFoldConfig is one: this is the
// last hop of the reuse feature and the only evidence it produced anything, and
// inside foldSnapshot nothing could reach it without standing up an index and a
// baseline. Returning len(reports) here, or 0, compiles and passes every test
// that does not call this directly.
func countReuse(reports []*reconstruct.TableReport) (tally reuseTally) {
	for _, rep := range reports {
		if rep == nil {
			continue
		}
		tally.pg = tally.pg || rep.PG
		if rep.StoredValues != "" {
			tally.storedValues = append(tally.storedValues, [2]string{rep.Schema + "." + rep.Table, rep.StoredValues})
		}
		if rep.PGChainFault != "" {
			tally.chainFaults++
		}
		if rep.DeltaStagedAdopted != "" {
			tally.stagedAdopted++
		}
		if rep.CarriedForward {
			tally.reused++
			if !rep.CarriedByLink {
				tally.copied++
			}
		}
		tally.events += rep.EventsApplied
		if rep.Duration > tally.slowestTook {
			tally.slowestTook = rep.Duration
			tally.slowest = rep.Schema + "." + rep.Table
			tally.slowestCarried = rep.CarriedForward
		}
	}
	return tally
}

// foldSnapshot is the fold both the periodic refresh and the point-in-time
// restore share: reconstruct every table at `at` and publish the result as a
// new snapshot in the server's own baseline store, all-or-nothing.
//
// carried counts the tables published by reusing the previous snapshot's file.
// It is read out of the per-table reports rather than inferred from the
// setting, because asking for reuse is not getting it: a table with changes,
// with a capture gap, or on the S3 path is folded anyway.
func (s *baselineSupervisor) foldSnapshot(req refreshRequest, at time.Time, tableList []string) (tables, refused int, reuse reuseTally, err error) {
	// Only the fold takes the snapshot lane (#2385), not the cycle around
	// it: the reading of the source, the upload and the "nothing changed"
	// check never hold another server's work back. A restore folds here too.
	release, waited, err := s.takeSnapshotLane(req.ServerName, "snapshot fold")
	if req.laneWait != nil {
		*req.laneWait += waited
	}
	if err != nil {
		return 0, 0, reuseTally{}, err
	}
	reports, failures, runErr := func() ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
		defer release() // deferred: a panic in the fold must not keep the lane
		return foldTables(reconstruct.WithPGSourceShapes(laneCtx(s.ctx, laneSnapshot), req.pgSourceShapes), refreshFoldConfig(req, at, tableList))
	}()
	tables, refused, reuse, err = foldOutcome(tableList, reports, failures, runErr)
	// A stage this fold took and failed on is not staged again (#3681).
	s.noteFailedAdoptions(req, failures)
	s.noteAdoptions(req, reports, err == nil)
	// Which tables refused, and why, from the rule the command line prints
	// (#1653). Attached to the error, which is what reaches the status and
	// the run history.
	return tables, refused, reuse, withRefusedTables(err, reconstruct.RefreshOutcomes(tableList, reports, failures), req.IndexDSN)
}

// foldTables is reconstruct.ReconstructTablesDetailed behind a seam, shared by
// the refresh, the restore and the sql export — the three jobs whose work IS
// the fold.
//
// It exists because that call is otherwise the one thing in these job
// goroutines a unit test cannot reach: it needs a live index and a real
// baseline, and consoleapp has no fixture that stands those up (foldOutcome's
// doc states the same residual from the other side). Without the seam nothing
// below the `go` in each Trigger is drivable, which is exactly the gap #1472
// was: the panic guard on these goroutines would have had no test that reaches
// past the dispatch.
//
// Written by tests only, like checkMydumperPrivileges. Production never
// reassigns it, so the job goroutines only ever read it. A test that replaces
// it must not restore it until the job it started has reached a terminal
// state: the jobs run in their own goroutines, and restoring while one is
// still folding is a data race on this variable.
var foldTables = reconstruct.ReconstructTablesDetailed

// uploadAndInvalidate is baseline.Upload followed by dropping the cached
// directory listing of the source the snapshot went to (#1847): the console
// reads the bucket through reconstruct's inventory, which otherwise learns
// of a new directory within its TTL, and the snapshot this daemon just
// wrote must be on the Snapshots page, in the coverage card and under the
// scheduler's next fold at once. Invalidated on failure too: a partial
// upload left a directory with its _INCOMPLETE marker, and the listing
// should see that as well.
// Every upload the console makes goes through uploadSnapshot (the MySQL
// dump, the PostgreSQL dump, the sweep of unuploaded snapshots and the
// refresh loop), so this is the one place the invalidation lives.
func uploadAndInvalidate(ctx context.Context, outputDir, s3URL, region string, retry bool) (int, error) {
	n, err := baselineUpload(ctx, outputDir, s3URL, region, retry)
	return afterUpload(s3URL, n, err)
}

// afterUpload is what every upload does once it returns: the inventory
// invalidation, and the pointer-only failure read as a success.
func afterUpload(s3URL string, n int, err error) (int, error) {
	invalidateS3Inventory(s3URL)
	// A snapshot may have just landed in a bucket some server's SQL mirror
	// follows (#2302): look now, not at the next interval.
	kickCopyMirror()
	if warn, _ := baseline.SplitPointerError(err); warn != nil {
		// The snapshot is in S3, complete, and discoverable: only the root's
		// newest-snapshot pointer (#2052) is behind. Reporting the upload as
		// failed would send the callers down their "not uploaded" paths (keep
		// it local, sweep it again) for a backup that is there. Said at ERROR
		// so it is not lost: views that follow the pointer read the previous
		// snapshot until the next publish moves it.
		slog.Error("snapshot uploaded, but the newest-snapshot pointer was not updated; "+
			"views files that follow the newest snapshot keep reading the previous one until the next upload",
			"destination", s3URL, "error", err)
		return n, nil
	}
	return n, err
}

// baselineUpload and invalidateS3Inventory are the two halves of
// uploadAndInvalidate, indirected so a test can drive it without a bucket.
var (
	baselineUpload        = baseline.Upload
	invalidateS3Inventory = reconstruct.InvalidateS3Inventory
)

// newestSnapshotTables and uploadSnapshot are indirected for the same reason
// foldTables is, and carry the same rule about when a test may restore them:
// since #1539 both address the server's S3 destination on an S3-backed server,
// and a unit test that reached a bucket would be neither hermetic nor
// offline-safe.
var (
	newestSnapshotTables = reconstruct.NewestSnapshot
	uploadSnapshot       = uploadAndInvalidate
	// listBaselines feeds resolveFoldSource; it addresses the bucket on an
	// S3-backed server, same rule as the two above.
	listBaselines = reconstruct.ListBaselines
	// listLocalUnreadable: the folders a local listing skipped, for
	// resolveFoldSource.
	listLocalUnreadable = func(ctx context.Context, dir string) ([]reconstruct.UnreadableSnapshot, error) {
		_, unreadable, err := reconstruct.ListBaselinesUnreadable(ctx, dir)
		return unreadable, err
	}
)

// foldOutcome is everything foldSnapshot decides once the fold has run, split
// out because the fold itself needs a live index and a real baseline and this
// does not.
//
// Left inline, zeroing the carried count compiled and passed the entire suite:
// the only path that reads it runs against real MySQL, so the number the
// console reports had no unit-tier guard at all. That is the same shape as
// refreshFoldConfig one function up.
//
// carried is reported even when runErr is set, and that is deliberate rather
// than an oversight. Publication is all-or-nothing, so a failed run published
// nothing at all; the count still describes the work the fold did, and the UI
// renders it only under a succeeded state. ReconstructTablesDetailed routes a
// failed table into failures and never into reports, so this can never count a
// table that did not actually reuse its file.
//
// Residual, stated rather than papered over: the one-line delegation in
// foldSnapshot is still only reachable with a live index and a real baseline,
// and consoleapp has no fixture that stands those up. A mutation that bypasses
// this function survives the unit tier. What the split buys is that the
// unguarded surface is now a single call rather than the whole decision, and
// the equivalent end-to-end behaviour is pinned at the integration tier by
// internal/reconstruct's TestReconstructParquet_doesNotCarryForwardUnlessAsked.
func foldOutcome(tableList []string, reports []*reconstruct.TableReport,
	failures []reconstruct.TableFailure, runErr error) (tables, refused int, reuse reuseTally, err error) {
	reuse = countReuse(reports)
	if runErr != nil {
		return len(tableList), len(failures), reuse, runErr
	}
	return len(tableList), 0, reuse, nil
}

// startBaselineRefreshLoop launches the opt-in periodic baseline refresh
// (#1171). intervalRaw empty = disabled, which is the default.
//
// Isolation matches the rotation and prune loops: it runs in its own goroutine,
// recovers from a panic, and logs failures without touching the stream or the
// supervisor. A baseline that stopped refreshing is a degradation; a daemon that
// stopped capturing is an outage, and the first must never cause the second.
func startBaselineRefreshLoop(ctx context.Context, reg *console.Registry, sup *baselineSupervisor,
	globalDSN, globalBaselineDir, intervalRaw string, carryDefault bool) error {
	if intervalRaw == "" {
		return nil
	}
	interval, err := cliutil.ParseInterval(intervalRaw)
	if err != nil {
		return fmt.Errorf("--baseline-refresh-interval: %w", err)
	}
	if interval <= 0 {
		return fmt.Errorf("--baseline-refresh-interval must be positive, got %q", intervalRaw)
	}
	if sup == nil {
		// Unreachable from watch.go, which builds the supervisor whenever this
		// interval is set. Kept so a future caller that forgets fails loudly
		// instead of running a console with a flag that is silently inert.
		return fmt.Errorf("internal: --baseline-refresh-interval was set without a snapshot supervisor")
	}
	targets, skipped, shared := baselineRefreshTargets(registryEntries(reg), globalDSN, globalBaselineDir)
	logSkippedRefreshTargets(skipped, shared)
	// Name the reuse setting AND where it came from, once, at the one moment
	// an operator is reading the log to see whether their configuration took.
	// Since #1681 the source is always the flag, and the line stays: the
	// alternative is work that keeps happening, or stops happening, for no
	// stated reason.
	carryOn, carrySource := carryForwardProvenance(reg, carryDefault)
	// key_index: whether a refresh resolves its changed keys against the key
	// index beside each table's file (BINTRAIL_KEY_INDEX, #2496). The switch
	// said its own line when the supervisor was built; the value is repeated
	// here so this loop's one configuration line is complete.
	slog.Info("baseline refresh loop enabled", "interval", interval, "servers", len(targets),
		"reuse_unchanged", carryOn, "reuse_set_by", carrySource, "key_index", reconstruct.KeyIndexEnabled())
	if len(targets) == 0 {
		// WARN, not a refusal — and the distinction is load-bearing. Every tick
		// recomputes the target set, so "nothing to refresh" is a state a daemon
		// legitimately starts in and grows out of: a source-less `watch` lists no
		// servers at all until they are added FROM THE CONSOLE, and per-server
		// baseline directories live in the registry, not on the command line.
		// Refusing here would mean a compose file carrying the interval could not
		// boot a fresh install — the operator would have to add a server through a
		// console that is not running. The visibility this warning gives is what
		// the refusal was actually for.
		slog.Warn("baseline refresh: no server is refreshable yet, so nothing will run until one has BOTH an " +
			"index DSN and a LOCAL baseline directory (a refresh writes Parquet to a filesystem, so it needs one " +
			"to fold into; its previous snapshot may be in the bucket). Servers added later are " +
			"picked up automatically.")
	}
	// RETENTION INTERPLAY (#616), stated at startup on purpose. A refreshed
	// snapshot is written locally and is NOT uploaded, and baseline.PruneLocal
	// only reclaims a snapshot whose _SUCCESS marker it can confirm in S3 — so
	// nothing THIS loop publishes is prunable, with or without an S3 destination
	// configured.
	//
	// Scoped to this loop, and since #1539 that scope is load-bearing: a
	// PER-SERVER schedule on a server with an S3 destination uploads what it
	// folds, so those snapshots ARE prunable (baselinePruneTargets already
	// covers any entry with both a directory and a bucket). This flag names no
	// destination, which is exactly why its own output stays local. Unattended that is one full-table snapshot per interval,
	// forever. An operator who discovers this from a full disk discovers it far
	// too late, and the loop has no business quietly deciding to upload on their
	// behalf.
	slog.Warn("baseline refresh: snapshots from this interval are written locally and never uploaded, so retention "+
		"cannot reclaim them (a prune needs a confirmed S3 copy of the snapshot). Upload and prune on your own "+
		"schedule, or size the disk for one full-table snapshot per server per interval, at the rate below.",
		diskArgs(interval, targets)...)
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				refreshTick(ctx, reg, sup, globalDSN, globalBaselineDir, interval, carryDefault)
			}
		}
	}()
	return nil
}

// refreshRun is what ONE published refresh measured, gathered on one value so
// the grading and the line that reports it read the same numbers.
type refreshRun struct {
	interval time.Duration // what the schedule asked for; zero when the run had no schedule
	took     time.Duration // the whole run, fold and upload, which is what the next run waits on
	upload   time.Duration // the slice of took spent uploading; exactly zero when no upload ran
	window   time.Duration // foldWindow: how much time this run folded forward; zero means unknown
	cost     reuseTally    // the per-table numbers the fold returned
	// reuseEnabled says this server asked for unchanged tables to be carried
	// forward, which is what makes cost.reused worth printing even at zero.
	// A run that carried 18 tables and then carries 0 costs far more for a
	// reason that has nothing to do with the window, and the two lines put
	// side by side are the only place that is visible at Warn: the listing
	// failure that sent the fold to the bucket, where carrying forward is
	// refused outright, is reported at Debug.
	reuseEnabled bool
}

// refreshPace is the previous PUBLISHED refresh's two numbers for one server.
// It is the second sample gradeRefresh needs, and nothing else reads it.
//
// In memory on the supervisor, and deliberately: a daemon restart resets it,
// and the first refresh after a restart then reports a single overrun as
// exactly that instead of as a runaway. The evidence for a runaway is two
// runs, a restarted daemon has seen one, and saying so is the honest reading.
// A refusal clears it for a different reason, spelled out in runRefresh.
type refreshPace struct {
	window time.Duration
	took   time.Duration
	// fold is took minus the upload. It does NOT decide the reading, which
	// runs on took: the next run waits for the upload too, so an upload that
	// grows makes the backup fall behind exactly as a fold that grows does,
	// and a reading that dropped the upload would stay silent through a
	// server whose destination is what is running away. fold is here so the
	// line can say which of the two grew more, which is a different question
	// from whether anything grew. Note that even the fold is not the
	// destination-free half: on an S3-backed server it DOWNLOADS the previous
	// snapshot's Parquet (materializeBaselineLocal), so a bucket that got
	// slower moves both numbers and the attribution only says which moved
	// more.
	fold time.Duration
}

// refreshSample is what a published run leaves for the next one to compare
// against: nothing at all unless the window was measured, so a run whose
// window could not be read never becomes half of a two-run claim.
func refreshSample(run refreshRun) refreshPace {
	if run.window <= 0 {
		return refreshPace{}
	}
	return refreshPace{window: run.window, took: run.took, fold: run.took - run.upload}
}

// The readings one published refresh can support. Only refreshOnTime is quiet.
type refreshVerdict int

const (
	refreshOnTime        refreshVerdict = iota // inside the interval it was given, or given none
	refreshCadence                             // over the interval, inside the window it folded
	refreshOverWindow                          // over the window it folded, without two runs saying the cost rises with it
	refreshFallingBehind                       // over the window it folded, and costing more than the run before it did over less
	refreshWindowUnknown                       // the window could not be measured, so no reading is available
)

// gradeRefresh decides which reading one published refresh supports, from the
// numbers it measured and the numbers the previous published run left behind.
//
// The tempting rule is a single comparison: it took longer than the window of
// changes it folded, therefore it is falling behind. That does not follow, and
// the case it gets wrong is the ordinary one. A refresh rewrites every table
// that changed in full, however little of it changed, and with carry-forward
// off (the flag default in watch.go) the unchanged ones too. Either way the
// run has a FLOOR that does not move with the window. Take a five minute
// interval and a floor of eight minutes: the first run folds a five minute
// window in eight, which is past its window; the next folds the ten minutes
// that accumulated meanwhile, in the same eight, which is inside it. Nothing
// is falling behind. A one-comparison rule would call the first run a runaway
// and the second one healthy, minutes apart, and the runaway is the false one.
//
// Two runs are necessary and still not enough, because CONVERGENCE also grows
// both numbers. Climbing toward that eight minute floor from a five minute
// window, every step has a larger window than the one before AND a longer
// duration, right up to the step that lands inside its window and stops. A
// rule that asks only "did both grow" prints a runaway on the way up and a
// clean bill at the top, which is the same pair of contradictory lines in a
// slower costume.
//
// What tells them apart is the SLOPE, not the direction. Write the run as a
// map from the window it folds to what that costs. The next window is about
// this run's duration (the next refresh cannot start before this one ends), so
// the daemon is iterating that map, and the iteration settles exactly where
// the map's slope is under one. Measured between two runs the slope is the
// change in cost over the change in window, so it exceeds one when the cost
// grew by MORE than the window did. That is the condition below, and on the
// series behind #1693 it holds (94 seconds of cost for 65 seconds of window)
// while on the convergence above it does not (90 seconds of cost for five
// minutes of window).
//
// The slope runs on took, the whole run, because that is what the next window
// is made of. Splitting the upload out of the READING would be a mistake in
// the expensive direction: on a server that uploads, more window means more
// tables changed means more files sent, so the upload is part of the same
// function of the window, and a reading blind to it understates the slope by
// the destination's whole share and can stay silent while a server runs away.
// Where the fold and the upload matter is AFTERWARDS, in saying which of the
// two grew more, and reportRefreshDuration puts that on the line as a measured
// number rather than assuming it was the fold.
//
// One run past its own window is still worth saying, because the next window
// is already larger than this one's. It gets a reading of its own rather than
// being folded into either of the other two.
func gradeRefresh(run refreshRun, prev refreshPace) refreshVerdict {
	if run.interval <= 0 || run.took <= run.interval {
		return refreshOnTime
	}
	if run.window <= 0 {
		return refreshWindowUnknown
	}
	if run.took <= run.window {
		// Equality belongs here: the next window is then the same size as this
		// one, so the lag holds where it is. Calling that a runaway would be
		// wrong in the direction that costs an operator the most.
		return refreshCadence
	}
	// prev.window > 0 is NOT what rejects a zero pace: no previous run, a
	// restart or a refusal since all leave refreshPace{}, and 0 > 0 already
	// fails on the next conjunct. It is decisive for exactly one shape, a
	// sample carrying a duration and no window, which refreshSample cannot
	// produce today. It stays as the belt: refreshSample is one edit away from
	// storing a took whose window was never measured, and the reading that
	// would then confirm itself is the strongest one this function has.
	//
	// run.window > prev.window is likewise not about the normal path, where it
	// follows from the two runs being contiguous. It is what refuses to read
	// an anchor that MOVED (a full backup, a restore, a CLI baseline between
	// the two runs) as growth, and against a window that shrank the slope
	// below would be a division by a negative number wearing a subtraction's
	// clothes.
	// No separate "and it took longer than the run before it": with the window
	// having grown, a slope above one already forces it. A conjunct that
	// cannot see red is a guard in name only.
	if prev.window > 0 && prev.took > prev.window && run.window > prev.window &&
		run.took-prev.took > run.window-prev.window {
		return refreshFallingBehind
	}
	return refreshOverWindow
}

// reportRefreshDuration states how long ONE server's refresh took, and says so
// when it took longer than the interval that was asked for.
//
// This is per refresh rather than per tick, and that is the whole correction:
// a tick only DISPATCHES. TriggerRefresh ends in `go s.runRefresh(...)` and
// returns, so anything timed around the dispatch loop measures goroutine
// launch, is always microseconds, and can never exceed any interval
// ParseInterval accepts. An overrun warning built on that span is unreachable
// code, and the reassuring line beside it is false.
//
// Fires once per PUBLISHED refresh. Not per completed one: a run that refused
// costs about what a success costs, because the fan-out runs every table to
// completion before it reports the refusal, so reporting an overrun for it
// would put a scheduling remedy above the capture gap that actually stopped
// it. And not per tick: a tick only dispatches.
//
// The wording this replaced said one thing for every overrun: that the cost
// was the full-table rewrite, and that raising the interval would fix it.
// Measured on a sustained write load (#1693), both were wrong for the case
// that matters, and the line repeated itself ten times while the refreshes
// grew by a factor of 3.7. Each branch below now names what was measured and
// stops there. Which branch is taken is gradeRefresh's decision, not this
// function's.
func reportRefreshDuration(server string, run refreshRun, prev refreshPace) {
	verdict := gradeRefresh(run, prev)
	if verdict == refreshOnTime {
		slog.Debug("baseline refresh finished", "server", server, "took", run.took, "interval", run.interval)
		return
	}
	attrs := []any{"server", server, "took", run.took, "interval", run.interval}
	if run.window > 0 {
		attrs = append(attrs, "window", run.window)
	}
	// Omitted at zero rather than printed as 0s. Zero here means no upload ran
	// at all, which is every server whose backups stay on disk, and
	// "upload_took=0s" on those lines would read as a measured upload that
	// happened to be instant.
	if run.upload > 0 {
		attrs = append(attrs, "upload_took", run.upload)
	}
	if run.cost.slowest != "" {
		attrs = append(attrs, "slowest_table", run.cost.slowest, "slowest_took", run.cost.slowestTook)
		// A carried-forward table was not REBUILT, so its time went to the
		// event scan that decided it had none (#1689), to copying the previous
		// file on a cross-device destination, or to both. Either way the
		// advice about what a table costs to rebuild does not apply to it, and
		// saying which table it was costs one attribute.
		if run.cost.slowestCarried {
			attrs = append(attrs, "slowest_carried_forward", true)
		}
	}
	if run.cost.events > 0 {
		attrs = append(attrs, "events_applied", run.cost.events)
	}
	// Printed at zero, unlike everything above it, and only for a server that
	// asked for reuse: here zero is the measurement, not its absence.
	if run.reuseEnabled {
		attrs = append(attrs, "reused", run.cost.reused, "reused_copied", run.cost.copied)
	}
	switch verdict {
	case refreshFallingBehind:
		// Both samples on the line: this reading is a claim about a trend, and
		// a trend nobody can see the other end of is a claim to take on faith.
		//
		// And the trend is split into its two halves, MEASURED. The reading is
		// over the whole run, so the growth can sit in the fold or in the
		// upload, and the difference decides where an operator spends the
		// afternoon. Naming the slowest table without this would send someone
		// to a table whose own time never moved while the bucket was the
		// answer, which is the failure the split exists to prevent.
		foldGrew := run.took - run.upload - prev.fold
		uploadGrew := run.upload - (prev.took - prev.fold)
		where := "the fold"
		if uploadGrew > foldGrew {
			where = "the upload to this server's destination"
		}
		attrs = append(attrs, "previous_window", prev.window, "previous_took", prev.took,
			"fold_grew_by", foldGrew, "upload_grew_by", uploadGrew, "growth_mostly_in", where)
		slog.Warn("baseline refresh: this server's refresh took longer than the configured interval, and it is "+
			"the second published run in a row to outlast the window of changes it folded. This one folded a "+
			"larger window than the run before it and took longer doing it, so the run is growing faster than "+
			"the window is, and this refresh left the snapshot further behind than the one before it did. A "+
			"longer interval does not change "+
			"that: the next refresh cannot start until this one ends, and it inherits everything that arrived "+
			"while it ran. Taking a full read does change it, because a full read reads the source instead "+
			"of folding, and the refreshes after it start from the moment that snapshot BEGAN, which means the "+
			"first of them still folds the time the snapshot itself took; the snapshot schedule does this on its "+
			"own once an update is measured to cost clearly more than a full read. Otherwise reduce what a run costs, "+
			"and start where growth_mostly_in on this line points: this reading is over the whole run, so a "+
			"destination that slowed down reaches it exactly as a fold that did, and fold_grew_by against "+
			"upload_grew_by is which of the two actually happened here.", attrs...)
	case refreshOverWindow:
		// The previous sample goes on the line whenever there IS one. This is
		// the reading a run gets when the strong test was actually RUN and
		// came out negative, not only when there was nothing to run it
		// against, and a line that mentions no comparison reads as the second
		// when it is usually the first.
		if prev.window > 0 {
			attrs = append(attrs, "previous_window", prev.window, "previous_took", prev.took)
		}
		slog.Warn("baseline refresh: this server's refresh took longer than the configured interval, and longer "+
			"than the window of changes it folded, so the next refresh starts with a larger window than this "+
			"one had. On its own that is not falling behind. A refresh rewrites every table that changed in "+
			"full, however little of it changed, which puts a floor under the run that does not move with the "+
			"window, and a run standing on that floor absorbs the larger window at about the same duration. "+
			"Falling behind is the run growing by MORE than its window does, across two published runs, and "+
			"that is not what this pair of runs shows. Settling can take several published lines.", attrs...)
	case refreshCadence:
		slog.Warn("baseline refresh: this server's refresh took longer than the configured interval, so scheduled "+
			"ticks are skipped while it runs, but it finished inside the window of changes it folded, so the "+
			"next window is no larger than this one and the lag is not growing. Raise the interval to at least "+
			"the time the refresh takes to stop the skipped ticks, or reduce what a run costs: where this "+
			"line names a slowest table, or an upload, those are the parts that were measured.", attrs...)
	default:
		slog.Warn("baseline refresh: this server's refresh took longer than the configured interval, so it "+
			"cannot run as often as requested. Whether it still keeps up with the source could not be told for "+
			"this run: the snapshot it folded from is stamped at or after this run's own instant, which is "+
			"what a clock that moved or a snapshot directory carrying a future timestamp looks like from "+
			"here.", attrs...)
	}
}

// diskArgs builds the disk warning's attributes, omitting the projection when
// it is not meaningful rather than logging a misleading zero.
func diskArgs(interval time.Duration, targets []refreshRequest) []any {
	args := []any{"interval", interval}
	if n := snapshotsPer30Days(interval); n > 0 {
		args = append(args, "full_table_snapshots_per_server_per_30d", n)
	}
	return append(args, "dirs", refreshTargetDirs(targets))
}

// snapshotsPer30Days projects how many full-table snapshots the configured
// interval produces over a month, for the startup warning.
//
// The warning has said "one snapshot per interval, forever" since the interval
// floor was an hour, where the reader could do the arithmetic and the answer
// was 24 a day. Minutes make that a much worse number and a much easier one to
// skip over: "every 5m" and "8,640 a month per server, none of them
// reclaimable" are the same fact and land differently.
//
// Per SERVER, and the attribute name says so: a tick triggers one refresh for
// every eligible server, so a deployment monitoring several multiplies this.
// Named rather than multiplied because the target set is recomputed every
// tick, so a count fixed at startup would go stale.
//
// Thirty days rather than one, because the warning is about DISK and disk
// fills over weeks. A per-DAY projection also divides to zero for any interval
// longer than a day, so a --baseline-refresh-interval of 7d would have
// reported "0 per day", which reads as "none" and is the opposite of the
// truth.
//
// Returns 0 when the projection is not meaningful (a non-positive interval, or
// one longer than the horizon itself). The caller omits the figure entirely
// rather than print a zero, since the interval it logs alongside already tells
// that story. Reported as a count rather than bytes because a snapshot's size
// depends on the tables, which this loop does not know at startup.
func snapshotsPer30Days(interval time.Duration) int64 {
	if interval <= 0 {
		return 0
	}
	return int64(30 * 24 * time.Hour / interval)
}

// refreshTick is one tick: run a cycle, then report what it did.
//
// Extracted from the ticker's anonymous func on purpose. It is the only place
// the two counters are bound and forwarded, and inside the closure no test
// could reach it: swapping dispatched and skipped compiled and passed, because
// both are ints and every test drove runBaselineRefreshCycle and reportDispatch
// separately. That is the same shape this file already carries a correction
// for one function over, so it gets a seam rather than a comment.
func refreshTick(ctx context.Context, reg *console.Registry, sup *baselineSupervisor,
	globalDSN, globalBaselineDir string, interval time.Duration, carryDefault bool) {
	dispatched, skipped, carry := runBaselineRefreshCycle(ctx, reg, sup, globalDSN, globalBaselineDir, interval, carryDefault)
	// carry comes back from the cycle rather than being resolved again here: a
	// PUT landing between the two reads would make the logged value disagree
	// with what was actually dispatched, which is the one thing this log exists
	// to settle.
	reportDispatch(interval, dispatched, skipped, carry)
}

// refreshTargetsFor builds this cycle's requests with the effective settings
// already applied.
//
// The resolution lives next to the target construction rather than inside the
// cycle's loop body so that "what a request carries" is reachable without
// running a refresh: the loop body is otherwise only observable by letting a
// fold start.
func refreshTargetsFor(reg *console.Registry, globalDSN, globalBaselineDir string, carryDefault bool) []refreshRequest {
	return refreshTargetsWith(reg, globalDSN, globalBaselineDir, effectiveCarryForward(reg, carryDefault))
}

// refreshTargetsWith is the same thing with the setting ALREADY resolved, so
// one cycle resolves it once and logs exactly the value it dispatched with.
func refreshTargetsWith(reg *console.Registry, globalDSN, globalBaselineDir string, carry bool) []refreshRequest {
	reqs, skipped, shared := baselineRefreshTargets(registryEntries(reg), globalDSN, globalBaselineDir)
	logSkippedRefreshTargets(skipped, shared)
	for i := range reqs {
		reqs[i].CarryForwardUnchanged = carry
	}
	return reqs
}

// effectiveCarryForward resolves what this cycle should do, which since #1681
// is whatever the daemon flag says: the console-saved override is gone, and a
// `baseline_refresh:` block left in an old registry file is ignored (the
// registry warns about it once at load).
//
// The registry parameter is threaded through and unused, kept because both
// call sites pass the registry they are already iterating and a future
// per-server answer would be resolved here.
func effectiveCarryForward(reg *console.Registry, daemonDefault bool) bool {
	on, _ := carryForwardProvenance(reg, daemonDefault)
	return on
}

// carryForwardProvenance names where the value came from, for the one log
// line that reports it. Since #1681 there is only one source: the console's
// saved override is gone, so the flag (on by default) always decides.
func carryForwardProvenance(_ *console.Registry, daemonDefault bool) (on bool, source string) {
	return daemonDefault, "daemon flag or environment"
}

// runBaselineRefreshCycle triggers one refresh per eligible server.
//
// Deliberately NOT run once at startup, unlike the prune loop: a refresh is a
// full-table fold over every table, and doing that in the same seconds a daemon
// is establishing replication and opening its console would make every restart
// the most expensive moment in the process's life.
func runBaselineRefreshCycle(ctx context.Context, reg *console.Registry, sup *baselineSupervisor,
	globalDSN, globalBaselineDir string, interval time.Duration, carryDefault bool) (dispatched, skipped int, carry bool) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("baseline refresh cycle panicked; refreshes continue next tick", "panic", r)
		}
	}()
	carry = effectiveCarryForward(reg, carryDefault)
	if ctx.Err() != nil {
		return dispatched, skipped, carry
	}
	for _, req := range refreshTargetsWith(reg, globalDSN, globalBaselineDir, carry) {
		switch _, err := sup.TriggerRefresh(req, interval); {
		case err == nil:
			dispatched++
		case errors.Is(err, console.ErrBaselineRunning):
			// Expected: a refresh still folding, or a manual dump in flight.
			// Counted rather than only logged, because at a short interval this
			// stops being an edge case and becomes the steady state — it is the
			// evidence that the interval is shorter than a refresh takes, and
			// the caller needs the number to say so.
			//
			// The per-server line stays at Debug ALONGSIDE the count. Counting
			// alone traded "invisible but specific" for "visible but
			// anonymous": on a multi-server deployment `skipped=2` cannot be
			// acted on, because nothing else names which two, and the
			// "starting" line only fires for servers that were NOT skipped.
			skipped++
			slog.Debug("baseline refresh skipped this tick", "server", req.ServerName, "reason", err)
		default:
			// Nothing else is expected today. If that changes, it must not
			// become invisible: this used to swallow every error at Debug,
			// below the console binary's default level.
			slog.Warn("baseline refresh: could not start", "server", req.ServerName, "error", err)
		}
	}
	return dispatched, skipped, carry
}

// reportDispatch reports what a tick actually did, which is dispatch and
// nothing more.
//
// Quiet at Debug while every server started, because a healthy loop at a short
// interval would otherwise emit a line a minute forever. Visible as soon as
// anything was skipped, because a skip is the ONLY loop-level evidence that
// refreshes are not keeping up, and it was previously logged at Debug where the
// default level hides it. reportRefreshDuration carries the matching per-server
// detail when the slow refresh eventually lands.
func reportDispatch(interval time.Duration, dispatched, skipped int, carry bool) {
	if skipped == 0 {
		slog.Debug("baseline refresh: dispatched", "servers", dispatched, "interval", interval,
			"reuse_unchanged", carry)
		return
	}
	slog.Info("baseline refresh: a server was still busy with another baseline job, so this tick did not start "+
		"a refresh for it. That job is a refresh still folding, a manual dump, a restore or a SQL export: they "+
		"share one lock per server. If it is the previous refresh, the interval is shorter than a refresh "+
		"takes, and that refresh logs its own duration when it lands.",
		"dispatched", dispatched, "skipped", skipped, "interval", interval, "reuse_unchanged", carry)
}

// refreshTargetDirs lists the directories that will grow, for the retention
// warning. Naming globalBaselineDir instead would print "" whenever the
// refreshable servers came from the registry — a disk-growth warning that names
// no directory is the wrong half of the message.
func refreshTargetDirs(targets []refreshRequest) []string {
	seen := map[string]bool{}
	var out []string
	for _, t := range targets {
		if seen[t.BaselineDir] {
			continue
		}
		seen[t.BaselineDir] = true
		out = append(out, t.BaselineDir)
	}
	return out
}

func registryEntries(reg *console.Registry) []console.ServerEntry {
	if reg == nil {
		return nil
	}
	return reg.List()
}

// baselineRefreshTargets collects the servers a refresh can run for — an index
// DSN to fold from and a LOCAL baseline directory to fold into — plus the
// names of servers skipped for having only an S3 destination.
//
// PURE on purpose (#1579): it used to slog.Warn the S3-only skip itself, and
// the same computation also answered a page's live target count (removed with
// the disk-space card in #1681), where a warning per page load would have been
// log spam. The callers that dispatch work log the skip via
// logSkippedRefreshTargets, preserving the old visibility.
//
// A registry server whose location another server writes too is skipped as
// well, with its refusal (#1684): the fold would read the other's newest
// snapshot and publish into the same folder. The command-line server counts
// as a writer of its folder when it is a target here, and is never skipped
// for it: the folder is its own startup flag.
func baselineRefreshTargets(entries []console.ServerEntry, globalDSN, globalBaselineDir string) ([]refreshRequest, []string, []refreshSkip) {
	var out []refreshRequest
	var skippedS3Only []string
	var shared []refreshSkip
	cli := console.CommandLineWriter{Dir: globalBaselineDir, Writes: globalDSN != "" && globalBaselineDir != ""}
	seen := map[string]bool{}
	add := func(id, name, dsn, dir string) bool {
		if dsn == "" || dir == "" || seen[id] {
			return false
		}
		seen[id] = true
		out = append(out, refreshRequest{ServerID: id, ServerName: name, IndexDSN: dsn, BaselineDir: dir})
		return true
	}
	add(commandLineServerID, "boot", globalDSN, globalBaselineDir)
	for _, e := range entries {
		if e.DSN != "" && e.BaselineDir == "" && e.BaselineS3 != "" {
			skippedS3Only = append(skippedS3Only, e.Name)
			continue
		}
		if e.DSN != "" && e.BaselineDir != "" {
			if err := console.SharedLocationRefusal(entries, e, cli); err != nil {
				shared = append(shared, refreshSkip{name: e.Name, why: err.Error()})
				continue
			}
		}
		if add(e.ID, e.Name, e.DSN, e.BaselineDir) {
			withSource(&out[len(out)-1], e)
			out[len(out)-1].KeptS3 = strings.TrimSpace(e.BaselineS3)
			// Pruned to its count beside a destination, with a schedule of
			// its own (#2675): what this loop writes there is held, and the
			// schedule's next due upload sends the newest local snapshot.
			// Without a schedule nothing else would ever send a held one,
			// so the bucket would stop receiving copies; there the snapshot
			// stays unmarked and the cleanup sends it, as in 0.130.0. The
			// daemon's own --baseline-s3 is not known here; a folder sharing
			// that prefix is not pruned to its count, and its marked
			// snapshots go once a newer copy in S3 supersedes them.
			out[len(out)-1].HoldFromS3 = strings.TrimSpace(e.BaselineS3) != "" && e.LocalKeepNewest > 0 &&
				ownSchedule(e) && !console.LocalKeepBlocked(entries, e, globalBaselineDir)
		}
	}
	return out, skippedS3Only, shared
}

// ownSchedule reports whether e has a schedule of its own that parses: the
// one that sends a snapshot the daemon-wide loop held (HoldFromS3, #2675).
func ownSchedule(e console.ServerEntry) bool {
	if e.BackupSchedule == nil {
		return false
	}
	_, err := e.BackupSchedule.Parse()
	return err == nil
}

// refreshSkip is a server the refresh leaves alone, and why.
type refreshSkip struct{ name, why string }

// logSkippedRefreshTargets is the warning half baselineRefreshTargets no
// longer carries: a server with only an S3 baseline destination is skipped
// WITH a warning rather than silently — the refresh writes files, so an
// in-place S3 refresh is not something the loop can do, and an operator who
// configured S3-only baselines and set the interval would otherwise see
// nothing happen and no reason why.
func logSkippedRefreshTargets(skipped []string, shared []refreshSkip) {
	for _, s := range sayChangedSharedSkips(shared) {
		slog.Warn("snapshot refresh: server skipped, its snapshot location is shared", "server", s.name, "reason", s.why)
	}
	for _, name := range skipped {
		slog.Warn("baseline refresh: server has an S3-only baseline destination and will not be refreshed "+
			"(a refresh writes Parquet to a filesystem, so it needs a local directory to fold into)", "server", name)
	}
}

var (
	sharedSkipsMu sync.Mutex
	// sharedSkipsSaid is the reason last logged per skipped server, so the
	// skip is said when it starts or changes, not on every interval (#1684).
	sharedSkipsSaid = map[string]string{}
)

// sayChangedSharedSkips returns the skips whose reason differs from the one
// last said, and forgets the servers no longer skipped, so a skip that
// clears and comes back is said again.
func sayChangedSharedSkips(shared []refreshSkip) []refreshSkip {
	sharedSkipsMu.Lock()
	defer sharedSkipsMu.Unlock()
	now := make(map[string]string, len(shared))
	var out []refreshSkip
	for _, s := range shared {
		now[s.name] = s.why
		if sharedSkipsSaid[s.name] != s.why {
			out = append(out, s)
		}
	}
	sharedSkipsSaid = now
	return out
}

// resetSharedSkipsSaid forgets what was said; tests call it.
func resetSharedSkipsSaid() {
	sharedSkipsMu.Lock()
	sharedSkipsSaid = map[string]string{}
	sharedSkipsMu.Unlock()
}

// integrityCounts is a reading of baselineintegrity.Stats.
type integrityCounts struct{ reads, skips, bytes uint64 }

func snapshotIntegrityCounts() integrityCounts {
	r, s, b := baselineintegrity.Stats()
	return integrityCounts{reads: r, skips: s, bytes: b}
}

// reportIntegrityChecks says, once per refresh cycle at Info, how many base
// files the cycle's integrity checks read whole (and their MB) and how many
// they skipped as verified earlier by this process (#2517). The per-file
// skip is a Debug line, since a line per table per refresh would be spam;
// this is the line that makes the saving, and the absence of a read,
// visible at the default level. The counters are process-wide, so two
// servers refreshing at once each count the other's checks in their cycle.
func reportIntegrityChecks(server string, before integrityCounts) {
	now := snapshotIntegrityCounts()
	mb := fmt.Sprintf("%.1f", float64(now.bytes-before.bytes)/(1<<20))
	slog.Info("baseline refresh: integrity checks this cycle", "server", server,
		"read_files", now.reads-before.reads, "read_mb", mb, "skipped_files", now.skips-before.skips)
}
