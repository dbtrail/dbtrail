package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// The rewrite job (#3681, step 4). With table deltas on, a refresh writes a
// table again in full when its chain passes a size line, and every other
// table of the server waits for that refresh. This job does the same rewrite
// between refreshes, once the chain passes reconstruct.RewriteTriggerFraction
// of that line (reconstruct.PlanRewrite says whether it is due, by the rule
// the refresh uses), and stages the result under baseline.RewriteDirName. The
// refresh after takes it as the table's base (FullTableConfig.StagedRoot) and
// reads only the window since the stage's pair from the index.
//
// On by default; --baseline-rewrite-job=false turns it off. Like the resolved pairs, it
// takes no job slot: it reads a finished snapshot and writes only under its
// own root, so a refresh, a full read or a restore never waits for it. It
// stands aside for a compaction or a resolve pass of the same folder, which
// merge nearly the same files; it runs in the check lane, taken only if free
// (heavyGate.tryAcquire): a refresh's fold still starts while it runs, a
// check table waits for it, and a job that cannot get the lane does not start,
// so the table is rewritten in the refresh as before. It holds a read of the
// folder (baseline.BeginRead) for its whole run, so the cleanup keeps the
// snapshot it reads. One run per folder, one table at a time.

// rewriteRetryEvery is how long a table whose stage failed waits before it is
// tried again the first time: a stage reads and writes the whole table, and a
// cause such as a full disk does not go away between two refreshes. Each
// failure in a row of the same chain doubles the wait, up to
// rewriteRetryCap. Vars for the tests.
var (
	rewriteRetryEvery = time.Hour
	rewriteRetryCap   = 24 * time.Hour
)

// rewriteBlockedWarnAfter is how many refresh cycles in a row a server's job
// may be kept from running (the check lane busy, or a compaction or resolve
// of the folder) before it says so once at Warn.
const rewriteBlockedWarnAfter = 6

// rewriteHold is what the job keeps about one table's chain: failures in a
// row and the instant it may try again; for a stage that cannot be right at
// this pair (an integrity finding, or a stage the refresh took and failed
// on), the pair it must not stage again; and the stage it made last that no
// refresh has taken yet (pending at pendingSeq). A hold belongs to its chain:
// a new chain starts clean. The failure count outlives a stage that was
// made: only a refresh that took the table's stage and published it ends it
// (noteAdoptions), so a stage that is made and then fails every refresh
// waits longer each time.
type rewriteHold struct {
	chainStart time.Time
	failures   int
	until      time.Time
	blocked    bool
	seq        int
	pending    bool
	pendingSeq int
}

// rewriteBackoff is the wait after the n-th failure in a row (n >= 1).
func rewriteBackoff(n int) time.Duration {
	d := rewriteRetryEvery
	for i := 1; i < n && d < rewriteRetryCap; i++ {
		d *= 2
	}
	return min(d, rewriteRetryCap)
}

// holdRewrite records one failure of key's chain: the next try waits
// rewriteBackoff, and blocked also keeps the job off pair seq of that chain
// for good. Returns the wait.
func (s *baselineSupervisor) holdRewrite(key string, chainStart time.Time, seq int, blocked bool) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rewriteHolds == nil {
		s.rewriteHolds = map[string]rewriteHold{}
	}
	h := s.rewriteHolds[key]
	if !h.chainStart.Equal(chainStart) {
		h = rewriteHold{chainStart: chainStart}
	}
	h.failures++
	wait := rewriteBackoff(h.failures)
	h.until = time.Now().Add(wait)
	h.pending = false
	if blocked {
		h.blocked, h.seq = true, seq
	}
	s.rewriteHolds[key] = h
	return wait
}

// noteStaged records the stage the job made of key's chain at pair seq: the
// wait ends, the failure count stays (rewriteHold), and the next run checks
// the stage was taken (stageDiscarded).
func (s *baselineSupervisor) noteStaged(key string, chainStart time.Time, seq int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rewriteHolds == nil {
		s.rewriteHolds = map[string]rewriteHold{}
	}
	h := s.rewriteHolds[key]
	if !h.chainStart.Equal(chainStart) {
		h = rewriteHold{chainStart: chainStart}
	}
	h.until = time.Time{}
	h.pending, h.pendingSeq = true, seq
	s.rewriteHolds[key] = h
}

// stageDiscarded says whether the stage the job made last of key's chain is
// gone with no refresh having taken it: the refresh found it too old or
// failing a check and removed it, or the sweep did. A stage still there
// keeps the mark. While a refresh of the server runs nothing is decided:
// it may have taken the stage and not yet published (noteAdoptions), and the
// job runs alongside the next refresh.
func (s *baselineSupervisor) stageDiscarded(serverID, key, tableDir string, chainStart time.Time) bool {
	s.mu.Lock()
	h, ok := s.rewriteHolds[key]
	refreshing := false
	if st, has := s.refreshes[serverID]; has && st.State == "running" {
		refreshing = true
	}
	if !ok || !h.pending || !h.chainStart.Equal(chainStart) || refreshing {
		s.mu.Unlock()
		return false
	}
	seq := h.pendingSeq
	s.mu.Unlock()
	// Still there (a refresh at another cadence, or a reread, did not look
	// for it): the mark stays for the refresh that does.
	if stagedAtPair(tableDir, chainStart, seq) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok = s.rewriteHolds[key]
	if !ok || !h.pending || h.pendingSeq != seq || !h.chainStart.Equal(chainStart) {
		return false
	}
	h.pending = false
	s.rewriteHolds[key] = h
	return true
}

// stagedAtPair says whether tableDir holds a finished stage of the chain that
// starts at chainStart at pair seq.
func stagedAtPair(tableDir string, chainStart time.Time, seq int) bool {
	entries, err := os.ReadDir(tableDir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		start, n, ok := reconstruct.ParseStageDirName(e.Name())
		if !ok || !e.IsDir() || !start.Equal(chainStart) || n != seq {
			continue
		}
		if _, err := os.Stat(filepath.Join(tableDir, e.Name(), baseline.SuccessMarker)); err == nil {
			return true
		}
	}
	return false
}

// noteAdoptions reads which tables a fold took a stage for
// (TableReport.DeltaStagedAdopted). Published: the table's hold ends, its
// failure count with it. Not published (another table failed the run): the
// stage was taken, not discarded, so it is not counted against the job.
func (s *baselineSupervisor) noteAdoptions(req refreshRequest, reports []*reconstruct.TableReport, published bool) {
	if stagedRootFor(req) == "" {
		return
	}
	folder := resolveFolder(req.BaselineDir)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rep := range reports {
		if rep == nil || rep.DeltaStagedAdopted == "" {
			continue
		}
		key := rewriteTableKey(folder, rep.Schema, rep.Table)
		if published {
			delete(s.rewriteHolds, key)
		} else if h, ok := s.rewriteHolds[key]; ok {
			h.pending = false
			s.rewriteHolds[key] = h
		}
	}
}

// warnRewriteOnce is a Warn the first time what fails for folder in a row,
// Debug after: a cause such as an unreachable index lasts, and the job runs
// after every refresh. A run that runs ends the streak (noteRewriteRan).
func (s *baselineSupervisor) warnRewriteOnce(folder, what, msg string, args ...any) {
	key := folder + "\x00" + what
	s.mu.Lock()
	said := s.rewriteWarned[key]
	if s.rewriteWarned == nil {
		s.rewriteWarned = map[string]bool{}
	}
	s.rewriteWarned[key] = true
	s.mu.Unlock()
	if said {
		slog.Debug(msg, args...)
		return
	}
	slog.Warn(msg, args...)
}

// rewriteHeld says why key's chain at pair seq is not staged now, "" when it
// may be. A hold of another chain is dropped.
func (s *baselineSupervisor) rewriteHeld(key string, chainStart time.Time, seq int) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok := s.rewriteHolds[key]
	if !ok {
		return ""
	}
	if !h.chainStart.Equal(chainStart) {
		delete(s.rewriteHolds, key)
		return ""
	}
	if h.blocked && h.seq == seq {
		return fmt.Sprintf("a stage of this chain at pair %d was found wrong or failed the refresh that took it; the job waits for a new pair", seq)
	}
	if wait := time.Until(h.until); wait > 0 {
		return fmt.Sprintf("waiting %s after %d failure(s) in a row", wait.Round(time.Second), h.failures)
	}
	return ""
}

// noteFailedAdoptions reads a refresh's table failures for stages it took and
// failed on (reconstruct.StagedAdoptionError): the job must not stage the same
// chain at the same pair again, which the next refresh would take and fail on
// the same way.
func (s *baselineSupervisor) noteFailedAdoptions(req refreshRequest, failures []reconstruct.TableFailure) {
	if stagedRootFor(req) == "" {
		return
	}
	folder := resolveFolder(req.BaselineDir)
	for _, f := range failures {
		var ae *reconstruct.StagedAdoptionError
		if !errors.As(f.Err, &ae) {
			continue
		}
		wait := s.holdRewrite(rewriteTableKey(folder, ae.Schema, ae.Table), ae.ChainStart, ae.Seq, true)
		slog.Warn("rewrite job: the refresh that took a staged rewrite failed; the job does not stage this chain at this pair again, and waits before the next pair",
			"server", req.ServerName, "table", ae.Schema+"."+ae.Table, "seq", ae.Seq, "again_in", wait.String(), "error", f.Err)
	}
}

// rewriteNewsLevel is the level of a line that says the job could not help
// this time while the refresh goes on as before: Warn when the operator asked
// for the job, Info when it is on by default, because then it is news about
// a job they never turned on and not a fault (a disk with room for the
// refresh but not for a stage, a busy daemon with several sources).
func (s *baselineSupervisor) rewriteNewsLevel() slog.Level {
	if s.rewriteJobAsked {
		return slog.LevelWarn
	}
	return slog.LevelInfo
}

// noteRewriteBlocked counts a cycle whose job could not run, and says so once
// (at rewriteNewsLevel) when it is the rewriteBlockedWarnAfter-th in a row.
func (s *baselineSupervisor) noteRewriteBlocked(req refreshRequest, why string) {
	s.mu.Lock()
	if s.rewriteBlocked == nil {
		s.rewriteBlocked = map[string]int{}
	}
	s.rewriteBlocked[req.ServerID]++
	n := s.rewriteBlocked[req.ServerID]
	s.mu.Unlock()
	slog.Debug("rewrite job: not run this cycle", "server", req.ServerName, "id", req.ServerID, "why", why, "in_a_row", n)
	if n == rewriteBlockedWarnAfter {
		slog.Log(context.Background(), s.rewriteNewsLevel(), "rewrite job: could not run after several refreshes in a row; tables are rewritten in the refresh as before until it can",
			"server", req.ServerName, "id", req.ServerID, "cycles_in_a_row", n, "why", why)
	}
}

// noteRewriteRan ends a server's count of cycles in a row the job could not
// run, the folder's wait after a panic, and its streaks of Warns.
func (s *baselineSupervisor) noteRewriteRan(req refreshRequest, folder string) {
	s.mu.Lock()
	delete(s.rewriteBlocked, req.ServerID)
	delete(s.rewriteHolds, folder)
	for key := range s.rewriteWarned {
		if strings.HasPrefix(key, folder+"\x00") {
			delete(s.rewriteWarned, key)
		}
	}
	s.mu.Unlock()
}

// rewriteCycle is what one refresh cycle decided for the rewrite job that runs
// right after it on the same goroutine (refreshRequest.rewriteOut): the lag
// bound it handed its fold and its chain start line, so the job plans with
// the values of the refresh that will take its stage's neighbor, not with
// another cadence's.
type rewriteCycle struct {
	lag   time.Duration
	floor time.Time
}

// rewriteRefused is the shared folder refusal (#1684) for req's server: the
// stages are written into the folder, and a folder another server writes too
// may hold its chains. Nil where no registry or entry is known.
func (s *baselineSupervisor) rewriteRefused(req refreshRequest) error {
	if s.reg == nil {
		return nil
	}
	e, ok := s.reg.Get(req.ServerID)
	if !ok {
		return nil
	}
	return s.reg.WriteRefusal(e)
}

// rewriteJobAllowance is the time a stage of the largest table is expected
// to take, added to the refresh interval to give rewriteMaxLagFor. The
// design's estimate is about five minutes for a 50M-row table; the margin is
// for a slower host. To be measured (#3681, step 5).
const rewriteJobAllowance = 30 * time.Minute

// The seams a test drives the job through without an index or a real chain.
var (
	planRewrite   = reconstruct.PlanRewrite
	stageRewrite  = reconstruct.StageRewrite
	rewritePKCols = loadRewritePKCols
	// rewriteNow is the instant a plan is judged at.
	rewriteNow = time.Now
)

// rewriteDirFor is the staging root beside a server's local snapshots, ""
// where there is none (no folder, or a bucket).
func rewriteDirFor(baselineDir string) string {
	if strings.TrimSpace(baselineDir) == "" || strings.HasPrefix(baselineDir, "s3://") {
		return ""
	}
	return filepath.Join(resolveFolder(baselineDir), baseline.RewriteDirName)
}

// rewriteMaxLagFor is FullTableConfig.RewriteMaxLag for a refresh every
// interval: how old a stage's pair may be when a refresh takes it. ok is
// false where no bound works, and then nothing is staged or taken.
//
// From below, a stage is made from the newest pair, right after a refresh,
// and is taken by the first refresh after it is finished: its pair is then
// about one interval plus the stage's time old. So the bound is the interval
// plus rewriteJobAllowance, and never under the reconstruct default.
//
// From above, the adopting refresh reads its window from the stage's pair,
// so the bound stays below the retention table deltas need at this interval
// (minRetainForTableDeltas: twice the interval plus an hour, which the
// bound is always under) and below the chain age rule
// (reconstruct.TableDeltaMaxAge), which a refresh a day apart or more meets
// at every cycle: no bound then.
func rewriteMaxLagFor(interval time.Duration) (time.Duration, bool) {
	if interval <= 0 {
		return 0, false
	}
	lag := max(interval+rewriteJobAllowance, reconstruct.DefaultRewriteMaxLag)
	if lag >= reconstruct.TableDeltaMaxAge {
		return 0, false
	}
	return lag, true
}

// rewriteStaging is the StagedRoot and RewriteMaxLag of a refresh every
// interval: set only with table deltas and the rewrite job on, over a local
// folder no other server writes, for a periodic update (not a read of some
// tables again), and when rewriteMaxLagFor has a bound. A bound is recorded
// as the server's largest (rewriteLagSeen), which the sweep keeps stages by.
func (s *baselineSupervisor) rewriteStaging(req refreshRequest, interval time.Duration) (string, time.Duration) {
	if !s.tableDeltas || !s.rewriteJob || req.Reread != nil {
		return "", 0
	}
	root := rewriteDirFor(req.BaselineDir)
	if root == "" || s.rewriteRefused(req) != nil {
		return "", 0
	}
	lag, ok := rewriteMaxLagFor(interval)
	key := req.ServerID + "\x00" + interval.String()
	if !ok || lag <= 0 {
		// Said once per server and interval: every cycle at this interval is
		// the same, and a server refreshed at two cadences is told about the
		// one with no bound only.
		s.mu.Lock()
		said := s.rewriteNoBound[key]
		if s.rewriteNoBound == nil {
			s.rewriteNoBound = map[string]bool{}
		}
		s.rewriteNoBound[key] = true
		s.mu.Unlock()
		if !said {
			slog.Log(context.Background(), s.rewriteNewsLevel(), "rewrite job: not run after refreshes at this interval: no rewrite staged outside the refresh could be taken in time, so these refreshes rewrite tables as before; refreshes of the server at a shorter interval are not affected",
				"server", req.ServerName, "id", req.ServerID, "interval", interval.String(),
				"bound", fmt.Sprintf("an interval plus %s must stay under %s", rewriteJobAllowance, reconstruct.TableDeltaMaxAge))
		}
		return "", 0
	}
	s.mu.Lock()
	delete(s.rewriteNoBound, key)
	if s.rewriteLagSeen == nil {
		s.rewriteLagSeen = map[string]time.Duration{}
	}
	s.rewriteLagSeen[req.ServerID] = max(s.rewriteLagSeen[req.ServerID], lag)
	s.mu.Unlock()
	return root, lag
}

// stagedRootFor is FullTableConfig.StagedRoot for req's fold: its StagedRoot
// when the fold reads its previous snapshot from the local folder, where the
// stages were folded from. A fold that reads the bucket takes none.
func stagedRootFor(req refreshRequest) string {
	if req.StagedRoot == "" || strings.HasPrefix(baselineFoldSource(req), "s3://") {
		return ""
	}
	return req.StagedRoot
}

// chainLines is the upserts line, the resolved pair's line and the resolved
// test the refresh folds req with (FullTableConfig.MaxChainUpserts,
// MaxResolvedChainUpserts, ChainResolved), read live. The rewrite job plans
// with the same three, so the two cannot disagree on a table's line.
func (s *baselineSupervisor) chainLines(req refreshRequest) (maxUpserts, maxResolved int64, resolved func(string, *baseline.TableDeltaChain) bool) {
	if line := s.sqlChainLine.Load(); line != nil {
		maxUpserts = (*line)() / 2
	}
	if limit := s.sqlChainLimit.Load(); limit != nil {
		maxResolved = (*limit)() / 2
		resolved = s.chainResolved(req)
	}
	return maxUpserts, maxResolved, resolved
}

// claimRewriteTable marks a table staging directory as worked on, by the job
// or by the sweep: the other leaves it alone. False when it already is.
func (s *baselineSupervisor) claimRewriteTable(tableDir string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rewriteLive[tableDir] {
		return false
	}
	if s.rewriteLive == nil {
		s.rewriteLive = map[string]bool{}
	}
	s.rewriteLive[tableDir] = true
	return true
}

func (s *baselineSupervisor) releaseRewriteTable(tableDir string) {
	s.mu.Lock()
	delete(s.rewriteLive, tableDir)
	s.mu.Unlock()
}

// rewriteTableKey names one table of one folder in rewriteHolds. A folder's
// own key (the folder alone) holds its whole job after a panic.
func rewriteTableKey(folder, schema, table string) string {
	return folder + "\x00" + schema + "\x00" + table
}

// maybeRewrite starts a rewrite run over the newest local snapshot of req's
// folder, after a refresh. Quiet when there is nothing to do. The run is on
// its own goroutine: it can take minutes, and the refresh's own goroutine
// still has the cleanup after the publish to run.
func (s *baselineSupervisor) maybeRewrite(req refreshRequest) {
	folder := ""
	// On the refresh's goroutine: a panic here would end the process, which
	// is also the capture. Called directly by defer (recover works only
	// there); folder is read when it runs.
	defer s.recoverRewrite(req, &folder)
	if !s.rewriteJob || !req.TableDeltas || s.ctx.Err() != nil {
		return
	}
	if rewriteDirFor(req.BaselineDir) == "" {
		s.rewriteNoFolderOnce(req)
		return
	}
	// The bound and the line of the cycle that just ran (rewriteStaging), so
	// the plan and the adoption judge a stage by one value. None: no stage
	// could be taken after this cycle, so none is made.
	var cyc rewriteCycle
	if req.rewriteOut != nil {
		cyc = *req.rewriteOut
	}
	if cyc.lag <= 0 {
		slog.Debug("rewrite job: not run, this refresh had no lag bound for a staged rewrite", "server", req.ServerName, "id", req.ServerID)
		return
	}
	if err := s.rewriteRefused(req); err != nil {
		slog.Debug("rewrite job: not started", "server", req.ServerName, "id", req.ServerID, "error", err)
		return
	}
	f := resolveFolder(req.BaselineDir)
	s.mu.Lock()
	// A compaction or a resolve pass of this folder merges nearly the same
	// files: the run stands aside, and the refresh after looks again.
	compacting := s.compacts[req.ServerID] != nil && s.compacts[req.ServerID].State == "running"
	why := ""
	switch {
	case compacting:
		why = "a compaction of the server is running"
	case s.resolving[f]:
		why = "a resolve pass of the folder is running"
	}
	// The run before still going is the job running, not kept from it: not
	// counted toward the Warn.
	running := s.rewriteRuns[f]
	held := time.Until(s.rewriteHolds[f].until)
	if why != "" || running || held > 0 {
		s.mu.Unlock()
		switch {
		case why != "":
			s.noteRewriteBlocked(req, why)
		case running:
			slog.Debug("rewrite job: not run, the previous rewrite run of the folder is still running", "server", req.ServerName)
		default:
			slog.Debug("rewrite job: not run, waiting after an internal error", "server", req.ServerName, "again_in", held.Round(time.Second).String())
		}
		return
	}
	if s.rewriteRuns == nil {
		s.rewriteRuns = map[string]bool{}
	}
	s.rewriteRuns[f] = true
	s.mu.Unlock()
	folder = f
	// Until the goroutine owns them, the claim and the read are this
	// frame's: a panic before the launch must not leave the folder claimed
	// and its cleanup held for good.
	launched := false
	var endRead func()
	defer func() {
		if launched {
			return
		}
		if endRead != nil {
			endRead()
		}
		s.mu.Lock()
		delete(s.rewriteRuns, f)
		s.mu.Unlock()
	}()
	// Before the goroutine, so no cleanup lands between this refresh's own
	// read ending and the run's beginning.
	endRead = baseline.BeginRead(req.BaselineDir, "a table's rewrite outside the refresh")
	rewriteBeforeLaunch()
	s.postRefresh.Add(1)
	launched = true
	go func() {
		defer s.postRefresh.Done()
		// The refresh's own cleanup after its publish ran while this run's
		// read was registered, so it removed nothing and left the folder
		// over its count until the periodic cleanup (#3874). Applied here,
		// once the read below has ended.
		defer s.pruneAfterPublish(req.BaselineDir)
		defer endRead()
		defer func() {
			s.mu.Lock()
			delete(s.rewriteRuns, f)
			s.mu.Unlock()
		}()
		defer s.recoverRewrite(req, &f)
		s.runRewrite(req, f, cyc)
	}()
}

// rewriteBeforeLaunch runs between the read taken for a run and the run's
// goroutine. A seam for the tests.
var rewriteBeforeLaunch = func() {}

// rewriteNoFolderOnce says once per server that the job, asked for, does not
// run for it: its snapshots are not in a local folder.
func (s *baselineSupervisor) rewriteNoFolderOnce(req refreshRequest) {
	s.mu.Lock()
	said := s.rewriteNoFolder[req.ServerID]
	if s.rewriteNoFolder == nil {
		s.rewriteNoFolder = map[string]bool{}
	}
	s.rewriteNoFolder[req.ServerID] = true
	s.mu.Unlock()
	if !said {
		slog.Info("rewrite job: not run for this server: its snapshots are not in a local folder, and stages are written beside them",
			"server", req.ServerName, "id", req.ServerID, "dir", req.BaselineDir)
	}
}

// rewriteJobBootLine is the line watch prints at startup when the job is
// asked for and cannot run on any server, "" otherwise. Its caller passes
// rewriteJob true only when the flag or the environment variable turned the
// job on: on by default, it would otherwise warn everyone who turned table
// deltas off about a job they never asked for.
// rewriteJobFlag is the watch flag that turns the job on, spelled once.
const rewriteJobFlag = "baseline-rewrite-job"

func rewriteJobBootLine(rewriteJob, tableDeltas bool) string {
	if rewriteJob && !tableDeltas {
		return "--" + rewriteJobFlag + " is on but table deltas are off, so no table is rewritten outside the refresh; it needs table deltas on"
	}
	return ""
}

// recoverRewrite is the job's guard: a panic is logged with its stack and
// ends the run. Like a failure, it holds the folder's job back
// (rewriteBackoff), so a panic that repeats is not a stack every cycle. The
// claims are released by their own defers.
func (s *baselineSupervisor) recoverRewrite(req refreshRequest, folder *string) {
	r := recover()
	if r == nil {
		return
	}
	wait := time.Duration(0)
	if *folder != "" {
		wait = s.holdRewrite(*folder, time.Time{}, 0, false)
	}
	slog.Error("rewrite job: the job hit an internal error and stopped. Capture and the web interface keep running, and "+
		"tables are rewritten in the refresh as before. Please report this with the stack recorded here.",
		"server", req.ServerName, "id", req.ServerID, "again_in", wait.String(), "panic", r, "stack", string(debug.Stack()))
}

// rewriteCandidate is one chain of the newest snapshot the run looks at.
type rewriteCandidate struct {
	base, schema, table string
	chainStart          time.Time
	seq                 int
}

// runRewrite is one run: every table of the newest local snapshot with a
// chain of its own, one at a time.
func (s *baselineSupervisor) runRewrite(req refreshRequest, folder string, cyc rewriteCycle) {
	root := filepath.Join(folder, baseline.RewriteDirName)
	at, _, err := reconstruct.NewestSnapshot(s.ctx, req.BaselineDir)
	if err != nil {
		s.warnRewriteOnce(folder, "snapshots", "rewrite job: could not read the snapshot directory, so no table is rewritten outside the refresh",
			"server", req.ServerName, "dir", req.BaselineDir, "error", err)
		return
	}
	if at.IsZero() {
		return
	}
	snapDir := filepath.Join(req.BaselineDir, reconstruct.SnapshotDirName(at))
	chains, err := listSnapshotChains(s.ctx, snapDir)
	if err != nil {
		s.warnRewriteOnce(folder, "chains", "rewrite job: could not list the newest snapshot's chains", "server", req.ServerName, "snapshot", snapDir, "error", err)
		return
	}
	var due []rewriteCandidate
	keep := map[string]bool{}
	for base, c := range chains {
		if c.Legacy || len(c.Files) == 0 {
			continue
		}
		schema, table := filepath.Base(filepath.Dir(base)), strings.TrimSuffix(filepath.Base(base), ".parquet")
		keep[rewriteTableKey(folder, schema, table)] = true
		// PlanRewrite refuses a smaller base; checked here first, so a
		// folder of small tables never opens the index.
		if fi, err := os.Stat(base); err != nil || fi.Size() < reconstruct.RewriteMinBase {
			continue
		}
		um, err := readChainFooter(c.Last().Upserts)
		if err != nil || um.DeltaChainStart.IsZero() {
			continue // the refresh sets such a chain aside
		}
		due = append(due, rewriteCandidate{base: base, schema: schema, table: table, chainStart: um.DeltaChainStart, seq: um.DeltaSeq})
	}
	// A wait belongs to the chain that earned it: a table with no chain any
	// more loses its entry.
	s.mu.Lock()
	for key := range s.rewriteHolds {
		if strings.HasPrefix(key, folder+"\x00") && !keep[key] {
			delete(s.rewriteHolds, key)
		}
	}
	s.mu.Unlock()
	if len(due) == 0 {
		s.noteRewriteRan(req, folder)
		return
	}
	sort.Slice(due, func(i, j int) bool { return due[i].base < due[j].base })
	var pk func(schema, table string) ([]metadata.ColumnMeta, error)
	for _, c := range due {
		if s.ctx.Err() != nil {
			return
		}
		key := rewriteTableKey(folder, c.schema, c.table)
		tableDir := filepath.Join(root, c.schema, c.table)
		// The stage made last is gone and no refresh took it: rewriting the
		// table again at once would likely make one that goes the same way.
		if s.stageDiscarded(req.ServerID, key, tableDir, c.chainStart) {
			wait := s.holdRewrite(key, c.chainStart, c.seq, false)
			slog.Warn("rewrite job: a stage the job made was removed without a refresh taking it (the refresh's own Warn, \"staged rewrite removed, not adopted\", says why: too old, or a check it failed); the job waits before rewriting the table again",
				"server", req.ServerName, "table", c.schema+"."+c.table, "again_in", wait.String())
		}
		if why := s.rewriteHeld(key, c.chainStart, c.seq); why != "" {
			slog.Debug("rewrite job: table not staged", "server", req.ServerName, "table", c.schema+"."+c.table, "why", why)
			continue
		}
		// A stage of this chain is already waiting for the refresh: a second
		// one at a later pair would be the same work again.
		if stagedForChain(tableDir, c.chainStart) {
			continue
		}
		if pk == nil {
			lookup, closeIdx, err := rewritePKCols(s.ctx, req.IndexDSN)
			if err != nil {
				s.warnRewriteOnce(folder, "keys", "rewrite job: could not read the tables' keys from the index, so no table is rewritten outside the refresh",
					"server", req.ServerName, "error", err)
				return
			}
			defer closeIdx()
			pk = lookup
		}
		if !s.rewriteTable(req, root, tableDir, key, c, cyc, pk) {
			return
		}
	}
	s.noteRewriteRan(req, folder)
}

// rewriteTable plans and, when due, stages one table. False ends the run: the
// check lane is busy and the job gives way, the daemon is stopping, or the
// table's stage panicked.
func (s *baselineSupervisor) rewriteTable(req refreshRequest, root, tableDir, key string, c rewriteCandidate, cyc rewriteCycle,
	pk func(schema, table string) ([]metadata.ColumnMeta, error)) (goOn bool) {
	if !s.claimRewriteTable(tableDir) {
		return true // the sweep is in it; the next run looks again
	}
	defer s.releaseRewriteTable(tableDir)
	name := c.schema + "." + c.table
	// A panic in one table's stage is a failure of that table: held back like
	// one, so it is not a stack every cycle, and the run ends.
	defer func() {
		if r := recover(); r != nil {
			wait := s.holdRewrite(key, c.chainStart, c.seq, false)
			slog.Error("rewrite job: the table's rewrite hit an internal error and stopped. Capture and the web interface keep running, and "+
				"the refresh rewrites the table as before. Please report this with the stack recorded here.",
				"server", req.ServerName, "table", name, "again_in", wait.String(), "panic", r, "stack", string(debug.Stack()))
			goOn = false
		}
	}()
	failAt := func(level slog.Level, what string, err error) bool {
		wait := s.holdRewrite(key, c.chainStart, c.seq, false)
		slog.Log(context.Background(), level, "rewrite job: "+what+"; the refresh rewrites the table as before, and the job tries again later",
			"server", req.ServerName, "table", name, "again_in", wait.String(), "error", err)
		return true
	}
	fail := func(what string, err error) bool { return failAt(slog.LevelWarn, what, err) }
	cols, err := pk(c.schema, c.table)
	if err != nil {
		return fail("the table's key could not be read", err)
	}
	maxUp, maxRes, resolved := s.chainLines(req)
	plan, err := planRewrite(s.ctx, reconstruct.RewritePlanInput{
		Schema: c.schema, Table: c.table, BasePath: c.base, PKCols: cols, At: rewriteNow(), ChainStartFloor: cyc.floor,
		MaxLag: cyc.lag, MaxChainUpserts: maxUp, MaxResolvedChainUpserts: maxRes, ChainResolved: resolved,
	})
	switch {
	case errors.Is(err, reconstruct.ErrRewriteRefused):
		slog.Debug("rewrite job: table not staged", "server", req.ServerName, "table", name, "why", err)
		return true
	case err != nil:
		if s.ctx.Err() != nil {
			return false
		}
		return fail("the table's chain could not be read", err)
	case plan.Due == "":
		return true
	}
	release, ok := s.heavy().tryAcquire(laneCheck)
	if !ok {
		s.noteRewriteBlocked(req, "a snapshot update or a check held the check lane")
		return false
	}
	defer release()
	cfg := reconstruct.StageConfig{Root: root, SpaceCheck: newDiskSpaceCheck(), DuckDBTuning: rewriteTuning()}
	slog.Info("rewrite job: rewriting a table outside the refresh", "server", req.ServerName, "table", name,
		"why", plan.Due, "base_bytes", plan.BaseSize)
	started := time.Now()
	dir, err := stageRewrite(soloLaneCtx(s.ctx, laneCheck), plan, cfg)
	switch {
	case errors.Is(err, reconstruct.ErrRewriteStaged):
		return true
	case err != nil && s.ctx.Err() != nil:
		return false
	case errors.Is(err, reconstruct.ErrRewriteMismatch):
		wait := s.holdRewrite(key, c.chainStart, c.seq, true)
		slog.Error("rewrite job: integrity finding: the table's rewrite does not match what its chain holds, so it was not staged. "+
			"The refresh rewrites the table as before; the job does not stage this chain at this pair again. Please report this.",
			"server", req.ServerName, "table", name, "seq", c.seq, "next_pair_not_before", wait.String(), "error", err)
		return true
	case err != nil && foldDiskRefused(err):
		// The stage needs about twice the table free, more than the refresh
		// that rewrites it in line: a disk can be fine for one and short for
		// the other.
		return failAt(s.rewriteNewsLevel(), "not enough disk for the table's rewrite", err)
	case err != nil:
		return fail("the table's rewrite failed", err)
	}
	s.noteStaged(key, c.chainStart, c.seq)
	slog.Info("rewrite job: table rewritten outside the refresh; the next refresh can take it as the table's base",
		"server", req.ServerName, "table", name, "stage", dir, "took_ms", time.Since(started).Milliseconds())
	return true
}

// rewriteTuning is the DuckDB budget of a stage: the check lane's, for a job
// of one session at a time. Zero (DuckDB's container-safe default) where the
// host's memory is unknown, as for every lane.
func rewriteTuning() duckdbutil.Tuning {
	b, ok := processBudget()
	if !ok {
		return duckdbutil.Tuning{}
	}
	return b.checkSolo
}

// stagedForChain says whether tableDir holds a finished stage of the chain
// that starts at chainStart, at any pair.
func stagedForChain(tableDir string, chainStart time.Time) bool {
	entries, err := os.ReadDir(tableDir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		start, _, ok := reconstruct.ParseStageDirName(e.Name())
		if !ok || !e.IsDir() || !start.Equal(chainStart) {
			continue
		}
		if _, err := os.Stat(filepath.Join(tableDir, e.Name(), baseline.SuccessMarker)); err == nil {
			return true
		}
	}
	return false
}

// loadRewritePKCols reads the index's newest schema snapshot, the one a
// refresh folds with, and returns its tables' keys.
func loadRewritePKCols(ctx context.Context, dsn string) (func(schema, table string) ([]metadata.ColumnMeta, error), func(), error) {
	db, err := config.Connect(dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("open the index: %w", err)
	}
	r, err := metadata.NewResolver(db, 0)
	if err != nil {
		db.Close()
		return nil, nil, fmt.Errorf("read the schema snapshot: %w", err)
	}
	return func(schema, table string) ([]metadata.ColumnMeta, error) {
		tm, err := r.Resolve(schema, table)
		if err != nil {
			return nil, err
		}
		return tm.PKColumnMetas(), nil
	}, func() { db.Close() }, nil
}

// sweepRewriteStaging removes from the staging root what no refresh will take
// and no job is writing. Runs at the top of every refresh cycle, like the
// compaction's sweep, and also with the job off: a stage left by a daemon
// that ran with it on would otherwise take disk for good.
//
//   - Table deltas off or the job off: no refresh takes a stage, so
//     everything goes.
//   - Otherwise, a table not in the newest snapshot loses its directory; in
//     the others, a working directory no process holds (a killed job's), a
//     stage-named directory with no _SUCCESS, and a finished stage older than
//     the largest lag bound of the server's cadences (its pair is older
//     still, so no refresh would take it).
//
// A table directory the job is staging into is left alone (claimRewriteTable),
// and so is a working directory a live process holds (its lock). Names that
// are neither a stage nor a working directory are left alone too.
func (s *baselineSupervisor) sweepRewriteStaging(req refreshRequest, interval time.Duration) {
	root := rewriteDirFor(req.BaselineDir)
	if root == "" {
		return
	}
	if _, err := os.Stat(root); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Warn("rewrite job: could not read the staging directory; stages there are not swept", "dir", root, "error", err)
		}
		return
	}
	// A folder another server writes too is not this server's to sweep.
	if err := s.rewriteRefused(req); err != nil {
		slog.Debug("rewrite job: staging directory not swept", "server", req.ServerName, "dir", root, "error", err)
		return
	}
	// A stage is kept while any cadence of the server could take it: by the
	// largest bound one has handed its fold. A cycle at an interval with no
	// bound of its own does not decide for the others; with no bound recorded
	// at all (a daemon that has not refreshed at a short interval yet), a
	// stage is kept until the chain age rule, past which no bound reaches.
	s.mu.Lock()
	lag := s.rewriteLagSeen[req.ServerID]
	s.mu.Unlock()
	if lag <= 0 {
		lag = reconstruct.TableDeltaMaxAge
	}
	all := !req.TableDeltas || !s.rewriteJob
	var keep map[string]bool
	if !all {
		_, tables, err := reconstruct.NewestSnapshot(s.ctx, req.BaselineDir)
		if err != nil {
			slog.Warn("rewrite job: could not read the snapshot directory, so staged rewrites are not swept",
				"server", req.ServerName, "dir", req.BaselineDir, "error", err)
			return
		}
		keep = make(map[string]bool, len(tables))
		for _, t := range tables {
			keep[t] = true
		}
	}
	schemas, err := os.ReadDir(root)
	if err != nil {
		slog.Warn("rewrite job: could not read the staging directory; stages there are not swept", "dir", root, "error", err)
		return
	}
	for _, sd := range schemas {
		schemaDir := filepath.Join(root, sd.Name())
		if !sd.IsDir() {
			continue
		}
		tables, err := os.ReadDir(schemaDir)
		if err != nil {
			slog.Warn("rewrite job: could not read a staging directory; stages there are not swept", "dir", schemaDir, "error", err)
			continue
		}
		for _, td := range tables {
			if td.IsDir() {
				s.sweepRewriteTable(filepath.Join(schemaDir, td.Name()), all || !keep[sd.Name()+"."+td.Name()], lag)
			}
		}
		os.Remove(schemaDir) // only when empty
	}
	os.Remove(root) // only when empty
}

// sweepRewriteTable is the sweep of one table staging directory: all of it
// when gone is set, else what sweepRewriteStaging says.
func (s *baselineSupervisor) sweepRewriteTable(tableDir string, gone bool, lag time.Duration) {
	if !s.claimRewriteTable(tableDir) {
		return // a job is staging this table
	}
	defer s.releaseRewriteTable(tableDir)
	// Even when the table is gone, a working directory a live process holds
	// stays: its lock says it is in use.
	reconstruct.SweepStageWorkDirs(tableDir)
	entries, err := os.ReadDir(tableDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if _, _, ok := reconstruct.ParseStageDirName(e.Name()); !ok || !e.IsDir() {
			continue
		}
		dir := filepath.Join(tableDir, e.Name())
		why := ""
		if gone {
			why = "no refresh takes it"
		} else if _, err := os.Stat(filepath.Join(dir, baseline.SuccessMarker)); err != nil {
			why = "unfinished"
		} else if fi, err := os.Stat(dir); err == nil && time.Since(fi.ModTime()) > lag {
			why = "too old to be taken"
		}
		if why == "" {
			continue
		}
		if err := os.RemoveAll(dir); err != nil {
			slog.Warn("rewrite job: could not remove a staged rewrite; it takes disk until the next sweep", "dir", dir, "error", err)
		} else {
			slog.Info("rewrite job: removed a staged rewrite", "dir", dir, "why", why)
		}
	}
	os.Remove(tableDir) // only when empty
}
