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
// Off unless --baseline-rewrite-job is given. Like the resolved pairs, it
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
// tried again: a stage reads and writes the whole table, and a cause such as
// a full disk does not go away between two refreshes. A var for the tests.
var rewriteRetryEvery = time.Hour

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
// folder, and when rewriteMaxLagFor has a bound.
func (s *baselineSupervisor) rewriteStaging(req refreshRequest, interval time.Duration) (string, time.Duration) {
	if !s.tableDeltas || !s.rewriteJob {
		return "", 0
	}
	root := rewriteDirFor(req.BaselineDir)
	if root == "" {
		return "", 0
	}
	lag, ok := rewriteMaxLagFor(interval)
	if !ok || lag <= 0 {
		// Said once per server: every cycle at this interval is the same.
		s.mu.Lock()
		said := s.rewriteNoBound[req.ServerID]
		if s.rewriteNoBound == nil {
			s.rewriteNoBound = map[string]bool{}
		}
		s.rewriteNoBound[req.ServerID] = true
		s.mu.Unlock()
		if !said {
			slog.Info("rewrite job: off for this server; at this refresh interval no rewrite staged outside the refresh could be taken in time, so tables are rewritten in the refresh as before",
				"server", req.ServerName, "id", req.ServerID, "interval", interval.String(),
				"bound", fmt.Sprintf("an interval plus %s must stay under %s", rewriteJobAllowance, reconstruct.TableDeltaMaxAge))
		}
		return "", 0
	}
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

// rewriteTableKey names one table of one folder in rewriteRetry.
func rewriteTableKey(folder, schema, table string) string {
	return folder + "\x00" + schema + "\x00" + table
}

// maybeRewrite starts a rewrite run over the newest local snapshot of req's
// folder, after a refresh. Quiet when there is nothing to do. The run is on
// its own goroutine: it can take minutes, and the refresh's own goroutine
// still has the cleanup after the publish to run.
func (s *baselineSupervisor) maybeRewrite(req refreshRequest) {
	// On the refresh's goroutine: a panic here would end the process, which
	// is also the capture.
	defer s.recoverRewrite(req)
	if !s.rewriteJob || !req.TableDeltas || rewriteDirFor(req.BaselineDir) == "" || s.ctx.Err() != nil {
		return
	}
	// The bound the cycle handed its fold (rewriteStaging), so the plan and
	// the adoption judge a stage by one value. None recorded, or none at this
	// interval: no stage could be taken, so none is made.
	s.mu.Lock()
	lag := s.rewriteLag[req.ServerID]
	s.mu.Unlock()
	if lag <= 0 {
		return
	}
	// The stages are written into the folder, and a folder another server
	// writes too may hold its chains (#1684): the compaction's refusal.
	if s.reg != nil {
		if e, ok := s.reg.Get(req.ServerID); ok {
			if err := s.reg.WriteRefusal(e); err != nil {
				slog.Debug("rewrite job: not started", "server", req.ServerName, "id", req.ServerID, "error", err)
				return
			}
		}
	}
	folder := resolveFolder(req.BaselineDir)
	s.mu.Lock()
	// A compaction or a resolve pass of this folder merges nearly the same
	// files: the run stands aside, and the refresh after looks again.
	compacting := s.compacts[req.ServerID] != nil && s.compacts[req.ServerID].State == "running"
	if compacting || s.resolving[folder] || s.rewriteRuns[folder] {
		s.mu.Unlock()
		return
	}
	if s.rewriteRuns == nil {
		s.rewriteRuns = map[string]bool{}
	}
	s.rewriteRuns[folder] = true
	s.mu.Unlock()
	// Before the goroutine, so no cleanup lands between this refresh's own
	// read ending and the run's beginning.
	endRead := baseline.BeginRead(req.BaselineDir, "a table's rewrite outside the refresh")
	s.postRefresh.Add(1)
	go func() {
		defer s.postRefresh.Done()
		defer endRead()
		defer func() {
			s.mu.Lock()
			delete(s.rewriteRuns, folder)
			s.mu.Unlock()
		}()
		defer s.recoverRewrite(req)
		s.runRewrite(req, folder, lag)
	}()
}

// recoverRewrite is the job's guard: a panic is logged with its stack and
// ends the run. The job holds no slot to free; its claims are released by
// their own defers, which run after this one.
func (s *baselineSupervisor) recoverRewrite(req refreshRequest) {
	if r := recover(); r != nil {
		slog.Error("rewrite job: the job hit an internal error and stopped. Capture and the web interface keep running, and "+
			"tables are rewritten in the refresh as before. Please report this with the stack recorded here.",
			"server", req.ServerName, "id", req.ServerID, "panic", r, "stack", string(debug.Stack()))
	}
}

// rewriteCandidate is one chain of the newest snapshot the run looks at.
type rewriteCandidate struct {
	base, schema, table string
	chainStart          time.Time
}

// runRewrite is one run: every table of the newest local snapshot with a
// chain of its own, one at a time.
func (s *baselineSupervisor) runRewrite(req refreshRequest, folder string, lag time.Duration) {
	root := filepath.Join(folder, baseline.RewriteDirName)
	at, _, err := reconstruct.NewestSnapshot(s.ctx, req.BaselineDir)
	if err != nil {
		slog.Warn("rewrite job: could not read the snapshot directory, so no table is rewritten outside the refresh",
			"server", req.ServerName, "dir", req.BaselineDir, "error", err)
		return
	}
	if at.IsZero() {
		return
	}
	snapDir := filepath.Join(req.BaselineDir, reconstruct.SnapshotDirName(at))
	chains, err := listSnapshotChains(s.ctx, snapDir)
	if err != nil {
		slog.Warn("rewrite job: could not list the newest snapshot's chains", "server", req.ServerName, "snapshot", snapDir, "error", err)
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
		due = append(due, rewriteCandidate{base: base, schema: schema, table: table, chainStart: um.DeltaChainStart})
	}
	// A wait belongs to the chain that earned it: a table with no chain any
	// more loses its entry.
	s.mu.Lock()
	for key := range s.rewriteRetry {
		if strings.HasPrefix(key, folder+"\x00") && !keep[key] {
			delete(s.rewriteRetry, key)
		}
	}
	s.mu.Unlock()
	if len(due) == 0 {
		return
	}
	sort.Slice(due, func(i, j int) bool { return due[i].base < due[j].base })
	var pk func(schema, table string) ([]metadata.ColumnMeta, error)
	for _, c := range due {
		if s.ctx.Err() != nil {
			return
		}
		key := rewriteTableKey(folder, c.schema, c.table)
		s.mu.Lock()
		wait := time.Until(s.rewriteRetry[key])
		s.mu.Unlock()
		if wait > 0 {
			continue
		}
		tableDir := filepath.Join(root, c.schema, c.table)
		// A stage of this chain is already waiting for the refresh: a second
		// one at a later pair would be the same work again.
		if stagedForChain(tableDir, c.chainStart) {
			continue
		}
		if pk == nil {
			lookup, closeIdx, err := rewritePKCols(s.ctx, req.IndexDSN)
			if err != nil {
				slog.Warn("rewrite job: could not read the tables' keys from the index, so no table is rewritten outside the refresh",
					"server", req.ServerName, "error", err)
				return
			}
			defer closeIdx()
			pk = lookup
		}
		if !s.rewriteTable(req, root, tableDir, key, c, lag, pk) {
			return
		}
	}
}

// rewriteTable plans and, when due, stages one table. False ends the run: the
// check lane is busy, and the job gives way.
func (s *baselineSupervisor) rewriteTable(req refreshRequest, root, tableDir, key string, c rewriteCandidate, lag time.Duration,
	pk func(schema, table string) ([]metadata.ColumnMeta, error)) bool {
	if !s.claimRewriteTable(tableDir) {
		return true // the sweep is in it; the next run looks again
	}
	defer s.releaseRewriteTable(tableDir)
	name := c.schema + "." + c.table
	fail := func(what string, err error) bool {
		s.mu.Lock()
		if s.rewriteRetry == nil {
			s.rewriteRetry = map[string]time.Time{}
		}
		s.rewriteRetry[key] = time.Now().Add(rewriteRetryEvery)
		s.mu.Unlock()
		slog.Warn("rewrite job: "+what+"; the refresh rewrites the table as before, and the job tries again later",
			"server", req.ServerName, "table", name, "again_in", rewriteRetryEvery.String(), "error", err)
		return true
	}
	cols, err := pk(c.schema, c.table)
	if err != nil {
		return fail("the table's key could not be read", err)
	}
	maxUp, maxRes, resolved := s.chainLines(req)
	s.mu.Lock()
	floor := s.rewriteFloor[req.ServerID]
	s.mu.Unlock()
	plan, err := planRewrite(s.ctx, reconstruct.RewritePlanInput{
		Schema: c.schema, Table: c.table, BasePath: c.base, PKCols: cols, At: rewriteNow(), ChainStartFloor: floor,
		MaxLag: lag, MaxChainUpserts: maxUp, MaxResolvedChainUpserts: maxRes, ChainResolved: resolved,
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
		slog.Info("rewrite job: not started, a snapshot update or a check is running; the refresh rewrites the table as before if it must",
			"server", req.ServerName, "table", name)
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
	case err != nil && foldDiskRefused(err):
		return fail("not enough disk for the table's rewrite", err)
	case err != nil:
		return fail("the table's rewrite failed", err)
	}
	s.mu.Lock()
	delete(s.rewriteRetry, key)
	s.mu.Unlock()
	slog.Info("rewrite job: table rewritten outside the refresh; the next refresh takes it as the table's base",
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
//   - Table deltas off, the job off, or no lag bound at this interval: no
//     refresh takes a stage, so everything goes.
//   - Otherwise, a table not in the newest snapshot loses its directory; in
//     the others, a working directory no process holds (a killed job's), a
//     stage-named directory with no _SUCCESS, and a finished stage older than
//     the lag bound (its pair is older still, so no refresh would take it).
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
		return
	}
	lag, lagOK := rewriteMaxLagFor(interval)
	all := !req.TableDeltas || !s.rewriteJob || !lagOK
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
