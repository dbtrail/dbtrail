package consoleapp

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// The rewrite job (#3681, step 4b): a table whose chain is due is staged
// outside the refresh, under the coordination rules of the resolved pairs
// job, in the check lane taken only when free.

const rewriteTestInterval = 15 * time.Minute

type rewriteStageCall struct {
	table  string
	cfg    reconstruct.StageConfig
	tuning duckdbutil.Tuning // what the ctx carried
}

type rewriteStub struct {
	mu     sync.Mutex
	calls  []rewriteStageCall
	plans  []string
	floors []time.Time
	lags   []time.Duration
	// notDue is the tables PlanRewrite finds not due yet; refused those it
	// refuses.
	notDue, refused map[string]bool
	err             error // what StageRewrite returns
	panic           bool
	// seq is the newest pair the chains' footer records.
	seq int
	// entered, when set, receives each stage as it starts, which then waits
	// for release.
	entered, release chan struct{}
}

func (rs *rewriteStub) Calls() []rewriteStageCall {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return append([]rewriteStageCall(nil), rs.calls...)
}

func (rs *rewriteStub) Plans() []string {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return append([]string(nil), rs.plans...)
}

// rewriteStageName is the stage directory StageRewrite names for the rig's
// chains: chainStart at pair 1 (reconstruct's stageDirName).
func rewriteStageName() string { return rewriteStageNameAt(1) }

// rewriteStageNameAt is the stage directory of the rig's chain at pair seq.
func rewriteStageNameAt(seq int) string {
	return reconstruct.SnapshotDirName(chainStart) + fmt.Sprintf("-%06d", seq)
}

// rewriteRig is a snapshots folder whose newest snapshot holds tables with a
// chain of two pairs each, and the job's seams replaced: the chains listed,
// their footer, the keys, the plan (due unless named) and the stage, which
// writes a finished stage directory.
func rewriteRig(t *testing.T, tables ...string) (*baselineSupervisor, refreshRequest, *rewriteStub) {
	t.Helper()
	local := t.TempDir()
	newest := filepath.Join(local, reconstruct.SnapshotDirName(chainStart.Add(time.Hour)))
	listed := map[string]*baseline.TableDeltaChain{}
	for _, table := range tables {
		base := filepath.Join(newest, "shop", table+".parquet")
		if err := os.MkdirAll(filepath.Dir(base), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(base, []byte("rows"), 0o644); err != nil {
			t.Fatal(err)
		}
		c := &baseline.TableDeltaChain{}
		for i := range 2 {
			posdel, upserts := baseline.TableDeltaPaths(base, i)
			c.Files = append(c.Files, baseline.TableDeltaFile{Seq: i, SeqLo: i, Posdel: posdel, Upserts: upserts})
		}
		listed[base] = c
	}
	if err := os.WriteFile(filepath.Join(newest, baseline.SuccessMarker), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	rs := &rewriteStub{notDue: map[string]bool{}, refused: map[string]bool{}, seq: 1}
	prevList, prevFooter, prevPK, prevPlan, prevStage, prevMin, prevBudget, prevRetry, prevCap :=
		listSnapshotChains, readChainFooter, rewritePKCols, planRewrite, stageRewrite, reconstruct.RewriteMinBase, processBudget, rewriteRetryEvery, rewriteRetryCap
	t.Cleanup(func() {
		listSnapshotChains, readChainFooter, rewritePKCols, planRewrite, stageRewrite = prevList, prevFooter, prevPK, prevPlan, prevStage
		reconstruct.RewriteMinBase, processBudget, rewriteRetryEvery, rewriteRetryCap = prevMin, prevBudget, prevRetry, prevCap
	})
	reconstruct.RewriteMinBase = 1
	b, _ := budgetFor(8<<30, 4)
	processBudget = func() (heavyBudget, bool) { return b, true }
	listSnapshotChains = func(_ context.Context, snapDir string) (map[string]*baseline.TableDeltaChain, error) {
		if snapDir != newest {
			t.Errorf("chains listed for %s, want the newest snapshot %s", snapDir, newest)
		}
		return listed, nil
	}
	readChainFooter = func(string) (baseline.DumpMetadata, error) {
		rs.mu.Lock()
		defer rs.mu.Unlock()
		return baseline.DumpMetadata{DeltaChainStart: chainStart, DeltaSeq: rs.seq}, nil
	}
	rewritePKCols = func(context.Context, string) (func(string, string) ([]metadata.ColumnMeta, error), func(), error) {
		return func(string, string) ([]metadata.ColumnMeta, error) {
			return []metadata.ColumnMeta{{Name: "id", DataType: "int"}}, nil
		}, func() {}, nil
	}
	planRewrite = func(_ context.Context, in reconstruct.RewritePlanInput) (*reconstruct.RewritePlan, error) {
		rs.mu.Lock()
		rs.plans = append(rs.plans, in.Table)
		rs.floors = append(rs.floors, in.ChainStartFloor)
		rs.lags = append(rs.lags, in.MaxLag)
		notDue, refused := rs.notDue[in.Table], rs.refused[in.Table]
		rs.mu.Unlock()
		if in.MaxLag <= 0 {
			t.Errorf("planned %s with no lag bound", in.Table)
		}
		if refused {
			return nil, fmt.Errorf("%w: a hard reason", reconstruct.ErrRewriteRefused)
		}
		p := &reconstruct.RewritePlan{Schema: in.Schema, Table: in.Table, BasePath: in.BasePath}
		if !notDue {
			p.Due = "past 70% of the line"
		}
		return p, nil
	}
	stageRewrite = func(ctx context.Context, plan *reconstruct.RewritePlan, cfg reconstruct.StageConfig) (string, error) {
		rs.mu.Lock()
		rs.calls = append(rs.calls, rewriteStageCall{table: plan.Table, cfg: cfg, tuning: duckdbutil.DefaultTuningFor(ctx)})
		err, boom, seq := rs.err, rs.panic, rs.seq
		rs.mu.Unlock()
		if rs.entered != nil {
			rs.entered <- struct{}{}
			<-rs.release
		}
		if boom {
			panic("boom in the stage")
		}
		if err != nil {
			return "", err
		}
		dir := filepath.Join(cfg.Root, plan.Schema, plan.Table, rewriteStageNameAt(seq))
		writeSnapshotFiles(t, dir, baseline.SuccessMarker)
		return dir, nil
	}
	sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
	sup.gate = newHeavyGate()
	sup.tableDeltas, sup.rewriteJob = true, true
	// What the cycle before the job decided (rewriteStaging).
	lag, _ := rewriteMaxLagFor(rewriteTestInterval)
	req := refreshRequest{ServerID: "s", ServerName: "s", BaselineDir: local, TableDeltas: true,
		rewriteOut: &rewriteCycle{lag: lag}}
	return sup, req, rs
}

func stagedTables(calls []rewriteStageCall) []string {
	var out []string
	for _, c := range calls {
		out = append(out, c.table)
	}
	sort.Strings(out)
	return out
}

func TestRewriteJob_stagesTheDueTablesInTheCheckBudget(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders", "items", "quiet")
	rs.notDue["quiet"] = true
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	calls := rs.Calls()
	if got := stagedTables(calls); strings.Join(got, ",") != "items,orders" {
		t.Fatalf("staged %v, want items and orders (quiet is not due)", got)
	}
	b, _ := processBudget()
	root := filepath.Join(resolveFolder(req.BaselineDir), baseline.RewriteDirName)
	for _, c := range calls {
		if c.cfg.Root != root {
			t.Errorf("%s staged under %s, want %s", c.table, c.cfg.Root, root)
		}
		// The check lane's budget for one session, never the snapshot lane's
		// and never DuckDB's 4 GB default.
		if c.cfg.DuckDBTuning != b.checkSolo || c.tuning != b.checkSolo {
			t.Errorf("%s staged with %+v (ctx %+v), want the check lane's %+v", c.table, c.cfg.DuckDBTuning, c.tuning, b.checkSolo)
		}
		if c.cfg.SpaceCheck == nil {
			t.Errorf("%s staged with no disk check", c.table)
		}
	}
	// A stage of the chain is waiting: the next run does not make another.
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 2 {
		t.Errorf("a second run staged again: %d stages", n)
	}
}

// The disk check handed to StageRewrite is the snapshots' one: it refuses
// when the folder's disk cannot hold what the stage asks for.
func TestRewriteJob_diskCheckRefusesAndWaitsAnHour(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	logs := captureSlogFor(t)
	prevDisk := diskSpaceFn
	t.Cleanup(func() { diskSpaceFn = prevDisk })
	diskSpaceFn = func(string) (uint64, uint64, error) { return 10 << 20, 100 << 30, nil }
	rs.err = nil
	stageWithCheck := stageRewrite
	stageRewrite = func(ctx context.Context, plan *reconstruct.RewritePlan, cfg reconstruct.StageConfig) (string, error) {
		if cfg.SpaceCheck == nil {
			return stageWithCheck(ctx, plan, cfg)
		}
		if err := cfg.SpaceCheck(cfg.Root, 2<<30); err != nil {
			rs.mu.Lock()
			rs.calls = append(rs.calls, rewriteStageCall{table: plan.Table, cfg: cfg})
			rs.mu.Unlock()
			return "", fmt.Errorf("stage the rewrite: %w", err)
		}
		return stageWithCheck(ctx, plan, cfg)
	}
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if _, err := os.Stat(filepath.Join(rewriteDirFor(req.BaselineDir), "shop", "orders", rewriteStageName())); err == nil {
		t.Fatal("staged with no room on the disk")
	}
	key := rewriteTableKey(resolveFolder(req.BaselineDir), "shop", "orders")
	until := func() time.Duration {
		sup.mu.Lock()
		defer sup.mu.Unlock()
		return time.Until(sup.rewriteHolds[key].until)
	}
	if d := until(); d < 50*time.Minute || d > time.Hour {
		t.Fatalf("a disk refusal is tried again in %s, want about an hour", d)
	}
	// On by default, the refusal is news, not a fault: the refresh had room.
	if lvl := levelOf(logs.String(), "not enough disk for the table's rewrite"); lvl != "INFO" {
		t.Errorf("disk refusal at %q, want INFO when the job is on by default:\n%s", lvl, logs.String())
	}
	n := len(rs.Calls())
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if len(rs.Calls()) != n {
		t.Error("the table was tried again before its wait ended")
	}
	// Once the wait is over, the same refusal again waits twice as long, at
	// the next pair too: the wait belongs to the chain.
	expireHold(sup, key)
	rs.mu.Lock()
	rs.seq = 2
	rs.mu.Unlock()
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if len(rs.Calls()) != n+1 {
		t.Fatal("the table was not tried again after its wait")
	}
	if d := until(); d < 110*time.Minute || d > 2*time.Hour {
		t.Fatalf("a second refusal in a row is tried again in %s, want about two hours", d)
	}
}

// expireHold ends the wait of key's hold, as the passing of time would.
func expireHold(sup *baselineSupervisor, key string) {
	sup.mu.Lock()
	defer sup.mu.Unlock()
	h := sup.rewriteHolds[key]
	h.until = time.Now().Add(-time.Second)
	sup.rewriteHolds[key] = h
}

func TestRewriteJob_offWithoutTheFlagDeltasOrABound(t *testing.T) {
	for _, tc := range []struct {
		name     string
		set      func(*baselineSupervisor, *refreshRequest)
		interval time.Duration
	}{
		{"flag off", func(s *baselineSupervisor, _ *refreshRequest) { s.rewriteJob = false }, rewriteTestInterval},
		{"deltas off", func(_ *baselineSupervisor, r *refreshRequest) { r.TableDeltas = false }, rewriteTestInterval},
		{"a bucket", func(_ *baselineSupervisor, r *refreshRequest) { r.BaselineDir = "s3://b/p" }, rewriteTestInterval},
		{"no cycle before it", func(_ *baselineSupervisor, r *refreshRequest) { r.rewriteOut = nil }, 0},
		{"a zero bound", func(_ *baselineSupervisor, r *refreshRequest) { r.rewriteOut = &rewriteCycle{} }, 0},
		{"a negative bound", func(_ *baselineSupervisor, r *refreshRequest) { r.rewriteOut = &rewriteCycle{lag: -time.Minute} }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sup, req, rs := rewriteRig(t, "orders")
			tc.set(sup, &req)
			sup.maybeRewrite(req)
			sup.postRefresh.Wait()
			if len(rs.Plans()) != 0 || len(rs.Calls()) != 0 {
				t.Errorf("planned %v and staged %v", rs.Plans(), stagedTables(rs.Calls()))
			}
		})
	}
}

// It stands aside for a compaction of the server and for a resolve pass of
// the folder, which merge nearly the same files.
func TestRewriteJob_standsAsideForCompactionAndResolve(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*baselineSupervisor, refreshRequest)
	}{
		{"compaction", func(s *baselineSupervisor, r refreshRequest) {
			s.compacts[r.ServerID] = &console.BaselineStatus{State: "running"}
		}},
		{"resolve", func(s *baselineSupervisor, r refreshRequest) { s.resolving[resolveFolder(r.BaselineDir)] = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sup, req, rs := rewriteRig(t, "orders")
			tc.set(sup, req)
			sup.maybeRewrite(req)
			sup.postRefresh.Wait()
			if len(rs.Plans()) != 0 {
				t.Errorf("planned %v while a %s ran", rs.Plans(), tc.name)
			}
		})
	}
}

// A job that cannot get the check lane at once does not start: the table is
// rewritten in the refresh, as before.
func TestRewriteJob_doesNotStartWithoutTheLane(t *testing.T) {
	for _, lane := range []heavyLane{laneCheck, laneSnapshot} {
		t.Run(fmt.Sprint(lane), func(t *testing.T) {
			sup, req, rs := rewriteRig(t, "orders")
			rel := mustAcquire(t, sup.gate, lane)
			done := make(chan struct{})
			go func() {
				sup.maybeRewrite(req)
				sup.postRefresh.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the job waited for the lane")
			}
			rel()
			if len(rs.Calls()) != 0 {
				t.Errorf("staged %v without the lane", stagedTables(rs.Calls()))
			}
		})
	}
}

// While a stage runs: maybeRewrite has returned (the refresh's goroutine goes
// on), a refresh's fold gets the snapshot lane at once, a check table waits,
// the folder's cleanup is held, a second run does not start, and the sweep
// leaves the table's staging directory alone.
func TestRewriteJob_whileAStageRuns(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	rs.entered, rs.release = make(chan struct{}, 1), make(chan struct{})
	returned := make(chan struct{})
	go func() { sup.maybeRewrite(req); close(returned) }()
	select {
	case <-rs.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the stage never started")
	}
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("maybeRewrite held the refresh's goroutine for the stage")
	}
	got, _ := acquireAsync(t, sup.gate, context.Background(), laneSnapshot, nil)
	within(t, got, "a refresh's fold while the job stages")()
	check, _ := acquireAsync(t, sup.gate, context.Background(), laneCheck, nil)
	notYet(t, check, "a check table while the job stages")
	if r := baseline.Reading(req.BaselineDir); r == "" {
		t.Error("the folder's cleanup is not held while the job reads its snapshot")
	}
	sup.maybeRewrite(req)
	tableDir := filepath.Join(rewriteDirFor(req.BaselineDir), "shop", "orders")
	unfinished := filepath.Join(tableDir, reconstruct.SnapshotDirName(chainStart)+"-000000")
	if err := os.MkdirAll(unfinished, 0o755); err != nil {
		t.Fatal(err)
	}
	sup.sweepRewriteStaging(req, rewriteTestInterval)
	if _, err := os.Stat(unfinished); err != nil {
		t.Error("the sweep removed a directory of the table the job is staging")
	}
	close(rs.release)
	sup.postRefresh.Wait()
	within(t, check, "the check table after the job")()
	if n := len(rs.Calls()); n != 1 {
		t.Errorf("%d stages, want 1: a second run started beside the first", n)
	}
	if r := baseline.Reading(req.BaselineDir); r != "" {
		t.Errorf("the folder's cleanup is still held after the job: %s", r)
	}
	sup.mu.Lock()
	defer sup.mu.Unlock()
	if len(sup.rewriteRuns) != 0 || len(sup.rewriteLive) != 0 {
		t.Errorf("claims left after the run: runs %v, tables %v", sup.rewriteRuns, sup.rewriteLive)
	}
}

// A panic in a stage is logged and ends the run; nothing stays claimed, the
// folder's cleanup is let go, and the next run stages again.
func TestRewriteJob_panicLeavesNothingStuck(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	rs.panic = true
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if r := baseline.Reading(req.BaselineDir); r != "" {
		t.Errorf("the folder's cleanup is still held after a panic: %s", r)
	}
	sup.mu.Lock()
	runs, live := len(sup.rewriteRuns), len(sup.rewriteLive)
	sup.mu.Unlock()
	if runs != 0 || live != 0 {
		t.Fatalf("claims left after a panic: %d runs, %d tables", runs, live)
	}
	if rel, ok := sup.gate.tryAcquire(laneCheck); !ok {
		t.Fatal("the check lane is still held after a panic")
	} else {
		rel()
	}
	rs.mu.Lock()
	rs.panic = false
	rs.mu.Unlock()
	// Held back like a failure: a panic that repeats is not a stack every
	// cycle.
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 1 {
		t.Fatalf("%d stages, want 1: the table was tried again right after a panic", n)
	}
	key := rewriteTableKey(resolveFolder(req.BaselineDir), "shop", "orders")
	sup.mu.Lock()
	wait := time.Until(sup.rewriteHolds[key].until)
	sup.mu.Unlock()
	if wait < 50*time.Minute {
		t.Fatalf("after a panic the table waits %s, want about an hour", wait)
	}
	expireHold(sup, key)
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 2 {
		t.Errorf("%d stages, want 2: the run after the wait did not stage", n)
	}
}

// A stage of the same chain and pair already there is not a failure; a hard
// refusal is not tried, and neither waits an hour.
func TestRewriteJob_stagedAlreadyAndRefusedAreNoFailure(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders", "items")
	rs.refused["items"] = true
	rs.err = fmt.Errorf("%w: there", reconstruct.ErrRewriteStaged)
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if got := stagedTables(rs.Calls()); strings.Join(got, ",") != "orders" {
		t.Fatalf("staged %v, want orders only (items is refused)", got)
	}
	sup.mu.Lock()
	n := len(sup.rewriteHolds)
	sup.mu.Unlock()
	if n != 0 {
		t.Errorf("%d tables wait to be tried again", n)
	}
}

// The bound on a stage's age (FullTableConfig.RewriteMaxLag) from the refresh
// interval: a stage made right after one refresh and finished within the
// job's allowance is taken by the next, and the window the adopting refresh
// reads stays inside what the index must keep for table deltas.
func TestRewriteMaxLagFor_fitsTheIntervalAndTheRetention(t *testing.T) {
	for _, iv := range []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, 30 * time.Minute,
		time.Hour, 6 * time.Hour, 12 * time.Hour, 23 * time.Hour} {
		lag, ok := rewriteMaxLagFor(iv)
		if !ok {
			t.Errorf("%s: no bound", iv)
			continue
		}
		if lag < iv+rewriteJobAllowance || lag < reconstruct.DefaultRewriteMaxLag {
			t.Errorf("%s: bound %s, under one interval plus the job's %s", iv, lag, rewriteJobAllowance)
		}
		must, _, ok := minRetainForTableDeltas(iv)
		if !ok || lag >= must {
			t.Errorf("%s: bound %s, not under the retention table deltas need (%s)", iv, lag, must)
		}
		if lag >= reconstruct.TableDeltaMaxAge {
			t.Errorf("%s: bound %s, past the chain age rule", iv, lag)
		}
	}
	// The default of 15 minutes would leave a 15-minute refresh no room for
	// the stage itself.
	if lag, _ := rewriteMaxLagFor(15 * time.Minute); lag <= 15*time.Minute+5*time.Minute {
		t.Errorf("a 15-minute refresh gets a bound of %s, too short for a five-minute stage", lag)
	}
	for _, iv := range []time.Duration{0, -time.Minute, reconstruct.TableDeltaMaxAge, 48 * time.Hour} {
		if lag, ok := rewriteMaxLagFor(iv); ok {
			t.Errorf("%s: bound %s, want none", iv, lag)
		}
	}
}

// The staged root reaches only the periodic refresh's fold, with table deltas
// and the flag on, over a local folder the fold reads.
func TestStagedRoot_onlyOnThePeriodicRefresh(t *testing.T) {
	sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
	dir := t.TempDir()
	req := refreshRequest{ServerID: "s", BaselineDir: dir, TableDeltas: true}
	at := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)

	sup.tableDeltas, sup.rewriteJob = true, true
	root, lag := sup.rewriteStaging(req, rewriteTestInterval)
	if root != rewriteDirFor(dir) || lag <= 0 {
		t.Fatalf("rewriteStaging = %q %s with deltas and the flag on", root, lag)
	}
	want, _ := rewriteMaxLagFor(rewriteTestInterval)
	if lag != want {
		t.Errorf("lag %s, want %s from the interval", lag, want)
	}
	req.StagedRoot, req.RewriteMaxLag = root, lag
	cfg := refreshFoldConfig(req, at, []string{"shop.orders"})
	if cfg.StagedRoot != root || cfg.RewriteMaxLag != lag {
		t.Errorf("the fold got StagedRoot %q, RewriteMaxLag %s", cfg.StagedRoot, cfg.RewriteMaxLag)
	}
	// A fold that reads the bucket takes none: the stages were folded from
	// the local copy.
	s3 := req
	s3.BaselineS3, s3.FoldSource = "s3://b/p", "s3://b/p"
	if got := refreshFoldConfig(s3, at, nil).StagedRoot; got != "" {
		t.Errorf("a fold from the bucket got StagedRoot %q", got)
	}

	for _, tc := range []struct {
		name         string
		deltas, flag bool
		dir          string
		interval     time.Duration
	}{
		{"flag off", true, false, dir, rewriteTestInterval},
		{"deltas off", false, true, dir, rewriteTestInterval},
		{"a bucket", true, true, "s3://b/p", rewriteTestInterval},
		{"a day apart", true, true, dir, 24 * time.Hour},
	} {
		sup.tableDeltas, sup.rewriteJob = tc.deltas, tc.flag
		r := req
		r.BaselineDir = tc.dir
		if root, lag := sup.rewriteStaging(r, tc.interval); root != "" || lag != 0 {
			t.Errorf("%s: rewriteStaging = %q %s", tc.name, root, lag)
		}
	}
	// A restore builds its own request, which never carries it.
	rr := restoreFoldRequest(console.BaselineRestoreRequest{ServerID: "s", BaselineDir: dir})
	if got := refreshFoldConfig(rr, at, nil); got.StagedRoot != "" || got.RewriteMaxLag != 0 {
		t.Errorf("a restore's fold got StagedRoot %q, RewriteMaxLag %s", got.StagedRoot, got.RewriteMaxLag)
	}
}

// The sweep: what no refresh will take goes, what one may take and what a
// live job writes stays.
func TestSweepRewriteStaging(t *testing.T) {
	host, _ := os.Hostname()
	mk := func(t *testing.T, p string, files ...string) string {
		t.Helper()
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			if err := os.WriteFile(filepath.Join(p, f), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		return p
	}
	exists := func(p string) bool { _, err := os.Stat(p); return err == nil }
	type layout struct {
		finished, unfinished, old, other, dead, held, gone string
	}
	build := func(t *testing.T) (*baselineSupervisor, refreshRequest, layout, func()) {
		sup, req, _ := rewriteRig(t, "orders")
		tableDir := filepath.Join(rewriteDirFor(req.BaselineDir), "shop", "orders")
		var l layout
		l.finished = mk(t, filepath.Join(tableDir, rewriteStageName()), baseline.SuccessMarker)
		l.unfinished = mk(t, filepath.Join(tableDir, reconstruct.SnapshotDirName(chainStart)+"-000000"))
		l.old = mk(t, filepath.Join(tableDir, reconstruct.SnapshotDirName(chainStart.Add(-time.Hour))+"-000003"), baseline.SuccessMarker)
		past := time.Now().Add(-3 * time.Hour)
		if err := os.Chtimes(l.old, past, past); err != nil {
			t.Fatal(err)
		}
		l.other = mk(t, filepath.Join(tableDir, "notes"))
		l.dead = mk(t, filepath.Join(tableDir, "bintrail-compact-v2-"+host+"-111"), "b.parquet")
		l.held = mk(t, filepath.Join(tableDir, "bintrail-compact-v2-"+host+"-222"), "b.parquet")
		f, err := os.Open(l.held)
		if err != nil {
			t.Fatal(err)
		}
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			t.Fatal(err)
		}
		l.gone = mk(t, filepath.Join(rewriteDirFor(req.BaselineDir), "shop", "dropped", rewriteStageName()), baseline.SuccessMarker)
		return sup, req, l, func() { f.Close() }
	}

	// On, after a cycle at the rig's interval recorded its bound: and a cycle
	// a day apart (no bound of its own) sweeps by that same recorded bound,
	// so it does not remove a stage the short cadence would take.
	for _, iv := range []time.Duration{rewriteTestInterval, 24 * time.Hour} {
		t.Run("on, swept at "+iv.String(), func(t *testing.T) {
			sup, req, l, unlock := build(t)
			defer unlock()
			sup.rewriteStaging(req, rewriteTestInterval)
			sup.sweepRewriteStaging(req, iv)
			for p, want := range map[string]bool{l.finished: true, l.unfinished: false, l.old: false, l.other: true,
				l.dead: false, l.held: true, l.gone: false} {
				if exists(p) != want {
					t.Errorf("%s: kept %v, want %v", filepath.Base(p), exists(p), want)
				}
			}
		})
	}
	// No bound recorded yet (no short cycle since the daemon started): a
	// finished stage is kept until the chain age rule, past which no bound of
	// any cadence reaches.
	t.Run("on, no bound recorded", func(t *testing.T) {
		sup, req, l, unlock := build(t)
		defer unlock()
		ancient := mk(t, filepath.Join(filepath.Dir(l.finished), reconstruct.SnapshotDirName(chainStart.Add(-2*time.Hour))+"-000002"), baseline.SuccessMarker)
		past := time.Now().Add(-reconstruct.TableDeltaMaxAge - time.Hour)
		if err := os.Chtimes(ancient, past, past); err != nil {
			t.Fatal(err)
		}
		sup.sweepRewriteStaging(req, 24*time.Hour)
		for p, want := range map[string]bool{l.finished: true, l.old: true, ancient: false, l.unfinished: false, l.gone: false} {
			if exists(p) != want {
				t.Errorf("%s: kept %v, want %v", filepath.Base(p), exists(p), want)
			}
		}
	})
	for _, tc := range []struct {
		name string
		set  func(*baselineSupervisor, *refreshRequest) time.Duration
	}{
		{"flag off", func(s *baselineSupervisor, _ *refreshRequest) time.Duration {
			s.rewriteJob = false
			return rewriteTestInterval
		}},
		{"deltas off", func(_ *baselineSupervisor, r *refreshRequest) time.Duration {
			r.TableDeltas = false
			return rewriteTestInterval
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sup, req, l, unlock := build(t)
			defer unlock()
			iv := tc.set(sup, &req)
			sup.sweepRewriteStaging(req, iv)
			for p, want := range map[string]bool{l.finished: false, l.unfinished: false, l.old: false,
				l.dead: false, l.held: true, l.gone: false} {
				if exists(p) != want {
					t.Errorf("%s: kept %v, want %v", filepath.Base(p), exists(p), want)
				}
			}
		})
	}
	t.Run("a live job's table", func(t *testing.T) {
		sup, req, l, unlock := build(t)
		defer unlock()
		sup.rewriteJob = false
		tableDir := filepath.Dir(l.finished)
		if !sup.claimRewriteTable(tableDir) {
			t.Fatal("claim refused")
		}
		sup.sweepRewriteStaging(req, rewriteTestInterval)
		sup.releaseRewriteTable(tableDir)
		for _, p := range []string{l.finished, l.unfinished, l.old, l.dead} {
			if !exists(p) {
				t.Errorf("%s removed from a table a job is staging", filepath.Base(p))
			}
		}
		if exists(l.gone) {
			t.Error("the other table's stage was kept")
		}
	})
	// Nothing left: the root goes too.
	t.Run("empty root", func(t *testing.T) {
		sup, req, _ := rewriteRig(t, "orders")
		root := mk(t, filepath.Join(rewriteDirFor(req.BaselineDir), "shop", "orders"))
		sup.rewriteJob = false
		sup.sweepRewriteStaging(req, rewriteTestInterval)
		if exists(filepath.Dir(filepath.Dir(root))) {
			t.Error("an empty staging root was kept")
		}
	})
}

// The refresh's published line says how many tables it wrote from a rewrite
// staged outside it, read off the per-table reports.
func TestCountReuse_countsStagedRewritesTaken(t *testing.T) {
	got := countReuse([]*reconstruct.TableReport{
		{Schema: "shop", Table: "orders", DeltaStagedAdopted: "/b/.rewrite/shop/orders/x"},
		{Schema: "shop", Table: "items"},
		nil,
	})
	if got.stagedAdopted != 1 {
		t.Errorf("stagedAdopted = %d, want 1", got.stagedAdopted)
	}
}

// One run per folder: a refresh that lands while a run stages one table does
// not start a second run, which would plan the folder's other tables beside
// it (and give up on each at the lane).
func TestRewriteJob_oneRunPerFolder(t *testing.T) {
	sup, req, rs := rewriteRig(t, "items", "orders")
	rs.entered, rs.release = make(chan struct{}, 2), make(chan struct{})
	sup.maybeRewrite(req)
	select {
	case <-rs.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the stage never started")
	}
	before := len(rs.Plans())
	sup.maybeRewrite(req)
	time.Sleep(100 * time.Millisecond) // a second run would have planned by now
	if after := len(rs.Plans()); after != before {
		t.Errorf("a second run planned %v beside the first", rs.Plans()[before:])
	}
	close(rs.release)
	sup.postRefresh.Wait()
}

// The daemon's own entry point, as the schedule and the interval loop call
// it (with no TableDeltas on the request): the cycle sweeps the staging root
// at its top, hands its fold the staged root and the lag bound of its
// interval, and once the refresh is done the job runs, planning with the
// chain start line that fold used.
func TestTriggerRefresh_wiresTheRewriteJob(t *testing.T) {
	for _, flag := range []bool{true, false} {
		t.Run(fmt.Sprintf("flag=%v", flag), func(t *testing.T) {
			folds := probeFolds(t)
			mark := indexMark{events: 100, schemaChanges: 7}
			stubIndexMark(t, &mark, true)
			stubBucketListing(t)
			stubCoverage(t, true, true)
			stubLiveFloor(t, time.Now().Add(-12*time.Hour), true)
			stubReadsFrom(t, chainStart, nil)
			sup, req, rs := rewriteRig(t, "orders")
			t.Cleanup(sup.postRefresh.Wait)
			sup.rewriteJob = flag
			sup.retainInForce = func() time.Duration { return 12 * time.Hour }
			// As the daemon builds it: no TableDeltas and nothing decided for
			// the job yet; the cycle decides that.
			req.TableDeltas, req.rewriteOut = false, nil
			unfinished := filepath.Join(rewriteDirFor(req.BaselineDir), "shop", "orders", reconstruct.SnapshotDirName(chainStart)+"-000000")
			if err := os.MkdirAll(unfinished, 0o755); err != nil {
				t.Fatal(err)
			}
			const interval = 5 * time.Minute
			if _, err := sup.TriggerRefresh(req, interval); err != nil {
				t.Fatal(err)
			}
			waitForTerminalState(t, func() console.BaselineStatus { return sup.RefreshStatus("s") })
			sup.postRefresh.Wait()
			if _, err := os.Stat(unfinished); !os.IsNotExist(err) {
				t.Error("the cycle did not sweep an unfinished stage")
			}
			cfgs := folds.all()
			if len(cfgs) != 1 {
				t.Fatalf("folded %d times", len(cfgs))
			}
			if !flag {
				if cfgs[0].StagedRoot != "" || cfgs[0].RewriteMaxLag != 0 || len(rs.Plans()) != 0 {
					t.Errorf("flag off: StagedRoot %q, RewriteMaxLag %s, plans %v", cfgs[0].StagedRoot, cfgs[0].RewriteMaxLag, rs.Plans())
				}
				return
			}
			lag, _ := rewriteMaxLagFor(interval)
			if cfgs[0].StagedRoot != rewriteDirFor(req.BaselineDir) || cfgs[0].RewriteMaxLag != lag {
				t.Errorf("the fold got StagedRoot %q, RewriteMaxLag %s; want %s, %s",
					cfgs[0].StagedRoot, cfgs[0].RewriteMaxLag, rewriteDirFor(req.BaselineDir), lag)
			}
			if got := stagedTables(rs.Calls()); len(got) != 1 {
				t.Fatalf("the job staged %v after the refresh, want orders", got)
			}
			rs.mu.Lock()
			floors := append([]time.Time(nil), rs.floors...)
			rs.mu.Unlock()
			rs.mu.Lock()
			lags := append([]time.Duration(nil), rs.lags...)
			rs.mu.Unlock()
			// One value for the plan and the adoption.
			if len(lags) != 1 || lags[0] != cfgs[0].RewriteMaxLag {
				t.Errorf("the job planned with lag bound %v, the refresh adopts by %s", lags, cfgs[0].RewriteMaxLag)
			}
			if cfgs[0].ChainStartFloor.IsZero() || len(floors) != 1 || !floors[0].Equal(cfgs[0].ChainStartFloor) {
				t.Errorf("the job planned with chain start line %v, the refresh folded with %s", floors, cfgs[0].ChainStartFloor)
			}
		})
	}
}

// An interval that leaves no bound (a day apart or more) turns the job off for
// An interval that leaves no bound (a day apart or more) keeps the job off
// after those refreshes and says so once per server and interval, at Warn
// when the operator asked for the job and at Info when it is on by default
// (a daily schedule is the console's default one). Another interval of the same server with a
// bound is not affected, and is not told the job is off.
func TestRewriteStaging_noBoundIsSaidOncePerInterval(t *testing.T) {
	logs := captureSlogFor(t)
	sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
	sup.tableDeltas, sup.rewriteJob, sup.rewriteJobAsked = true, true, true
	req := refreshRequest{ServerID: "s", ServerName: "shop", BaselineDir: t.TempDir()}
	const said = "rewrite job: not run after refreshes at this interval"
	for range 3 {
		if root, lag := sup.rewriteStaging(req, 24*time.Hour); root != "" || lag != 0 {
			t.Fatalf("rewriteStaging = %q %s at a day apart", root, lag)
		}
		if root, lag := sup.rewriteStaging(req, rewriteTestInterval); root == "" || lag <= 0 {
			t.Fatalf("rewriteStaging = %q %s at %s", root, lag, rewriteTestInterval)
		}
	}
	out := logs.String()
	t.Logf("%s", out)
	if n := strings.Count(out, said); n != 1 {
		t.Errorf("said %d times, want once", n)
	}
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "interval=24h0m0s") {
		t.Errorf("the line is not a Warn naming the interval: %s", out)
	}
	if strings.Contains(out, "interval=15m0s") {
		t.Errorf("the interval with a bound was told the job is off: %s", out)
	}
	// Another long interval of the same server, and another server, are told.
	sup.rewriteStaging(req, 48*time.Hour)
	req.ServerID = "t"
	sup.rewriteStaging(req, 24*time.Hour)
	if n := strings.Count(logs.String(), said); n != 3 {
		t.Errorf("%d lines, want one per server and interval (3)", n)
	}

	// On by default, not asked for: the same line, at Info.
	quiet := captureSlogFor(t)
	sup.rewriteJobAsked = false
	req.ServerID = "u"
	sup.rewriteStaging(req, 24*time.Hour)
	out = quiet.String()
	if !strings.Contains(out, said) || !strings.Contains(out, "level=INFO") || strings.Contains(out, "level=WARN") {
		t.Errorf("not asked for: want the line at Info only: %s", out)
	}
}
