package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// The rewrite job's failure handling and its coordination with the refresh's
// cadences (#3681, step 4b, review).

// refreshRigFor stubs what a refresh cycle reads besides the fold, as the
// wiring tests do, so TriggerRefresh can run the cycle and the job after it.
func refreshRigFor(t *testing.T, sup *baselineSupervisor) *foldProbe {
	t.Helper()
	folds := probeFolds(t)
	// The index moves before every read of its mark, so no cycle is skipped
	// for nothing having been indexed.
	mark := &indexMark{events: 100, schemaChanges: 7}
	prevMark := readIndexMark
	t.Cleanup(func() { readIndexMark = prevMark })
	var markMu sync.Mutex
	readIndexMark = func(context.Context, string) (indexMark, error) {
		markMu.Lock()
		defer markMu.Unlock()
		mark.events++
		return *mark, nil
	}
	stubBucketListing(t)
	stubCoverage(t, true, true)
	stubLiveFloor(t, time.Now().Add(-12*time.Hour), true)
	stubReadsFrom(t, chainStart, nil)
	sup.retainInForce = func() time.Duration { return 12 * time.Hour }
	t.Cleanup(sup.postRefresh.Wait)
	return folds
}

// cycle runs one refresh cycle at interval through the daemon's entry point
// and waits for it and for the job after it.
func cycle(t *testing.T, sup *baselineSupervisor, req refreshRequest, interval time.Duration) console.BaselineStatus {
	t.Helper()
	// As the daemon builds it: the cycle decides what the job gets.
	req.TableDeltas, req.rewriteOut = false, nil
	if _, err := sup.TriggerRefresh(req, interval); err != nil {
		t.Fatal(err)
	}
	st := waitForTerminalState(t, func() console.BaselineStatus { return sup.RefreshStatus(req.ServerID) })
	sup.postRefresh.Wait()
	return st
}

// A refresh that took a stage and failed on it (the fold's table failure is a
// reconstruct.StagedAdoptionError): the job right after it does not stage the
// same chain at the same pair, which the next refresh would take and fail on
// the same way. A new pair, once the wait is over, is staged again.
func TestTriggerRefresh_aFailedAdoptionIsNotStagedAgain(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	refreshRigFor(t, sup)
	prevFold := foldTables
	t.Cleanup(func() { foldTables = prevFold })
	foldTables = func(_ context.Context, cfg reconstruct.FullTableConfig) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
		if cfg.StagedRoot == "" {
			t.Error("the fold was handed no staged root")
		}
		return nil, []reconstruct.TableFailure{{Schema: "shop", Table: "orders", Err: fmt.Errorf("fold: %w",
				&reconstruct.StagedAdoptionError{Schema: "shop", Table: "orders", ChainStart: chainStart, Seq: 1, Err: errors.New("pair 0 cannot be written")})}},
			errors.New("1 table failed")
	}
	req.TableDeltas = false
	logs := captureSlogDebug(t)
	if st := cycle(t, sup, req, rewriteTestInterval); st.State != "failed" {
		t.Fatalf("the refresh = %+v, want failed", st)
	}
	if n := len(rs.Calls()); n != 0 {
		t.Fatalf("the job staged the chain at the pair whose stage the refresh failed on (%d stages)", n)
	}
	// The job did run after the refresh, and left the table for that reason.
	if !strings.Contains(logs.String(), "at pair 1 was found wrong or failed the refresh that took it") {
		t.Fatalf("the job did not look at the table after the failed refresh:\n%s", logs.String())
	}
	key := rewriteTableKey(resolveFolder(req.BaselineDir), "shop", "orders")
	// Not by the wait alone: at the same pair it is not staged after it either.
	expireHold(sup, key)
	jobReq := req
	jobReq.TableDeltas = true
	jobReq.rewriteOut = &rewriteCycle{lag: time.Hour}
	sup.maybeRewrite(jobReq)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 0 {
		t.Fatalf("staged again at the same pair after the wait (%d stages)", n)
	}
	rs.mu.Lock()
	rs.seq = 2
	rs.mu.Unlock()
	sup.maybeRewrite(jobReq)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 1 {
		t.Fatalf("a new pair after the wait was not staged (%d stages)", n)
	}
}

// An integrity finding (reconstruct.ErrRewriteMismatch) is an Error that says
// so, and the same chain at the same pair is never staged again; the next
// pair is, once the wait is over.
func TestRewriteJob_anIntegrityFindingIsNotRetriedAtThatPair(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	logs := captureSlogFor(t)
	rs.err = fmt.Errorf("stage a rewrite: %w: the rewritten file holds 4 rows, and pair 1 records 5", reconstruct.ErrRewriteMismatch)
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	out := logs.String()
	t.Logf("%s", out)
	if !strings.Contains(out, "level=ERROR") || !strings.Contains(out, "integrity finding") {
		t.Fatalf("the finding is not an Error saying it is one: %s", out)
	}
	key := rewriteTableKey(resolveFolder(req.BaselineDir), "shop", "orders")
	expireHold(sup, key)
	rs.mu.Lock()
	rs.err = nil
	rs.mu.Unlock()
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 1 {
		t.Fatalf("the same pair was staged again after an integrity finding (%d stages)", n)
	}
	rs.mu.Lock()
	rs.seq = 2
	rs.mu.Unlock()
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 2 {
		t.Fatalf("the next pair was not staged (%d stages)", n)
	}
}

func TestRewriteBackoff_doublesUpToTheCap(t *testing.T) {
	want := []time.Duration{time.Hour, 2 * time.Hour, 4 * time.Hour, 8 * time.Hour, 16 * time.Hour, 24 * time.Hour, 24 * time.Hour}
	for i, w := range want {
		if got := rewriteBackoff(i + 1); got != w {
			t.Errorf("rewriteBackoff(%d) = %s, want %s", i+1, got, w)
		}
	}
	// A new chain starts clean.
	sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
	sup.holdRewrite("k", chainStart, 1, false)
	sup.holdRewrite("k", chainStart, 1, false)
	if w := sup.holdRewrite("k", chainStart.Add(time.Hour), 1, false); w != time.Hour {
		t.Errorf("a new chain's first failure waits %s, want an hour", w)
	}
	if why := sup.rewriteHeld("k", chainStart, 1); why != "" {
		t.Errorf("a hold of another chain still holds: %s", why)
	}
}

// A server refreshed at two cadences: after the short one the job stages a
// table; a cycle a day apart (no bound of its own) neither runs the job nor
// sweeps the stage away; the next short cycle hands its fold the staged root
// with the stage still there. The job plans with the bound of the cycle that
// just ran.
func TestTwoCadences_aLongCycleKeepsTheShortOnesStage(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	folds := refreshRigFor(t, sup)
	logs := captureSlogFor(t)
	req.TableDeltas = false
	root := rewriteDirFor(req.BaselineDir)
	stage := filepath.Join(root, "shop", "orders", rewriteStageName())

	cycle(t, sup, req, rewriteTestInterval)
	if _, err := os.Stat(filepath.Join(stage, baseline.SuccessMarker)); err != nil {
		t.Fatalf("the job did not stage after the short cycle: %v", err)
	}
	cycle(t, sup, req, 24*time.Hour)
	if _, err := os.Stat(stage); err != nil {
		t.Fatalf("the cycle a day apart swept the stage the short cycle takes: %v", err)
	}
	cycle(t, sup, req, rewriteTestInterval)
	if _, err := os.Stat(stage); err != nil {
		t.Fatalf("the stage is gone before the short cycle could take it: %v", err)
	}
	cfgs := folds.all()
	if len(cfgs) != 3 {
		t.Fatalf("folded %d times", len(cfgs))
	}
	lag, _ := rewriteMaxLagFor(rewriteTestInterval)
	if cfgs[1].StagedRoot != "" || cfgs[2].StagedRoot != root || cfgs[2].RewriteMaxLag != lag {
		t.Errorf("staged roots %q, %q (lag %s), want none a day apart and %s with %s after",
			cfgs[1].StagedRoot, cfgs[2].StagedRoot, cfgs[2].RewriteMaxLag, root, lag)
	}
	rs.mu.Lock()
	lags := append([]time.Duration(nil), rs.lags...)
	rs.mu.Unlock()
	if len(lags) != 1 || lags[0] != lag {
		t.Errorf("the job planned with %v, want once with the short cycle's %s", lags, lag)
	}
	var off []string
	for _, l := range strings.Split(logs.String(), "\n") {
		if strings.Contains(l, "not run after refreshes at this interval") {
			off = append(off, l)
		}
	}
	if len(off) != 1 || !strings.Contains(off[0], "interval=24h0m0s") {
		t.Errorf("want one line, for the day-apart cadence only: %q", off)
	}
}

// A panic after the folder is claimed and its read taken, before the run's
// goroutine: neither is left held, and the folder's job waits like after a
// failure.
func TestRewriteJob_aPanicBeforeTheLaunchFreesTheFolder(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	prev := rewriteBeforeLaunch
	t.Cleanup(func() { rewriteBeforeLaunch = prev })
	rewriteBeforeLaunch = func() { panic("boom before the launch") }
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if r := baseline.Reading(req.BaselineDir); r != "" {
		t.Errorf("the folder's cleanup is still held: %s", r)
	}
	folder := resolveFolder(req.BaselineDir)
	sup.mu.Lock()
	runs := len(sup.rewriteRuns)
	wait := time.Until(sup.rewriteHolds[folder].until)
	sup.mu.Unlock()
	if runs != 0 {
		t.Fatalf("the folder is still claimed after a panic")
	}
	if wait < 50*time.Minute {
		t.Errorf("after a panic the folder's job waits %s, want about an hour", wait)
	}
	rewriteBeforeLaunch = prev
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 0 {
		t.Fatalf("the job ran right after a panic (%d stages)", n)
	}
	expireHold(sup, folder)
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 1 {
		t.Fatalf("the job did not run after the wait (%d stages)", n)
	}
}

// A folder another server writes too (#1684): no plan, no claim, no read, no
// staged root for the fold, and the sweep leaves its staging alone even with
// the job off. Alone in its folder again, the server stages.
func TestRewriteJob_refusesASharedFolder(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	reg := testRegistryWithEntries(t,
		console.ServerEntry{Name: "s", DSN: "dsn-s", BaselineDir: req.BaselineDir},
		console.ServerEntry{Name: "t", DSN: "dsn-t", BaselineDir: req.BaselineDir},
	)
	sup.reg = reg
	req.ServerID = reg.List()[0].ID
	read := make(chan string, 1)
	prev := rewriteBeforeLaunch
	t.Cleanup(func() { rewriteBeforeLaunch = prev })
	rewriteBeforeLaunch = func() {
		select {
		case read <- baseline.Reading(req.BaselineDir):
		default:
		}
	}
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	sup.mu.Lock()
	runs := len(sup.rewriteRuns)
	sup.mu.Unlock()
	if len(rs.Plans()) != 0 || runs != 0 || len(read) != 0 {
		t.Fatalf("a shared folder: plans %v, runs %d, read taken %v", rs.Plans(), runs, len(read) != 0)
	}
	if root, lag := sup.rewriteStaging(req, rewriteTestInterval); root != "" || lag != 0 {
		t.Errorf("a shared folder's fold is handed staged root %q", root)
	}
	stage := filepath.Join(rewriteDirFor(req.BaselineDir), "shop", "orders", rewriteStageName())
	writeSnapshotFiles(t, stage, baseline.SuccessMarker)
	sup.rewriteJob = false
	sup.sweepRewriteStaging(req, rewriteTestInterval)
	if _, err := os.Stat(stage); err != nil {
		t.Errorf("the sweep removed a shared folder's staging: %v", err)
	}
	sup.rewriteJob = true
	os.RemoveAll(stage)
	other := reg.List()[1]
	other.BaselineDir = t.TempDir()
	if err := reg.Update(other); err != nil {
		t.Fatal(err)
	}
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 1 {
		t.Fatalf("alone in its folder, the job staged %d times", n)
	}
}

// A job kept from running cycle after cycle (a resolve pass of the folder, the
// check lane busy) says so once at Warn after rewriteBlockedWarnAfter cycles
// in a row, naming why; a run that runs ends the count.
func TestRewriteJob_saysOnceWhenItCannotRunForCycles(t *testing.T) {
	sup, req, _ := rewriteRig(t, "orders")
	logs := captureSlogFor(t)
	folder := resolveFolder(req.BaselineDir)
	const warned = "rewrite job: could not run after several refreshes in a row"
	block := func(n int) {
		sup.mu.Lock()
		sup.resolving = map[string]bool{folder: true}
		sup.mu.Unlock()
		for range n {
			sup.maybeRewrite(req)
		}
		sup.mu.Lock()
		sup.resolving = map[string]bool{}
		sup.mu.Unlock()
	}
	// The run before still going is the job running: never counted.
	sup.mu.Lock()
	sup.rewriteRuns = map[string]bool{folder: true}
	sup.mu.Unlock()
	for range rewriteBlockedWarnAfter + 2 {
		sup.maybeRewrite(req)
	}
	sup.mu.Lock()
	sup.rewriteRuns = nil
	n := sup.rewriteBlocked[req.ServerID]
	sup.mu.Unlock()
	if n != 0 || strings.Contains(logs.String(), warned) {
		t.Fatalf("a run still going counted %d cycles toward the Warn", n)
	}
	block(rewriteBlockedWarnAfter - 1)
	if strings.Contains(logs.String(), warned) {
		t.Fatalf("warned before %d cycles in a row", rewriteBlockedWarnAfter)
	}
	block(3)
	out := logs.String()
	t.Logf("%s", out)
	if n := strings.Count(out, warned); n != 1 || !strings.Contains(out, "a resolve pass of the folder is running") {
		t.Fatalf("%d Warn lines naming why, want one:\n%s", n, out)
	}
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	sup.mu.Lock()
	left := sup.rewriteBlocked[req.ServerID]
	// As if the next refresh took that stage and published it: removing it
	// below is then no discard.
	sup.rewriteHolds = nil
	sup.mu.Unlock()
	if left != 0 {
		t.Fatalf("a run that ran left the count at %d", left)
	}
	// The check lane busy counts too.
	release := mustAcquire(t, sup.gate, laneSnapshot)
	for range rewriteBlockedWarnAfter {
		dir := filepath.Join(rewriteDirFor(req.BaselineDir), "shop", "orders")
		os.RemoveAll(dir)
		sup.maybeRewrite(req)
		sup.postRefresh.Wait()
	}
	release()
	if n := strings.Count(logs.String(), warned); n != 2 || !strings.Contains(logs.String(), "held the check lane") {
		t.Fatalf("%d Warn lines after the lane stayed busy, want 2:\n%s", n, logs.String())
	}
	// The rig's job is on by default, not asked for: the line is Info. Asked
	// for, the same streak is a Warn.
	if levelOf(logs.String(), warned) != "INFO" {
		t.Errorf("on by default, the line is not at Info:\n%s", logs.String())
	}
	asked := captureSlogFor(t)
	sup.mu.Lock()
	sup.rewriteJobAsked, sup.rewriteBlocked = true, nil // a new streak
	sup.mu.Unlock()
	block(rewriteBlockedWarnAfter)
	if levelOf(asked.String(), warned) != "WARN" {
		t.Errorf("asked for, the line is not a Warn:\n%s", asked.String())
	}
}

// A read of some tables again hands its fold no staged root: its window is
// not the periodic one the job's stages are cut to.
func TestStagedRoot_noneForAReread(t *testing.T) {
	sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
	sup.tableDeltas, sup.rewriteJob = true, true
	req := refreshRequest{ServerID: "s", ServerName: "s", BaselineDir: t.TempDir()}
	if root, _ := sup.rewriteStaging(req, rewriteTestInterval); root == "" {
		t.Fatal("fixture: a periodic refresh gets no staged root")
	}
	req.Reread = &rereadOrder{Tables: []string{"shop.orders"}}
	if root, lag := sup.rewriteStaging(req, rewriteTestInterval); root != "" || lag != 0 {
		t.Errorf("a reread is handed staged root %q, lag %s", root, lag)
	}
}

func TestRewriteJobBootLine(t *testing.T) {
	if l := rewriteJobBootLine(true, false); !strings.Contains(l, "table deltas are off") {
		t.Errorf("flag on, deltas off: %q", l)
	}
	for _, c := range [][2]bool{{true, true}, {false, false}, {false, true}} {
		if l := rewriteJobBootLine(c[0], c[1]); l != "" {
			t.Errorf("job %v deltas %v: %q", c[0], c[1], l)
		}
	}
}

// A server whose snapshots are in a bucket is told once that the job does not
// run for it.
func TestRewriteJob_saysOnceItDoesNotRunOnABucket(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	logs := captureSlogFor(t)
	req.BaselineDir = "s3://b/p"
	for range 3 {
		sup.maybeRewrite(req)
	}
	if n := strings.Count(logs.String(), "its snapshots are not in a local folder"); n != 1 || len(rs.Plans()) != 0 {
		t.Errorf("%d lines, plans %v; want one line and no plan", n, rs.Plans())
	}
}

// The staging directory that cannot be read for a reason other than not
// being there (here: the folder is a file, so the path is not a directory)
// is a Warn, not silence; one that is simply not there is quiet.
func TestSweepRewriteStaging_anUnreadableRootWarns(t *testing.T) {
	logs := captureSlogFor(t)
	sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
	sup.tableDeltas, sup.rewriteJob = true, true
	sup.sweepRewriteStaging(refreshRequest{ServerID: "s", ServerName: "s", BaselineDir: t.TempDir(), TableDeltas: true}, rewriteTestInterval)
	if strings.Contains(logs.String(), "staging directory") {
		t.Fatalf("a staging directory that is not there was reported: %s", logs.String())
	}
	file := filepath.Join(t.TempDir(), "snapshots")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	sup.sweepRewriteStaging(refreshRequest{ServerID: "s", ServerName: "s", BaselineDir: file, TableDeltas: true}, rewriteTestInterval)
	if out := logs.String(); !strings.Contains(out, "level=WARN") || !strings.Contains(out, "could not read the staging directory") {
		t.Fatalf("no Warn for an unreadable staging directory: %s", out)
	}
}

// captureSlogDebug is captureSlogFor at Debug.
func captureSlogDebug(t *testing.T) *lockedWriter {
	t.Helper()
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	lw := &lockedWriter{}
	slog.SetDefault(slog.New(slog.NewTextHandler(lw, &slog.HandlerOptions{Level: slog.LevelDebug})))
	return lw
}

// The failure count outlives a stage that was made: an adoption that fails,
// a stage made at the next pair once the wait is over, and that stage's
// adoption failing too waits two hours, not one. A refresh that takes the
// table's stage and publishes ends the count.
func TestTriggerRefresh_aFailedAdoptionAfterAStageWaitsLonger(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	refreshRigFor(t, sup)
	prevFold := foldTables
	t.Cleanup(func() { foldTables = prevFold })
	var foldMu sync.Mutex
	failSeq := 1 // 0: the fold takes the stage and publishes
	foldTables = func(_ context.Context, cfg reconstruct.FullTableConfig) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
		foldMu.Lock()
		seq := failSeq
		foldMu.Unlock()
		if seq == 0 {
			return []*reconstruct.TableReport{{Schema: "shop", Table: "orders", DeltaStagedAdopted: "the stage"}}, nil, nil
		}
		return nil, []reconstruct.TableFailure{{Schema: "shop", Table: "orders", Err: &reconstruct.StagedAdoptionError{
			Schema: "shop", Table: "orders", ChainStart: chainStart, Seq: seq, Err: errors.New("pair 0 cannot be written")}}}, errors.New("1 table failed")
	}
	key := rewriteTableKey(resolveFolder(req.BaselineDir), "shop", "orders")
	hold := func() rewriteHold {
		sup.mu.Lock()
		defer sup.mu.Unlock()
		return sup.rewriteHolds[key]
	}
	cycle(t, sup, req, rewriteTestInterval)
	if w := time.Until(hold().until); w < 50*time.Minute || w > time.Hour {
		t.Fatalf("after the first failed adoption the table waits %s, want about an hour", w)
	}
	expireHold(sup, key)
	rs.mu.Lock()
	rs.seq = 2
	rs.mu.Unlock()
	jobReq := req
	jobReq.rewriteOut = &rewriteCycle{lag: time.Hour}
	sup.maybeRewrite(jobReq)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 1 {
		t.Fatalf("the next pair was not staged (%d stages)", n)
	}
	if h := hold(); h.failures != 1 || !h.until.IsZero() {
		t.Fatalf("after a stage was made the hold is %+v, want the count kept and no wait", h)
	}
	foldMu.Lock()
	failSeq = 2
	foldMu.Unlock()
	cycle(t, sup, req, rewriteTestInterval)
	if w := time.Until(hold().until); w < 110*time.Minute || w > 2*time.Hour {
		t.Fatalf("the second failed adoption in a row waits %s, want about two hours", w)
	}
	foldMu.Lock()
	failSeq = 0
	foldMu.Unlock()
	expireHold(sup, key)
	cycle(t, sup, req, rewriteTestInterval)
	sup.mu.Lock()
	h, left := sup.rewriteHolds[key]
	sup.mu.Unlock()
	if left && h.failures != 0 {
		t.Fatalf("a published adoption left the count: %+v", h)
	}
}

// A stage the job made that is gone with no refresh having taken it (the
// refresh found it too old, or failing a check, and removed it) counts as a
// failure: the job says so and waits instead of rewriting the table again at
// once. A stage a refresh took in a run that did not publish is no discard.
func TestRewriteJob_aDiscardedStageWaits(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	logs := captureSlogFor(t)
	tableDir := filepath.Join(rewriteDirFor(req.BaselineDir), "shop", "orders")
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != 1 {
		t.Fatalf("fixture: %d stages", n)
	}
	if err := os.RemoveAll(tableDir); err != nil {
		t.Fatal(err)
	}
	// A refresh of the server running alongside may have taken the stage
	// and not published yet: nothing is decided, the mark waits.
	sup.mu.Lock()
	if sup.refreshes == nil {
		sup.refreshes = map[string]*console.BaselineStatus{}
	}
	sup.refreshes[req.ServerID] = &console.BaselineStatus{State: "running"}
	sup.mu.Unlock()
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if strings.Contains(logs.String(), "removed without a refresh taking it") {
		t.Fatalf("a stage gone while a refresh runs was counted as a discard:\n%s", logs.String())
	}
	sup.mu.Lock()
	delete(sup.refreshes, req.ServerID)
	sup.rewriteHolds[rewriteTableKey(resolveFolder(req.BaselineDir), "shop", "orders")] = rewriteHold{chainStart: chainStart, pending: true, pendingSeq: 1}
	sup.mu.Unlock()
	if err := os.RemoveAll(tableDir); err != nil {
		t.Fatal(err)
	}
	callsBefore := len(rs.Calls())
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != callsBefore {
		t.Fatalf("a discarded stage was rewritten again at once (%d stages)", n)
	}
	if !strings.Contains(logs.String(), "removed without a refresh taking it") || !strings.Contains(logs.String(), "level=WARN") {
		t.Fatalf("no Warn naming the discard:\n%s", logs.String())
	}
	key := rewriteTableKey(resolveFolder(req.BaselineDir), "shop", "orders")
	sup.mu.Lock()
	w := time.Until(sup.rewriteHolds[key].until)
	sup.mu.Unlock()
	if w < 50*time.Minute {
		t.Fatalf("after a discard the table waits %s, want about an hour", w)
	}
	// Taken by a refresh whose run did not publish: not a discard.
	expireHold(sup, key)
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != callsBefore+1 {
		t.Fatalf("not staged after the wait (%d stages)", n)
	}
	taken := req
	taken.StagedRoot = rewriteDirFor(req.BaselineDir)
	sup.noteAdoptions(taken, []*reconstruct.TableReport{{Schema: "shop", Table: "orders", DeltaStagedAdopted: "the stage"}}, false)
	if err := os.RemoveAll(tableDir); err != nil {
		t.Fatal(err)
	}
	before := strings.Count(logs.String(), "removed without a refresh taking it")
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := len(rs.Calls()); n != callsBefore+2 || strings.Count(logs.String(), "removed without a refresh taking it") != before {
		t.Fatalf("a stage taken by an unpublished run was counted as a discard (%d stages)", n)
	}
}

// A panic in the run's own goroutine, outside any table (here: listing the
// chains): the folder's read and claims are released, the folder waits like
// after a failure, and a clean run after the wait clears it.
func TestRewriteJob_aPanicInTheRunFreesEverything(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	prevList := listSnapshotChains
	listSnapshotChains = func(context.Context, string) (map[string]*baseline.TableDeltaChain, error) {
		panic("boom listing the chains")
	}
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if r := baseline.Reading(req.BaselineDir); r != "" {
		t.Errorf("the folder's cleanup is still held: %s", r)
	}
	folder := resolveFolder(req.BaselineDir)
	sup.mu.Lock()
	runs, live := len(sup.rewriteRuns), len(sup.rewriteLive)
	wait := time.Until(sup.rewriteHolds[folder].until)
	sup.mu.Unlock()
	if runs != 0 || live != 0 {
		t.Fatalf("claims left after a panic: %d runs, %d tables", runs, live)
	}
	if wait < 50*time.Minute || wait > time.Hour {
		t.Fatalf("after a panic the folder waits %s, want about an hour", wait)
	}
	listSnapshotChains = prevList
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if len(rs.Plans()) != 0 {
		t.Fatalf("planned before the wait was over: %v", rs.Plans())
	}
	expireHold(sup, folder)
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if len(rs.Plans()) != 1 {
		t.Fatalf("not planned after the wait: %v", rs.Plans())
	}
	sup.mu.Lock()
	_, still := sup.rewriteHolds[folder]
	sup.mu.Unlock()
	if still {
		t.Error("a clean run left the folder's wait in place")
	}
}

// A cause that lasts (the index's keys cannot be read) is a Warn once per
// streak, not at every run; a run that runs starts a new streak.
func TestRewriteJob_aLastingFailureWarnsOncePerStreak(t *testing.T) {
	sup, req, _ := rewriteRig(t, "orders")
	logs := captureSlogFor(t)
	prevPK := rewritePKCols
	t.Cleanup(func() { rewritePKCols = prevPK })
	rewritePKCols = func(context.Context, string) (func(string, string) ([]metadata.ColumnMeta, error), func(), error) {
		return nil, nil, errors.New("the index is down")
	}
	const said = "could not read the tables' keys from the index"
	for range 3 {
		sup.maybeRewrite(req)
		sup.postRefresh.Wait()
	}
	if n := strings.Count(logs.String(), said); n != 1 {
		t.Fatalf("%d Warns in one streak, want 1", n)
	}
	rewritePKCols = prevPK
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	rewritePKCols = func(context.Context, string) (func(string, string) ([]metadata.ColumnMeta, error), func(), error) {
		return nil, nil, errors.New("the index is down again")
	}
	os.RemoveAll(rewriteDirFor(req.BaselineDir))
	sup.mu.Lock()
	sup.rewriteHolds = nil
	sup.mu.Unlock()
	sup.maybeRewrite(req)
	sup.postRefresh.Wait()
	if n := strings.Count(logs.String(), said); n != 2 {
		t.Fatalf("%d Warns, want a second one for the new streak", n)
	}
}

// The flag reaches the supervisor: BINTRAIL_BASELINE_REWRITE_JOB or
// --baseline-rewrite-job (the flag wins over the env both ways) sets
// upBaselineRewriteJob, which newBaselineSupervisorFromConfig carries, on
// when neither is set; and only the job asked for with table deltas off says
// so at boot.
func TestRewriteJobFlag_reachesTheSupervisor(t *testing.T) {
	prevJob, prevDeltas, prevAsked := upBaselineRewriteJob, upBaselineTableDeltas, upBaselineRewriteJobAsked
	t.Cleanup(func() {
		upBaselineRewriteJob, upBaselineTableDeltas, upBaselineRewriteJobAsked = prevJob, prevDeltas, prevAsked
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for _, tc := range []struct {
		name, env, flag string
		want            bool
	}{
		{"default", "", "", true},
		{"env on", "true", "", true},
		{"env 1", "1", "", true},
		{"env off", "false", "", false},
		{"env 0", "0", "", false},
		{"env typo keeps the default", "ture", "", true},
		{"flag off", "", "false", false},
		{"flag on", "", "true", true},
		{"env on, flag off", "true", "false", false},
		{"env off, flag on", "false", "true", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upBaselineRewriteJob, upBaselineTableDeltas = true, true
			t.Setenv("BINTRAIL_BASELINE_REWRITE_JOB", tc.env)
			cmd := &cobra.Command{Use: "watch"}
			cmd.Flags().BoolVar(&upBaselineRewriteJob, "baseline-rewrite-job", true, "")
			if tc.flag != "" {
				if err := cmd.Flags().Set("baseline-rewrite-job", tc.flag); err != nil {
					t.Fatal(err)
				}
			}
			if err := resolveUpConsoleEnv(cmd); err != nil {
				t.Fatalf("resolveUpConsoleEnv: %v", err)
			}
			if got := newBaselineSupervisorFromConfig(ctx, t.TempDir(), nil).rewriteJob; got != tc.want {
				t.Errorf("rewriteJob = %v, want %v (env %q, flag %q)", got, tc.want, tc.env, tc.flag)
			}
			asked := tc.env != "" || tc.flag != ""
			if upBaselineRewriteJobAsked != asked {
				t.Errorf("asked = %v, want %v (env %q, flag %q)", upBaselineRewriteJobAsked, asked, tc.env, tc.flag)
			}
			if got := newBaselineSupervisorFromConfig(ctx, t.TempDir(), nil).rewriteJobAsked; got != asked {
				t.Errorf("supervisor rewriteJobAsked = %v, want %v", got, asked)
			}
		})
	}
	// The boot Warn is for an operator who asked for the job with table
	// deltas off. On by default, the job is not asked for by someone who only
	// turned table deltas off, and warning them about it would be noise.
	for _, tc := range []struct {
		job, asked, deltas, warn bool
	}{
		{job: true, asked: true, deltas: false, warn: true},
		{job: true, asked: false, deltas: false, warn: false},
		{job: true, asked: true, deltas: true, warn: false},
		{job: true, asked: false, deltas: true, warn: false},
		{job: false, asked: true, deltas: false, warn: false},
	} {
		logs := captureSlogFor(t)
		upBaselineRewriteJob, upBaselineRewriteJobAsked, upBaselineTableDeltas = tc.job, tc.asked, tc.deltas
		newBaselineSupervisorFromConfig(ctx, t.TempDir(), nil)
		warned := strings.Contains(logs.String(), "level=WARN") && strings.Contains(logs.String(), "--baseline-rewrite-job is on but table deltas are off")
		if warned != tc.warn {
			t.Errorf("job %v asked %v deltas %v: boot Warn %v, want %v:\n%s", tc.job, tc.asked, tc.deltas, warned, tc.warn, logs.String())
		}
	}
}

// The real watch flag is on by default and no longer hidden (#3681).
func TestRewriteJobFlag_onByDefault(t *testing.T) {
	f := watchCmd.Flags().Lookup(rewriteJobFlag)
	if f == nil {
		t.Fatal("watch has no --" + rewriteJobFlag)
	}
	if f.DefValue != "true" || f.Hidden {
		t.Errorf("--%s default %q hidden %v, want true and shown", rewriteJobFlag, f.DefValue, f.Hidden)
	}
}

// Through the daemon's own path (TriggerRefresh, the job launched by the
// refresh): a stage made after the first refresh, still there after a second
// one that did not take it, and gone after a third one that did not take it
// either, is counted as discarded once, with the job's Warn and a wait.
func TestTriggerRefresh_aStageTheRefreshDropsWaits(t *testing.T) {
	sup, req, rs := rewriteRig(t, "orders")
	refreshRigFor(t, sup)
	logs := captureSlogFor(t)
	prevFold := foldTables
	t.Cleanup(func() { foldTables = prevFold })
	foldTables = func(context.Context, reconstruct.FullTableConfig) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
		return []*reconstruct.TableReport{{Schema: "shop", Table: "orders"}}, nil, nil
	}
	const said = "removed without a refresh taking it"
	cycle(t, sup, req, rewriteTestInterval)
	if n := len(rs.Calls()); n != 1 {
		t.Fatalf("fixture: %d stages after the first refresh", n)
	}
	// Not taken, still there: the job leaves it and keeps watching it.
	cycle(t, sup, req, rewriteTestInterval)
	if n := len(rs.Calls()); n != 1 || strings.Contains(logs.String(), said) {
		t.Fatalf("a stage still there was counted or remade (%d stages)", n)
	}
	// Dropped by the refresh (as checkStage does for a stage too old).
	if err := os.RemoveAll(filepath.Join(rewriteDirFor(req.BaselineDir), "shop", "orders")); err != nil {
		t.Fatal(err)
	}
	cycle(t, sup, req, rewriteTestInterval)
	if n := len(rs.Calls()); n != 1 || strings.Count(logs.String(), said) != 1 {
		t.Fatalf("after the stage was dropped: %d stages, %d Warns; want no new stage and one Warn\n%s", n, strings.Count(logs.String(), said), logs.String())
	}
	key := rewriteTableKey(resolveFolder(req.BaselineDir), "shop", "orders")
	sup.mu.Lock()
	w := time.Until(sup.rewriteHolds[key].until)
	sup.mu.Unlock()
	if w < 50*time.Minute || w > time.Hour {
		t.Fatalf("the table waits %s, want about an hour", w)
	}
}

// levelOf is the level of the first captured line holding text, "" if none.
func levelOf(logs, text string) string {
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, text) {
			if _, rest, ok := strings.Cut(l, "level="); ok {
				lvl, _, _ := strings.Cut(rest, " ")
				return lvl
			}
		}
	}
	return ""
}
