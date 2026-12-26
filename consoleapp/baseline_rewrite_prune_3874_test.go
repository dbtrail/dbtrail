package consoleapp

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// The refresh's cleanup after its publish runs while the rewrite run that
// follows it has the folder's read, so it removes nothing (#3874). The run
// prunes the folder itself when it ends.

// The order a refresh's goroutine ends in: the rewrite run is started, then
// the refresh's read ends and its cleanup runs. That cleanup meets the run's
// read; the one after the run meets none.
func TestRewriteJob_prunesTheFolderWhenItsReadEnds_3874(t *testing.T) {
	sup, req, _ := rewriteRig(t, "orders")
	var mu sync.Mutex
	var seen []string
	prev := loadPruneAfterPublish()
	t.Cleanup(func() { setPruneAfterPublish(prev) })
	setPruneAfterPublish(func(d string) {
		if d != req.BaselineDir {
			t.Errorf("pruned %s, want %s", d, req.BaselineDir)
		}
		mu.Lock()
		seen = append(seen, baseline.Reading(d))
		mu.Unlock()
	})
	// The run stays in its launch until the refresh's cleanup has run, as a
	// run that takes minutes does.
	gate := make(chan struct{})
	prevList := listSnapshotChains
	listSnapshotChains = func(ctx context.Context, snapDir string) (map[string]*baseline.TableDeltaChain, error) {
		<-gate
		return prevList(ctx, snapDir)
	}
	endRead := baseline.BeginRead(req.BaselineDir, "an update and the merge of its changes")
	sup.maybeRewrite(req)
	endRead()
	sup.pruneAfterPublish(req.BaselineDir)
	close(gate)
	sup.postRefresh.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 {
		t.Fatalf("the folder was pruned %d times (%q), want twice: after the publish and after the rewrite run", len(seen), seen)
	}
	if seen[0] == "" {
		t.Fatalf("the cleanup after the publish met no read: the test no longer shows the case")
	}
	if seen[1] != "" {
		t.Errorf("the cleanup after the rewrite run still met a read: %q", seen[1])
	}
}

// With the real cleanup: a folder over its count is back at its count when
// the rewrite run that followed the refresh ends.
func TestRewriteJob_folderIsAtItsCountAfterTheRun_3874(t *testing.T) {
	sup, req, _ := rewriteRig(t, "orders")
	reg := liveRegistry(t)
	if _, err := reg.Add(console.ServerEntry{Name: "shop", DSN: "u:p@tcp(h:3306)/a", BaselineDir: req.BaselineDir, LocalKeepNewest: 1}); err != nil {
		t.Fatal(err)
	}
	// Older than the rig's own snapshot, which stays the newest.
	for i := 1; i <= 3; i++ {
		at := chainStart.Add(-time.Duration(i) * 24 * time.Hour)
		writeSnapshotFiles(t, filepath.Join(req.BaselineDir, reconstruct.SnapshotDirName(at)), baseline.SuccessMarker)
	}
	prev := loadPruneAfterPublish()
	t.Cleanup(func() { setPruneAfterPublish(prev) })
	setPruneAfterPublish(func(d string) {
		pruneFolderToCount(context.Background(), reg, "", "", "", d, baseline.PruneLocal)
	})
	before := len(snapshotsIn(t, req.BaselineDir))
	endRead := baseline.BeginRead(req.BaselineDir, "an update and the merge of its changes")
	sup.maybeRewrite(req)
	endRead()
	sup.pruneAfterPublish(req.BaselineDir)
	sup.postRefresh.Wait()
	after := snapshotsIn(t, req.BaselineDir)
	if before < 2 {
		t.Fatalf("the folder held %d snapshots before the run: nothing to remove", before)
	}
	if len(after) != 1 {
		t.Errorf("the folder holds %v after the rewrite run, want its count of 1", after)
	}
}
