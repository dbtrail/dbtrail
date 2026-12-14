package consoleapp

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
)

type kickRecorder struct {
	mu    sync.Mutex
	kicks [][3]string
}

func (k *kickRecorder) Kick(id, name, dir string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.kicks = append(k.kicks, [3]string{id, name, dir})
}

// Every refresh cycle asks the port feed for a round, the one that publishes
// and the one the gate skips alike: the second is the retry of a publish
// that failed (#3585).
func TestTriggerRefresh_kicksThePortFeedAfterEveryCycle(t *testing.T) {
	var folds atomic.Int32
	mark := indexMark{events: 100, schemaChanges: 7}
	stubIndexMark(t, &mark, true)
	countFolds(t, &folds)
	stubBucketListing(t)
	stubCoverage(t, true, true)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	sup := newBaselineSupervisor(ctx, t.TempDir(), baseline.DefaultLockMode)
	rec := &kickRecorder{}
	sup.portFeed = rec
	req := refreshRequest{ServerID: "s", ServerName: "shop", IndexDSN: "d", BaselineDir: stageBaselineRoot(t)}
	for range 2 {
		if _, err := sup.TriggerRefresh(req, time.Minute); err != nil {
			t.Fatal(err)
		}
		waitForTerminalState(t, func() console.BaselineStatus { return sup.RefreshStatus("s") })
		sup.postRefresh.Wait()
	}
	if folds.Load() != 1 {
		t.Fatalf("folded %d times, want 1 (the second cycle is the skipped one)", folds.Load())
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	want := [3]string{"s", "shop", req.BaselineDir}
	if len(rec.kicks) != 2 || rec.kicks[0] != want || rec.kicks[1] != want {
		t.Errorf("kicks = %v, want two of %v", rec.kicks, want)
	}
}

// Without --port-feed-s3 there is no feed, and a refresh asks none.
func TestNewPortFeed_offUnlessSet(t *testing.T) {
	var logs strings.Builder
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	for _, v := range []string{"", "  "} {
		if f := newPortFeed(context.Background(), v, nil, ""); f != nil {
			t.Errorf("newPortFeed(%q) = %v, want nil", v, f)
		}
	}
	// Off is silent: no line about a feed nobody asked for.
	if logs.Len() > 0 {
		t.Errorf("an unset feed logged: %s", logs.String())
	}
	if f := newPortFeed(context.Background(), "/not/s3", nil, ""); f != nil {
		t.Error("a value that is not an s3:// prefix built a feed")
	}
	if f := newPortFeed(context.Background(), "s3://b/feed", nil, ""); f == nil || f.URL() != "s3://b/feed" {
		t.Errorf("newPortFeed(s3://b/feed) = %v", f)
	}
	got := portFeedBackupRoots(nil, "s3://b/boot")()
	if len(got) != 1 || got[0] != "s3://b/boot" {
		t.Errorf("backup roots = %v", got)
	}
}
