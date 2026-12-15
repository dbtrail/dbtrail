package consoleapp

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/portfeed"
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
		if f := newPortFeed(context.Background(), v, "", nil, ""); f != nil {
			t.Errorf("newPortFeed(%q) = %v, want nil", v, f)
		}
	}
	// Off is silent: no line about a feed nobody asked for.
	if logs.Len() > 0 {
		t.Errorf("an unset feed logged: %s", logs.String())
	}
	if f := newPortFeed(context.Background(), "/not/s3", "", nil, ""); f != nil {
		t.Error("a value that is not an s3:// prefix built a feed")
	}
	if f := newPortFeed(context.Background(), "s3://b/feed", "", nil, ""); f == nil || f.URL() != "s3://b/feed" {
		t.Errorf("newPortFeed(s3://b/feed) = %v", f)
	}
	got := portFeedBackupRoots(nil, "s3://b/boot")()
	if len(got) != 1 || got[0] != "s3://b/boot" {
		t.Errorf("backup roots = %v", got)
	}
}

// A full read publishes when it ends: it makes a server's first snapshot,
// and a server may have no update to publish it after (#3652 review).
func TestTrigger_aFullReadKicksThePortFeed(t *testing.T) {
	sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
	sup.history = openHistoryForTest(t)
	rec := &kickRecorder{}
	sup.portFeed = rec
	sup.produce = func(console.BaselineRequest) (dumpOutcome, error) { return dumpOutcome{}, errors.New("no source here") }
	local := t.TempDir()
	if err := sup.Trigger(console.BaselineRequest{ServerID: "a", ServerName: "shop", LocalDir: local}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		rec.mu.Lock()
		n := len(rec.kicks)
		rec.mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if want := [3]string{"a", "shop", local}; len(rec.kicks) != 1 || rec.kicks[0] != want {
		t.Errorf("kicks = %v, want one of %v", rec.kicks, want)
	}
}

// The registry's servers are read at every round: one added after boot
// counts as a backup destination too.
func TestPortFeedBackupRoots_readsTheRegistry(t *testing.T) {
	reg, err := console.LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	roots := portFeedBackupRoots(reg, "s3://b/boot")
	if got := roots(); len(got) != 1 {
		t.Fatalf("roots = %v", got)
	}
	if _, err := reg.Add(console.ServerEntry{Name: "shop", DSN: "root:x@tcp(127.0.0.1:1)/idx", BaselineS3: "s3://b/shop-snapshots"}); err != nil {
		t.Fatal(err)
	}
	if got := roots(); !slices.Contains(got, "s3://b/shop-snapshots") || !slices.Contains(got, "s3://b/boot") {
		t.Errorf("roots = %v, want the registered server's location and the boot one", got)
	}
}

// The environment reaches the feed when the flags are not given.
func TestResolveUpConsoleEnv_portFeed(t *testing.T) {
	s3, keep := upPortFeedS3, upPortFeedKeepFor
	t.Cleanup(func() { upPortFeedS3, upPortFeedKeepFor = s3, keep })
	for _, name := range []string{"port-feed-s3", "port-feed-keep-for"} {
		if watchCmd.Flags().Lookup(name) == nil {
			t.Fatalf("--%s is not a flag of watch", name)
		}
	}
	t.Setenv("BINTRAIL_PORT_FEED_S3", "s3://b/feed")
	t.Setenv("BINTRAIL_PORT_FEED_KEEP_FOR", "6h")
	upPortFeedS3, upPortFeedKeepFor = "", ""
	cmd := &cobra.Command{}
	cmd.Flags().StringVar(&upPortFeedS3, "port-feed-s3", "", "")
	cmd.Flags().StringVar(&upPortFeedKeepFor, "port-feed-keep-for", "", "")
	if err := resolveUpConsoleEnv(cmd); err != nil {
		t.Fatal(err)
	}
	if upPortFeedS3 != "s3://b/feed" || upPortFeedKeepFor != "6h" {
		t.Errorf("from the environment: %q, %q", upPortFeedS3, upPortFeedKeepFor)
	}
	cmd = &cobra.Command{}
	cmd.Flags().StringVar(&upPortFeedS3, "port-feed-s3", "", "")
	cmd.Flags().StringVar(&upPortFeedKeepFor, "port-feed-keep-for", "", "")
	cmd.Flags().Set("port-feed-s3", "s3://b/flag")
	if err := resolveUpConsoleEnv(cmd); err != nil {
		t.Fatal(err)
	}
	if upPortFeedS3 != "s3://b/flag" {
		t.Errorf("the flag lost to the environment: %q", upPortFeedS3)
	}
}

func TestPortFeedBootWarning(t *testing.T) {
	for _, tc := range []struct {
		feed, every string
		jobs        bool
		want        string
	}{
		{"", "", false, ""},
		{"s3://b/f", "", false, "makes no snapshots"},
		{"s3://b/f", "", true, "no refresh interval is set"},
		{"s3://b/f", "5m", false, ""},
		{"s3://b/f", "5m", true, ""},
	} {
		got := portFeedBootWarning(tc.feed, tc.jobs, tc.every)
		if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
			t.Errorf("portFeedBootWarning(%q, %v, %q) = %q, want %q", tc.feed, tc.jobs, tc.every, got, tc.want)
		}
	}
}

func TestNewPortFeed_keepFor(t *testing.T) {
	for _, tc := range []struct {
		v    string
		want time.Duration
	}{{"", 30 * time.Minute}, {"6h", 6 * time.Hour}, {"0", -1}, {"0s", -1}, {"soon", 30 * time.Minute}, {"-1h", 30 * time.Minute}} {
		f := newPortFeed(context.Background(), "s3://b/feed", tc.v, nil, "")
		if got := portFeedMinAge(f); got != tc.want {
			t.Errorf("keep-for %q: min age %s, want %s", tc.v, got, tc.want)
		}
	}
}

func portFeedMinAge(f *portfeed.Feed) time.Duration { return f.MinAge() }
