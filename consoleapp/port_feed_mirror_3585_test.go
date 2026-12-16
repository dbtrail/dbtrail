package consoleapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/copymirror"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// The routers' copies from the port feed (#3585, PR 5).

func TestFeedMirrorFrom_3585(t *testing.T) {
	state := "/var/lib/dbtrail"
	for _, c := range []struct {
		s3, dir string
		want    string // URL when it is accepted
		err     string
	}{
		{"", "", "", ""},
		{"  ", " ", "", ""},
		{"s3://b/feed", "", "", "BINTRAIL_X_DIR"},
		{"", "/copies", "", "BINTRAIL_X_S3"},
		{"s3://b/feed", "copies", "", "full path"},
		{"https://b/feed", "/copies", "", "not an s3:// prefix"},
		{"s3://b/feed", state, "", "one inside the other"},
		{"s3://b/feed", state + "/copies", "", "one inside the other"},
		{"s3://b/feed", "/var/lib", "", "one inside the other"},
		{" s3://b//feed/ ", "/copies/", "s3://b/feed", ""},
		{"s3://b", "/copies", "s3://b", ""},
		{"s3://b/feed", "/var/lib/dbtrail-copies", "s3://b/feed", ""},
	} {
		got, err := feedMirrorFrom("BINTRAIL_X_S3", c.s3, "BINTRAIL_X_DIR", c.dir, state)
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("%q %q: err %v, want one saying %q", c.s3, c.dir, err, c.err)
			}
			continue
		}
		if err != nil || got.URL != c.want || (c.want != "" && got.Dir != filepath.Clean(strings.TrimSpace(c.dir))) {
			t.Errorf("%q %q: %+v %v, want %q", c.s3, c.dir, got, err, c.want)
		}
	}
}

// One environment file serves the capture service and the routers: the
// capture service's own variable must not switch a router over.
func TestFeedMirrorFlags_eachRouterReadsItsOwnVariables_3585(t *testing.T) {
	clearRouterEnv(t)
	for _, k := range []string{"BINTRAIL_ROUTER_PORT_FEED_S3", "BINTRAIL_ROUTER_PORT_FEED_DIR", "BINTRAIL_PG_ROUTER_PORT_FEED_S3", "BINTRAIL_PG_ROUTER_PORT_FEED_DIR"} {
		t.Setenv(k, "")
	}
	state := t.TempDir()
	t.Setenv("BINTRAIL_CONSOLE_SERVERS", filepath.Join(state, "console-servers.yaml"))
	t.Setenv("BINTRAIL_PORT_FEED_S3", "s3://bucket/feed")
	st, err := routerSettingsFrom(routerTestCmd(t))
	if err != nil || st.Feed.on() {
		t.Fatalf("the capture service's variable alone: %+v %v, want the feed off", st.Feed, err)
	}
	pst, err := pgRouterSettingsFrom(pgRouterTestCmd(t))
	if err != nil || pst.Feed.on() {
		t.Fatalf("pg-router, the capture service's variable alone: %+v %v, want the feed off", pst.Feed, err)
	}
	line := feedMirrorStartLine(st.Feed, "BINTRAIL_ROUTER_PORT_FEED_S3", true)
	t.Logf("start line, feed off with the capture service's variable set:\n%s", line)
	if !strings.Contains(line, "BINTRAIL_ROUTER_PORT_FEED_S3") || !strings.Contains(line, "state folder") {
		t.Errorf("start line %q does not say the router reads the state folder and which variable switches it", line)
	}
	if feedMirrorStartLine(st.Feed, "X", false) != "" {
		t.Error("a start line with neither variable set")
	}

	copies := t.TempDir()
	t.Setenv("BINTRAIL_ROUTER_PORT_FEED_S3", "s3://bucket/feed/")
	t.Setenv("BINTRAIL_ROUTER_PORT_FEED_DIR", copies)
	if st, err = routerSettingsFrom(routerTestCmd(t)); err != nil || st.Feed.URL != "s3://bucket/feed" || st.Feed.Dir != copies {
		t.Fatalf("router variables: %+v %v", st.Feed, err)
	}
	// A flag wins over its variable.
	if st, err = routerSettingsFrom(routerTestCmd(t, "--port-feed-s3", "s3://other/x")); err != nil || st.Feed.URL != "s3://other/x" {
		t.Fatalf("flag over variable: %+v %v", st.Feed, err)
	}
	// A refusal names what was given.
	t.Setenv("BINTRAIL_ROUTER_PORT_FEED_DIR", "")
	if _, err = routerSettingsFrom(routerTestCmd(t)); err == nil || !strings.Contains(err.Error(), "BINTRAIL_ROUTER_PORT_FEED_DIR") {
		t.Fatalf("feed without a folder: %v", err)
	}
	// The PostgreSQL router has its own pair.
	if pst, err = pgRouterSettingsFrom(pgRouterTestCmd(t)); err != nil || pst.Feed.on() {
		t.Fatalf("pg-router with the MySQL router's variables: %+v %v, want off", pst.Feed, err)
	}
	t.Setenv("BINTRAIL_PG_ROUTER_PORT_FEED_S3", "s3://bucket/feed")
	t.Setenv("BINTRAIL_PG_ROUTER_PORT_FEED_DIR", copies)
	if pst, err = pgRouterSettingsFrom(pgRouterTestCmd(t)); err != nil || pst.Feed.URL != "s3://bucket/feed" || pgSharedSettings(pst).Feed != pst.Feed {
		t.Fatalf("pg-router variables: %+v %v", pst.Feed, err)
	}
	on := feedMirrorStartLine(pst.Feed, "BINTRAIL_PG_ROUTER_PORT_FEED_S3", true)
	t.Logf("start line, feed on:\n%s", on)
	if strings.Contains(on, "MySQL") || !strings.Contains(on, copies) || !strings.Contains(on, "s3://bucket/feed") {
		t.Errorf("start line %q", on)
	}
}

// memSource is a feed root in memory, keys relative to it.
type memSource struct {
	mu   sync.Mutex
	objs map[string][]byte
}

func (m *memSource) ListDirs(_ context.Context, prefix string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for k := range m.objs {
		if rest, ok := strings.CutPrefix(k, prefix); ok {
			if d, _, isDir := strings.Cut(rest, "/"); isDir && !seen[d] {
				seen[d] = true
				out = append(out, d)
			}
		}
	}
	sort.Strings(out)
	return out, nil
}

func (m *memSource) ListInfo(_ context.Context, prefix string) ([]storage.ObjectInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []storage.ObjectInfo
	for k, b := range m.objs {
		if strings.HasPrefix(k, prefix) {
			out = append(out, storage.ObjectInfo{Key: k, Size: int64(len(b))})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (m *memSource) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objs[key]
	if !ok {
		return nil, errors.New("no such key")
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

// publish puts a complete snapshot in the source, as the feed leaves one.
func (m *memSource) publish(at time.Time, files map[string]string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	name := snapshotdir.Name(at)
	man := baselineintegrity.Manifest{Version: 1, Algo: "crc32c", Files: map[string]string{}}
	for rel, content := range files {
		m.objs[name+"/"+rel] = []byte(content)
		man.Files[rel] = fmt.Sprintf("%08x", crc32.Checksum([]byte(content), crc32.MakeTable(crc32.Castagnoli)))
	}
	b, _ := json.Marshal(man)
	m.objs[name+"/"+baselineintegrity.ManifestName] = b
	m.objs[name+"/"+baseline.IncompleteMarker] = nil
	m.objs[name+"/"+baseline.SuccessMarker] = nil
	return name
}

var feedT0 = time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)

// feedTest is a loop over fakes: a pointer per server, a source per server,
// a clock, and the real copymirror.Sync unless a test replaces it.
type feedTest struct {
	f        *feedMirror
	mu       sync.Mutex
	now      time.Time
	pointers map[string]pointerAnswer
	sources  map[string]*memSource
	syncs    map[string]int
	ids      []string
	pg       map[string]bool
}

type pointerAnswer struct {
	name  string
	found bool
	err   error
}

func newFeedTest(t *testing.T) *feedTest {
	t.Helper()
	ft := &feedTest{now: feedT0, pointers: map[string]pointerAnswer{}, sources: map[string]*memSource{}, syncs: map[string]int{}, pg: map[string]bool{}}
	set, err := feedMirrorFrom("s3", "s3://bucket/feed", "dir", filepath.Join(t.TempDir(), "copies"), "/nowhere")
	if err != nil {
		t.Fatal(err)
	}
	f := &feedMirror{
		set:    set,
		serves: func(id string) bool { ft.mu.Lock(); defer ft.mu.Unlock(); return !ft.pg[id] },
		ids:    func() []string { ft.mu.Lock(); defer ft.mu.Unlock(); return append([]string(nil), ft.ids...) },
		name:   func(id string) string { return "name-of-" + id },
		pointer: func(_ context.Context, root string) (string, bool, error) {
			ft.mu.Lock()
			defer ft.mu.Unlock()
			a := ft.pointers[strings.TrimPrefix(root, "feed/")]
			return a.name, a.found, a.err
		},
		source: func(_ context.Context, url string) (copymirror.Source, error) {
			ft.mu.Lock()
			defer ft.mu.Unlock()
			id := strings.TrimPrefix(url, "s3://bucket/feed/")
			if ft.sources[id] == nil {
				ft.sources[id] = &memSource{objs: map[string][]byte{}}
			}
			return ft.sources[id], nil
		},
		cfg: func(c *copymirror.Config) {
			c.Gone = func(err error) bool { return err != nil && strings.Contains(err.Error(), "no such key") }
			c.FreeBytes = func(string) (uint64, bool) { return 1 << 40, true }
			c.Now = func() time.Time { return feedT0.Add(time.Hour) }
		},
		now:  func() time.Time { ft.mu.Lock(); defer ft.mu.Unlock(); return ft.now },
		poll: time.Hour, fallback: 10 * time.Minute, pointerTimeout: 100 * time.Millisecond,
		said: newCopyMirrorState(), servers: map[string]*feedServer{},
	}
	f.sync = func(ctx context.Context, cfg copymirror.Config) (copymirror.Result, error) {
		ft.mu.Lock()
		ft.syncs[filepath.Base(cfg.Dir)]++
		ft.mu.Unlock()
		return copymirror.Sync(ctx, cfg)
	}
	ft.f = f
	return ft
}

func (ft *feedTest) src(id string) *memSource {
	ft.mu.Lock()
	defer ft.mu.Unlock()
	if ft.sources[id] == nil {
		ft.sources[id] = &memSource{objs: map[string][]byte{}}
	}
	return ft.sources[id]
}

func (ft *feedTest) point(id string, a pointerAnswer) {
	ft.mu.Lock()
	defer ft.mu.Unlock()
	ft.pointers[id] = a
}

func (ft *feedTest) advance(d time.Duration) {
	ft.mu.Lock()
	defer ft.mu.Unlock()
	ft.now = ft.now.Add(d)
}

func (ft *feedTest) syncCount(id string) int {
	ft.mu.Lock()
	defer ft.mu.Unlock()
	return ft.syncs[id]
}

// register puts server id in the loop's map, as pass does, without a
// goroutine: the test drives its steps.
func (ft *feedTest) register(id string) (dir string, mem *followMemory) {
	ft.f.mu.Lock()
	ft.f.servers[id] = &feedServer{name: id, cancel: func() {}}
	ft.f.mu.Unlock()
	return console.PortFeedMirrorDir(ft.f.set.Dir, id), &followMemory{first: true}
}

// When a round runs: the poll reads _NEWEST, and only a change, a failure
// or the fallback brings a round (L1, L4 to L8).
func TestFeedMirror_roundsOnlyWhenDue_3585(t *testing.T) {
	ft := newFeedTest(t)
	ctx := context.Background()
	dir, mem := ft.register("a1")

	// Nothing published: the first step runs a round (it learns what the
	// folder holds); the next ones do not.
	ft.f.step(ctx, "a1", dir, mem)
	ft.advance(20 * time.Second)
	ft.f.step(ctx, "a1", dir, mem)
	if n := ft.syncCount("a1"); n != 1 {
		t.Fatalf("nothing published: %d rounds, want 1", n)
	}
	if st := ft.f.state("a1"); st.published || st.local != "" || st.checkedAt.IsZero() {
		t.Fatalf("state = %+v", st)
	}

	// A round that fails with nothing published (the bucket's client cannot
	// be made): the next poll tries again, not the fallback ten minutes on.
	open := ft.f.source
	ft.f.source = func(context.Context, string) (copymirror.Source, error) { return nil, errors.New("no credentials") }
	ft.advance(20 * time.Second)
	ft.f.step(ctx, "a1", dir, mem) // nothing due yet: no round
	if n := ft.syncCount("a1"); n != 1 {
		t.Fatalf("nothing published, nothing due: %d rounds", n)
	}
	mem.lastRound = time.Time{} // the fallback, once, to start a round that fails
	ft.f.step(ctx, "a1", dir, mem)
	if !ft.f.state("a1").failed {
		t.Fatal("a round whose bucket cannot be opened is not a failure")
	}
	ft.f.source = open
	ft.advance(20 * time.Second)
	ft.f.step(ctx, "a1", dir, mem)
	if st := ft.f.state("a1"); st.failed || ft.syncCount("a1") != 2 {
		t.Fatalf("after a failed round with nothing published: %+v, %d rounds; want the next poll to try again", st, ft.syncCount("a1"))
	}

	// Published: a round, and the copy holds it.
	s1 := ft.src("a1").publish(feedT0, map[string]string{"shop/orders.parquet": "one"})
	ft.point("a1", pointerAnswer{name: s1, found: true})
	ft.f.step(ctx, "a1", dir, mem)
	if st := ft.f.state("a1"); st.local != s1 || ft.syncCount("a1") != 3 {
		t.Fatalf("after a publish: %+v, %d rounds", st, ft.syncCount("a1"))
	}
	// _NEWEST names what the copy holds: no round.
	ft.advance(20 * time.Second)
	ft.f.step(ctx, "a1", dir, mem)
	if n := ft.syncCount("a1"); n != 3 {
		t.Fatalf("pointer unchanged: %d rounds, want 3", n)
	}
	// The fallback runs one anyway.
	ft.advance(10 * time.Minute)
	ft.f.step(ctx, "a1", dir, mem)
	if n := ft.syncCount("a1"); n != 4 {
		t.Fatalf("after the fallback: %d rounds, want 4", n)
	}

	// A newer one is named but cannot be brought (its manifest records a
	// file the listing lacks): the round fails, and the next poll runs
	// another with the same pointer.
	src := ft.src("a1")
	s2 := src.publish(feedT0.Add(5*time.Minute), map[string]string{"shop/orders.parquet": "two"})
	src.mu.Lock()
	delete(src.objs, s2+"/shop/orders.parquet")
	src.mu.Unlock()
	ft.point("a1", pointerAnswer{name: s2, found: true})
	ft.advance(20 * time.Second)
	ft.f.step(ctx, "a1", dir, mem)
	if st := ft.f.state("a1"); !st.failed || st.local != s1 {
		t.Fatalf("a failed round: %+v, want failed with %s still the copy", st, s1)
	}
	src.publish(feedT0.Add(5*time.Minute), map[string]string{"shop/orders.parquet": "two"})
	ft.advance(20 * time.Second)
	ft.f.step(ctx, "a1", dir, mem)
	if st := ft.f.state("a1"); st.failed || st.local != s2 || ft.syncCount("a1") != 6 {
		t.Fatalf("the retry: %+v, %d rounds; want %s and no failure", st, ft.syncCount("a1"), s2)
	}

	// A _NEWEST that names nothing readable: a round, which lists.
	ft.point("a1", pointerAnswer{found: true})
	ft.advance(20 * time.Second)
	ft.f.step(ctx, "a1", dir, mem)
	if n := ft.syncCount("a1"); n != 7 {
		t.Fatalf("junk pointer: %d rounds, want 7", n)
	}
	// A feed that cannot be read: a round too, and the state says so.
	ft.point("a1", pointerAnswer{err: errors.New("AccessDenied: no")})
	ft.advance(20 * time.Second)
	ft.f.step(ctx, "a1", dir, mem)
	if st := ft.f.state("a1"); !st.feedErr || st.local != s2 || ft.syncCount("a1") != 8 {
		t.Fatalf("feed unreadable: %+v, %d rounds", st, ft.syncCount("a1"))
	}
}

// The rounds the router runs keep the snapshot they started on (KeepTarget)
// and the watch daemon's two copies (Keep left to copymirror's default).
func TestFeedMirror_roundConfig_3585(t *testing.T) {
	ft := newFeedTest(t)
	var got copymirror.Config
	ft.f.sync = func(_ context.Context, cfg copymirror.Config) (copymirror.Result, error) {
		got = cfg
		return copymirror.Result{}, nil
	}
	dir, mem := ft.register("a1")
	ft.f.step(context.Background(), "a1", dir, mem)
	if !got.KeepTarget || got.Keep != 0 || got.Dir != dir || got.SourceName != "s3://bucket/feed/a1" || got.StallTimeout != 0 {
		t.Fatalf("round config = %+v", got)
	}
	if copymirror.DefaultKeep != 2 {
		t.Fatalf("copymirror keeps %d snapshots; the router's disk is sized for 2", copymirror.DefaultKeep)
	}
}

// A round that panics is that server's failure, and the loop goes on; one
// that cannot open the bucket leaves the copy on disk counted as the copy.
func TestFeedMirror_panicAndOpenFailure_3585(t *testing.T) {
	ft := newFeedTest(t)
	ctx := context.Background()
	dir, mem := ft.register("a1")
	s1 := ft.src("a1").publish(feedT0, map[string]string{"shop/orders.parquet": "one"})
	ft.point("a1", pointerAnswer{name: s1, found: true})
	ft.f.step(ctx, "a1", dir, mem)
	if ft.f.state("a1").local != s1 {
		t.Fatal("no copy to start from")
	}
	ft.f.sync = func(context.Context, copymirror.Config) (copymirror.Result, error) { panic("boom") }
	ft.point("a1", pointerAnswer{name: "x", found: true})
	ft.f.guardedStep(ctx, "a1", dir, mem)
	if st := ft.f.state("a1"); !st.failed || st.local != s1 || st.syncing {
		t.Fatalf("after a panic: %+v, want failed with the copy still %s", st, s1)
	}
	ft.f.source = func(context.Context, string) (copymirror.Source, error) { return nil, errors.New("no credentials") }
	ft.f.guardedStep(ctx, "a1", dir, mem)
	if st := ft.f.state("a1"); !st.failed || st.local != s1 {
		t.Fatalf("after a bucket that cannot be opened: %+v, want the copy still %s", st, s1)
	}
}

// A feed that does not answer is given up on at the limit, even through a
// client that never looks at its context (L3).
func TestFeedMirror_aHungFeedIsGivenUp_3585(t *testing.T) {
	ft := newFeedTest(t)
	release := make(chan struct{})
	defer close(release)
	ft.f.pointer = func(context.Context, string) (string, bool, error) { <-release; return "", false, nil }
	start := time.Now()
	errc := make(chan error, 1)
	go func() { _, _, err := ft.f.readPointer(context.Background(), "a1"); errc <- err }()
	var err error
	select {
	case err = <-errc:
	case <-time.After(5 * time.Second):
		t.Fatal("reading a feed that does not answer was not given up on")
	}
	if err == nil || !strings.Contains(err.Error(), "no answer") || time.Since(start) > 5*time.Second {
		t.Fatalf("a hung feed: %v after %s", err, time.Since(start))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := ft.f.readPointer(ctx, "a1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("a stopping router: %v, want the cancellation", err)
	}
}

func waitFeed(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The pass: a goroutine per server of this router's family, stopped when
// the server leaves the registry, its copy removed then; copies no server
// has are removed at the next pass, and what is not shown to be one is left
// (L9 to L11).
func TestFeedMirror_passFollowsTheRegistry_3585(t *testing.T) {
	ft := newFeedTest(t)
	ft.f.poll = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, id := range []string{"a1", "b2", "pg3"} {
		ft.point(id, pointerAnswer{name: ft.src(id).publish(feedT0, map[string]string{"s/t.parquet": id}), found: true})
	}
	ft.mu.Lock()
	ft.ids = []string{"a1", "b2", "pg3", "../x"}
	ft.pg["pg3"] = true
	ft.mu.Unlock()
	root := ft.f.set.Dir
	// Left from before: a copy of this feed, one of another feed, an empty
	// folder, a folder that is not a copy.
	mk := func(name, source string, file bool) string {
		d := filepath.Join(root, name)
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		if source != "" {
			os.WriteFile(filepath.Join(d, copymirror.SourceFile), []byte(source+"\n"), 0o600)
		}
		if file {
			os.WriteFile(filepath.Join(d, "keep.txt"), []byte("x"), 0o600)
		}
		return d
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	old := mk("gone9", "s3://bucket/feed/gone9", true)
	other := mk("else8", "s3://bucket/other/else8", true)
	empty := mk("empty7", "", false)
	stray := mk("stray6", "", true)

	go ft.f.run(ctx)
	waitFeed(t, "both copies", func() bool {
		return ft.f.state("a1").local != "" && ft.f.state("b2").local != ""
	})
	if ft.syncCount("pg3") != 0 {
		t.Error("the other family's server was mirrored")
	}
	if _, err := os.Stat(filepath.Join(root, "pg3")); err == nil {
		t.Error("a folder was made for the other family's server")
	}
	waitFeed(t, "the sweep", func() bool { _, err := os.Stat(old); return errors.Is(err, os.ErrNotExist) })
	if _, err := os.Stat(empty); !errors.Is(err, os.ErrNotExist) {
		t.Error("an empty folder among the copies was left")
	}
	for _, d := range []string{other, stray} {
		if _, err := os.Stat(d); err != nil {
			t.Errorf("%s was removed: it is not shown to be a copy of this feed", d)
		}
	}

	// b2 leaves the registry: its goroutine stops and its copy goes.
	b2 := console.PortFeedMirrorDir(root, "b2")
	ft.mu.Lock()
	ft.ids = []string{"a1", "pg3"}
	ft.mu.Unlock()
	waitFeed(t, "b2's copy removed", func() bool { _, err := os.Stat(b2); return errors.Is(err, os.ErrNotExist) })
	waitFeed(t, "b2's goroutine gone", func() bool {
		ft.f.mu.Lock()
		defer ft.f.mu.Unlock()
		return ft.f.servers["b2"] == nil
	})
	// And back: a new goroutine brings it again.
	ft.mu.Lock()
	ft.ids = []string{"a1", "b2", "pg3"}
	ft.mu.Unlock()
	waitFeed(t, "b2 back", func() bool { return ft.f.state("b2").local != "" })

	cancel()
	done := make(chan struct{})
	go func() { ft.f.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the servers' goroutines did not end with the router")
	}
	if _, err := os.Stat(console.PortFeedMirrorDir(root, "a1")); err != nil {
		t.Errorf("a stopping router removed a copy: %v", err)
	}
}

// readyFor is a readiness whose own checks all pass, over feed.
func readyFor(feed *feedMirror, now time.Time, unreadable map[string]string, readable int) *portReadiness {
	c := &routerCopySnapshots{}
	c.setAll(map[string]time.Time{}, unreadable, readable, now.Add(-time.Second))
	return &portReadiness{drain: newPortDrain(time.Second), listening: func() string { return "x" },
		settingsReadAt: func() time.Time { return now }, copies: c, feed: feed, now: func() time.Time { return now }}
}

func TestPortReadiness_feed_3585(t *testing.T) {
	now := feedT0
	mk := func(states map[string]feedServerState) *feedMirror {
		f := &feedMirror{poll: 20 * time.Second, pointerTimeout: 30 * time.Second, servers: map[string]*feedServer{}, passAt: now.Add(-time.Second)}
		for id, st := range states {
			f.servers[id] = &feedServer{name: "secret-name-" + id, st: st}
		}
		return f
	}
	checked := now.Add(-5 * time.Second)
	for _, c := range []struct {
		name   string
		states map[string]feedServerState
		ready  bool
		reason string
		note   string
	}{
		{"published with a copy", map[string]feedServerState{"a": {checkedAt: checked, published: true, local: "s1"}}, true, "", ""},
		{"published, copy older and a download running", map[string]feedServerState{"a": {checkedAt: checked, published: true, local: "s1", syncing: true}}, true, "", ""},
		{"published, no copy", map[string]feedServerState{"a": {checkedAt: checked, published: true}, "b": {checkedAt: checked, published: true, local: "s"}}, false, "1 server: a snapshot is published", ""},
		{"no space", map[string]feedServerState{"a": {checkedAt: checked, published: true, noSpace: true, failed: true}}, false, "not enough free disk", ""},
		{"nothing published", map[string]feedServerState{"a": {checkedAt: checked}}, true, "", "nothing is published"},
		{"feed unreadable, no copy", map[string]feedServerState{"a": {checkedAt: checked, feedErr: true}, "b": {checkedAt: checked, feedErr: true}}, false, "2 servers: the port feed cannot be read", ""},
		{"feed unreadable, a copy", map[string]feedServerState{"a": {checkedAt: checked, feedErr: true, local: "s"}}, true, "", "may be behind"},
		{"not read yet", map[string]feedServerState{"a": {}}, false, "has not been read yet", ""},
		{"read long ago, nothing published", map[string]feedServerState{"a": {checkedAt: now.Add(-10 * time.Minute)}}, false, "was last read more than", ""},
		{"removed servers do not count", map[string]feedServerState{}, true, "", ""},
	} {
		f := mk(c.states)
		if c.name == "removed servers do not count" {
			f.servers["gone"] = &feedServer{removed: true}
		}
		doc := readyFor(f, now, nil, 0).check()
		text := strings.Join(doc.Reasons, " | ")
		notes := strings.Join(doc.Notes, " | ")
		if doc.Ready != c.ready || (c.reason != "" && !strings.Contains(text, c.reason)) || (c.note != "" && !strings.Contains(notes, c.note)) {
			t.Errorf("%s: %+v, want ready=%v reason %q note %q", c.name, doc, c.ready, c.reason, c.note)
		}
		if strings.Contains(text+notes, "secret-name") {
			t.Errorf("%s: a server's name in /readyz: %s %s", c.name, text, notes)
		}
		t.Logf("%s: ready=%v reasons=%q notes=%q", c.name, doc.Ready, doc.Reasons, doc.Notes)
	}

	// The loop itself stopped: not ready, whatever the servers say.
	f := mk(map[string]feedServerState{"a": {checkedAt: checked, published: true, local: "s"}})
	f.passAt = now.Add(-5 * time.Minute)
	if doc := readyFor(f, now, nil, 0).check(); doc.Ready || !strings.Contains(strings.Join(doc.Reasons, " "), "last ran") {
		t.Errorf("a loop that stopped: %+v", doc)
	}
	f.passAt = time.Time{}
	if doc := readyFor(f, now, nil, 0).check(); doc.Ready {
		t.Errorf("a loop that never ran: %+v", doc)
	}

	// Each router has its own copies: one unreadable among readable ones is
	// not ready with the feed (R8), and ready without it (as before).
	f = mk(map[string]feedServerState{"a": {checkedAt: checked, published: true, local: "s"}})
	bad := map[string]string{"a": "open /copies/a: permission denied"}
	if doc := readyFor(f, now, bad, 1).check(); doc.Ready || strings.Contains(strings.Join(doc.Reasons, " "), "permission") {
		t.Errorf("an unreadable copy with the feed: %+v, want not ready without the error's text", doc)
	}
	if doc := readyFor(nil, now, bad, 1).check(); !doc.Ready {
		t.Errorf("an unreadable copy without the feed: %+v, want ready as before", doc)
	}

	// The answer: 503 with the reasons, notes beside them on a 200.
	rec := httptest.NewRecorder()
	readyFor(mk(map[string]feedServerState{"a": {checkedAt: checked}}), now, nil, 0).handler().ServeHTTP(rec, httptest.NewRequest("GET", readyzPath, nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"notes"`) {
		t.Errorf("nothing published: %d %s", rec.Code, rec.Body.String())
	}
	t.Logf("/readyz, nothing published: %d %s", rec.Code, rec.Body.String())
	rec = httptest.NewRecorder()
	readyFor(mk(map[string]feedServerState{"a": {checkedAt: checked, published: true}}), now, nil, 0).handler().ServeHTTP(rec, httptest.NewRequest("GET", readyzPath, nil))
	if rec.Code != 503 {
		t.Errorf("published, no copy: %d %s", rec.Code, rec.Body.String())
	}
	t.Logf("/readyz, published and no copy: %d %s", rec.Code, rec.Body.String())
}

// The whole router side over the real loop and the real round: a router
// with no copy is not ready, and ready once its copy is here.
func TestPortReadiness_coldRouterBecomesReady_3585(t *testing.T) {
	ft := newFeedTest(t)
	ft.f.poll = 10 * time.Millisecond
	ft.mu.Lock()
	ft.ids = []string{"a1"}
	ft.mu.Unlock()
	gate := make(chan struct{})
	real := ft.f.sync
	ft.f.sync = func(ctx context.Context, cfg copymirror.Config) (copymirror.Result, error) {
		<-gate
		return real(ctx, cfg)
	}
	ft.point("a1", pointerAnswer{name: ft.src("a1").publish(feedT0, map[string]string{"s/t.parquet": "x"}), found: true})
	// passAt is stamped with this clock, and readiness reads it against now.
	ft.f.now = time.Now
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { cancel(); ft.f.wg.Wait() }()
	go ft.f.run(ctx)
	check := func() portReadyDoc { return readyFor(ft.f, time.Now(), nil, 0).check() }
	waitFeed(t, "the first poll", func() bool { return !ft.f.state("a1").checkedAt.IsZero() })
	if doc := check(); doc.Ready {
		t.Fatalf("downloading the first copy: %+v, want not ready", doc)
	}
	close(gate)
	waitFeed(t, "ready", func() bool { return check().Ready })
}

// The /readyz start line says what counts with the feed: every copy here.
func TestReadyzStartLineWithTheFeed_3585(t *testing.T) {
	on := feedMirrorSettings{URL: "s3://bucket/feed", Dir: "/copies"}
	mysql := routerStartupLines(routerStartup{Listen: "127.0.0.1:3309", MetricsAddr: "127.0.0.1:9091", DrainTimeout: 30 * time.Second, Feed: true})
	pg := pgRouterStartupLines(pgRouterSettings{Listen: "127.0.0.1:5433", StatusAddr: "127.0.0.1:9092", Workers: 2, Threads: 1, MaxConns: 10, Feed: on}, "2GB", "the default", nil, 1, true)
	for _, l := range []string{mysql, pg} {
		if !strings.Contains(l, "every server with a snapshot in the port feed needs its copy here") || strings.Contains(l, "is only logged") {
			t.Errorf("start lines with the feed:\n%s", l)
		}
	}
	off := routerStartupLines(routerStartup{Listen: "127.0.0.1:3309", MetricsAddr: "127.0.0.1:9091"})
	if !strings.Contains(off, "is only logged") {
		t.Errorf("start lines without the feed changed:\n%s", off)
	}
	for _, l := range strings.Split(mysql+pg, "\n") {
		if strings.Contains(l, "readyz") {
			t.Log(l)
		}
	}
	if strings.Contains(pg, "MySQL") {
		t.Errorf("the PostgreSQL router's start lines name MySQL:\n%s", pg)
	}
}
