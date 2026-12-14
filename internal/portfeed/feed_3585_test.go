package portfeed

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOverlaps(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want bool
	}{
		{"s3://b/feed", "s3://b/feed", true},
		{"s3://b/feed/", "s3://b/feed", true},
		{"s3://b/feed", "s3://b/feed/srv1", true},
		{"s3://b/feed/srv1", "s3://b/feed", true},
		{"s3://b//feed", "s3://b/feed//x", true},
		{"s3://b", "s3://b/anything", true},
		{"s3://B/feed", "s3://b/feed", true},
		{"s3://b/feed", "s3://b/feeds", false},
		{"s3://b/a", "s3://b/ab", false},
		{"s3://b/feed", "s3://other/feed", false},
		{"s3://b/Feed", "s3://b/feed", false}, // keys are case-sensitive
		{"s3://b/feed", "", false},
		{"s3://b/feed", "/var/lib/backups", false},
	} {
		if got := Overlaps(tc.a, tc.b); got != tc.want {
			t.Errorf("Overlaps(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestRoot(t *testing.T) {
	f, err := New(context.Background(), "s3://bucket//feed/", nil)
	if err != nil {
		t.Fatal(err)
	}
	if f.URL() != "s3://bucket/feed" {
		t.Errorf("URL = %q", f.URL())
	}
	if r, err := f.Root("default"); err != nil || r != "feed/default" {
		t.Errorf("Root(default) = %q, %v", r, err)
	}
	for _, id := range []string{"", "_NEWEST", ".hidden", "a/b", "..", ".", "a b", "ñ", strings.Repeat("x", 129)} {
		if _, err := f.Root(id); err == nil {
			t.Errorf("Root(%q) accepted", id)
		}
	}
	bare, _ := New(context.Background(), "s3://bucket", nil)
	if r, _ := bare.Root("x1"); r != "x1" {
		t.Errorf("Root on a bare bucket = %q", r)
	}
	if _, err := New(context.Background(), "/local/path", nil); err == nil {
		t.Error("a non-s3 URL was accepted")
	}
}

// testFeed is a feed whose rounds are a function of the test's.
func testFeed(t *testing.T, publish func(ctx context.Context, cfg Config) (Result, error)) *Feed {
	t.Helper()
	f, err := New(context.Background(), "s3://bucket/feed", nil)
	if err != nil {
		t.Fatal(err)
	}
	f.open = func(context.Context, string) (Store, error) { return newMemStore(), nil }
	f.publish = publish
	return f
}

func waitIdle(t *testing.T, f *Feed) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !f.idle() {
		if time.Now().After(deadline) {
			t.Fatal("the feed never went idle")
		}
		time.Sleep(time.Millisecond)
	}
}

// A Kick while a round runs does not wait for it, and kicks for a server
// that is waiting fold into one round, for the newest folder.
func TestFeed_kickNeverWaitsAndKeepsTheNewest(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 10)
	var mu sync.Mutex
	var dirs []string
	var inFlight, maxInFlight atomic.Int32
	f := testFeed(t, func(_ context.Context, cfg Config) (Result, error) {
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			m := maxInFlight.Load()
			if n <= m || maxInFlight.CompareAndSwap(m, n) {
				break
			}
		}
		mu.Lock()
		dirs = append(dirs, cfg.LocalRoot)
		mu.Unlock()
		started <- struct{}{}
		<-release
		return Result{Snapshot: "x", Published: true}, nil
	})
	f.Kick("s1", "one", "/d1")
	<-started
	begin := time.Now()
	f.Kick("s1", "one", "/d2")
	f.Kick("s2", "two", "/e1")
	f.Kick("s1", "one", "/d3")
	if took := time.Since(begin); took > time.Second {
		t.Fatalf("Kick waited %s for a running round", took)
	}
	// While the first round is held, no other round may start.
	select {
	case <-started:
		t.Error("a second round started while the first one was still running")
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	waitIdle(t, f)
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"/d1", "/d3", "/e1"}; strings.Join(dirs, ",") != strings.Join(want, ",") {
		t.Errorf("rounds = %v, want %v", dirs, want)
	}
	if maxInFlight.Load() != 1 {
		t.Errorf("%d rounds ran at once", maxInFlight.Load())
	}
}

func TestFeed_panicIsRecoveredAndLaterRoundsRun(t *testing.T) {
	var calls atomic.Int32
	f := testFeed(t, func(context.Context, Config) (Result, error) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		return Result{Snapshot: "x", Published: true}, nil
	})
	logs := captureLog(t)
	f.Kick("s1", "one", "/d1")
	waitIdle(t, f)
	f.Kick("s1", "one", "/d1")
	waitIdle(t, f)
	if calls.Load() != 2 {
		t.Errorf("rounds after a panic = %d, want 2", calls.Load())
	}
	// Said as this server's failed round, with the server named.
	if l := logs.String(); !strings.Contains(l, "could not publish") || !strings.Contains(l, "id=s1") || !strings.Contains(l, "the round panicked: boom") {
		t.Errorf("the panic was not reported as the server's failure:\n%s", l)
	}
}

func TestFeed_overlapWithABackupIsRefusedBeforeAnyRequest(t *testing.T) {
	var opened atomic.Bool
	f := testFeed(t, func(context.Context, Config) (Result, error) { return Result{}, nil })
	f.open = func(context.Context, string) (Store, error) { opened.Store(true); return newMemStore(), nil }
	f.backupRoots = func() []string { return []string{"s3://other/x", "s3://bucket/feed/srv1"} }
	logs := captureLog(t)
	f.Kick("srv1", "one", "/d1")
	waitIdle(t, f)
	if opened.Load() {
		t.Error("the bucket was opened while the prefix overlaps a backup")
	}
	if !strings.Contains(logs.String(), "overlaps the backup destination s3://bucket/feed/srv1") {
		t.Errorf("log = %s", logs.String())
	}
}

func TestFeed_failuresAreSaidLoudlyOnceAnHourAndTheRecoveryToo(t *testing.T) {
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	fail := true
	f := testFeed(t, func(context.Context, Config) (Result, error) {
		if fail {
			return Result{Snapshot: "s"}, errors.New("put feed/srv1/x: connection reset (request id 12345)")
		}
		return Result{Snapshot: "s", Published: true}, nil
	})
	f.now = func() time.Time { return now }
	logs := captureLog(t)
	round := func() { f.Kick("srv1", "one", "/d1"); waitIdle(t, f) }
	round()
	now = now.Add(5 * time.Minute)
	round() // the same failure, five minutes later: not said again
	if n := strings.Count(logs.String(), "could not publish"); n != 1 {
		t.Errorf("failure said %d times in five minutes, want 1:\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("the failure is not at Error:\n%s", logs.String())
	}
	now = now.Add(time.Hour)
	round()
	if n := strings.Count(logs.String(), "could not publish"); n != 2 {
		t.Errorf("failure said %d times after an hour, want 2", n)
	}
	fail = false
	round()
	if !strings.Contains(logs.String(), "publishing works again") {
		t.Errorf("recovery not said:\n%s", logs.String())
	}
}

func TestFeed_nilAndStoppedDoNothing(t *testing.T) {
	var f *Feed
	f.Kick("s1", "one", "/d1") // no feed configured: no panic, nothing

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stopped, _ := New(ctx, "s3://bucket/feed", nil)
	var called atomic.Bool
	stopped.open = func(context.Context, string) (Store, error) { called.Store(true); return newMemStore(), nil }
	stopped.Kick("s1", "one", "/d1")
	waitIdle(t, stopped)
	if called.Load() {
		t.Error("a stopped daemon's feed asked the bucket")
	}
}

// The real Publish behind the feed, end to end over the memory bucket.
func TestFeed_publishesThroughTheRealRound(t *testing.T) {
	m := newMemStore()
	local := t.TempDir()
	name := snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	f, _ := New(context.Background(), "s3://bucket/feed", func() []string { return []string{"s3://bucket/backups"} })
	f.open = func(context.Context, string) (Store, error) { return m, nil }
	f.now = func() time.Time { return t0.Add(time.Minute) }
	f.Kick("srv1", "one", local)
	waitIdle(t, f)
	if got := m.get("feed/srv1/_NEWEST"); got != name+"\n" {
		t.Errorf("_NEWEST = %q", got)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func captureLog(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}
