package portfeed

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/copymirror"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// The holes the independent review of #3652 found, one test each.

// blockOnce holds the first Get of a key ending in match until release.
type blockOnce struct {
	view
	once             sync.Once
	started, release chan struct{}
	match            string
}

func (b *blockOnce) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if strings.HasSuffix(key, b.match) {
		b.once.Do(func() { close(b.started); <-b.release })
	}
	return b.view.Get(ctx, key)
}

// A reader starting from nothing that is slower than two publishes finishes
// the snapshot it started on, because it is younger than the age floor, and
// its next round links from it instead of downloading everything again.
func TestPublish_coldReaderSlowerThanTwoPublishesFinishes(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	files := map[string]string{"a/big1.parquet": strings.Repeat("x", 1000), "a/big2.parquet": strings.Repeat("y", 1000), "a/zz.parquet": "z1"}
	s1 := snap(t, local, t0, files)
	pub := func(now time.Time) Result {
		t.Helper()
		res, err := Publish(context.Background(), Config{LocalRoot: local, Store: m, Root: root, Now: func() time.Time { return now }})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	pub(t0.Add(time.Minute))
	bv := &blockOnce{view: view{m, root + "/"}, started: make(chan struct{}), release: make(chan struct{}), match: "zz.parquet"}
	cold := filepath.Join(t.TempDir(), "cold")
	type out struct {
		r   copymirror.Result
		err error
	}
	done := make(chan out, 1)
	go func() {
		r, err := copymirror.Sync(context.Background(), copymirror.Config{
			Dir: cold, Source: bv, SourceName: "s3://bucket/" + root, Headroom: -1,
			FreeBytes: func(string) (uint64, bool) { return 0, false },
			Gone:      func(err error) bool { return errors.Is(err, errNoSuchKey) },
			Now:       func() time.Time { return t0.Add(2 * time.Minute) },
		})
		done <- out{r, err}
	}()
	<-bv.started
	files["a/zz.parquet"] = "z2"
	snap(t, local, t0.Add(5*time.Minute), files)
	pub(t0.Add(6 * time.Minute))
	files["a/zz.parquet"] = "z3"
	s3 := snap(t, local, t0.Add(10*time.Minute), files)
	if r := pub(t0.Add(11 * time.Minute)); len(r.Removed) > 0 {
		t.Errorf("removed %v, younger than the age floor", r.Removed)
	}
	close(bv.release)
	o := <-done
	if o.err != nil || o.r.Downloaded != s1 {
		t.Fatalf("the cold reader on %s ended with %+v, %v; want it whole", s1, o.r, o.err)
	}
	r2 := mirror(t, m, cold, t0.Add(12*time.Minute))
	if r2.Downloaded != s3 || r2.FilesLinked != 2 {
		t.Errorf("next round = %+v, want %s with the two big files linked", r2, s3)
	}
}

// Past the floor, the count rules again; a young leftover is still swept.
func TestPublish_ageFloor(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	var names []string
	pub := func(now time.Time) Result {
		t.Helper()
		res, err := Publish(context.Background(), Config{LocalRoot: local, Store: m, Root: root, Now: func() time.Time { return now }, MinAge: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	for i := range 4 {
		at := t0.Add(time.Duration(i) * 5 * time.Minute)
		names = append(names, snap(t, local, at, map[string]string{"a/t.parquet": string(rune('a' + i))}))
		pub(at.Add(time.Minute))
	}
	dirs, _ := m.ListDirs(context.Background(), root+"/")
	if !slices.Equal(dirs, names) {
		t.Fatalf("within the hour the root holds %v, want all four %v", dirs, names)
	}
	// A young leftover of a cut publish does not count as kept.
	leftover := snapshotdir.Name(t0.Add(17 * time.Minute))
	m.objs[root+"/"+leftover+"/_INCOMPLETE"] = nil
	m.objs[root+"/"+leftover+"/a/t.parquet"] = []byte("x")
	late := snap(t, local, t0.Add(2*time.Hour), map[string]string{"a/t.parquet": "z"})
	pub(t0.Add(2*time.Hour + time.Minute))
	dirs, _ = m.ListDirs(context.Background(), root+"/")
	if want := []string{names[3], late}; !slices.Equal(dirs, want) {
		t.Errorf("after the hour the root holds %v, want %v", dirs, want)
	}
}

// A local manifest naming a file the round would not send is refused before
// any request: published, no mirror would take it.
func TestPublish_manifestNamingAFileNotSentIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files map[string]string
		drop  string
	}{
		{"a file gone from the folder", map[string]string{"a/t.parquet": "1", "a/u.parquet": "2"}, "a/u.parquet"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := t.TempDir()
			n := snap(t, local, t0, tc.files)
			if err := os.Remove(filepath.Join(local, n, filepath.FromSlash(tc.drop))); err != nil {
				t.Fatal(err)
			}
			m := newMemStore()
			res, err := publish(t, m, local, t0.Add(time.Minute))
			if !errors.Is(err, ErrCorrupt) || res.Published {
				t.Fatalf("round = %+v, %v; want ErrCorrupt", res, err)
			}
			if !strings.Contains(err.Error(), tc.drop) {
				t.Errorf("error does not name %s: %v", tc.drop, err)
			}
			if ops := m.opsLog(); len(ops) > 0 {
				t.Errorf("asked the bucket: %v", ops)
			}
		})
	}
}

// A snapshot that lost its _INCOMPLETE (by hand, or a store that dropped it)
// gets one again before its _SUCCESS goes: without it, the folder would read
// as complete while its files are being deleted.
func TestPublish_removalMarksIncompleteBeforeUnmarkingComplete(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	var names []string
	for i := range 3 {
		at := t0.Add(time.Duration(i) * 5 * time.Minute)
		names = append(names, snap(t, local, at, map[string]string{"a/t.parquet": string(rune('a' + i))}))
		if i == 2 {
			delete(m.objs, root+"/"+names[0]+"/_INCOMPLETE")
			m.resetOps()
		}
		mustPublish(t, m, local, at.Add(time.Minute))
	}
	ops := m.opsLog()
	gone := root + "/" + names[0] + "/"
	mark := indexOf(ops, "put "+gone+"_INCOMPLETE")
	unmark := indexOf(ops, "delete "+gone+"_SUCCESS")
	if mark < 0 || unmark < 0 || mark > unmark {
		t.Errorf("_INCOMPLETE put at %d, _SUCCESS deleted at %d; want the put first: %v", mark, unmark, ops)
	}
}

// A leftover with files and no marker is hidden before any of its files go.
func TestPublish_unmarkedLeftoverIsHiddenFirst(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	mustPublish(t, m, local, t0.Add(time.Minute))
	leftover := snapshotdir.Name(t0.Add(3 * time.Minute))
	m.objs[root+"/"+leftover+"/a/t.parquet"] = []byte("x")
	m.objs[root+"/"+leftover+"/a/u.parquet"] = []byte("y")
	snap(t, local, t0.Add(5*time.Minute), map[string]string{"a/t.parquet": "2"})
	m.resetOps()
	mustPublish(t, m, local, t0.Add(6*time.Minute))
	ops := m.opsLog()
	gone := root + "/" + leftover + "/"
	hide := indexOf(ops, "put "+gone+"_INCOMPLETE")
	first := slices.IndexFunc(ops, func(o string) bool {
		return strings.HasPrefix(o, "delete "+gone) && !strings.HasSuffix(o, "_INCOMPLETE")
	})
	if hide < 0 || first < 0 || hide > first {
		t.Errorf("hidden at %d, first file deleted at %d; want hidden first: %v", hide, first, ops)
	}
	if len(m.keys(gone)) > 0 {
		t.Errorf("leftover not removed: %v", m.keys(gone))
	}
}

// The local cleanup took the snapshot between the listing and the pin: the
// second look stops the round before any request.
func TestPublish_snapshotGoneBeforeThePin(t *testing.T) {
	local := t.TempDir()
	snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	afterPin = func(dir string) { os.Remove(filepath.Join(dir, baseline.SuccessMarker)) }
	t.Cleanup(func() { afterPin = nil })
	m := newMemStore()
	_, err := publish(t, m, local, t0.Add(time.Minute))
	if err == nil || !strings.Contains(err.Error(), "removed before it could be published") {
		t.Fatalf("err = %v", err)
	}
	if ops := m.opsLog(); len(ops) > 0 {
		t.Errorf("asked the bucket: %v", ops)
	}
}

// hangStore never answers a read until its context ends.
type hangStore struct {
	*memStore
	calls atomic.Int32
}

func (h *hangStore) GetSmall(ctx context.Context, key string, max int64) ([]byte, bool, error) {
	h.calls.Add(1)
	<-ctx.Done()
	return nil, false, ctx.Err()
}

// A bucket that never answers ends each round with an error that is logged,
// and the next server's round runs: nothing waits for good.
func TestFeed_aHungBucketEndsTheRoundAndIsSaid(t *testing.T) {
	logs := captureLog(t)
	local := t.TempDir()
	snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	h := &hangStore{memStore: newMemStore()}
	f, _ := New(context.Background(), "s3://bucket/feed", nil)
	f.open = func(context.Context, string) (Store, error) { return h, nil }
	f.now = func() time.Time { return t0.Add(time.Minute) }
	f.stall = 50 * time.Millisecond
	f.Kick("srv1", "one", local)
	f.Kick("srv2", "two", local)
	waitIdle(t, f)
	if h.calls.Load() != 2 {
		t.Errorf("rounds that reached the bucket = %d, want both servers'", h.calls.Load())
	}
	l := logs.String()
	for _, id := range []string{"id=srv1", "id=srv2"} {
		if !strings.Contains(l, "could not publish") || !strings.Contains(l, id) {
			t.Errorf("no failure line for %s:\n%s", id, l)
		}
	}
	if !strings.Contains(l, "no answer from the bucket in 50ms") {
		t.Errorf("the failure does not say the bucket did not answer:\n%s", l)
	}
}

// A round that runs long is said while it runs.
func TestFeed_aSlowRoundIsSaidWhileItRuns(t *testing.T) {
	logs := captureLog(t)
	f := testFeed(t, func(context.Context, Config) (Result, error) {
		time.Sleep(200 * time.Millisecond)
		return Result{Snapshot: "x", Published: true}, nil
	})
	f.slowAfter = 30 * time.Millisecond
	f.Kick("srv1", "one", "/d1")
	waitIdle(t, f)
	if l := logs.String(); !strings.Contains(l, "still running") || !strings.Contains(l, "id=srv1") {
		t.Errorf("no slow-round line:\n%s", l)
	}
	n := strings.Count(logs.String(), "still running")
	time.Sleep(100 * time.Millisecond)
	if m := strings.Count(logs.String(), "still running"); m != n {
		t.Errorf("the slow-round watch kept talking after the round ended (%d -> %d)", n, m)
	}
}

// The feed hands its age floor and request limit to each round.
func TestFeed_passesItsLimitsToEachRound(t *testing.T) {
	var got Config
	f := testFeed(t, func(_ context.Context, cfg Config) (Result, error) { got = cfg; return Result{}, nil })
	f.SetMinAge(3 * time.Hour)
	f.stall = time.Second
	f.Kick("srv1", "one", "/d1")
	waitIdle(t, f)
	if got.MinAge != 3*time.Hour || got.StallTimeout != time.Second {
		t.Errorf("round config = MinAge %s, StallTimeout %s", got.MinAge, got.StallTimeout)
	}
}

// The default floor is 30 minutes: past the newest two, a snapshot 29
// minutes old stays and one 31 minutes old goes.
func TestPublish_defaultAgeFloorIsThirtyMinutes(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	now := t0.Add(time.Hour)
	var names []string
	for _, age := range []time.Duration{31 * time.Minute, 29 * time.Minute, 10 * time.Minute, 5 * time.Minute} {
		at := now.Add(-age)
		names = append(names, snap(t, local, at, map[string]string{"a/t.parquet": age.String()}))
		if _, err := Publish(context.Background(), Config{LocalRoot: local, Store: m, Root: root, Now: func() time.Time { return at }}); err != nil {
			t.Fatal(err)
		}
	}
	last := snap(t, local, now, map[string]string{"a/t.parquet": "now"})
	if _, err := Publish(context.Background(), Config{LocalRoot: local, Store: m, Root: root, Now: func() time.Time { return now }}); err != nil {
		t.Fatal(err)
	}
	dirs, _ := m.ListDirs(context.Background(), root+"/")
	if want := append(names[1:], last); !slices.Equal(dirs, want) {
		t.Errorf("the root holds %v, want %v (the 31-minute-old one removed)", dirs, want)
	}
}

// The floor counts from when a snapshot became complete in the bucket, not
// from the time in its name: snapshots named every 5 minutes, each published
// 25 minutes late (a slow update, a failing publisher, a wait behind another
// server). With the name, the one published at 10:25 went at 10:35.
func TestPublish_ageFloorCountsFromCompletionInTheBucket(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	var clock time.Time
	m.clock = func() time.Time { return clock }
	var names []string
	for i := range 7 {
		at := t0.Add(time.Duration(i) * 5 * time.Minute)
		names = append(names, snap(t, local, at, map[string]string{"a/t.parquet": fmt.Sprint(i)}))
		clock = at.Add(25 * time.Minute)
		if _, err := Publish(context.Background(), Config{LocalRoot: local, Store: m, Root: root, Now: func() time.Time { return clock }}); err != nil {
			t.Fatal(err)
		}
		dirs, _ := m.ListDirs(context.Background(), root+"/")
		// Every snapshot completed less than 30 minutes ago is still there.
		for j := 0; j <= i; j++ {
			done := t0.Add(time.Duration(j)*5*time.Minute + 25*time.Minute)
			if clock.Sub(done) < DefaultMinAge && !slices.Contains(dirs, names[j]) {
				t.Errorf("at %s, %s (complete in the bucket since %s) was removed", clock.Format("15:04"), names[j], done.Format("15:04"))
			}
		}
	}
	// And the floor still ends: the first one, complete 30 minutes before
	// the last publish, is gone.
	dirs, _ := m.ListDirs(context.Background(), root+"/")
	if want := names[1:]; !slices.Equal(dirs, want) {
		t.Errorf("the root holds %v, want %v", dirs, want)
	}
}

// slowStore takes its time with each upload, as a slow link does, and gives
// up only when its context ends.
type slowStore struct {
	*memStore
	took time.Duration
}

func (s *slowStore) PutFile(ctx context.Context, key, path string) error {
	select {
	case <-time.After(s.took):
		return s.memStore.PutFile(ctx, key, path)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// A large file gets more time than the stall limit: a second per MiB on top.
// Without it, every upload longer than the limit would be cut, every round.
func TestTimedStore_aLargeUploadGetsTimeForItsSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "big.parquet")
	if err := os.WriteFile(path, make([]byte, 3<<20), 0o644); err != nil {
		t.Fatal(err)
	}
	s := timedStore{Store: &slowStore{memStore: newMemStore(), took: time.Second}, stall: 300 * time.Millisecond}
	if err := s.PutFile(context.Background(), "k", path); err != nil {
		t.Errorf("a 3 MiB upload taking 1s was cut with a 300ms limit: %v", err)
	}
	small := filepath.Join(t.TempDir(), "small.parquet")
	if err := os.WriteFile(small, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.PutFile(context.Background(), "k2", small); err == nil || !strings.Contains(err.Error(), "no answer from the bucket") {
		t.Errorf("a small upload that hangs past the limit = %v, want it cut", err)
	}
}
