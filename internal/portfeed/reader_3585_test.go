package portfeed

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/copymirror"
)

// The reader side the routers use (#3585, PR 5): the pointer they poll, and
// a cold reader whose round is cut while the feed keeps publishing.

func TestReadNewest(t *testing.T) {
	m := newMemStore()
	ctx := context.Background()
	if name, found, err := ReadNewest(ctx, m, root); err != nil || found || name != "" {
		t.Fatalf("empty root: %q %v %v, want not found", name, found, err)
	}
	local := t.TempDir()
	s1 := snap(t, local, t0, map[string]string{"a/t.parquet": "x"})
	mustPublish(t, m, local, t0.Add(time.Minute))
	if name, found, err := ReadNewest(ctx, m, root); err != nil || !found || name != s1 {
		t.Fatalf("after a publish: %q %v %v, want %s", name, found, err, s1)
	}
	// What the feed writes is what the reader reads, a newline included.
	if got := m.get(root + "/" + baseline.NewestPointerName); strings.TrimSpace(got) != s1 {
		t.Fatalf("_NEWEST holds %q", got)
	}
	for _, junk := range []string{"", "  \n", "../x", "not-a-snapshot", s1 + "/x"} {
		m.objs[root+"/"+baseline.NewestPointerName] = []byte(junk)
		if name, found, err := ReadNewest(ctx, m, root); err != nil || !found || name != "" {
			t.Errorf("_NEWEST %q: %q %v %v, want found with no name", junk, name, found, err)
		}
	}
	denied := errors.New("AccessDenied")
	m.fail = func(op, key string) error { return denied }
	if _, _, err := ReadNewest(ctx, m, root); !errors.Is(err, denied) {
		t.Fatalf("a refused read = %v, want the refusal", err)
	}
}

func TestRootOfIsTheFeedsRoot(t *testing.T) {
	f, err := New(context.Background(), "s3://bucket//feed/", nil)
	if err != nil {
		t.Fatal(err)
	}
	bucket, prefix, err := ParseURL("s3://bucket//feed/")
	if err != nil || bucket != "bucket" || prefix != "feed" {
		t.Fatalf("ParseURL = %q %q %v", bucket, prefix, err)
	}
	for _, id := range []string{"abc123", "a.b", "", ".x", "_x", "a/b"} {
		want, werr := f.Root(id)
		got, gerr := RootOf(prefix, id)
		if got != want || (werr == nil) != (gerr == nil) {
			t.Errorf("RootOf(%q) = %q %v, Feed.Root = %q %v", id, got, gerr, want, werr)
		}
	}
	if got, _ := RootOf("", "abc"); got != "abc" {
		t.Errorf("RootOf at the bucket's root = %q", got)
	}
}

// A cold reader whose round is cut (a pod restart) after part of a large
// snapshot, while the feed publishes twice more: with KeepTarget (what the
// routers run) the next round finishes the snapshot it started, keeping what
// it had; the age floor is what keeps that snapshot in the bucket.
func TestCutColdReaderFinishesItsSnapshotWithKeepTarget(t *testing.T) {
	for _, keep := range []bool{true, false} {
		local := t.TempDir()
		m := newMemStore()
		files := map[string]string{"a/big1.parquet": strings.Repeat("x", 1000), "a/big2.parquet": strings.Repeat("y", 1000), "a/zz.parquet": "z1"}
		s1 := snap(t, local, t0, files)
		pub := func(now time.Time) {
			t.Helper()
			if _, err := Publish(context.Background(), Config{LocalRoot: local, Store: m, Root: root, Now: func() time.Time { return now }}); err != nil {
				t.Fatal(err)
			}
		}
		pub(t0.Add(time.Minute))
		cold := filepath.Join(t.TempDir(), "cold")
		cfg := func(src copymirror.Source, now time.Time) copymirror.Config {
			return copymirror.Config{
				Dir: cold, Source: src, SourceName: "s3://bucket/" + root, Headroom: -1, KeepTarget: keep,
				FreeBytes: func(string) (uint64, bool) { return 0, false },
				Gone:      func(err error) bool { return errors.Is(err, errNoSuchKey) },
				Now:       func() time.Time { return now },
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		cut := &cutOn{view: view{m, root + "/"}, match: "big2.parquet", cancel: cancel}
		if _, err := copymirror.Sync(ctx, cfg(cut, t0.Add(2*time.Minute))); !errors.Is(err, context.Canceled) {
			t.Fatalf("keep=%v: the cut round ended with %v", keep, err)
		}
		files["a/zz.parquet"] = "z2"
		snap(t, local, t0.Add(5*time.Minute), files)
		pub(t0.Add(6 * time.Minute))
		files["a/zz.parquet"] = "z3"
		s3 := snap(t, local, t0.Add(10*time.Minute), files)
		pub(t0.Add(11 * time.Minute))

		res, err := copymirror.Sync(context.Background(), cfg(view{m, root + "/"}, t0.Add(12*time.Minute)))
		if err != nil {
			t.Fatalf("keep=%v: %v", keep, err)
		}
		if keep {
			if res.Downloaded != s1 || res.FilesResumed == 0 {
				t.Fatalf("keep=%v: round after the cut = %+v, want %s finished with what the cut round had", keep, res, s1)
			}
			res, err = copymirror.Sync(context.Background(), cfg(view{m, root + "/"}, t0.Add(13*time.Minute)))
			if err != nil || res.Downloaded != s3 || res.FilesLinked != 2 {
				t.Fatalf("keep=%v: next round = %+v %v, want %s with the two big files linked", keep, res, err, s3)
			}
			continue
		}
		if res.Downloaded != s3 || res.FilesResumed != 0 {
			t.Fatalf("keep=%v: round after the cut = %+v, want %s brought from the start", keep, res, s3)
		}
	}
}

// cutOn cancels the round when a key ending in match is asked for.
type cutOn struct {
	view
	match  string
	cancel context.CancelFunc
}

func (c *cutOn) Get(ctx context.Context, key string) (_ io.ReadCloser, err error) {
	if strings.HasSuffix(key, c.match) {
		c.cancel()
		return nil, context.Canceled
	}
	return c.view.Get(ctx, key)
}
