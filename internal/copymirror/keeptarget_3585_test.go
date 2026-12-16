package copymirror

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Config.KeepTarget (#3585): a router that starts from nothing on a large
// copy, and whose round is cut (a network error, a restart of the pod), must
// not throw away what it downloaded because the source published a newer
// snapshot meanwhile.

// cutRound runs a round over t1 that is cancelled once "a/one.parquet" is
// downloaded (the fake hands the body over, and the round stops before the
// next file), leaving the download unfinished.
func cutRound(t *testing.T, src *fakeSource, cfg Config) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src.onGet = func(key string) {
		if strings.HasSuffix(key, "/a/one.parquet") {
			cancel()
		}
	}
	if _, err := Sync(ctx, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("the cut round ended with %v, want it cancelled", err)
	}
	src.onGet = nil
	if !exists(cfg.Dir, "."+t1+downloadingSuffix, "a", "one.parquet") {
		t.Fatal("the cut round left nothing downloaded; the test does not test anything")
	}
}

func TestSync_keepTargetFinishesTheDownloadACutRoundStarted(t *testing.T) {
	src := newSource()
	src.publish(t1, map[string]string{"a/one.parquet": "one", "b/two.parquet": "two"})
	cfg := testConfig(t, src)
	cfg.KeepTarget = true
	cutRound(t, src, cfg)
	src.publish(t2, map[string]string{"a/one.parquet": "one", "b/two.parquet": "TWO"})

	res := mustSync(t, cfg)
	if res.Downloaded != t1 || res.FilesResumed != 1 || src.gets[t1+"/a/one.parquet"] != 1 {
		t.Fatalf("round after the cut = %+v (one.parquet fetched %d times), want %s finished with one.parquet kept",
			res, src.gets[t1+"/a/one.parquet"], t1)
	}
	// The round after brings the newest, linking what did not change.
	res = mustSync(t, cfg)
	if res.Downloaded != t2 || res.FilesLinked != 1 || src.gets[t2+"/a/one.parquet"] != 0 {
		t.Fatalf("next round = %+v, want %s with one.parquet linked", res, t2)
	}
}

// Off (the watch daemon's mirror, as before): the cut download is swept and
// the newest is brought from the start.
func TestSync_withoutKeepTargetACutDownloadIsThrownAway(t *testing.T) {
	src := newSource()
	src.publish(t1, map[string]string{"a/one.parquet": "one", "b/two.parquet": "two"})
	cfg := testConfig(t, src)
	cutRound(t, src, cfg)
	src.publish(t2, map[string]string{"a/one.parquet": "one", "b/two.parquet": "TWO"})

	res := mustSync(t, cfg)
	if res.Downloaded != t2 || res.FilesResumed != 0 || exists(cfg.Dir, "."+t1+downloadingSuffix) {
		t.Fatalf("round after the cut = %+v, want %s brought whole and the cut download swept", res, t2)
	}
}

// The unfinished snapshot is gone from the source: the newest is brought and
// the leftover swept.
func TestSync_keepTargetLetsGoOfASnapshotTheSourceNoLongerHas(t *testing.T) {
	src := newSource()
	src.publish(t1, map[string]string{"a/one.parquet": "one", "b/two.parquet": "two"})
	cfg := testConfig(t, src)
	cfg.KeepTarget = true
	cutRound(t, src, cfg)
	src.remove(t1)
	src.publish(t2, map[string]string{"a/one.parquet": "one", "b/two.parquet": "TWO"})

	res := mustSync(t, cfg)
	if res.Downloaded != t2 || exists(cfg.Dir, "."+t1+downloadingSuffix) {
		t.Fatalf("round = %+v, want %s and the leftover of %s swept", res, t2, t1)
	}
}

// The unfinished snapshot is older than what the mirror holds (a leftover
// from before a newer one landed): it is not brought.
func TestSync_keepTargetNeverBringsWhatIsOlderThanTheMirror(t *testing.T) {
	src := newSource()
	src.publish(t1, map[string]string{"a/one.parquet": "one", "b/two.parquet": "two"})
	cfg := testConfig(t, src)
	cfg.KeepTarget = true
	cutRound(t, src, cfg)
	src.remove(t1)
	src.publish(t2, map[string]string{"a/one.parquet": "one", "b/two.parquet": "TWO"})
	mustSync(t, cfg)
	src.publish(t1, map[string]string{"a/one.parquet": "one", "b/two.parquet": "two"})
	if err := os.MkdirAll(filepath.Join(cfg.Dir, "."+t1+downloadingSuffix), 0o700); err != nil {
		t.Fatal(err)
	}
	res := mustSync(t, cfg)
	if res.Downloaded != "" || res.Newest != t2 {
		t.Fatalf("round = %+v, want nothing brought", res)
	}
}

// The unfinished download is older than what the mirror holds, and a newer
// one is published: the newest is brought, never the older leftover.
func TestSync_keepTargetSkipsAnUnfinishedSnapshotOlderThanTheMirror(t *testing.T) {
	src := newSource()
	cfg := testConfig(t, src)
	cfg.KeepTarget = true
	src.publish(t1, map[string]string{"a/one.parquet": "one", "b/two.parquet": "two"})
	cutRound(t, src, cfg) // leaves .t1.downloading
	src.publish(t2, map[string]string{"a/one.parquet": "one", "b/two.parquet": "TWO"})
	src.remove(t1)
	mustSync(t, cfg) // the mirror holds t2; t1's leftover is swept
	if err := os.MkdirAll(filepath.Join(cfg.Dir, "."+t1+downloadingSuffix, "a"), 0o700); err != nil {
		t.Fatal(err)
	}
	src.publish(t1, map[string]string{"a/one.parquet": "one", "b/two.parquet": "two"})
	src.publish(t3, map[string]string{"a/one.parquet": "one", "b/two.parquet": "THREE"})
	res := mustSync(t, cfg)
	if res.Downloaded != t3 {
		t.Fatalf("round = %+v, want %s: the leftover of %s is older than the mirror's %s", res, t3, t1, t2)
	}
}
