package consoleapp

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/copymirror"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
)

// The resolved pairs of a router's copy (#3659, part of #3585).
//
// A router that reads its copies from the port feed (port_feed_mirror.go)
// writes the resolved pairs of its newest snapshot itself, beside the copy
// (<copy>/.resolved/<snapshot>/), with the code the watch daemon writes its
// own with (baseline_resolve.go: reconstruct.ResolveTableDelta, the same
// merge over the same chain). Without them a table with changes waiting
// weighs its whole chain against the limit of unmerged changes, where the
// router that reads the state folder reads it through its pair: a statement
// over two such tables was answered from an earlier copy, or by the source,
// and took several times the memory.
//
// Written here rather than published in the feed because their life is not
// the snapshot's: the daemon writes them after it published the snapshot
// (and again after a compaction), a failed merge is tried an hour later, an
// unchanged table's pair is linked from the snapshot before, and they are
// removed some time after their snapshot stops being one of the newest. They
// are not in the snapshot's manifest, so a copy of them would come with no
// checksum. Here every input is the copy itself, whose files were checked
// against the manifest on the way in, and ResolveTableDelta checks them
// again before it merges.
//
// When: after every round of the server's goroutine (a new snapshot, a
// retry, the fallback, the first step after the router starts), under the
// copy's lock (copymirror.TryLock, so a sweep never removes a copy mid-merge)
// and one pass at a time in the process. A table whose merge failed waits
// resolveRetryEvery, as in the daemon. /readyz does not wait for the pairs:
// they are a cache, and until they are written the chain is read, or the
// copy before, which has its pairs.

// feedResolveTuning is the DuckDB budget of one merge in a router: one thread
// and 1 GB, not the 2 and 4 GB the capture daemon gives its own (a merge
// measured under 0.5 GB on 20 M rows with 1 M changed, #2231). It runs in
// the router's own process, beside the statements' workers, which were
// sized without it.
var feedResolveTuning = duckdbutil.Tuning{Threads: 1, MemoryLimit: "1GB"}

// routerFeedDiskMore is what the pairs add to the MySQL router's disk, said
// in --port-feed-dir's help. PostgreSQL changes have no such pairs.
const routerFeedDiskMore = ", plus, for the tables with changes waiting, one more copy of those changes merged (the resolved pairs, written by the router itself)"

// feedResolveMu keeps the merges of a process to one at a time, whatever
// the number of servers.
var feedResolveMu sync.Mutex

// resolveCopy writes the resolved pairs of the newest snapshot in server
// id's copy at dir, and starts removing those of snapshots that left it.
func (f *feedMirror) resolveCopy(ctx context.Context, id, dir string) {
	feedResolveMu.Lock()
	defer feedResolveMu.Unlock()
	if _, err := os.Stat(dir); err != nil {
		return // no copy yet
	}
	unlock, busy, err := copymirror.TryLock(dir)
	switch {
	case err != nil:
		if f.said.sayNow(id, "resolve lock: "+err.Error()) {
			slog.Warn("port feed mirror: resolved pairs: the copy's lock cannot be taken, so its pairs are not written now; statements read the changes as before",
				"server", f.name(id), "error", err)
		}
		return
	case busy:
		return // a round of another process; the next one writes them
	}
	defer unlock()
	snaps, err := completeSnapshotNames(dir)
	if err != nil {
		slog.Warn("port feed mirror: resolved pairs: could not read the copy, so none is written", "server", f.name(id), "error", err)
		return
	}
	root := filepath.Join(dir, baseline.ResolvedDirName)
	sweepResolved(root, snaps)
	if len(snaps) == 0 {
		return
	}
	started := time.Now()
	newest := filepath.Join(dir, snaps[len(snaps)-1])
	prev := ""
	if len(snaps) > 1 {
		prev = filepath.Join(dir, snaps[len(snaps)-2])
	}
	chains, err := listSnapshotChains(ctx, newest)
	if err != nil {
		slog.Warn("port feed mirror: resolved pairs: could not list the newest snapshot's changes", "server", f.name(id), "error", err)
		return
	}
	bases := make([]string, 0, len(chains))
	for base, c := range chains {
		if !c.Legacy && len(c.Files) >= 2 {
			bases = append(bases, base)
		}
	}
	sort.Strings(bases)
	f.forgetResolveRetries(id, bases)
	mctx := duckdbutil.WithSessionTuning(ctx, feedResolveTuning)
	space := newDiskSpaceCheck()
	merged, linked, failed := 0, 0, 0
	for _, base := range bases {
		if ctx.Err() != nil {
			return
		}
		c := chains[base]
		if resolvedCurrent(base, c) {
			continue
		}
		key := resolveRetryKey(id, base)
		if f.resolveWait(key) > 0 {
			continue
		}
		prevBase := ""
		if prev != "" {
			prevBase = filepath.Join(prev, filepath.Base(filepath.Dir(base)), filepath.Base(base))
		}
		var need int64
		for _, p := range c.Paths() {
			if fi, err := os.Stat(p); err == nil {
				need += fi.Size()
			}
		}
		err := space(root, need)
		var written, wasLinked bool
		if err == nil {
			written, wasLinked, err = resolveTableDelta(mctx, base, c, prevBase)
		}
		switch {
		case err != nil && ctx.Err() != nil:
			return
		case err != nil:
			failed++
			f.setResolveRetry(key, f.now().Add(resolveRetryEvery))
			slog.Warn("port feed mirror: resolved pairs: a table's changes were not merged into one pair; statements read them as before, and the merge is tried again later",
				"server", f.name(id), "table", filepath.Base(filepath.Dir(base))+"."+strings.TrimSuffix(filepath.Base(base), ".parquet"),
				"again_in", resolveRetryEvery.String(), "error", err)
		case written && wasLinked:
			linked++
		case written:
			merged++
		}
		if err == nil {
			f.setResolveRetry(key, time.Time{})
		}
	}
	if merged+linked+failed > 0 {
		slog.Info("port feed mirror: resolved pairs: done for the copy's newest snapshot", "server", f.name(id),
			"snapshot", snaps[len(snaps)-1], "tables_merged", merged, "tables_unchanged", linked, "tables_failed", failed,
			"took_ms", time.Since(started).Milliseconds())
	}
}

// resolveWait is how long the table at key still waits after a failed merge.
func (f *feedMirror) resolveWait(key string) time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resolveRetry[key].Sub(f.now())
}

// setResolveRetry records when the table at key may be merged again; zero
// forgets it.
func (f *feedMirror) setResolveRetry(key string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if at.IsZero() {
		delete(f.resolveRetry, key)
		return
	}
	if f.resolveRetry == nil {
		f.resolveRetry = map[string]time.Time{}
	}
	f.resolveRetry[key] = at
}

// forgetResolveRetries drops the waits of server id's tables that have no
// chain to merge any more, as the daemon does (resolveNewest).
func (f *feedMirror) forgetResolveRetries(id string, bases []string) {
	keep := make(map[string]bool, len(bases))
	for _, b := range bases {
		keep[resolveRetryKey(id, b)] = true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for key := range f.resolveRetry {
		if strings.HasPrefix(key, id+"\x00") && !keep[key] {
			delete(f.resolveRetry, key)
		}
	}
}
