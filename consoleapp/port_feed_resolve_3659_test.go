package consoleapp

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/copymirror"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// The resolved pairs of a router's copy (#3659).

var ordersDDL = "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n);\n"

// chainCopy writes into dir (a router's copy) a complete snapshot at at
// holding shop.orders with a chain of pairs, a manifest over its files and
// _SUCCESS, as a round leaves one. pairs is how many pairs the chain has (2
// or 3). It returns the table file's path.
func chainCopy(t *testing.T, dir string, at time.Time, pairs int) string {
	t.Helper()
	snap := filepath.Join(dir, reconstruct.SnapshotDirName(at))
	base := filepath.Join(snap, "shop", "orders.parquet")
	cols, err := baseline.ParseSchemaText(ordersDDL)
	if err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(base, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range [][]string{{"1", "new"}, {"2", "paid"}, {"3", "held"}} {
		if err := w.WriteRow(r, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	pair := func(seq int, dead []int64, rows ...[3]string) {
		t.Helper()
		md := map[string]string{
			baseline.MetaKeyBinlogFile: "b.1", baseline.MetaKeyBinlogPos: "9",
			baseline.MetaKeyDeltaChainStart: "2026-04-30T03:00:00Z",
			baseline.MetaKeyDeltaBaseAnchor: "b.1:1", baseline.MetaKeyDeltaBaseSize: "1",
		}
		err := baseline.WriteTableDeltaPair(base, seq, cols, md, dead, func(emit func([]string, []bool) error) error {
			for _, r := range rows {
				tomb := r[2] == baseline.TableDeltaOpDelete
				if err := emit([]string{r[0], r[1], r[0], r[2]}, []bool{tomb, tomb, false, false}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	pair(0, []int64{0, 1}, [3]string{"1", "shipped", "u"}, [3]string{"2", "", "d"}, [3]string{"4", "new", "u"})
	pair(1, []int64{0}, [3]string{"1", "returned", "u"}, [3]string{"4", "", "d"}, [3]string{"5", "new", "u"})
	if pairs > 2 {
		pair(2, nil, [3]string{"6", "new", "u"})
	}
	if err := baselineintegrity.WriteManifest(snap); err != nil {
		t.Fatal(err)
	}
	if err := baseline.WriteSuccessMarker(snap); err != nil {
		t.Fatal(err)
	}
	return base
}

// stateOf reads the table's state through its resolved pair, and through
// its chain, with DuckDB.
func stateOf(t *testing.T, base string) (viaPair, viaChain []string) {
	t.Helper()
	chain, err := baseline.ListTableDelta(context.Background(), base)
	if err != nil || chain == nil {
		t.Fatalf("chain: %v %v", chain, err)
	}
	r, ok := baseline.FindResolvedTableDelta(base, chain.Files)
	if !ok {
		t.Fatalf("no resolved pair beside %s", base)
	}
	lit := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	read := func(q string) []string {
		ddb, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		defer ddb.Close()
		rows, err := ddb.Query("SELECT id::VARCHAR || '=' || status FROM (" + q + ") ORDER BY id")
		if err != nil {
			t.Fatalf("%v\n%s", err, q)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			rows.Scan(&s)
			out = append(out, s)
		}
		return out
	}
	var pos, ups []string
	for _, f := range chain.Files {
		pos, ups = append(pos, lit(f.Posdel)), append(ups, lit(f.Upserts))
	}
	return read(baseline.TableDeltaOnePairStateSQL(lit(base), lit(r.Posdel), lit(r.Upserts), "")),
		read(baseline.TableDeltaStateSQL(lit(base), "["+strings.Join(pos, ", ")+"]", "["+strings.Join(ups, ", ")+"]", base, ""))
}

func copyDir(t *testing.T, ft *feedTest, id string) string {
	t.Helper()
	d := console.PortFeedMirrorDir(ft.f.set.Dir, id)
	if err := os.MkdirAll(d, 0o700); err != nil {
		t.Fatal(err)
	}
	return d
}

// The pass writes the pair a statement reads, and it reads the same state
// as the chain (P1 control, P6 half).
func TestResolveCopy_writesThePairOfTheNewestSnapshot_3659(t *testing.T) {
	ft := newFeedTest(t)
	dir := copyDir(t, ft, "a1")
	base := chainCopy(t, dir, feedT0, 2)
	ft.f.resolveCopy(context.Background(), "a1", dir)
	pair, chain := stateOf(t, base)
	if want := []string{"1=returned", "3=held", "5=new"}; !reflect.DeepEqual(pair, want) || !reflect.DeepEqual(chain, want) {
		t.Fatalf("through the pair %v, through the chain %v, want both %v", pair, chain, want)
	}
}

// The next snapshot with the same chain links the pair instead of merging
// again (P5).
func TestResolveCopy_anUnchangedChainIsLinked_3659(t *testing.T) {
	ft := newFeedTest(t)
	dir := copyDir(t, ft, "a1")
	base1 := chainCopy(t, dir, feedT0, 2)
	ft.f.resolveCopy(context.Background(), "a1", dir)
	base2 := chainCopy(t, dir, feedT0.Add(5*time.Minute), 2)
	merges := 0
	prev := resolveTableDelta
	t.Cleanup(func() { resolveTableDelta = prev })
	resolveTableDelta = func(ctx context.Context, base string, c *baseline.TableDeltaChain, prevBase string) (bool, bool, error) {
		done, linked, err := prev(ctx, base, c, prevBase)
		if !linked {
			merges++
		}
		return done, linked, err
	}
	// The fixture writes the same bytes, so the carried pair is this chain's.
	ft.f.resolveCopy(context.Background(), "a1", dir)
	c1, _ := baseline.ListTableDelta(context.Background(), base1)
	c2, _ := baseline.ListTableDelta(context.Background(), base2)
	r1, ok1 := baseline.FindResolvedTableDelta(base1, c1.Files)
	r2, ok2 := baseline.FindResolvedTableDelta(base2, c2.Files)
	if !ok1 || !ok2 {
		t.Fatalf("pairs: %v %v", ok1, ok2)
	}
	if merges != 0 || inodeOf(t, r1.Upserts) != inodeOf(t, r2.Upserts) {
		t.Errorf("the unchanged chain was merged again (%d merges), not linked", merges)
	}
}

func inodeOf(t *testing.T, p string) uint64 {
	t.Helper()
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Sys().(*syscall.Stat_t).Ino
}

// A pair is never read against another snapshot (P2) nor another chain
// (P3): it is found by its snapshot's name and its chain's range.
func TestResolveCopy_aPairIsNeverTakenForAnotherSnapshotOrChain_3659(t *testing.T) {
	ft := newFeedTest(t)
	dir := copyDir(t, ft, "a1")
	base1 := chainCopy(t, dir, feedT0, 2)
	ft.f.resolveCopy(context.Background(), "a1", dir)
	// A newer snapshot whose chain grew by one pair.
	base2 := chainCopy(t, dir, feedT0.Add(5*time.Minute), 3)
	c2, _ := baseline.ListTableDelta(context.Background(), base2)
	if _, ok := baseline.FindResolvedTableDelta(base2, c2.Files); ok {
		t.Fatal("the newer snapshot found a pair before any was written for it")
	}
	// The older pair copied by hand under the newer snapshot's name: its
	// range is the old chain's, so it is not this chain's pair.
	c1, _ := baseline.ListTableDelta(context.Background(), base1)
	r1, _ := baseline.FindResolvedTableDelta(base1, c1.Files)
	stray := filepath.Join(dir, baseline.ResolvedDirName, filepath.Base(filepath.Dir(filepath.Dir(base2))), "shop")
	os.MkdirAll(stray, 0o755)
	for _, p := range []string{r1.Posdel, r1.Upserts} {
		b, _ := os.ReadFile(p)
		os.WriteFile(filepath.Join(stray, filepath.Base(p)), b, 0o644)
	}
	if _, ok := baseline.FindResolvedTableDelta(base2, c2.Files); ok {
		t.Fatal("a pair of the older chain was taken for the newer one")
	}
	ft.f.resolveCopy(context.Background(), "a1", dir)
	if pair, chain := stateOf(t, base2); !reflect.DeepEqual(pair, chain) {
		t.Fatalf("the newer snapshot: through the pair %v, through the chain %v", pair, chain)
	}
}

// A pair damaged on disk is not taken as current, and the pass writes it
// again (P4).
func TestResolveCopy_aDamagedPairIsWrittenAgain_3659(t *testing.T) {
	ft := newFeedTest(t)
	dir := copyDir(t, ft, "a1")
	base := chainCopy(t, dir, feedT0, 2)
	ft.f.resolveCopy(context.Background(), "a1", dir)
	c, _ := baseline.ListTableDelta(context.Background(), base)
	r, _ := baseline.FindResolvedTableDelta(base, c.Files)
	if err := os.Truncate(r.Upserts, 7); err != nil {
		t.Fatal(err)
	}
	if resolvedCurrent(base, c) {
		t.Fatal("a truncated pair reads as current")
	}
	ft.f.resolveCopy(context.Background(), "a1", dir)
	if !resolvedCurrent(base, c) {
		t.Fatal("the damaged pair was not written again")
	}
	if pair, chain := stateOf(t, base); !reflect.DeepEqual(pair, chain) {
		t.Fatalf("through the pair %v, through the chain %v", pair, chain)
	}
}

// A merge that fails leaves no pair (statements read the chain, as without
// this change) and waits before it is tried again (P1).
func TestResolveCopy_aFailedMergeLeavesNoPairAndWaits_3659(t *testing.T) {
	ft := newFeedTest(t)
	dir := copyDir(t, ft, "a1")
	base := chainCopy(t, dir, feedT0, 2)
	calls := 0
	prev := resolveTableDelta
	t.Cleanup(func() { resolveTableDelta = prev })
	resolveTableDelta = func(context.Context, string, *baseline.TableDeltaChain, string) (bool, bool, error) {
		calls++
		return false, false, errors.New("disk said no")
	}
	ft.f.resolveCopy(context.Background(), "a1", dir)
	ft.f.resolveCopy(context.Background(), "a1", dir)
	c, _ := baseline.ListTableDelta(context.Background(), base)
	if _, ok := baseline.FindResolvedTableDelta(base, c.Files); ok || calls != 1 {
		t.Fatalf("after a failed merge: pair=%v, %d tries; want no pair and one try until the wait is over", ok, calls)
	}
	ft.advance(resolveRetryEvery + time.Second)
	resolveTableDelta = prev
	ft.f.resolveCopy(context.Background(), "a1", dir)
	if _, ok := baseline.FindResolvedTableDelta(base, c.Files); !ok {
		t.Fatal("no pair after the wait")
	}
}

// A PostgreSQL copy has no numbered chains: nothing is written, nothing
// fails (P7).
func TestResolveCopy_aPostgresCopyIsLeftAsItIs_3659(t *testing.T) {
	ft := newFeedTest(t)
	dir := copyDir(t, ft, "pg1")
	snap := filepath.Join(dir, reconstruct.SnapshotDirName(feedT0))
	for _, f := range []string{"public/t.parquet", "public/t.000000.pgnew"} {
		p := filepath.Join(snap, f)
		os.MkdirAll(filepath.Dir(p), 0o700)
		os.WriteFile(p, []byte("x"), 0o600)
	}
	baseline.WriteSuccessMarker(snap)
	called := false
	prev := resolveTableDelta
	t.Cleanup(func() { resolveTableDelta = prev })
	resolveTableDelta = func(context.Context, string, *baseline.TableDeltaChain, string) (bool, bool, error) {
		called = true
		return false, false, nil
	}
	ft.f.resolveCopy(context.Background(), "pg1", dir)
	if called {
		t.Error("a merge ran over a PostgreSQL copy")
	}
	if _, err := os.Stat(filepath.Join(dir, baseline.ResolvedDirName)); err == nil {
		t.Error("a pairs folder was made beside a PostgreSQL copy")
	}
}

// The pass holds the copy's lock while it merges (a sweep or another
// process stands aside), merges one table at a time in the process, and
// gives each merge the router's small budget (P9, P10).
func TestResolveCopy_lockOneAtATimeAndBudget_3659(t *testing.T) {
	ft := newFeedTest(t)
	dirs := []string{copyDir(t, ft, "a1"), copyDir(t, ft, "b2")}
	for _, d := range dirs {
		chainCopy(t, d, feedT0, 2)
	}
	var running, most atomic.Int32
	prev := resolveTableDelta
	t.Cleanup(func() { resolveTableDelta = prev })
	resolveTableDelta = func(ctx context.Context, base string, c *baseline.TableDeltaChain, prevBase string) (bool, bool, error) {
		n := running.Add(1)
		defer running.Add(-1)
		for {
			m := most.Load()
			if n <= m || most.CompareAndSwap(m, n) {
				break
			}
		}
		if got := duckdbutil.DefaultTuningFor(ctx); got != feedResolveTuning {
			t.Errorf("a merge ran with %+v, want the router's %+v", got, feedResolveTuning)
		}
		dir := filepath.Dir(filepath.Dir(filepath.Dir(base)))
		if _, busy, err := copymirror.TryLock(dir); err != nil || !busy {
			t.Errorf("the copy was not locked during its merge (busy=%v, %v)", busy, err)
		}
		time.Sleep(20 * time.Millisecond)
		return prev(ctx, base, c, prevBase)
	}
	var wg sync.WaitGroup
	for i, id := range []string{"a1", "b2"} {
		wg.Add(1)
		go func() { defer wg.Done(); ft.f.resolveCopy(context.Background(), id, dirs[i]) }()
	}
	wg.Wait()
	if most.Load() != 1 {
		t.Errorf("%d merges ran at once, want one at a time", most.Load())
	}
	// A copy held by a round (another process) is left for the next pass.
	d := copyDir(t, ft, "c3")
	base := chainCopy(t, d, feedT0, 2)
	unlock, _, _ := copymirror.TryLock(d)
	resolveTableDelta = prev
	ft.f.resolveCopy(context.Background(), "c3", d)
	unlock()
	c, _ := baseline.ListTableDelta(context.Background(), base)
	if _, ok := baseline.FindResolvedTableDelta(base, c.Files); ok {
		t.Error("pairs were written into a copy a round held")
	}
}

// The first step after the router starts writes the pairs of a copy left on
// disk, with no new snapshot to bring (P13); the pairs of a snapshot that
// left the copy are marked to go (P11).
func TestResolveCopy_firstStepAndSnapshotsThatLeft_3659(t *testing.T) {
	ft := newFeedTest(t)
	dir, mem := ft.register("a1")
	os.MkdirAll(dir, 0o700)
	base := chainCopy(t, dir, feedT0, 2)
	ft.f.sync = func(context.Context, copymirror.Config) (copymirror.Result, error) { return copymirror.Result{}, nil }
	ft.f.step(context.Background(), "a1", dir, mem)
	c, _ := baseline.ListTableDelta(context.Background(), base)
	if _, ok := baseline.FindResolvedTableDelta(base, c.Files); !ok {
		t.Fatal("the first step wrote no pair for the copy on disk")
	}
	old := filepath.Join(dir, baseline.ResolvedDirName, "2026-01-01T00-00-00Z")
	os.MkdirAll(old, 0o755)
	ft.f.resolveCopy(context.Background(), "a1", dir)
	if _, err := os.Stat(filepath.Join(old, baseline.ResolvedLeavingMark)); err != nil {
		t.Errorf("the pairs of a snapshot no longer in the copy were not marked to go: %v", err)
	}
}

// The watch daemon's own mirror writes no pairs: its loop is unchanged (P8).
func TestCopyMirrorLoop_writesNoPairs_3659(t *testing.T) {
	dir := t.TempDir()
	chainCopy(t, dir, feedT0, 2)
	st := newCopyMirrorState()
	reg, err := console.LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Add(console.ServerEntry{Name: "s", DSN: "u:p@tcp(127.0.0.1:1)/i", BaselineS3: "s3://b/p"}); err != nil {
		t.Fatal(err)
	}
	runCopyMirrorRound(context.Background(), reg, bootMirror{}, st, func(context.Context, copyMirrorTarget) (copymirror.Result, error) {
		return copymirror.Result{Newest: "x"}, nil
	})
	if _, err := os.Stat(filepath.Join(dir, baseline.ResolvedDirName)); err == nil {
		t.Error("the watch daemon's mirror loop wrote resolved pairs")
	}
}

// A pair already current is not handed to the merge at all (no disk check,
// no call): a pass over an unchanged copy only reads footers.
func TestResolveCopy_aCurrentPairIsNotMergedAgain_3659(t *testing.T) {
	ft := newFeedTest(t)
	dir := copyDir(t, ft, "a1")
	chainCopy(t, dir, feedT0, 2)
	ft.f.resolveCopy(context.Background(), "a1", dir)
	calls := 0
	prev := resolveTableDelta
	t.Cleanup(func() { resolveTableDelta = prev })
	resolveTableDelta = func(ctx context.Context, base string, c *baseline.TableDeltaChain, prevBase string) (bool, bool, error) {
		calls++
		return prev(ctx, base, c, prevBase)
	}
	ft.f.resolveCopy(context.Background(), "a1", dir)
	if calls != 0 {
		t.Errorf("a current pair was handed to the merge %d times", calls)
	}
}
