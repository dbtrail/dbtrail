package portfeed

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/copymirror"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// The port feed (#3585, step 2) checked against the real copymirror.Sync:
// what a round writes is what a replica's mirror reads.

const root = "feed/srv1"

var t0 = time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)

// snap writes a complete local snapshot under dir, dated at, with files
// (relative path -> content), and its manifest. It returns its name.
func snap(t *testing.T, dir string, at time.Time, files map[string]string) string {
	t.Helper()
	name := snapshotdir.Name(at)
	sd := filepath.Join(dir, name)
	for rel, content := range files {
		p := filepath.Join(sd, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := baselineintegrity.WriteManifest(sd); err != nil {
		t.Fatal(err)
	}
	if err := baseline.WriteSuccessMarker(sd); err != nil {
		t.Fatal(err)
	}
	return name
}

func publish(t *testing.T, m *memStore, local string, now time.Time) (Result, error) {
	t.Helper()
	// The count alone, as the tests of the count expect; the age floor has
	// tests of its own.
	return Publish(context.Background(), Config{LocalRoot: local, Store: m, Root: root, Now: func() time.Time { return now }, MinAge: -1})
}

func mustPublish(t *testing.T, m *memStore, local string, now time.Time) Result {
	t.Helper()
	res, err := publish(t, m, local, now)
	if err != nil {
		t.Fatalf("publish: %v (%+v)", err, res)
	}
	return res
}

// mirror runs one real copymirror round over the root into dir.
func mirror(t *testing.T, m *memStore, dir string, now time.Time) copymirror.Result {
	t.Helper()
	res, err := copymirror.Sync(context.Background(), copymirror.Config{
		Dir: dir, Source: view{m, root + "/"}, SourceName: "s3://bucket/" + root, Headroom: -1,
		FreeBytes: func(string) (uint64, bool) { return 0, false },
		Gone:      func(err error) bool { return errors.Is(err, errNoSuchKey) },
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("mirror: %v (%+v)", err, res)
	}
	return res
}

func readMirrored(t *testing.T, dir, name, rel string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, name, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("mirrored %s/%s: %v", name, rel, err)
	}
	return string(b)
}

func indexOf(ops []string, op string) int { return slices.Index(ops, op) }

func TestPublish_firstRoundIntoAnEmptyPrefix(t *testing.T) {
	local := t.TempDir()
	name := snap(t, local, t0, map[string]string{
		"shop/orders.parquet":        "orders-v1",
		"shop/items.parquet":         "items-v1",
		"_ARCHIVE_CHECKED":           "{}",
		"views.sql":                  "-- local paths",
		"shop/orders.parquet.keyidx": "index",
	})
	m := newMemStore()
	res := mustPublish(t, m, local, t0.Add(time.Minute))
	if !res.Published || res.Snapshot != name || res.Previous != "" {
		t.Fatalf("result = %+v", res)
	}
	for _, k := range []string{MarkerName, name + "/_INCOMPLETE", name + "/shop/orders.parquet", name + "/shop/items.parquet",
		name + "/_ARCHIVE_CHECKED", name + "/_MANIFEST", name + "/_SUCCESS", "_NEWEST"} {
		if !m.has(root + "/" + k) {
			t.Errorf("%s was not published", k)
		}
	}
	for _, k := range []string{name + "/views.sql", name + "/shop/orders.parquet.keyidx"} {
		if m.has(root + "/" + k) {
			t.Errorf("%s stays on this machine and was published", k)
		}
	}
	if got := m.get(root + "/_NEWEST"); got != name+"\n" {
		t.Errorf("_NEWEST = %q", got)
	}
	// The order a reader relies on.
	ops := m.opsLog()
	inc := indexOf(ops, "put "+root+"/"+name+"/_INCOMPLETE")
	man := indexOf(ops, "put "+root+"/"+name+"/_MANIFEST")
	suc := indexOf(ops, "put "+root+"/"+name+"/_SUCCESS")
	ptr := indexOf(ops, "put "+root+"/_NEWEST")
	for i, o := range ops {
		if strings.HasPrefix(o, "putfile "+root+"/"+name+"/") && (i < inc || i > man) {
			t.Errorf("data file %q sent outside _INCOMPLETE..._MANIFEST (%d, %d)", o, inc, man)
		}
	}
	if !(inc >= 0 && inc < man && man < suc && suc < ptr) {
		t.Errorf("order _INCOMPLETE %d < _MANIFEST %d < _SUCCESS %d < _NEWEST %d does not hold: %v", inc, man, suc, ptr, ops)
	}

	dir := filepath.Join(t.TempDir(), "mirror")
	mr := mirror(t, m, dir, t0.Add(time.Minute))
	if mr.Downloaded != name {
		t.Fatalf("mirror = %+v", mr)
	}
	if got := readMirrored(t, dir, name, "shop/orders.parquet"); got != "orders-v1" {
		t.Errorf("orders = %q", got)
	}
	if err := baselineintegrity.ValidateLocalFile(filepath.Join(dir, name, "shop", "items.parquet")); err != nil {
		t.Errorf("mirrored file does not validate: %v", err)
	}
}

func TestPublish_secondRoundCopiesWhatDidNotChange(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	dir := filepath.Join(t.TempDir(), "mirror")
	s1 := snap(t, local, t0, map[string]string{"shop/orders.parquet": "orders-v1", "shop/items.parquet": "items-v1"})
	mustPublish(t, m, local, t0.Add(time.Minute))
	mirror(t, m, dir, t0.Add(time.Minute))

	s2 := snap(t, local, t0.Add(5*time.Minute), map[string]string{"shop/orders.parquet": "orders-v1", "shop/items.parquet": "items-v2"})
	res := mustPublish(t, m, local, t0.Add(6*time.Minute))
	if res.Previous != s1 || res.FilesCopied != 1 || res.FilesSent != 1 || res.BytesSent != int64(len("items-v2")) {
		t.Fatalf("second round = %+v, want orders copied and items sent", res)
	}
	mr := mirror(t, m, dir, t0.Add(6*time.Minute))
	if mr.Downloaded != s2 || mr.FilesLinked != 1 {
		t.Fatalf("second mirror round = %+v, want %s with the unchanged table linked", mr, s2)
	}
	if got := readMirrored(t, dir, s2, "shop/items.parquet"); got != "items-v2" {
		t.Errorf("items = %q", got)
	}
	if got := readMirrored(t, dir, s2, "shop/orders.parquet"); got != "orders-v1" {
		t.Errorf("orders = %q", got)
	}
}

// What one update costs in requests when little changed: 100 tables, one of
// them changed, one control file. Printed and pinned.
func TestPublish_requestsForATypicalUpdate(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	files := func(changed string) map[string]string {
		f := map[string]string{"_ARCHIVE_CHECKED": "{}"}
		for i := range 100 {
			f[fmt.Sprintf("shop/t%03d.parquet", i)] = fmt.Sprintf("table %d", i)
		}
		f["shop/t007.parquet"] = changed
		return f
	}
	snap(t, local, t0, files("v1"))
	first := mustPublish(t, m, local, t0.Add(time.Minute))
	snap(t, local, t0.Add(5*time.Minute), files("v2"))
	second := mustPublish(t, m, local, t0.Add(6*time.Minute))
	snap(t, local, t0.Add(10*time.Minute), files("v3"))
	third := mustPublish(t, m, local, t0.Add(11*time.Minute))
	for _, r := range []struct {
		what string
		res  Result
	}{{"first round, empty prefix", first}, {"second round", second}, {"third round, removes the first snapshot", third}} {
		q := r.res.Requests
		t.Logf("%s: put data %d, put control %d, copy %d, get %d, head %d, list %d, delete %d (total %d, PUT-priced %d); files sent %d, copied %d, bytes sent %d",
			r.what, q.DataPuts, q.ControlPuts, q.Copies, q.Gets, q.Heads, q.Lists, q.Deletes, q.Total(),
			q.DataPuts+q.ControlPuts+q.Copies+q.Lists, r.res.FilesSent, r.res.FilesCopied, r.res.BytesSent)
	}
	want := Requests{DataPuts: 2, ControlPuts: 4, Copies: 99, Gets: 3, Heads: 2, Lists: 1}
	if second.Requests != want {
		t.Errorf("second round requests = %+v, want %+v", second.Requests, want)
	}
	// The third also removes the first: 100 tables, a control file and the
	// manifest, _SUCCESS first and _INCOMPLETE last.
	want = Requests{DataPuts: 2, ControlPuts: 4, Copies: 99, Gets: 3, Heads: 3, Lists: 2, Deletes: 104}
	if third.Requests != want {
		t.Errorf("third round requests = %+v, want %+v", third.Requests, want)
	}
}

func TestPublish_failureHalfwayKeepsTheOldSnapshotWhole(t *testing.T) {
	for _, failAt := range []string{"items.parquet", "_MANIFEST", "_SUCCESS"} {
		t.Run(failAt, func(t *testing.T) {
			local := t.TempDir()
			m := newMemStore()
			s1 := snap(t, local, t0, map[string]string{"shop/orders.parquet": "orders-v1", "shop/items.parquet": "items-v1", "shop/zz.parquet": "zz-v1"})
			mustPublish(t, m, local, t0.Add(time.Minute))
			warm := filepath.Join(t.TempDir(), "warm")
			mirror(t, m, warm, t0.Add(time.Minute))

			s2 := snap(t, local, t0.Add(5*time.Minute), map[string]string{"shop/orders.parquet": "orders-v2", "shop/items.parquet": "items-v2", "shop/zz.parquet": "zz-v2"})
			target := root + "/" + s2 + "/" + failAt
			if failAt == "items.parquet" {
				target = root + "/" + s2 + "/shop/items.parquet"
			}
			m.fail = func(op, key string) error {
				if (op == "putfile" || op == "put") && key == target {
					return errors.New("connection reset")
				}
				return nil
			}
			res, err := publish(t, m, local, t0.Add(6*time.Minute))
			if err == nil || res.Published {
				t.Fatalf("round with a failure = %+v, %v", res, err)
			}
			if got := m.get(root + "/_NEWEST"); got != s1+"\n" {
				t.Errorf("_NEWEST = %q after a failed round, want the previous snapshot", got)
			}
			if !m.has(root+"/"+s2+"/_INCOMPLETE") || m.has(root+"/"+s2+"/_SUCCESS") {
				t.Errorf("the half-sent snapshot is not marked incomplete")
			}
			// Neither a mirror that has the old one nor a cold one takes the
			// half-sent snapshot.
			if r := mirror(t, m, warm, t0.Add(6*time.Minute)); r.Newest != s1 || r.Downloaded != "" {
				t.Errorf("warm mirror = %+v, want it to stay on %s", r, s1)
			}
			cold := filepath.Join(t.TempDir(), "cold")
			if r := mirror(t, m, cold, t0.Add(6*time.Minute)); r.Newest != s1 {
				t.Errorf("cold mirror = %+v, want %s", r, s1)
			}

			// The next round publishes it, and the next one after that
			// removes what was left.
			m.fail = nil
			res = mustPublish(t, m, local, t0.Add(7*time.Minute))
			if !res.Published || res.Snapshot != s2 {
				t.Fatalf("retry = %+v", res)
			}
			if r := mirror(t, m, warm, t0.Add(7*time.Minute)); r.Downloaded != s2 {
				t.Errorf("warm mirror after the retry = %+v", r)
			}
			if got := readMirrored(t, warm, s2, "shop/items.parquet"); got != "items-v2" {
				t.Errorf("items = %q", got)
			}
		})
	}
}

func TestPublish_pointerFailureOwesOnlyThePointer(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	snap(t, local, t0, map[string]string{"shop/orders.parquet": "orders-v1"})
	mustPublish(t, m, local, t0.Add(time.Minute))
	s2 := snap(t, local, t0.Add(5*time.Minute), map[string]string{"shop/orders.parquet": "orders-v2"})
	m.fail = func(op, key string) error {
		if op == "put" && key == root+"/_NEWEST" {
			return errors.New("access denied")
		}
		return nil
	}
	res, err := publish(t, m, local, t0.Add(6*time.Minute))
	if !errors.Is(err, ErrPointer) || res.Published {
		t.Fatalf("round = %+v, %v; want ErrPointer", res, err)
	}
	m.fail = nil
	m.resetOps()
	res = mustPublish(t, m, local, t0.Add(7*time.Minute))
	if !res.Published || res.Requests.DataPuts != 0 || res.Requests.Copies != 0 {
		t.Fatalf("retry = %+v, want only the pointer written", res)
	}
	if got := m.get(root + "/_NEWEST"); got != s2+"\n" {
		t.Errorf("_NEWEST = %q", got)
	}
}

func TestPublish_trimKeepsTwoAndHidesBeforeDeleting(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	var names []string
	for i := range 4 {
		at := t0.Add(time.Duration(i) * 5 * time.Minute)
		names = append(names, snap(t, local, at, map[string]string{"shop/orders.parquet": fmt.Sprintf("orders-v%d", i)}))
		m.resetOps()
		res := mustPublish(t, m, local, at.Add(time.Minute))
		if i == 2 && !slices.Equal(res.Removed, []string{names[0]}) {
			t.Errorf("third round removed %v, want %v", res.Removed, names[:1])
		}
	}
	dirs, _ := m.ListDirs(context.Background(), root+"/")
	if !slices.Equal(dirs, names[2:]) {
		t.Fatalf("root holds %v, want the two newest %v", dirs, names[2:])
	}
	// The last round removed names[1]: _SUCCESS first, its data after, and
	// _INCOMPLETE was there the whole time.
	ops := m.opsLog()
	gone := root + "/" + names[1] + "/"
	succ := indexOf(ops, "delete "+gone+"_SUCCESS")
	inc := indexOf(ops, "delete "+gone+"_INCOMPLETE")
	data := indexOf(ops, "delete "+gone+"shop/orders.parquet")
	if !(succ >= 0 && succ < data && data < inc) {
		t.Errorf("removal order _SUCCESS %d < data %d < _INCOMPLETE %d does not hold: %v", succ, data, inc, ops)
	}
	if m.get(root+"/_NEWEST") != names[3]+"\n" {
		t.Errorf("_NEWEST = %q", m.get(root+"/_NEWEST"))
	}
}

// A leftover of an interrupted round is removed by the next round that
// publishes, and does not count among the two kept.
func TestPublish_trimSweepsLeftovers(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	s1 := snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	mustPublish(t, m, local, t0.Add(time.Minute))
	snap(t, local, t0.Add(5*time.Minute), map[string]string{"a/t.parquet": "2"})
	m.fail = func(op, key string) error {
		if op == "putfile" {
			return errors.New("network down")
		}
		return nil
	}
	if _, err := publish(t, m, local, t0.Add(6*time.Minute)); err == nil {
		t.Fatal("want a failure")
	}
	m.fail = nil
	// A leftover with files and no marker at all (written by hand, or by a
	// build that wrote no marker) reads as complete; it is hidden first.
	leftover := snapshotdir.Name(t0.Add(7 * time.Minute))
	m.objs[root+"/"+leftover+"/a/t.parquet"] = []byte("x")
	s3 := snap(t, local, t0.Add(10*time.Minute), map[string]string{"a/t.parquet": "3"})
	res := mustPublish(t, m, local, t0.Add(11*time.Minute))
	dirs, _ := m.ListDirs(context.Background(), root+"/")
	if !slices.Equal(dirs, []string{s1, s3}) {
		t.Fatalf("root holds %v, want %v (removed %v)", dirs, []string{s1, s3}, res.Removed)
	}
}

func TestPublish_trimRemovesNothingItCannotJudge(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	for i := range 3 {
		at := t0.Add(time.Duration(i) * 5 * time.Minute)
		snap(t, local, at, map[string]string{"a/t.parquet": fmt.Sprint(i)})
		if i == 2 {
			m.fail = func(op, key string) error {
				if op == "head" && strings.HasSuffix(key, "/_SUCCESS") && !strings.Contains(key, snapshotdir.Name(at)) {
					return errors.New("throttled")
				}
				return nil
			}
		}
		mustPublish(t, m, local, at.Add(time.Minute))
	}
	for _, w := range writes(m.opsLog()) {
		if strings.HasPrefix(w, "delete ") {
			t.Errorf("removed %s while a completeness question went unanswered", w)
		}
	}
}

func TestPublish_refusesAPrefixItDidNotWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		seed map[string]string
	}{
		{"snapshots and no marker", map[string]string{root + "/" + snapshotdir.Name(t0.Add(-time.Hour)) + "/a/t.parquet": "backup"}},
		{"a marker this build did not write", map[string]string{root + "/" + MarkerName: "something else\n"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := t.TempDir()
			snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
			m := newMemStore()
			for k, v := range tc.seed {
				m.objs[k] = []byte(v)
			}
			res, err := publish(t, m, local, t0.Add(time.Minute))
			if !errors.Is(err, ErrNotOurs) {
				t.Fatalf("round = %+v, %v; want ErrNotOurs", res, err)
			}
			if w := writes(m.opsLog()); len(w) > 0 {
				t.Errorf("wrote to a prefix it does not own: %v", w)
			}
		})
	}
}

func TestPublish_upToDateAndLocalBehindWriteNothing(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	s1 := snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	mustPublish(t, m, local, t0.Add(time.Minute))
	m.resetOps()
	res := mustPublish(t, m, local, t0.Add(2*time.Minute))
	if !res.UpToDate || len(writes(m.opsLog())) > 0 {
		t.Errorf("up to date round = %+v, writes %v", res, writes(m.opsLog()))
	}
	// The prefix names a newer snapshot than the local folder has.
	m.objs[root+"/_NEWEST"] = []byte(snapshotdir.Name(t0.Add(time.Hour)) + "\n")
	m.resetOps()
	res = mustPublish(t, m, local, t0.Add(3*time.Minute))
	if !res.LocalBehind || res.Snapshot != s1 || len(writes(m.opsLog())) > 0 {
		t.Errorf("local-behind round = %+v, writes %v", res, writes(m.opsLog()))
	}
}

func TestPublish_unreadablePointerStopsTheRound(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	mustPublish(t, m, local, t0.Add(time.Minute))
	snap(t, local, t0.Add(5*time.Minute), map[string]string{"a/t.parquet": "2"})
	m.fail = func(op, key string) error {
		if op == "get" && key == root+"/_NEWEST" {
			return errors.New("access denied")
		}
		return nil
	}
	m.resetOps()
	if _, err := publish(t, m, local, t0.Add(6*time.Minute)); err == nil {
		t.Fatal("want the round to stop")
	}
	if w := writes(m.opsLog()); len(w) > 0 {
		t.Errorf("wrote without knowing the pointer: %v", w)
	}
}

func TestPublish_pointerThatNamesNothingIsReplaced(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	m.objs[root+"/"+MarkerName] = []byte(markerBody)
	m.objs[root+"/_NEWEST"] = []byte("hello\n")
	name := snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	res := mustPublish(t, m, local, t0.Add(time.Minute))
	if !res.Published || res.Previous != "" || res.FilesSent != 1 || len(res.Notes) == 0 {
		t.Errorf("round = %+v", res)
	}
	if m.get(root+"/_NEWEST") != name+"\n" {
		t.Errorf("_NEWEST = %q", m.get(root+"/_NEWEST"))
	}
}

func TestPublish_copySourceGoneIsSentInstead(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	s1 := snap(t, local, t0, map[string]string{"a/t.parquet": "same", "a/u.parquet": "u1"})
	mustPublish(t, m, local, t0.Add(time.Minute))
	delete(m.objs, root+"/"+s1+"/a/t.parquet")
	s2 := snap(t, local, t0.Add(5*time.Minute), map[string]string{"a/t.parquet": "same", "a/u.parquet": "u2"})
	res := mustPublish(t, m, local, t0.Add(6*time.Minute))
	if res.CopyFallbacks != 1 || res.FilesSent != 2 || res.FilesCopied != 0 {
		t.Fatalf("round = %+v", res)
	}
	if m.get(root+"/"+s2+"/a/t.parquet") != "same" {
		t.Error("the file whose copy failed is not in the new snapshot")
	}
}

func TestPublish_fileOverTheCopyCeilingIsSent(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	snap(t, local, t0, map[string]string{"a/big.parquet": "0123456789", "a/small.parquet": "s", "a/x.parquet": "x1"})
	cfg := Config{LocalRoot: local, Store: m, Root: root, CopyMax: 5, Now: func() time.Time { return t0.Add(time.Minute) }}
	if _, err := Publish(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	snap(t, local, t0.Add(5*time.Minute), map[string]string{"a/big.parquet": "0123456789", "a/small.parquet": "s", "a/x.parquet": "x2"})
	cfg.Now = func() time.Time { return t0.Add(6 * time.Minute) }
	res, err := Publish(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if res.FilesCopied != 1 || res.FilesSent != 2 {
		t.Fatalf("round = %+v, want small copied and big sent", res)
	}
}

func TestPublish_corruptLocalFileIsNotPublished(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	s1 := snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	mustPublish(t, m, local, t0.Add(time.Minute))
	s2 := snap(t, local, t0.Add(5*time.Minute), map[string]string{"a/t.parquet": "2"})
	if err := os.WriteFile(filepath.Join(local, s2, "a", "t.parquet"), []byte("rot"), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := publish(t, m, local, t0.Add(6*time.Minute))
	if !errors.Is(err, ErrCorrupt) || res.Published {
		t.Fatalf("round = %+v, %v; want ErrCorrupt", res, err)
	}
	if m.has(root+"/"+s2+"/_SUCCESS") || m.get(root+"/_NEWEST") != s1+"\n" {
		t.Error("a snapshot whose file does not match its manifest was marked complete")
	}
}

func TestPublish_withoutManifestsEverythingIsSent(t *testing.T) {
	t.Run("local snapshot without a manifest", func(t *testing.T) {
		local := t.TempDir()
		m := newMemStore()
		snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
		mustPublish(t, m, local, t0.Add(time.Minute))
		s2 := snap(t, local, t0.Add(5*time.Minute), map[string]string{"a/t.parquet": "1"})
		os.Remove(filepath.Join(local, s2, baselineintegrity.ManifestName))
		res := mustPublish(t, m, local, t0.Add(6*time.Minute))
		if res.FilesCopied != 0 || res.FilesSent != 1 || m.has(root+"/"+s2+"/_MANIFEST") {
			t.Errorf("round = %+v", res)
		}
		dir := filepath.Join(t.TempDir(), "mirror")
		if r := mirror(t, m, dir, t0.Add(6*time.Minute)); r.Downloaded != s2 {
			t.Errorf("mirror = %+v", r)
		}
	})
	t.Run("published snapshot without a manifest", func(t *testing.T) {
		local := t.TempDir()
		m := newMemStore()
		s1 := snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
		mustPublish(t, m, local, t0.Add(time.Minute))
		delete(m.objs, root+"/"+s1+"/_MANIFEST")
		snap(t, local, t0.Add(5*time.Minute), map[string]string{"a/t.parquet": "1"})
		res := mustPublish(t, m, local, t0.Add(6*time.Minute))
		if res.FilesCopied != 0 || res.FilesSent != 1 {
			t.Errorf("round = %+v", res)
		}
	})
}

func TestPublish_refusesBeforeWritingAnything(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, local string)
		want  error
	}{
		{"a name the mirror refuses", func(t *testing.T, local string) {
			snap(t, local, t0, map[string]string{"a/t.parquet": "1", `a/b\c.parquet`: "2"})
		}, ErrUnsafeName},
		{"the local folder is gone (server removed)", func(t *testing.T, local string) {
			os.RemoveAll(local)
		}, fs.ErrNotExist},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := t.TempDir()
			tc.setup(t, local)
			m := newMemStore()
			_, err := publish(t, m, local, t0.Add(time.Minute))
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if ops := m.opsLog(); len(ops) > 0 {
				t.Errorf("asked the bucket: %v", ops)
			}
		})
	}
}

func TestPublish_nothingToPublish(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, local string)
	}{
		{"an empty folder", func(*testing.T, string) {}},
		{"only a snapshot dated in the future", func(t *testing.T, local string) {
			snap(t, local, t0.Add(time.Hour), map[string]string{"a/t.parquet": "1"})
		}},
		{"only an incomplete snapshot", func(t *testing.T, local string) {
			n := snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
			os.Remove(filepath.Join(local, n, baseline.SuccessMarker))
			baseline.WriteIncompleteMarker(filepath.Join(local, n))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := t.TempDir()
			tc.setup(t, local)
			m := newMemStore()
			res, err := publish(t, m, local, t0.Add(time.Minute))
			if err != nil || res.Snapshot != "" {
				t.Fatalf("round = %+v, %v", res, err)
			}
			if ops := m.opsLog(); len(ops) > 0 {
				t.Errorf("asked the bucket: %v", ops)
			}
		})
	}
}

// The local `current` pointer decides, as it does for the local port.
func TestPublish_followsTheLocalCurrentPointer(t *testing.T) {
	local := t.TempDir()
	older := snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	snap(t, local, t0.Add(5*time.Minute), map[string]string{"a/t.parquet": "2"})
	link := filepath.Join(local, baseline.CurrentLinkName)
	os.Remove(link)
	if err := os.Symlink(older, link); err != nil {
		t.Fatal(err)
	}
	m := newMemStore()
	if res := mustPublish(t, m, local, t0.Add(6*time.Minute)); res.Snapshot != older {
		t.Errorf("published %s, want %s, which `current` names", res.Snapshot, older)
	}
}

func TestPublish_pinsTheLocalSnapshotWhileSending(t *testing.T) {
	local := t.TempDir()
	name := snap(t, local, t0, map[string]string{"a/t.parquet": "1"})
	m := newMemStore()
	var during []string
	m.block = func(string) { during = baseline.Pinned(local) }
	mustPublish(t, m, local, t0.Add(time.Minute))
	if !slices.Contains(during, name) {
		t.Errorf("pinned while sending = %v, want %s", during, name)
	}
	if after := baseline.Pinned(local); slices.Contains(after, name) {
		t.Errorf("still pinned after the round: %v", after)
	}
}

func TestPublish_twoServersStayApart(t *testing.T) {
	m := newMemStore()
	var names [2]string
	for i, r := range []string{"feed/a", "feed/b"} {
		local := t.TempDir()
		names[i] = snap(t, local, t0.Add(time.Duration(i)*time.Minute), map[string]string{"a/t.parquet": r})
		for j := range 3 {
			snap(t, local, t0.Add(time.Duration(i+5*(j+1))*time.Minute), map[string]string{"a/t.parquet": fmt.Sprint(r, j)})
			if _, err := Publish(context.Background(), Config{LocalRoot: local, Store: m, Root: r, Now: func() time.Time { return t0.Add(time.Hour) }}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, k := range m.keys("") {
		if !strings.HasPrefix(k, "feed/a/") && !strings.HasPrefix(k, "feed/b/") {
			t.Errorf("object outside both roots: %s", k)
		}
	}
	if a, b := m.get("feed/a/_NEWEST"), m.get("feed/b/_NEWEST"); a == "" || b == "" || a == b {
		t.Errorf("_NEWEST a=%q b=%q", a, b)
	}
}

// File names a PostgreSQL snapshot holds reach the mirror (#3113).
func TestPublish_postgresNames(t *testing.T) {
	local := t.TempDir()
	m := newMemStore()
	files := map[string]string{
		"public/Orders.parquet": "o", "public/t.000000.pgdead": "d", "public/t.000000.pgnew": "n",
		"we ird/Ñandú.parquet": "x", "public/..parquet": "dots", "_PG_RUN_CUT": "{}",
	}
	name := snap(t, local, t0, files)
	mustPublish(t, m, local, t0.Add(time.Minute))
	dir := filepath.Join(t.TempDir(), "mirror")
	if r := mirror(t, m, dir, t0.Add(time.Minute)); r.Downloaded != name {
		t.Fatalf("mirror = %+v", r)
	}
	for rel, content := range files {
		if got := readMirrored(t, dir, name, rel); got != content {
			t.Errorf("%s = %q, want %q", rel, got, content)
		}
	}
}
