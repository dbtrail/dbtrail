//go:build linux

package carrystore

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
)

const (
	snapA = "2026-12-26T16-40-19Z"
	snapB = "2026-12-26T16-45-19Z"
	snapC = "2026-12-26T16-50-19Z"
)

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func mkdirFor(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
}

func nlink(t *testing.T, path string) uint64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return uint64(fi.Sys().(*syscall.Stat_t).Nlink)
}

func isLink(t *testing.T, path string) bool {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode()&os.ModeSymlink != 0
}

// storeFiles lists the files in root's store, by their path under it.
func storeFiles(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(Dir(root), func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if !d.IsDir() {
			rel, _ := filepath.Rel(Dir(root), p)
			out = append(out, rel)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func skipWithoutLinks(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("needs hard and symbolic links with link counts")
	}
}

// TestCarry_hardLinkOffNFS: the default, on a folder that is not on NFS,
// lays the snapshot out as before: a hard link and no store.
func TestCarry_hardLinkOffNFS(t *testing.T) {
	skipWithoutLinks(t)
	t.Setenv(Env, "")
	root := t.TempDir()
	src := filepath.Join(root, snapA, "shop", "orders.parquet")
	dst := filepath.Join(root, snapB, "shop", "orders.parquet")
	writeFile(t, src, "rows")
	mkdirFor(t, dst)

	stored, err := Carry(src, dst)
	if err != nil || stored {
		t.Fatalf("Carry = %v, %v; want a hard link", stored, err)
	}
	if isLink(t, dst) || isLink(t, src) {
		t.Fatal("a symbolic link was made off NFS")
	}
	if n := nlink(t, src); n != 2 {
		t.Fatalf("link count = %d, want 2", n)
	}
	if got := storeFiles(t, root); got != nil {
		t.Fatalf("store made off NFS: %v", got)
	}
}

// TestCarry_autoUsesStoreOnNFS: "auto" goes by what the folder is on.
func TestCarry_autoUsesStoreOnNFS(t *testing.T) {
	skipWithoutLinks(t)
	t.Setenv(Env, "auto")
	prev := onNetworkFS
	onNetworkFS = func(string) (string, bool) { return "nfs", true }
	t.Cleanup(func() { onNetworkFS = prev })
	root := t.TempDir()
	src := filepath.Join(root, snapA, "shop", "orders.parquet")
	dst := filepath.Join(root, snapB, "shop", "orders.parquet")
	writeFile(t, src, "rows")
	mkdirFor(t, dst)

	stored, err := Carry(src, dst)
	if err != nil || !stored {
		t.Fatalf("Carry = %v, %v; want the store", stored, err)
	}
	// "hard" wins over what the folder is on.
	t.Setenv(Env, "hard")
	dst2 := filepath.Join(root, snapC, "shop", "orders.parquet")
	mkdirFor(t, dst2)
	if stored, err := Carry(dst, dst2); err != nil || stored {
		t.Fatalf("Carry with hard = %v, %v; want a hard link", stored, err)
	}
}

// TestCarry_storeKeepsLinkCount is the point of the package: after the first
// carry, carrying the file again and removing old snapshots never changes the
// file's link count.
func TestCarry_storeKeepsLinkCount(t *testing.T) {
	skipWithoutLinks(t)
	t.Setenv(Env, "store")
	root := t.TempDir()
	a := filepath.Join(root, snapA, "shop", "orders.parquet")
	b := filepath.Join(root, snapB, "shop", "orders.parquet")
	c := filepath.Join(root, snapC, "shop", "orders.parquet")
	writeFile(t, a, "rows")
	mkdirFor(t, b)
	mkdirFor(t, c)

	stored, err := Carry(a, b)
	if err != nil || !stored {
		t.Fatalf("first Carry = %v, %v", stored, err)
	}
	if !isLink(t, a) || !isLink(t, b) {
		t.Fatal("both names must be symbolic links after the first carry")
	}
	files := storeFiles(t, root)
	if len(files) != 1 || filepath.Dir(files[0]) != "shop" {
		t.Fatalf("store holds %v, want one file, in the schema's folder", files)
	}
	storedPath := filepath.Join(Dir(root), files[0])
	if n := nlink(t, storedPath); n != 1 {
		t.Fatalf("link count after the first carry = %d, want 1", n)
	}
	before, _ := os.Stat(storedPath)

	if stored, err := Carry(b, c); err != nil || !stored {
		t.Fatalf("second Carry = %v, %v", stored, err)
	}
	if err := os.RemoveAll(filepath.Join(root, snapA)); err != nil {
		t.Fatal(err)
	}
	after, _ := os.Stat(storedPath)
	if n := nlink(t, storedPath); n != 1 {
		t.Fatalf("link count after a second carry and a removal = %d, want 1", n)
	}
	if !os.SameFile(before, after) {
		t.Fatal("the stored file changed")
	}
	if cb, ca := before.Sys().(*syscall.Stat_t).Ctim, after.Sys().(*syscall.Stat_t).Ctim; cb != ca {
		t.Fatalf("change time moved: %v -> %v", cb, ca)
	}
	if len(storeFiles(t, root)) != 1 {
		t.Fatalf("store holds %v, want still one file", storeFiles(t, root))
	}
	for _, p := range []string{b, c} {
		got, err := os.ReadFile(p)
		if err != nil || string(got) != "rows" {
			t.Fatalf("%s reads %q, %v", p, got, err)
		}
		if !IsStoreLink(p) {
			t.Fatalf("%s is not a store link", p)
		}
		// Relative: the folder can be moved or mounted elsewhere.
		if to, _ := os.Readlink(p); filepath.IsAbs(to) {
			t.Fatalf("%s -> %s is absolute", p, to)
		}
	}
}

// TestCarry_existingDestination: as os.Link, Carry does not replace a file.
func TestCarry_existingDestination(t *testing.T) {
	skipWithoutLinks(t)
	t.Setenv(Env, "store")
	root := t.TempDir()
	a := filepath.Join(root, snapA, "shop", "orders.parquet")
	b := filepath.Join(root, snapB, "shop", "orders.parquet")
	writeFile(t, a, "rows")
	writeFile(t, b, "other")
	if _, err := Carry(a, b); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("Carry over an existing file: %v, want ErrExist", err)
	}
	if got, _ := os.ReadFile(b); string(got) != "other" {
		t.Fatalf("destination replaced: %q", got)
	}
}

// TestCarry_resumesAfterAStop: a carry that stopped after naming the file in
// the store and before turning the snapshot's name into a link is finished by
// the next one.
func TestCarry_resumesAfterAStop(t *testing.T) {
	skipWithoutLinks(t)
	t.Setenv(Env, "store")
	root := t.TempDir()
	a := filepath.Join(root, snapA, "shop", "orders.parquet")
	b := filepath.Join(root, snapB, "shop", "orders.parquet")
	writeFile(t, a, "rows")
	mkdirFor(t, b)
	if _, err := Carry(a, b); err != nil {
		t.Fatal(err)
	}
	// Put it back as the stop left it: a regular name in the snapshot, the
	// same file in the store.
	storedPath := filepath.Join(Dir(root), storeFiles(t, root)[0])
	os.Remove(a)
	os.Remove(b)
	if err := os.Link(storedPath, a); err != nil {
		t.Fatal(err)
	}
	if stored, err := Carry(a, b); err != nil || !stored {
		t.Fatalf("Carry after a stop = %v, %v", stored, err)
	}
	if n := nlink(t, storedPath); n != 1 || len(storeFiles(t, root)) != 1 {
		t.Fatalf("link count %d, store %v; want 1 and one file", n, storeFiles(t, root))
	}
}

// TestCarry_anotherFileUnderTheStoreName: a different file already under the
// store's name is never taken for this one; the table is still published,
// with a hard link.
func TestCarry_anotherFileUnderTheStoreName(t *testing.T) {
	skipWithoutLinks(t)
	t.Setenv(Env, "store")
	root := t.TempDir()
	a := filepath.Join(root, snapA, "shop", "orders.parquet")
	b := filepath.Join(root, snapB, "shop", "orders.parquet")
	c := filepath.Join(root, snapC, "shop", "orders.parquet")
	writeFile(t, a, "rows")
	mkdirFor(t, b)
	mkdirFor(t, c)
	if _, err := Carry(a, b); err != nil {
		t.Fatal(err)
	}
	name := storeFiles(t, root)[0]
	// A new file of the same size and time as the stored one, but another
	// file, in a later snapshot.
	fi, _ := os.Stat(filepath.Join(Dir(root), name))
	os.Remove(b)
	writeFile(t, b, "sowr")
	if err := os.Chtimes(b, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}
	stored, err := Carry(b, c)
	if err != nil || stored {
		t.Fatalf("Carry = %v, %v; want a hard link fallback", stored, err)
	}
	if got, _ := os.ReadFile(c); string(got) != "sowr" {
		t.Fatalf("destination reads %q, want the new file", got)
	}
}

// TestCarry_outsideASnapshot: paths that are not two snapshots of one root
// (a compaction result under a dot folder, two roots, a plain folder) are
// hard linked, and no store appears beside them.
func TestCarry_outsideASnapshot(t *testing.T) {
	skipWithoutLinks(t)
	t.Setenv(Env, "store")
	root := t.TempDir()
	cases := map[string][2]string{
		"dot folder": {
			filepath.Join(root, "x", ".compact", snapA, "shop", "t.parquet"),
			filepath.Join(root, "x", ".compact", snapB, "shop", "t.parquet"),
		},
		"two roots": {
			filepath.Join(root, "one", snapA, "shop", "t.parquet"),
			filepath.Join(root, "two", snapB, "shop", "t.parquet"),
		},
		"no snapshot": {
			filepath.Join(root, "plain", "a", "t.parquet"),
			filepath.Join(root, "plain", "b", "t.parquet"),
		},
	}
	for name, c := range cases {
		writeFile(t, c[0], "rows")
		mkdirFor(t, c[1])
		stored, err := Carry(c[0], c[1])
		if err != nil || stored {
			t.Fatalf("%s: Carry = %v, %v; want a hard link", name, stored, err)
		}
		if isLink(t, c[0]) || isLink(t, c[1]) {
			t.Fatalf("%s: a symbolic link was made", name)
		}
	}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() && d.Name() == DirName {
			t.Errorf("store made at %s", p)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestTarget_refusesALinkThatLeavesTheStore: a link in a snapshot that leads
// anywhere but the root's own store is not one of ours, and is neither
// followed nor carried on as a link.
func TestTarget_refusesALinkThatLeavesTheStore(t *testing.T) {
	skipWithoutLinks(t)
	t.Setenv(Env, "store")
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "secret")
	writeFile(t, outside, "secret")
	a := filepath.Join(root, snapA, "shop", "orders.parquet")
	b := filepath.Join(root, snapB, "shop", "orders.parquet")
	mkdirFor(t, a)
	mkdirFor(t, b)
	if err := os.Symlink(outside, a); err != nil {
		t.Fatal(err)
	}
	if _, err := Target(root, a); err == nil {
		t.Fatal("Target followed a link out of the store")
	}
	if IsStoreLink(a) {
		t.Fatal("IsStoreLink accepted a link out of the store")
	}
	// A link that climbs out through the store's own path is refused too.
	os.Remove(a)
	if err := os.Symlink(filepath.Join("..", "..", DirName, "..", "..", filepath.Base(filepath.Dir(outside)), "secret"), a); err != nil {
		t.Fatal(err)
	}
	if IsStoreLink(a) {
		t.Fatal("IsStoreLink accepted a link that climbs out of the store")
	}
	// A folder inside the store is not a file either.
	if err := os.MkdirAll(filepath.Join(Dir(root), "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	os.Remove(a)
	if err := os.Symlink(filepath.Join("..", "..", DirName, "dir"), a); err != nil {
		t.Fatal(err)
	}
	if IsStoreLink(a) {
		t.Fatal("IsStoreLink accepted a link to a folder")
	}
	// Carry falls back to os.Link on it and never makes b a link into the
	// store.
	Carry(a, b)
	if fi, err := os.Lstat(b); err == nil && fi.Mode()&os.ModeSymlink != 0 && IsStoreLink(b) {
		t.Fatal("a foreign link was carried on as a store link")
	}
}

func TestDirFor(t *testing.T) {
	root := t.TempDir()
	for dir, want := range map[string]string{
		filepath.Join(root, snapA, "shop"): filepath.Join(root, DirName, "shop"),
		filepath.Join(root, snapA):         filepath.Join(root, DirName),
		root:                               "",
		filepath.Join(root, ".resolved", snapA, "shop"): "",
	} {
		got, ok := DirFor(dir)
		if ok != (want != "") || got != want {
			t.Errorf("DirFor(%s) = %q, %v; want %q", dir, got, ok, want)
		}
	}
}

func TestSplitSnapshotPath(t *testing.T) {
	root := t.TempDir()
	cases := []struct {
		path, root, rel string
		ok              bool
	}{
		{filepath.Join(root, snapA, "shop", "t.parquet"), root, filepath.Join("shop", "t.parquet"), true},
		{filepath.Join(root, snapA, "shop", "t.parquet.chain", "0001.posdel"), root, filepath.Join("shop", "t.parquet.chain", "0001.posdel"), true},
		{filepath.Join(root, "shop", "t.parquet"), "", "", false},
		{filepath.Join(root, ".resolved", snapA, "shop", "t.parquet"), "", "", false},
	}
	for _, c := range cases {
		r, rel, ok := SplitSnapshotPath(c.path)
		if ok != c.ok || (ok && (r != c.root || rel != c.rel)) {
			t.Errorf("SplitSnapshotPath(%s) = %q, %q, %v; want %q, %q, %v", c.path, r, rel, ok, c.root, c.rel, c.ok)
		}
	}
}

// TestSweep: a stored file goes when no snapshot names it, and only then.
func TestSweep(t *testing.T) {
	skipWithoutLinks(t)
	t.Setenv(Env, "store")
	root := t.TempDir()
	orders := func(s string) string { return filepath.Join(root, s, "shop", "orders.parquet") }
	items := func(s string) string { return filepath.Join(root, s, "shop", "items.parquet") }
	writeFile(t, orders(snapA), "orders-rows")
	writeFile(t, items(snapA), "items")
	mkdirFor(t, orders(snapB))
	mkdirFor(t, orders(snapC))
	for _, c := range [][2]string{{orders(snapA), orders(snapB)}, {items(snapA), items(snapB)}, {orders(snapB), orders(snapC)}} {
		if _, err := Carry(c[0], c[1]); err != nil {
			t.Fatal(err)
		}
	}
	// snapC has a new items file: the old one is named by A and B only.
	writeFile(t, items(snapC), "items-v2")

	if n, _, err := Sweep(root); err != nil || n != 0 {
		t.Fatalf("Sweep with every file named = %d, %v; want 0", n, err)
	}
	// Removing A alone frees nothing: B still names both.
	os.RemoveAll(filepath.Join(root, snapA))
	if n, _, err := Sweep(root); err != nil || n != 0 {
		t.Fatalf("Sweep after removing the first snapshot = %d, %v; want 0", n, err)
	}
	// Removing B leaves the old items file with no name.
	os.RemoveAll(filepath.Join(root, snapB))
	n, bytes, err := Sweep(root)
	if err != nil || n != 1 || bytes != int64(len("items")) {
		t.Fatalf("Sweep = %d files, %d bytes, %v; want 1 file of %d bytes", n, bytes, err, len("items"))
	}
	if got, err := os.ReadFile(orders(snapC)); err != nil || string(got) != "orders-rows" {
		t.Fatalf("the file still named reads %q, %v", got, err)
	}
	if got := storeFiles(t, root); len(got) != 1 {
		t.Fatalf("store holds %v, want the one file still named", got)
	}
	// A snapshot set aside for removal still counts while its links exist.
	if err := os.Rename(filepath.Join(root, snapC), filepath.Join(root, "."+snapC+".pruning")); err != nil {
		t.Fatal(err)
	}
	if n, _, err := Sweep(root); err != nil || n != 0 {
		t.Fatalf("Sweep with a folder set aside = %d, %v; want 0", n, err)
	}
}

// TestSweep_keepsAFileWithAnotherName: a stored file that still has a hard
// link somewhere (a carry between its two steps, a snapshot from before the
// store) is not removed although no symbolic link names it.
func TestSweep_keepsAFileWithAnotherName(t *testing.T) {
	skipWithoutLinks(t)
	root := t.TempDir()
	stored := filepath.Join(Dir(root), "shop", "t.parquet.4.1")
	writeFile(t, stored, "rows")
	held := filepath.Join(root, snapA, "shop", "t.parquet")
	mkdirFor(t, held)
	if err := os.Link(stored, held); err != nil {
		t.Fatal(err)
	}
	if n, _, err := Sweep(root); err != nil || n != 0 {
		t.Fatalf("Sweep = %d, %v; want 0", n, err)
	}
	if _, err := os.Stat(stored); err != nil {
		t.Fatal("the file was removed")
	}
	// A folder and a link inside the store are left alone too.
	os.Mkdir(filepath.Join(Dir(root), "dir"), 0o755)
	os.Remove(held)
	if n, _, err := Sweep(root); err != nil || n != 1 {
		t.Fatalf("Sweep after the other name went = %d, %v; want 1", n, err)
	}
	if _, err := os.Stat(filepath.Join(Dir(root), "dir")); err != nil {
		t.Fatal("a folder in the store was removed")
	}
}

// TestSweep_noStore: a root without a store, or without a folder at all, is
// not an error.
func TestSweep_noStore(t *testing.T) {
	root := t.TempDir()
	if n, b, err := Sweep(root); n != 0 || b != 0 || err != nil {
		t.Fatalf("Sweep = %d, %d, %v", n, b, err)
	}
	if n, b, err := Sweep(filepath.Join(root, "missing")); n != 0 || b != 0 || err != nil {
		t.Fatalf("Sweep of a missing folder = %d, %d, %v", n, b, err)
	}
}
