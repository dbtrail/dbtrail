// Package carrystore carries an unchanged file from one snapshot into the
// next without changing how many names the file has (#3747).
//
// # Why
//
// A refresh publishes a table that did not change by giving its file a second
// name in the new snapshot (a hard link), and the cleanup later removes the
// name in the old one. Both change the file's link count, and with it its
// change time. On a local disk nothing follows from that. On NFS (Amazon EFS
// included) the client takes a changed change time as a changed file and
// drops every page of it that it had cached, so the next reader fetches the
// file from the server again although not one byte of it moved. Measured on
// EFS with a 3.4 GB table file that never changed: about 2.4 GB read again
// by the port and 450 MB by the refresh itself, after every refresh; with the
// link count left alone, under 4 MB and 1 MB.
//
// # What it does instead
//
// On a network file system a carried file is kept once, under
// <snapshots root>/.store, and every snapshot that holds it names it with a
// relative symbolic link:
//
//	<root>/.store/shop/orders.parquet.3399940613.1798302953147000000
//	<root>/2026-12-26T16-40-19Z/shop/orders.parquet -> ../../.store/shop/orders.parquet.…
//	<root>/2026-12-26T16-45-19Z/shop/orders.parquet -> ../../.store/shop/orders.parquet.…
//
// The store keeps the folders of a snapshot (a file of <snapshot>/shop is in
// .store/shop), so whatever is allowed to read one schema's folder of a
// snapshot needs only that schema's folder of the store: see DirFor.
//
// Making or removing a symbolic link does not touch the file it names. The
// first time a file is carried it moves under .store: one more name for it,
// then the name in its snapshot becomes a link in a single rename, so no
// reader of that snapshot ever finds the name missing. That is the only time
// its link count changes.
//
// A file under .store that no snapshot names any more is removed by Sweep,
// which the snapshot cleanup runs after it removes snapshots.
//
// # When
//
// Only where it pays: Mode says how, from BINTRAIL_BASELINE_CARRY_FORWARD_LINKS.
// "auto", the default, uses the store for a snapshots folder on NFS and hard
// links everywhere else, so a folder on a local disk is
// laid out as it always was.
package carrystore

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// DirName is the folder, directly under a snapshots root, that holds carried
// files. Its name does not parse as a snapshot, so discovery and the cleanup
// of snapshots never see it.
const DirName = ".store"

// Env chooses how an unchanged file is carried forward: "auto" (default),
// "hard" (always a hard link) or "store" (always through the store).
const Env = "BINTRAIL_BASELINE_CARRY_FORWARD_LINKS"

const (
	modeAuto  = "auto"
	modeHard  = "hard"
	modeStore = "store"
)

var warnBadEnv sync.Once

func envMode() string {
	switch v := strings.ToLower(strings.TrimSpace(os.Getenv(Env))); v {
	case "", modeAuto:
		return modeAuto
	case modeHard, modeStore:
		return v
	default:
		warnBadEnv.Do(func() {
			slog.Warn("carry forward: unknown value, using auto (the store on NFS, hard links elsewhere)",
				"env", Env, "value", v, "accepted", "auto, hard, store")
		})
		return modeAuto
	}
}

// onNetworkFS reports whether a folder is on NFS. Indirected for tests.
var onNetworkFS = networkFS

var (
	rootsMu sync.Mutex
	roots   = map[string]bool{} // snapshots root -> uses the store
)

// UsesStore reports whether files carried forward inside root, a snapshots
// folder, go through the store. The answer for a root is worked out once per
// process and logged once when it is yes.
func UsesStore(root string) bool {
	mode := envMode()
	if mode == modeHard {
		return false
	}
	root = filepath.Clean(root)
	rootsMu.Lock()
	defer rootsMu.Unlock()
	if use, ok := roots[mode+"\x00"+root]; ok {
		return use
	}
	use, why := mode == modeStore, "set by "+Env
	if mode == modeAuto {
		var kind string
		if kind, use = onNetworkFS(root); use {
			why = "the folder is on " + kind
		}
	}
	roots[mode+"\x00"+root] = use
	if use {
		slog.Info("carry forward: an unchanged file is kept once under "+DirName+" and each snapshot names it with a symbolic link, "+
			"so a refresh does not change the file's link count (on NFS that makes every client read the file again)",
			"dir", root, "why", why, "to_use_hard_links", Env+"=hard")
	}
	return use
}

// Dir is the store of a snapshots root.
func Dir(root string) string { return filepath.Join(root, DirName) }

// DirFor is the folder of the store that holds the carried files of dir, a
// folder inside a snapshot (a schema's folder) or a snapshot itself. ok is
// false when dir is in no snapshot. The folder may not exist yet: it is made
// by the first carry.
func DirFor(dir string) (string, bool) {
	root, rel, ok := SplitSnapshotPath(filepath.Join(dir, "x"))
	if !ok {
		return "", false
	}
	return filepath.Join(Dir(root), filepath.Dir(rel)), true
}

// Carry gives src, a file of one snapshot, the name dst in another snapshot
// of the same root. It reports stored=true when dst is a symbolic link to the
// file in the store, false when it is a hard link. Either way dst is the same
// file as src: nothing is copied. An error is os.Link's or the store's; the
// caller falls back to a copy as it always did.
//
// dst must not exist.
func Carry(src, dst string) (stored bool, err error) {
	sRoot, rel, sOK := SplitSnapshotPath(src)
	dRoot, _, dOK := SplitSnapshotPath(dst)
	if !sOK || !dOK || sRoot != dRoot || !UsesStore(dRoot) {
		return false, os.Link(src, dst)
	}
	target, err := intoStore(sRoot, rel, src)
	if err != nil {
		// The store could not take the file (a read-only previous
		// snapshot, a file system without symbolic links): a hard link
		// still publishes the table, at the cost this package exists to
		// avoid. Said once per root.
		warnStoreFailed(sRoot, src, err)
		return false, os.Link(src, dst)
	}
	if _, err := os.Lstat(dst); err == nil {
		return false, &os.LinkError{Op: "symlink", Old: target, New: dst, Err: fs.ErrExist}
	}
	if err := symlinkOver(target, dst); err != nil {
		return false, err
	}
	return true, nil
}

var storeFailed sync.Map // root -> struct{}

func warnStoreFailed(root, src string, err error) {
	if _, seen := storeFailed.LoadOrStore(root, struct{}{}); seen {
		return
	}
	slog.Warn("carry forward: could not keep an unchanged file under "+DirName+", so it is hard linked as before; "+
		"on a network file system every refresh then makes readers fetch the file again",
		"dir", root, "file", src, "error", err)
}

// intoStore returns the path under root's store of the file src names,
// moving it there first when src is still a regular file of its snapshot.
func intoStore(root, rel, src string) (string, error) {
	fi, err := os.Lstat(src)
	if err != nil {
		return "", err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		target, err := Target(root, src)
		if err != nil {
			return "", err
		}
		return target, nil
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a regular file", src)
	}
	// The file's place in the store: its folders under the snapshot, and a
	// name that tells two files of one table apart (a table rewritten is a
	// new file, of another size or time).
	stored := filepath.Join(Dir(root), fmt.Sprintf("%s.%d.%d", rel, fi.Size(), fi.ModTime().UnixNano()))
	if err := os.MkdirAll(filepath.Dir(stored), 0o755); err != nil {
		return "", err
	}
	if err := os.Link(src, stored); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return "", err
		}
		// A carry that stopped between its two steps left the name there.
		// It is ours only if it is this very file.
		si, serr := os.Stat(stored)
		if serr != nil || !os.SameFile(si, fi) {
			return "", fmt.Errorf("%s exists and is another file", stored)
		}
	}
	// The name in the previous snapshot becomes a link too, in one rename.
	if err := symlinkOver(stored, src); err != nil {
		return "", err
	}
	return stored, nil
}

// Target is the file under root's store that the symbolic link at path names.
// It is an error for the link to lead anywhere else: such a link was not
// made here, and following it would let a snapshot name a file outside its
// own folder.
func Target(root, path string) (string, error) {
	to, err := os.Readlink(path)
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(to) {
		to = filepath.Join(filepath.Dir(path), to)
	}
	to = filepath.Clean(to)
	if !inside(Dir(root), to) {
		return "", fmt.Errorf("%s is a symbolic link to %s, which is not in %s", path, to, Dir(root))
	}
	fi, err := os.Lstat(to)
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a regular file", to)
	}
	return to, nil
}

// symlinkOver makes name a relative symbolic link to target, replacing
// whatever name was in one rename.
func symlinkOver(target, name string) error {
	rel, err := filepath.Rel(filepath.Dir(name), target)
	if err != nil {
		return err
	}
	tmp := name + tmpSuffix
	if err := os.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := os.Symlink(rel, tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, name); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// tmpSuffix ends the name a link is staged under before the rename.
const tmpSuffix = ".carry.tmp"

// SplitSnapshotPath finds the snapshot a file is in: root is the folder that
// holds the snapshot, rel the file's path under the snapshot. ok is false for
// a path that is in no snapshot, and for one under a dot folder (a compaction
// result, a resolved pair, a staging folder), whatever its folders are
// called: those are not snapshots of a root.
func SplitSnapshotPath(p string) (root, rel string, ok bool) {
	p, err := filepath.Abs(p)
	if err != nil {
		return "", "", false
	}
	for dir := filepath.Dir(p); dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
		if _, isSnap := snapshotdir.ParseTime(filepath.Base(dir)); !isSnap {
			continue
		}
		r, err := filepath.Rel(dir, p)
		if err != nil {
			return "", "", false
		}
		root = filepath.Dir(dir)
		if strings.HasPrefix(filepath.Base(root), ".") {
			return "", "", false
		}
		return root, r, true
	}
	return "", "", false
}

// IsStoreLink reports whether path is a symbolic link into the store of the
// snapshot root it is under.
func IsStoreLink(path string) bool {
	fi, err := os.Lstat(path)
	if err != nil || fi.Mode()&os.ModeSymlink == 0 {
		return false
	}
	root, _, ok := SplitSnapshotPath(path)
	if !ok {
		return false
	}
	_, err = Target(root, path)
	return err == nil
}

// inside reports whether path, cleaned, is below dir.
func inside(dir, path string) bool {
	rel, err := filepath.Rel(filepath.Clean(dir), path)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}
