package reconstruct

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// EXPERIMENT for #3747, not for release. With
// BINTRAIL_EXPERIMENT_CARRY_SYMLINK set, a file carried forward is not hard
// linked: it is kept once under <snapshots root>/.store and every snapshot
// names it with a symbolic link, so carrying it into a new snapshot and
// pruning an old one leave its link count, and with it its change time,
// alone. On NFS a changed change time makes every client drop the pages it
// had cached for the file.
//
// Known gaps, accepted for a measurement: nothing ever removes a file from
// .store, and the first carry of a file adds one link to it (once).
const carryPointerEnv = "BINTRAIL_EXPERIMENT_CARRY_SYMLINK"

const carryStoreDir = ".store"

func linkOrPoint(src, dst string) error {
	if os.Getenv(carryPointerEnv) == "" {
		return os.Link(src, dst)
	}
	return pointFile(src, dst)
}

func pointFile(src, dst string) error {
	src, err := filepath.Abs(src)
	if err != nil {
		return err
	}
	if dst, err = filepath.Abs(dst); err != nil {
		return err
	}
	fi, err := os.Lstat(src)
	if err != nil {
		return err
	}
	var stored string
	if fi.Mode()&os.ModeSymlink != 0 {
		if stored, err = filepath.EvalSymlinks(src); err != nil {
			return err
		}
	} else {
		root, rel, ok := splitSnapshotPath(src)
		// A file under a dot folder (a compaction result) is not in a
		// snapshot, whatever its folder is called.
		if !ok || strings.Contains(root, string(filepath.Separator)+".compact") {
			return os.Link(src, dst)
		}
		dir := filepath.Join(root, carryStoreDir)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		stored = filepath.Join(dir, fmt.Sprintf("%s.%d.%d", strings.ReplaceAll(rel, string(filepath.Separator), "__"), fi.Size(), fi.ModTime().UnixNano()))
		if err := os.Link(src, stored); err != nil && !os.IsExist(err) {
			return err
		}
		// The previous snapshot's name becomes a pointer too, in one rename,
		// so a reader of that snapshot never finds the name missing.
		if err := symlinkOver(stored, src); err != nil {
			return err
		}
	}
	if _, err := os.Lstat(dst); err == nil {
		return os.ErrExist
	}
	return symlinkOver(stored, dst)
}

// symlinkOver makes name a relative symbolic link to target, replacing
// whatever name was in one rename.
func symlinkOver(target, name string) error {
	rel, err := filepath.Rel(filepath.Dir(name), target)
	if err != nil {
		return err
	}
	tmp := name + ".ptr.tmp"
	os.Remove(tmp)
	if err := os.Symlink(rel, tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, name); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// splitSnapshotPath finds the snapshot folder a file is in: root is the folder
// that holds the snapshot, rel the file's path under the snapshot.
func splitSnapshotPath(p string) (root, rel string, ok bool) {
	dir := filepath.Dir(p)
	for dir != "/" && dir != "." {
		if _, isSnap := snapshotdir.ParseTime(filepath.Base(dir)); isSnap {
			r, err := filepath.Rel(dir, p)
			if err != nil {
				return "", "", false
			}
			return filepath.Dir(dir), r, true
		}
		dir = filepath.Dir(dir)
	}
	return "", "", false
}
