package carrystore

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
)

// Sweep removes from root's store every file that no snapshot under root
// names any more, and reports how many it removed and their bytes. A root
// with no store is not an error.
//
// A file stays when a symbolic link anywhere under root (the store aside)
// leads to it, or when it still has another name: a carry in progress has
// made the store's name and not yet the link, and an older snapshot may hold
// the file by a hard link from before the store was in use.
//
// The caller holds whatever keeps two cleanups of one root apart. A refresh
// may run meanwhile: the file it carries is named by the snapshot it reads,
// which a cleanup does not remove under it.
func Sweep(root string) (removed int, bytes int64, err error) {
	dir := Dir(root)
	// Only a file that had a single name BEFORE the names are collected can
	// be removed. A first carry gives the file its name here and only then
	// turns the snapshot's name into a link: a file caught between the two
	// has two names now and one a moment later, with a link the walk below
	// may already have passed.
	candidates := map[string]fs.FileInfo{} // path -> as it was
	err = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if fi, ierr := d.Info(); ierr == nil && !otherNames(fi) {
			candidates[p] = fi
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	if len(candidates) == 0 {
		return 0, 0, nil
	}
	named := map[string]bool{}
	walkErr := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if p == root {
				return err
			}
			// A snapshot being removed under the walk: what is gone names
			// nothing.
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			if p != root && filepath.Dir(p) == root && d.Name() == DirName {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&fs.ModeSymlink == 0 {
			return nil
		}
		to, rerr := os.Readlink(p)
		if rerr != nil {
			if errors.Is(rerr, fs.ErrNotExist) {
				return nil
			}
			return rerr
		}
		if !filepath.IsAbs(to) {
			to = filepath.Join(filepath.Dir(p), to)
		}
		named[filepath.Clean(to)] = true
		return nil
	})
	if walkErr != nil {
		// Without the whole list of names nothing can be shown unused.
		return 0, 0, walkErr
	}
	for p, fi := range candidates {
		if named[p] {
			continue
		}
		if rerr := os.Remove(p); rerr != nil {
			if !errors.Is(rerr, fs.ErrNotExist) {
				slog.Warn("carry forward: could not remove a stored file no snapshot names any more", "path", p, "error", rerr)
				err = errors.Join(err, rerr)
			}
			continue
		}
		removed++
		bytes += fi.Size()
	}
	return removed, bytes, err
}
