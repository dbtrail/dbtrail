package statefollow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/dbtrail/dbtrail/internal/copymirror"
)

// Follower keeps a local state folder like an export's.
type Follower struct {
	Client *Client
	// Files maps the export's logical names to where each file is kept
	// here. A name the export lists and this does not is not brought.
	Files map[string]string
	// Dir, when set, is where the files of the export's own folder are
	// kept (the names that start with StateFilePrefix): every one of them,
	// for a process that waits to take the capturing one's place.
	Dir string
	// CopyRoot is the folder every server's snapshots must be kept under.
	// A server whose folder on the export is anywhere else is not
	// mirrored: the path comes from the other machine, and it is where
	// this one writes and removes files.
	CopyRoot string
	// Keep is how many snapshots stay per server. Zero is the mirror's own
	// default.
	Keep int
	// TakeOver lets a server's folder that holds snapshots made on this
	// machine become a mirror (copymirror.Config.TakeOver): for a process
	// that captured, lost its place and now follows the one that has it.
	TakeOver bool
	// SourceName names the export in each mirror's own record and in
	// messages: its address, never the token.
	SourceName string
	// Log, when set, is told what a round did, one line each.
	Log func(msg string, args ...any)

	// sync runs one mirror round. Nil is copymirror.Sync.
	sync func(context.Context, copymirror.Config) (copymirror.Result, error)
}

// Round is what one round did.
type Round struct {
	// FilesWritten names the small files that changed and were written.
	FilesWritten []string
	// Mirrored maps a server's id to the snapshot its folder holds now.
	Mirrored map[string]string
	// Downloaded names, per server id, the snapshot this round brought.
	Downloaded map[string]string
	// Skipped maps a server's id to why it was not mirrored.
	Skipped map[string]string
}

func (f *Follower) log(msg string, args ...any) {
	if f.Log != nil {
		f.Log(msg, args...)
	}
}

// Once runs one round: the snapshots and the small files.
//
// The order depends on whether this folder has a server list yet. Without
// one, the snapshots come first, so the router that starts on this folder
// finds a copy for every server it reads about. With one, the small files
// come first: a first snapshot can take long, and a changed password must
// not wait for it.
//
// A server that fails does not stop the others; the error returned names
// every failure.
func (f *Follower) Once(ctx context.Context) (Round, error) {
	r := Round{Mirrored: map[string]string{}, Downloaded: map[string]string{}, Skipped: map[string]string{}}
	st, err := f.Client.State(ctx)
	if err != nil {
		return r, fmt.Errorf("ask %s what it holds: %w", f.SourceName, err)
	}
	var errs []error
	files := func() {
		written, err := f.syncFiles(ctx, st.Files)
		r.FilesWritten = written
		if err != nil {
			errs = append(errs, err)
		}
	}
	first := !f.hasAnyFile()
	if !first {
		files()
	}
	for _, s := range st.Servers {
		if ctx.Err() != nil {
			break
		}
		dir, why := f.copyDir(s)
		if why != "" {
			r.Skipped[s.ID] = why
			f.log("copy not followed", "server", s.Name, "reason", why)
			continue
		}
		res, err := f.syncOne(ctx, s, dir)
		if res.Newest != "" {
			r.Mirrored[s.ID] = res.Newest
		}
		if res.Downloaded != "" {
			r.Downloaded[s.ID] = res.Downloaded
			f.log("snapshot brought", "server", s.Name, "snapshot", res.Downloaded,
				"files_downloaded", res.FilesDownloaded, "files_linked", res.FilesLinked)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("server %s: %w", s.Name, err))
		}
	}
	if first && ctx.Err() == nil {
		files()
	}
	if ctx.Err() != nil {
		errs = append(errs, ctx.Err())
	}
	return r, errors.Join(errs...)
}

func (f *Follower) hasAnyFile() bool {
	if f.Dir != "" {
		// A process that waits to capture starts the same with or without
		// a server list: the small files first.
		return true
	}
	for _, p := range f.Files {
		if _, err := os.Stat(p); err == nil {
			return true
		}
	}
	return false
}

// dest is where the export's file name is kept here; ok is false for one
// this follower does not keep.
func (f *Follower) dest(name string) (string, bool) {
	if p, ok := f.Files[name]; ok {
		return p, true
	}
	if base, ok := strings.CutPrefix(name, StateFilePrefix); ok && f.Dir != "" && stateFileName(base) {
		return filepath.Join(f.Dir, base), true
	}
	return "", false
}

// copyDir is where server s's snapshots are kept here, or why they are not.
func (f *Follower) copyDir(s Server) (dir, why string) {
	if s.Dir == "" {
		return "", "it keeps no snapshot folder on the capture side"
	}
	root := filepath.Clean(f.CopyRoot)
	dir = filepath.Clean(s.Dir)
	if f.CopyRoot == "" || !filepath.IsAbs(dir) || dir == root || !strings.HasPrefix(dir, root+string(filepath.Separator)) {
		return "", fmt.Sprintf("its snapshot folder there, %s, is not under this machine's copy folder %s", s.Dir, f.CopyRoot)
	}
	return dir, ""
}

func (f *Follower) syncOne(ctx context.Context, s Server, dir string) (copymirror.Result, error) {
	run := f.sync
	if run == nil {
		run = copymirror.Sync
	}
	return run(ctx, copymirror.Config{
		Dir:        dir,
		Source:     f.Client.CopySource(s.ID),
		SourceName: strings.TrimSuffix(f.SourceName, "/") + "/" + s.ID,
		Keep:       f.Keep,
		Gone:       Gone,
		TakeOver:   f.TakeOver,
	})
}

// syncFiles brings every listed file whose bytes differ from the local ones.
func (f *Follower) syncFiles(ctx context.Context, listed []File) (written []string, err error) {
	var errs []error
	for _, lf := range listed {
		dst, ok := f.dest(lf.Name)
		if !ok {
			continue
		}
		if have, err := os.ReadFile(dst); err == nil {
			sum := sha256.Sum256(have)
			if hex.EncodeToString(sum[:]) == lf.SHA256 {
				continue
			}
		}
		b, err := f.Client.File(ctx, lf.Name)
		if errors.Is(err, ErrNotFound) {
			continue // removed since the listing
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("bring %s: %w", lf.Name, err))
			continue
		}
		// Not checked against the listing's digest: the file can change
		// between the two requests, and the bytes just read are the newer.
		if err := writeFileAtomic(dst, b); err != nil {
			errs = append(errs, fmt.Errorf("save %s: %w", lf.Name, err))
			continue
		}
		written = append(written, lf.Name)
		f.log("saved file updated", "file", lf.Name)
	}
	return written, errors.Join(errs...)
}

// writeFileAtomic writes b to path through a file beside it and a rename, so
// a reader finds the old bytes or the new ones. Mode 0600: these files hold
// passwords.
func writeFileAtomic(path string, b []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".follow-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if have, err := os.ReadFile(path); err == nil && bytes.Equal(have, b) {
		return nil
	}
	return os.Rename(tmp.Name(), path)
}
