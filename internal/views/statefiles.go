package views

import (
	"path/filepath"
	"strings"
)

// StateFiles is every file the state view of t reads under in, by the name
// the view gives it (#3643): for a reader that remembers what a read of the
// view found, and must know when that read would find something else. It
// follows writeStateBody, the one that writes the view.
//
// ok is false when the view does not name each file it reads, or reads one
// that is not a local file: a following view (it picks its snapshot when it
// runs), a chain read through a glob (one not listed, or a v0.83.0 pair), a
// table that is not known to be MySQL's (a PostgreSQL pair looks beside its
// file), or a path on S3. A reader then reads again.
func (in Input) StateFiles(t BaselineTable) (files []string, ok bool) {
	if in.Follow.follows() || !t.SchemaKnown || t.PGTypedUnusable != "" {
		return nil, false
	}
	files = []string{t.Path}
	if t.Delta {
		// deltaStateStar, pinned: the only shapes that name their files.
		switch {
		case t.DeltaLegacy, len(t.DeltaFiles) == 0:
			return nil, false
		case t.DeltaResolved != nil:
			files = append(files, t.DeltaResolved.Posdel, t.DeltaResolved.Upserts)
		default:
			for _, f := range t.DeltaFiles {
				files = append(files, f.Posdel, f.Upserts)
			}
		}
	}
	if t.Tail != nil {
		// tailStateBody: the published state, the tail over it.
		files = append(files, t.Tail.Paths...)
	}
	for _, f := range files {
		// A relative path is read from the worker's folder, which the
		// reader that looks at it may not share.
		if f == "" || strings.Contains(f, "://") || !filepath.IsAbs(f) {
			return nil, false
		}
	}
	return files, true
}
