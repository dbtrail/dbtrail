package console

import (
	"log/slog"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/views"
)

// copyMissesUncaptured says why the copy may hold old rows of one of tables:
// a table capture leaves out (no primary key, or not on InnoDB) that an
// update published as its last full read left it (reconstruct's
// carryUncaptured, #3621). The age of the snapshot says nothing about such a
// table, in fast mode and in fresh mode alike. "" when there is none; until
// the first update after a full read the table is as old as every other.
//
// Whether the source changed it since is not asked: capture's count of the
// changes it leaves out does not hold every one (the rows a foreign key
// deletes are in no binary log), and one that missed a change would pass old
// rows as current.
//
// Both facts are in the table's own file, whose footer is remembered: the
// definition, and the time it was read, against the time its folder names.
func (s *Server) copyMissesUncaptured(tables []views.BaselineTable) string {
	for _, t := range tables {
		name := t.Schema + "." + t.Table
		md, err := s.copyCuts.footer(t.Path)
		if err != nil {
			// The statement reads the same file and fails on its own.
			slog.Debug("console: sql: a table's file could not be read to tell whether capture records the table", "table", name, "error", err)
			continue
		}
		why := reconstruct.UncapturedDefinition(md.CreateTableSQL)
		if why == "" {
			continue
		}
		at := ""
		if read := md.SnapshotTimestamp; !read.IsZero() {
			if snapshot, ok := reconstruct.SnapshotDirTime(t.Path); ok && !read.Before(snapshot) {
				continue
			}
			at = " at " + read.UTC().Format("2006-01-02 15:04:05 UTC")
		}
		return name + " is in the copy as it was last read in full" + at + ", and its changes since are not captured because " + why
	}
	return ""
}
