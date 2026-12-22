package console

import (
	"context"
	"log/slog"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/status"
	"github.com/dbtrail/dbtrail/internal/views"
)

// copyMissesUncaptured says why the copy holds old rows of one of tables: one
// capture leaves out (no primary key, or not on InnoDB) that the source has
// changed since its rows were read. Every update publishes such a table as
// its full read left it (reconstruct's carryUncaptured, #3621), so the age of
// the snapshot says nothing about it, in fast mode and in fresh mode alike.
// "" when there is none.
//
// The table's own definition, in its file's footer (remembered), says whether
// it is such a table, so a statement that reads none costs no query. Capture
// counts each change it leaves out and names the table, so one nobody writes
// to is still answered by the copy. A list of names cut short may hold it.
func (s *Server) copyMissesUncaptured(ctx context.Context, b *bundle, tables []views.BaselineTable) string {
	if b == nil || b.db == nil {
		return ""
	}
	var skips map[string]status.CaptureSkipStat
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
		if skips == nil {
			st, err := status.LoadStreamState(ctx, b.db)
			if err != nil {
				slog.Warn("console: sql: the capture's record of left-out changes could not be read; the copy's rows of a table with no captured changes are taken as old", "table", name, "error", err)
				return name + " is not captured (" + why + "), and whether it changed since the copy read it could not be told"
			}
			if st == nil {
				return "" // no capture: nothing on record of any table
			}
			var readable bool
			if skips, readable = st.ParseCaptureSkips(); !readable {
				return name + " is not captured (" + why + "), and whether it changed since the copy read it could not be told"
			}
			if skips == nil {
				return ""
			}
		}
		read := baseline.SourceReadOf(md)
		sk := skips[status.CaptureSkipReasonTableExcludedFromSnapshot]
		if sk.Count == 0 || !skipCoversTable(sk, t.Schema, t.Table) || (read.Known() && !sk.LastAt.IsZero() && sk.LastAt.Before(read.At)) {
			continue
		}
		at := ""
		if read.Known() {
			at = " at " + read.At.UTC().Format("2006-01-02 15:04:05 UTC")
		}
		return name + " changed on the source since the copy read it" + at + ", and its changes are not captured because " + why
	}
	return ""
}
