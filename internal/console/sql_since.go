package console

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// Reports over rows a purge deleted (#3935):
//
//	SELECT count(*) FROM shop.orders_since('2026-01-01')
//
// reads shop.orders as it was at that moment plus every row inserted or
// changed since, with no delete applied: the table of the last snapshot, and
// the rows deleted after the moment that its updates kept
// (baseline/kept.go). It works wherever a statement runs on the copy: the
// SQL page, MCP and the MySQL port.
//
// In fresh mode the changes after the last snapshot are read too, but for
// their deletes: a row deleted since that snapshot is not among the kept rows
// yet, and shows as the snapshot has it until the next update
// (views.writeSinceMacro). A row both inserted and deleted since is in
// neither, which the answer says.
//
// Nor is a moment older than the kept rows answered in silence: the answer
// carries a note that says from when they are complete.

// sqlSinceWait is how long a statement waits for an update that published
// its snapshot and is still moving its kept rows into place.
const sqlSinceWait = 3 * time.Second

// sqlGroupNoSince refuses the macro on a server group, which has no macro of
// its own over its servers' kept rows.
const sqlGroupNoSince = "the rows deleted since a moment (<table>" + sqlsandbox.SinceSuffix +
	") are read on one server at a time, and a group does not offer them: run the statement on one server"

// sqlSince is what a statement that may read a table's "since" macro needs.
type sqlSince struct {
	root     string
	coverage baseline.KeptCoverage
	// saving says the snapshot read has deleted rows not yet in place.
	saving bool
}

// sqlMentionsSince is a cheap look at the text: a false yes costs a listing.
func sqlMentionsSince(statement string) bool {
	return strings.Contains(strings.ToLower(statement), sqlsandbox.SinceSuffix)
}

// sqlSincePrepare marks in's tables for their macros when the server keeps
// deleted rows, which a record beside them says.
func sqlSincePrepare(ctx context.Context, in *views.Input) (*sqlSince, error) {
	out := &sqlSince{root: in.BaselineSource}
	if in.BaselineSnapshot.IsZero() || out.root == "" || strings.HasPrefix(out.root, "s3://") {
		return out, nil
	}
	staging := baseline.KeptStagingDir(out.root, reconstruct.SnapshotDirName(in.BaselineSnapshot))
	deadline := time.Now().Add(sqlSinceWait)
	for {
		_, err := os.Stat(staging)
		out.saving = err == nil
		if !out.saving {
			break
		}
		if time.Now().After(deadline) {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	var err error
	if out.coverage, err = baseline.ReadKeptCoverage(out.root); err != nil {
		return nil, fmt.Errorf("the kept rows' record could not be read: %w", err)
	}
	if out.coverage.Through.IsZero() {
		return out, nil
	}
	return out, views.MarkKeptFiles(ctx, in.Baselines, out.root)
}

// sqlSinceInfoNote is what the SQL page says of the macro on a server that
// keeps deleted rows, "" on any other.
func sqlSinceInfoNote(in views.Input) string {
	if in.BaselineSource == "" || strings.HasPrefix(in.BaselineSource, "s3://") {
		return ""
	}
	c, err := baseline.ReadKeptCoverage(in.BaselineSource)
	if err != nil || c.Through.IsZero() {
		return ""
	}
	return "Rows deleted at the source are saved since " + c.From.UTC().Format("2006-01-02 15:04") +
		" UTC: <schema>.<table>" + sqlsandbox.SinceSuffix + "('2026-01-01') reads a table as it was at that moment plus everything since, with no delete applied"
}

// refusal says why a statement that calls the macro cannot run, nil when it
// can or when it calls none.
func (k *sqlSince) refusal(in views.Input, refs sqlsandbox.Refs) *sqlRefusal {
	if len(refs.Since) == 0 {
		return nil
	}
	no := func(format string, args ...any) *sqlRefusal {
		return &sqlRefusal{http.StatusUnprocessableEntity, fmt.Sprintf(format, args...)}
	}
	call := refs.Since[0].Table.Name + sqlsandbox.SinceSuffix
	for _, c := range refs.Since {
		if c.Table.Catalog != "" && sqlFoldName(c.Table.Catalog) != "memory" {
			return no("%s.%s.%s: the rows deleted since a moment are read on their own server only; run the statement there",
				c.Table.Catalog, c.Table.Schema, c.Table.Name+sqlsandbox.SinceSuffix)
		}
	}
	if k == nil || k.coverage.Through.IsZero() {
		return no("%s reads the rows deleted since a moment, and there are none saved here: a server saves them when it has an S3 destination "+
			"and baseline-keep-deleted-rows is on, from its next update on", call)
	}
	if k.saving {
		return &sqlRefusal{http.StatusConflict, fmt.Sprintf("%s: the last update has not finished saving the rows it deleted; run the statement again in a moment", call)}
	}
	for _, c := range refs.Since {
		for _, p := range sqlTablesNamed(in, c.Table) {
			if why := views.SinceMacroRefusal(in, p.view, p.table); why != "" {
				return no("%s cannot be read: %s", c.Table.Name+sqlsandbox.SinceSuffix, why)
			}
		}
	}
	return nil
}

type sqlNamedTable struct {
	view  string
	table views.BaselineTable
}

// sqlTablesNamed is the copy's tables a name can mean: one, or one per
// schema when the name has none.
func sqlTablesNamed(in views.Input, r sqlsandbox.TableRef) []sqlNamedTable {
	var out []sqlNamedTable
	for _, n := range in.ViewNames() {
		if sqlFoldName(n.View) != sqlFoldName(r.Name) || r.Schema != "" && sqlFoldName(n.Schema) != sqlFoldName(r.Schema) {
			continue
		}
		for _, t := range in.Baselines {
			if t.Schema == n.Schema && t.Table == n.View {
				out = append(out, sqlNamedTable{n.View, t})
			}
		}
	}
	return out
}

// note is what the reader is told beside the answer, "" for nothing: which
// deleted rows it cannot hold, and in fresh mode what it takes from the last
// snapshot.
func (k *sqlSince) note(in views.Input, refs sqlsandbox.Refs, sess sqlsandbox.Session, fresh bool) string {
	if k == nil || len(refs.Since) == 0 {
		return ""
	}
	utc := func(t time.Time) string { return t.UTC().Format("2006-01-02 15:04:05") + " UTC" }
	var parts []string
	for _, c := range refs.Since {
		if at, ok := sqlSinceMoment(c.Moment, sess); !ok || at.Before(k.coverage.From) {
			parts = append(parts, "Every deleted row is saved since "+utc(k.coverage.From)+": some rows deleted before that may be missing from this answer.")
			break
		}
	}
	if k.coverage.Through.Before(in.BaselineSnapshot) {
		parts = append(parts, "Rows deleted between "+utc(k.coverage.Through)+" and "+utc(in.BaselineSnapshot)+" may be missing: the rows that update deleted were not saved.")
	}
	if fresh {
		parts = append(parts, "A row deleted since "+utc(in.BaselineSnapshot)+" shows as it was then, and one also inserted since is not in this answer yet; the next update adds both.")
	}
	return strings.Join(parts, " ")
}

// sqlSinceMoment reads the moment a call names, when that takes no guess: a
// plain date or date and time in a UTC session, or one with its own zone.
func sqlSinceMoment(text string, sess sqlsandbox.Session) (time.Time, bool) {
	for _, layout := range []string{time.RFC3339, "2006-01-02 15:04:05Z07:00", "2006-01-02 15:04:05Z07"} {
		if t, err := time.Parse(layout, text); err == nil {
			return t, true
		}
	}
	if sess.TimeZone != "" {
		return time.Time{}, false
	}
	for _, layout := range []string{"2006-01-02", "2006-01-02 15:04", "2006-01-02 15:04:05", "2006-01-02T15:04:05"} {
		if t, err := time.Parse(layout, text); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// sqlKeptGone wraps the error of a statement whose kept-rows files were
// replaced while it ran: an update joined them, or wrote one again. The
// statement runs once more, over the files that stand now.
type sqlKeptGone struct{ err error }

func (e *sqlKeptGone) Error() string { return e.err.Error() }
func (e *sqlKeptGone) Unwrap() error { return e.err }

func sqlKeptFilesGone(tables []views.BaselineTable) bool {
	for _, t := range tables {
		for _, f := range t.KeptFiles {
			if _, err := os.Stat(f); os.IsNotExist(err) {
				return true
			}
		}
	}
	return false
}

// sqlKeptDirs are the folders the worker may read for the macros.
func sqlKeptDirs(tables []views.BaselineTable) []string {
	var out []string
	for _, t := range tables {
		if len(t.KeptFiles) > 0 {
			out = append(out, filepath.Dir(t.KeptFiles[0]))
		}
	}
	return out
}

// sqlSinceCall matches <name>_since( right after FROM or JOIN, bare or
// quoted, with or without its schema, in folded text.
var sqlSinceCall = regexp.MustCompile("\\b(?:from|join)\\s+(?:[`\"]?[^\\s.`\"(),;]+[`\"]?\\s*\\.\\s*)*[`\"]?[^\\s.`\"(),;]+" + sqlsandbox.SinceSuffix + "[`\"]?\\s*\\(")

// NamesDeletedRows reports whether the statement reads a table's "since"
// macro right after FROM or JOIN. MySQL has no such thing (a call there is a
// syntax error), so the port never sends one to it (shim.DeletedRowsNamer).
// It reads the text with its comments and strings blanked, as
// NamesOtherServer does.
func (q *SQLOnCopy) NamesDeletedRows(statement string) bool {
	return sqlMentionsSince(statement) && sqlSinceCall.MatchString(sqlFoldName(blankCommentsAndStrings(statement)))
}
