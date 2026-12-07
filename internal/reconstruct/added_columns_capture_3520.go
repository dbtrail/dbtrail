package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/status"
)

// Filling an added column in takes the rows the index does not hold from the
// previous copy (#3520). That is right only when the index holds every change
// of the window. Capture can miss some without a gap: when it reads an
// ALTER TABLE it takes a schema snapshot of the source as the source is NOW,
// and with capture behind, the source may already have a later ALTER. The
// rows between the two then have fewer columns than that snapshot, and
// capture drops them ("column count mismatch"), recording the drop in its
// ledger (stream_state.capture_skips). Before #3520 the full read that
// followed hid the hole; a fill would keep it for good. So the fill also
// needs (captureForFill) capture's state, read strictly, and (checkAddSnapshots)
// each ADD's snapshot to show the table exactly as that ADD left it.

// captureState is the one row of stream_state the fill reads.
type captureState struct {
	flavor string
	pos    query.BinlogPos
	skips  sql.NullString
}

// readCaptureState reads stream_state strictly: no row, an index without the
// ledger column, or any error is a reason, never "no drop" or "MySQL".
func readCaptureState(ctx context.Context, db *sql.DB) (captureState, string) {
	var st captureState
	var file sql.NullString
	var pos sql.NullInt64
	err := db.QueryRowContext(ctx, `SELECT flavor, binlog_file, binlog_position, capture_skips FROM stream_state WHERE id = 1`).
		Scan(&st.flavor, &file, &pos, &st.skips)
	var me *mysqldriver.MySQLError
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return st, "no live capture is on record (stream_state has no row), so the source and the changes capture dropped are not known"
	case errors.As(err, &me) && (me.Number == 1054 || me.Number == 1146):
		return st, "this index keeps no record of the changes capture dropped (stream_state.capture_skips)"
	case err != nil:
		return st, "the capture's state could not be read: " + err.Error()
	}
	st.pos = query.BinlogPos{File: file.String}
	if pos.Valid && pos.Int64 > 0 {
		st.pos.Pos = uint64(pos.Int64)
	}
	return st, ""
}

// captureForFill says why the capture's state rules the fill out for
// schema.table over the window w, "" when it does not.
//
//   - Capture must have saved its position at or past the update's cut: the
//     ledger is saved with the position, so a drop at or before the cut is
//     in the ledger only once the position is past it.
//   - No drop of the table may be recorded after the backup: by binlog
//     position when the drop has one in the anchor's sequence, else by the
//     daemon's clock against the backup's time with PGSkipClockMargin, and
//     when neither compares, refused. A ledger entry that names no table, or
//     a list cut short, covers every table. The ledger keeps only each
//     reason's newest drop, so a newer drop of another table beside it
//     refuses too: it over-refuses, never under.
func captureForFill(st captureState, w DDLWindow, schema, table string) string {
	if w.Cut == nil || st.pos.File == "" || st.pos.Pos == 0 || !sameBinlogSequence(st.pos.File, w.Cut.File) {
		return "capture's saved position cannot be compared with this update's, so its record of dropped changes may not reach it"
	}
	if !w.Cut.AtOrBefore(st.pos) {
		return fmt.Sprintf("capture has saved its position up to %s:%d only, before this update's %s:%d, so its record of dropped changes may not reach it yet",
			st.pos.File, st.pos.Pos, w.Cut.File, w.Cut.Pos)
	}
	if !st.skips.Valid || strings.TrimSpace(st.skips.String) == "" {
		return ""
	}
	ledger, ok := (&status.StreamStateInfo{CaptureSkips: st.skips}).ParseCaptureSkips()
	if !ok {
		return "capture's record of dropped changes is not readable"
	}
	name := schema + "." + table
	reasons := make([]string, 0, len(ledger))
	for r := range ledger {
		reasons = append(reasons, r)
	}
	sort.Strings(reasons)
	for _, r := range reasons {
		sk := ledger[r]
		if sk.Count == 0 {
			continue
		}
		covers := len(sk.Tables) == 0 || sk.TablesTruncated
		for _, t := range sk.Tables {
			if strings.EqualFold(t, name) {
				covers = true
			}
		}
		if !covers {
			continue
		}
		switch {
		case w.Anchor != nil && sk.LastFile != "" && sk.LastPos > 0 && sameBinlogSequence(sk.LastFile, w.Anchor.File):
			if (query.BinlogPos{File: sk.LastFile, Pos: sk.LastPos}).AtOrBefore(*w.Anchor) {
				continue
			}
		case !sk.LastAt.IsZero() && !w.Since.IsZero():
			if sk.LastAt.Before(w.Since.Add(-PGSkipClockMargin)) {
				continue
			}
		}
		where := sk.LastAt.UTC().Format("2006-01-02T15:04:05Z")
		if sk.LastFile != "" {
			where = fmt.Sprintf("%s:%d", sk.LastFile, sk.LastPos)
		}
		return fmt.Sprintf("capture dropped row changes (%s, the newest at %s) after the backup, and they may be of this table", r, where)
	}
	return ""
}

// checkAddSnapshots says why the schema snapshots recorded with the window's
// ADDs rule the plan out, "" when they do not. Each snapshot must show the
// table exactly as its statement left it: the backup's columns plus the
// columns added up to and including that statement, in that order, with the
// same types. A snapshot with a column of a later ALTER is one taken with
// capture behind the source, which decoded the rows after the statement with
// the wrong shape. A statement whose snapshot failed refuses as well.
func checkAddSnapshots(ctx context.Context, db *sql.DB, createSQL string, plan *addedColumnsPlan, adds []windowAdd, schema, table string) string {
	resolvers := map[int64]*metadata.Resolver{}
	n := 0
	for _, a := range adds {
		n += len(a.defs)
		if n > len(plan.Columns) {
			return "the plan does not match the recorded statements"
		}
		want, why := withAddedColumnLines(createSQL, plan.Columns[:n])
		if why != "" {
			return why
		}
		wantCols, err := baseline.ParseSchemaText(want)
		if err != nil {
			return "the CREATE TABLE after the ALTER TABLE at " + a.at + " cannot be read: " + err.Error()
		}
		for _, id := range a.snapshots {
			if !id.Valid || id.Int64 <= 0 {
				return fmt.Sprintf("capture took no schema snapshot when it read the ALTER TABLE at %s", a.at)
			}
			r, ok := resolvers[id.Int64]
			if !ok {
				r, err = metadata.NewResolver(db, int(id.Int64))
				if err != nil {
					return fmt.Sprintf("schema snapshot %d, taken at the ALTER TABLE at %s, could not be read: %v", id.Int64, a.at, err)
				}
				resolvers[id.Int64] = r
			}
			tm, err := r.Resolve(schema, table)
			if err != nil {
				return fmt.Sprintf("schema snapshot %d, taken at the ALTER TABLE at %s, does not describe the table", id.Int64, a.at)
			}
			if why := snapshotShowsShape(want, wantCols, tm, schema, table); why != "" {
				return fmt.Sprintf("schema snapshot %d, taken when capture read the ALTER TABLE at %s, does not show the table as that statement left it (%s): capture was behind the source, and rows changed after the statement may be missing from the index",
					id.Int64, a.at, why)
			}
		}
	}
	return ""
}

// snapshotShowsShape compares a snapshot's table with the CREATE TABLE want:
// the same columns, in the same order, with the same definitions.
func snapshotShowsShape(want string, wantCols []baseline.Column, tm *metadata.TableMeta, schema, table string) string {
	var got, exp []string
	for _, c := range tm.Columns {
		if !c.IsGenerated {
			got = append(got, c.Name)
		}
	}
	for _, c := range wantCols {
		exp = append(exp, c.Name)
	}
	if !strings.EqualFold(strings.Join(got, ","), strings.Join(exp, ",")) {
		return "it has " + strings.Join(got, ", ") + "; the statement left " + strings.Join(exp, ", ")
	}
	if err := checkBaselineSchema(want, tm, tm, schema, table); err != nil {
		return "a column's definition differs"
	}
	return ""
}
