package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// An update's cut is the end of the newest indexed row change
// (ResolveSnapshotCut), and the updates that apply a column change from its
// recorded ALTER TABLE (#3520, #3749) take only a statement at or before
// the cut. So an ALTER TABLE with no row change indexed after it, of any
// table, was past the cut: the table's columns no longer matched the schema
// snapshot, nothing proved the statement, and the table was read again from
// the source, on a source that was doing nothing (#3749).
//
// When such a statement is waiting, the cut is carried forward to the
// statement's end (resolveCutPastAlter). The statement is then inside the
// window, and the update applies it by the proofs it always used.
//
// Only for a statement the update can apply, on a MySQL or MariaDB source:
// with any other, the cut stays where it was, as before.
//
// In GTID mode capture used to hold its saves after any DDL until the next
// transaction began, so on a source doing nothing the statement's end was
// never saved and the cut never carried. An ALTER TABLE's end is now saved
// like a transaction's (streamrun's EventDDL).

// columnAlterScan is how many of the newest rows of schema_changes are
// looked at. A statement past the newest indexed row change is among the
// newest rows recorded.
const columnAlterScan = 200

// captureSavedMySQL is the position a MySQL or MariaDB capture last saved, or nil when
// there is none to use: no stream_state row, another flavor, no position, or
// a read that failed.
//
// In position mode it is the end of the last complete transaction or DDL.
// In GTID mode it is the end of the last event capture's loop took, which
// can sit inside a transaction. Either way a DDL at or before it was taken
// by that loop, and the loop writes every row change read before a DDL to
// the index before it goes on (streamrun's EventDDL), and saves its position
// only between events. So every row change before such a DDL is in the
// index: a DDL commits whatever was open, so none of them is in a
// transaction still being read.
func captureSavedMySQL(ctx context.Context, db *sql.DB) *query.BinlogPos {
	var flavor, file sql.NullString
	var pos sql.NullInt64
	err := db.QueryRowContext(ctx, `SELECT flavor, binlog_file, binlog_position FROM stream_state WHERE id = 1`).Scan(&flavor, &file, &pos)
	if err != nil || (flavor.String != "mysql" && flavor.String != "mariadb") || file.String == "" || !pos.Valid || pos.Int64 <= 0 {
		return nil
	}
	return &query.BinlogPos{File: file.String, Pos: uint64(pos.Int64)}
}

// columnAlterBetween returns the end of the newest statement schema_changes
// records after lo and at or before hi, by binlog position, that is an
// ALTER TABLE which only adds, drops, renames or modifies columns and ran at
// or before at, the run's target; nil when there is none. A statement that
// ran after the target is not this run's to apply. Anything that cannot be
// read answers nil.
func columnAlterBetween(ctx context.Context, db *sql.DB, lo, hi query.BinlogPos, at time.Time) *query.BinlogPos {
	rows, err := db.QueryContext(ctx, `SELECT ddl_type, schema_name, ddl_query, binlog_file, binlog_pos, detected_at <= ?
		FROM schema_changes ORDER BY id DESC LIMIT ?`, at, columnAlterScan)
	if err != nil {
		if !isMissingTableOrColumn(err) && ctx.Err() == nil {
			slog.Warn("snapshot cut: could not read schema_changes, so a column change with no row change after it waits for one as before", "error", err)
		}
		return nil
	}
	defer rows.Close()
	for rows.Next() {
		var ddlType, schema, text string
		var file sql.NullString
		var pos sql.NullInt64
		var byTarget bool
		if err := rows.Scan(&ddlType, &schema, &text, &file, &pos, &byTarget); err != nil {
			return nil
		}
		if !file.Valid || !pos.Valid || pos.Int64 <= 0 || !sameBinlogSequence(file.String, lo.File) {
			continue
		}
		where := query.BinlogPos{File: file.String, Pos: uint64(pos.Int64)}
		if where.AtOrBefore(lo) {
			// Recorded in binlog order: every older row is before it too.
			return nil
		}
		if !byTarget || !where.AtOrBefore(hi) || ddlType != string(event.DDLAlterTable) || len(text) >= maybeCutDDLBytes {
			continue
		}
		if columnAlterAppliedByUpdate(text, schema) {
			return &where
		}
	}
	return nil
}

// carriesPast reports whether a cut at cut can be carried towards saved:
// one numbering of the binary log, and saved strictly past the cut.
func carriesPast(cut, saved query.BinlogPos) bool {
	return !cut.IsLSN() && sameBinlogSequence(cut.File, saved.File) && cut.AtOrBefore(saved) && !saved.AtOrBefore(cut)
}

// columnAlterAwaitsCut reports whether a statement is waiting past the
// newest indexed row change (columnAlterBetween) that capture's saved
// position has passed. It only picks the run's way to resolve its cut:
// resolveCutPastAlter looks again, in the order that makes it sound.
func columnAlterAwaitsCut(ctx context.Context, db *sql.DB, at time.Time) bool {
	saved := captureSavedMySQL(ctx, db)
	if saved == nil {
		return false
	}
	newest, err := newestIndexedEvent(ctx, db)
	if err != nil || newest == nil {
		return false
	}
	cut := query.BinlogPos{File: newest.file, Pos: newest.end}
	return carriesPast(cut, *saved) && columnAlterBetween(ctx, db, cut, *saved, at) != nil
}

// resolveCutPastAlter is the usual cut, carried forward to the end of the
// newest column change an update can apply (columnAlterBetween) when that
// statement lies past the cut and capture has saved its position at or past
// it, and nothing indexed is past at.
//
// Capture's saved position is read BEFORE the cut, as resolveCutPastCapture
// reads it, so every row change before a DDL at or before it is in the
// picture the cut is resolved over (captureSavedMySQL). When the cut is the
// newest event's end, no indexed row change lies between it and the
// statement, so a fold to the statement's end folds the same row changes:
// every table ends there, and any other DDL between the two is inside each
// table's window, where it refuses as it would have. When an indexed event
// is past at, the cut stays at it.
//
// The statement's end and not capture's saved position, unlike
// resolveCutPastCapture: in GTID mode the saved position can sit inside a
// transaction, and a DDL's end never does.
func resolveCutPastAlter(ctx context.Context, db *sql.DB, at time.Time) (*query.BinlogPos, uint64, error) {
	saved := captureSavedMySQL(ctx, db)
	cut, all, id, err := resolveSnapshotCutDetail(ctx, db, at, true)
	if err != nil || cut == nil || !all || saved == nil || !carriesPast(*cut, *saved) {
		return cut, id, err
	}
	// The id stays the newest event's: no indexed event lies between the two.
	if end := columnAlterBetween(ctx, db, *cut, *saved, at); end != nil {
		slog.Info("snapshot cut: a column change is recorded past the newest indexed row change and capture has passed it; the update reaches up to it",
			"newest_row_change", fmt.Sprintf("%s:%d", cut.File, cut.Pos), "statement_end", fmt.Sprintf("%s:%d", end.File, end.Pos))
		return end, id, nil
	}
	return cut, id, nil
}

// columnAlterAppliedByUpdate reports whether text is an ALTER TABLE of one
// of the kinds an update applies from the recorded statement: only adds
// columns (#3520), only drops, only renames or only modifies them (#3749).
func columnAlterAppliedByUpdate(text, defaultSchema string) bool {
	if strings.TrimSpace(text) == "" {
		return false
	}
	if _, _, ok := ddltext.AddedColumnDefs(text, defaultSchema); ok {
		return true
	}
	if _, _, ok := ddltext.DroppedColumns(text, defaultSchema); ok {
		return true
	}
	if _, _, ok := ddltext.RenamedColumns(text, defaultSchema); ok {
		return true
	}
	_, _, ok := ddltext.ModifiedColumns(text, defaultSchema)
	return ok
}
