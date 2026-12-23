package consoleapp

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// An update as soon as capture passes an added column, on MySQL (#3750).
//
// The MySQL sibling of pgShapeEarly (#3533). After an ALTER TABLE ... ADD
// COLUMN on a MySQL source the scheduled update fills the column in from the
// copy (#3520), but until that update the copy answers with the old columns
// and a statement naming the new one fails there. That wait is up to a whole
// interval. So the schedule loop looks once a minute, for each scheduled
// MySQL server whose slot did not come that minute, at the statements
// capture recorded in schema_changes since its last look. An ALTER TABLE that
// only adds columns (ddltext.AddedColumnDefs, the reader the fill itself
// uses), which capture's saved position has passed, starts an update right
// away.
//
// Only that statement: any other change of a table's columns still refuses
// the table and has it read again from the source (#3749), and starting that
// read early is the opposite of what this is for. Such statements, and ones
// that cannot be placed by binlog position, are passed over: the slot
// handles them as before. Capture must have saved its position at or past
// the statement (schema_changes.binlog_pos is its end position, and capture
// saves its position at the DDL boundary): the fill places the ADD by that
// position and refuses an ADD past the update's cut.
//
// The same limits as #3533: only an update (startRebuild), only for an idle
// server with a schedule that CheckBackupSchedule accepts, and the first look
// at a server records the newest statement and starts nothing, so a restart
// of the daemon does not start an update. MariaDB is left out: the fill
// refuses it.

// mysqlDDLRow is one row of schema_changes as the look reads it.
type mysqlDDLRow struct {
	id      int64
	ddlType string
	schema  string
	query   string
	pos     query.BinlogPos
}

// mysqlShapeLook is what one look at a MySQL index finds: the newest
// statement's id, the rows after the server's mark, and capture's saved
// position.
type mysqlShapeLook struct {
	maxID    int64
	rows     []mysqlDDLRow
	captured query.BinlogPos
}

// mysqlShapeRowsLimit bounds one look's read; the rest are read next minute.
const mysqlShapeRowsLimit = 500

var (
	mysqlShapeSeenMu sync.Mutex
	// mysqlShapeSeen is each server's mark, by server ID: every statement
	// at or before it was either acted on or passed over.
	mysqlShapeSeen = map[string]int64{}
)

// mysqlShapeReadFn reads a look; a variable so tests can stand in for the
// index.
var mysqlShapeReadFn = readMySQLShapeLook

// readMySQLShapeLook reads the index at dsn: the newest schema_changes id,
// the rows after `after` unless first, and capture's MySQL position. ok is
// false for an index with no MySQL capture on record.
func readMySQLShapeLook(ctx context.Context, dsn string, after int64, first bool) (l mysqlShapeLook, ok bool, err error) {
	db, err := config.Connect(dsn)
	if err != nil {
		return l, false, err
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var file sql.NullString
	var pos sql.NullInt64
	err = db.QueryRowContext(ctx, `SELECT binlog_file, binlog_position FROM stream_state WHERE id = 1 AND flavor = 'mysql'`).Scan(&file, &pos)
	if errors.Is(err, sql.ErrNoRows) {
		return l, false, nil
	}
	if err != nil {
		return l, false, err
	}
	if !file.Valid || file.String == "" || !pos.Valid || pos.Int64 <= 0 {
		return l, false, nil
	}
	l.captured = query.BinlogPos{File: file.String, Pos: uint64(pos.Int64)}
	var maxID sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT MAX(id) FROM schema_changes`).Scan(&maxID); err != nil {
		return l, false, err
	}
	l.maxID = maxID.Int64
	if first || l.maxID <= after {
		return l, true, nil
	}
	rows, err := db.QueryContext(ctx, `SELECT id, ddl_type, schema_name, ddl_query, binlog_file, binlog_pos
		FROM schema_changes WHERE id > ? ORDER BY id LIMIT ?`, after, mysqlShapeRowsLimit)
	if err != nil {
		return l, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var r mysqlDDLRow
		var f sql.NullString
		var p sql.NullInt64
		if err := rows.Scan(&r.id, &r.ddlType, &r.schema, &r.query, &f, &p); err != nil {
			return l, false, err
		}
		r.pos.File = f.String
		if p.Valid && p.Int64 > 0 {
			r.pos.Pos = uint64(p.Int64)
		}
		l.rows = append(l.rows, r)
	}
	return l, true, rows.Err()
}

// mysqlShapeDue says whether the rows after the mark prev call for an update
// now, and where the mark goes. rows are in id order.
//
// A row is acted on when it is an ALTER TABLE that only adds columns and
// capture has passed it in the same binlog sequence: due. A row capture has
// not passed yet holds the mark just before it, so the next look sees it
// again, whatever comes after. Every other row is passed over.
func mysqlShapeDue(prev int64, rows []mysqlDDLRow, captured query.BinlogPos) (due bool, next int64) {
	next = prev
	for _, r := range rows {
		if r.ddlType == string(event.DDLAlterTable) && r.pos.File != "" && r.pos.Pos > 0 &&
			reconstruct.SameBinlogSequence(r.pos.File, captured.File) {
			if _, _, ok := ddltext.AddedColumnDefs(r.query, r.schema); ok {
				if !r.pos.AtOrBefore(captured) {
					return due, next
				}
				due = true
			}
		}
		next = r.id
	}
	return due, next
}

// mysqlShapeEarly starts an update of e now when capture passed an added
// column since the last look; reports whether it started one. Asked by tick
// for a scheduled server whose slot did not come this minute.
func (b *backupScheduler) mysqlShapeEarly(ctx context.Context, e console.ServerEntry, p console.ParsedBackupSchedule, now time.Time) bool {
	if (e.Flavor != console.FlavorMySQL && e.Flavor != "") || p.Every <= 0 {
		return false
	}
	mysqlShapeSeenMu.Lock()
	prev, looked := mysqlShapeSeen[e.ID]
	mysqlShapeSeenMu.Unlock()
	l, ok, err := mysqlShapeReadFn(ctx, e.DSN, prev, !looked)
	if err != nil || !ok {
		if err != nil {
			slog.Debug("snapshot schedule: could not look for an added column", "server", e.Name, "error", err)
		}
		return false
	}
	setMark := func(v int64) {
		mysqlShapeSeenMu.Lock()
		mysqlShapeSeen[e.ID] = v
		mysqlShapeSeenMu.Unlock()
	}
	if !looked || l.maxID < prev {
		// First look, or an index rebuilt with lower ids: record only.
		setMark(l.maxID)
		return false
	}
	due, next := mysqlShapeDue(prev, l.rows, l.captured)
	if !due {
		setMark(next)
		return false
	}
	if err := console.CheckBackupSchedule(e, *e.BackupSchedule, b.gates()); err != nil {
		return false
	}
	b.sup.mu.Lock()
	busy := b.sup.busyLocked(e.ID)
	b.sup.mu.Unlock()
	if busy {
		return false
	}
	why := "capture recorded an ALTER TABLE that adds columns; the copy is updated now instead of at the next slot"
	if err := b.startRebuild(e, p, now.Format(time.RFC3339), why); err != nil {
		if !errors.Is(err, console.ErrBaselineRunning) {
			slog.Warn("snapshot schedule: could not start the update for an added column", "server", e.Name, "error", err)
		}
		return false
	}
	b.watch(e, now.Format(time.RFC3339), console.BackupMethodRefresh)
	setMark(next)
	slog.Info("snapshot schedule: "+why, "server", e.Name, "id", e.ID, "statement", next)
	return true
}
