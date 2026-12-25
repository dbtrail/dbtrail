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

// An update as soon as capture passes an added column, on MySQL (#3750), or
// a dropped or a renamed one (#3749).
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
// away. So does one that only drops columns (ddltext.DroppedColumns, #3749):
// until the update the copy still answers with the column, and the same
// update takes it out. And one that only renames columns
// (ddltext.RenamedColumns, #3749): until the update the copy answers under
// the old name. What follows names the ADD and its fill (#3520); the update
// past a DROP or a RENAME COLUMN places the statement and checks capture the
// same way (placeWindowAlters, captureForFill).
//
// Only those statements. Any other change of a table's columns still
// refuses the table and has it read again from the source, and starting that
// read early is the opposite of what this is for. Such statements, and ones
// that cannot be placed by binlog position, are passed over: the slot
// handles them as before. Capture must have saved its position at or past
// the statement, and the update's cut must reach it: the fill places the
// ADD by its position (schema_changes.binlog_pos, the statement's end) and
// refuses an ADD past the cut, and it refuses a cut capture has not saved
// its position up to (captureForFill). The cut is the end of the newest
// indexed event (ResolveSnapshotCut), carried forward to the statement's end
// when one of these statements lies past it and capture has saved its
// position at or past the statement (#3749, the engine's
// resolveCutPastAlter). So a statement is passed when
// newest indexed event <= capture's saved position and
// statement <= capture's saved position, whether or not a row change came
// after it.
//
// The rule does not try to foresee every refusal of the fill (another DDL of
// the table earlier in the window, a text cut short, an anchor in another
// binlog numbering). It does not need to: the update is started as an early
// one (scheduledStart.early), and when an early update fails nothing reads
// the source in its place. A refusal costs that local work, and the table
// waits for its slot.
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
// statement's id, the rows after the server's mark, the end of the newest
// indexed event, and capture's saved position.
type mysqlShapeLook struct {
	maxID    int64
	rows     []mysqlDDLRow
	newest   query.BinlogPos
	captured query.BinlogPos
}

// mysqlShapeRowsLimit bounds one look's read; the rest are read next minute.
const mysqlShapeRowsLimit = 500

var (
	mysqlShapeSeenMu sync.Mutex
	// mysqlShapeSeen is each server's mark, by server ID: every statement
	// at or before it was either acted on or passed over.
	mysqlShapeSeen = map[string]int64{}
	// mysqlShapeWarned: per server, the error its failing look was last
	// said at Warn with; cleared by a look that reads.
	mysqlShapeWarned = map[string]string{}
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
	// The newest event's end, as ResolveSnapshotCut reads it; none is a cut
	// no statement is at or before.
	var nf sql.NullString
	var np sql.NullInt64
	err = db.QueryRowContext(ctx, `SELECT binlog_file, end_pos FROM binlog_events
		WHERE binlog_file IS NOT NULL AND end_pos IS NOT NULL ORDER BY event_id DESC LIMIT 1`).Scan(&nf, &np)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return l, false, err
	}
	if nf.Valid && np.Valid && np.Int64 > 0 {
		l.newest = query.BinlogPos{File: nf.String, Pos: uint64(np.Int64)}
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
// A row is acted on when it is an ALTER TABLE that only adds columns, only
// drops them or only renames them, in the binlog sequence of capture's saved
// position, and
// passed: at or before capture's saved position, with the newest indexed
// event at or before that position too. Then it is due. A row not passed yet holds the mark just before it, so the next
// look sees it again, whatever comes after. Every other row is passed over.
func mysqlShapeDue(prev int64, rows []mysqlDDLRow, newest, captured query.BinlogPos) (due bool, next int64) {
	next = prev
	settled := newest.File != "" && reconstruct.SameBinlogSequence(newest.File, captured.File) && newest.AtOrBefore(captured)
	for _, r := range rows {
		if r.ddlType == string(event.DDLAlterTable) && r.pos.File != "" && r.pos.Pos > 0 &&
			reconstruct.SameBinlogSequence(r.pos.File, captured.File) {
			_, _, adds := ddltext.AddedColumnDefs(r.query, r.schema)
			_, _, drops := ddltext.DroppedColumns(r.query, r.schema)
			_, _, renames := ddltext.RenamedColumns(r.query, r.schema)
			if adds || drops || renames {
				// With newest at or before captured, a statement at or
				// before newest is at or before captured too.
				if !settled || !r.pos.AtOrBefore(captured) {
					return due, next
				}
				due = true
			}
		}
		next = r.id
	}
	return due, next
}

// mysqlShapeEarly starts an update of e now when capture passed an added, a
// dropped or a renamed column since the last look; reports whether it
// started one.
// Asked by tick for a scheduled server whose slot did not come this minute.
func (b *backupScheduler) mysqlShapeEarly(ctx context.Context, e console.ServerEntry, p console.ParsedBackupSchedule, now time.Time) bool {
	if (e.Flavor != console.FlavorMySQL && e.Flavor != "") || p.Every <= 0 {
		return false
	}
	mysqlShapeSeenMu.Lock()
	prev, looked := mysqlShapeSeen[e.ID]
	mysqlShapeSeenMu.Unlock()
	l, ok, err := mysqlShapeReadFn(ctx, e.DSN, prev, !looked)
	mysqlShapeSeenMu.Lock()
	// Said at Warn once per error text, so a look that starts failing in
	// another way is said again; not while the daemon is going down.
	first := err != nil && ctx.Err() == nil && mysqlShapeWarned[e.ID] != err.Error()
	if first {
		mysqlShapeWarned[e.ID] = err.Error()
	} else if err == nil {
		delete(mysqlShapeWarned, e.ID)
	}
	mysqlShapeSeenMu.Unlock()
	if err != nil {
		// Said once at Warn: a look that fails every minute would otherwise
		// never start an update, with nothing in the default log.
		level := slog.LevelDebug
		if first {
			level = slog.LevelWarn
		}
		slog.Log(ctx, level, "snapshot schedule: could not look for an added, a dropped or a renamed column; the copy catches up at the next slot", "server", e.Name, "error", err)
		return false
	}
	if !ok {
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
	due, next := mysqlShapeDue(prev, l.rows, l.newest, l.captured)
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
	why := "capture recorded an ALTER TABLE that adds, drops or renames columns; the copy is updated now instead of at the next slot"
	if err := b.startEarlyRebuild(e, p, now.Format(time.RFC3339), why); err != nil {
		if !errors.Is(err, console.ErrBaselineRunning) {
			slog.Warn("snapshot schedule: could not start the update for an added, a dropped or a renamed column", "server", e.Name, "error", err)
		}
		return false
	}
	b.watch(e, now.Format(time.RFC3339), console.BackupMethodRefresh)
	setMark(next)
	slog.Info("snapshot schedule: "+why, "server", e.Name, "id", e.ID, "statement", next)
	return true
}
