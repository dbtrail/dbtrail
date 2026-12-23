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
)

// An update as soon as capture records a new table shape (#3533).
//
// While a PostgreSQL table's copy has other columns than the source's, the
// PostgreSQL port sends every statement on that table to the source
// (copy_shape_differs), heavy reports included. The copy catches up at the
// next scheduled update, which can be most of an interval away. A change of a
// table's columns reaches the index as a new shape the stream recorded
// (schema_snapshots, pg_type_oid set), so the schedule loop looks once a
// minute for one it has not seen and, when capture has indexed past it,
// starts an update right away instead of waiting for the slot. The update
// fills the added columns in from the copy (#3533, pg_added_columns_3533.go)
// or refuses the table as before.
//
// Only an update, never a full read: this is not a slot, so nothing the
// slot's choice of method weighs applies. Only when the server is idle: a
// busy server keeps the shape unseen and is asked again next minute. The
// first look at a server records what is there and starts nothing, so a
// restart of the daemon does not start an update. A shape the stream
// writes again for a table it already had (the first change of each table
// after capture restarts) also starts one: one update more, of the deltas
// alone.

// pgShapeMark is what one look at a PostgreSQL index finds: the newest
// recorded shape, how far into the stream it was seen, and how far capture
// has indexed.
type pgShapeMark struct {
	snapshotID int64
	seenLSN    uint64
	indexed    uint64
}

var (
	pgShapeSeenMu sync.Mutex
	// pgShapeSeen is the newest shape each server's last look found, by
	// server ID.
	pgShapeSeen = map[string]int64{}
)

// pgShapeMarkFn reads a server's mark; a variable so tests can stand in for
// the index.
var pgShapeMarkFn = readPGShapeMark

// readPGShapeMark reads the mark of the index at dsn. ok is false for an
// index with no PostgreSQL shape or no PostgreSQL capture position.
func readPGShapeMark(ctx context.Context, dsn string) (m pgShapeMark, ok bool, err error) {
	db, err := config.Connect(dsn)
	if err != nil {
		return m, false, err
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var id, seen sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT MAX(snapshot_id), MAX(pg_seen_lsn) FROM schema_snapshots WHERE pg_type_oid IS NOT NULL`).Scan(&id, &seen); err != nil {
		return m, false, err
	}
	// The PostgreSQL checkpoint, as the fold's cut reads it (pgcut.go).
	var pos sql.NullInt64
	err = db.QueryRowContext(ctx, `SELECT binlog_position FROM stream_state WHERE id = 1 AND flavor = 'postgres'`).Scan(&pos)
	if errors.Is(err, sql.ErrNoRows) {
		return m, false, nil
	}
	if err != nil {
		return m, false, err
	}
	if !id.Valid || !seen.Valid || !pos.Valid {
		return m, false, nil
	}
	return pgShapeMark{snapshotID: id.Int64, seenLSN: uint64(seen.Int64), indexed: uint64(pos.Int64)}, true, nil
}

// pgShapeEarly starts an update of e now when capture recorded a table
// shape since the last look and has indexed past it; reports whether it
// started one. Asked by tick for a scheduled PostgreSQL server whose slot
// did not come this minute.
func (b *backupScheduler) pgShapeEarly(ctx context.Context, e console.ServerEntry, p console.ParsedBackupSchedule, now time.Time) bool {
	if e.Flavor != console.FlavorPostgres || p.Every <= 0 {
		return false
	}
	m, ok, err := pgShapeMarkFn(ctx, e.DSN)
	if err != nil || !ok {
		if err != nil {
			slog.Debug("snapshot schedule: could not look for a new table shape", "server", e.Name, "error", err)
		}
		return false
	}
	pgShapeSeenMu.Lock()
	prev, looked := pgShapeSeen[e.ID]
	if !looked {
		pgShapeSeen[e.ID] = m.snapshotID
	}
	pgShapeSeenMu.Unlock()
	if !pgShapeDue(prev, looked, m) {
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
	why := "capture recorded a change of a table's columns; the copy is updated now instead of at the next slot"
	if err := b.startEarlyRebuild(e, p, now.Format(time.RFC3339), why); err != nil {
		if !errors.Is(err, console.ErrBaselineRunning) {
			slog.Warn("snapshot schedule: could not start the update for a change of a table's columns", "server", e.Name, "error", err)
		}
		return false
	}
	b.watch(e, now.Format(time.RFC3339), console.BackupMethodRefresh)
	pgShapeSeenMu.Lock()
	pgShapeSeen[e.ID] = m.snapshotID
	pgShapeSeenMu.Unlock()
	slog.Info("snapshot schedule: "+why, "server", e.Name, "id", e.ID, "shape", m.snapshotID)
	return true
}

// pgShapeDue says whether a look that found m calls for an update now: the
// server was looked at before (looked, prev the newest shape then), a newer
// shape is recorded, and capture has indexed past where it was seen. The
// update's cut must reach the change that came with the shape, or it cannot
// place the column's ADD and refuses the table.
func pgShapeDue(prev int64, looked bool, m pgShapeMark) bool {
	return looked && m.snapshotID > prev && m.indexed > m.seenLSN
}
