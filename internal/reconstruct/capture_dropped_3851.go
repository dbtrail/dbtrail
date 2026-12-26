package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/status"
)

// A MySQL or MariaDB capture drops a row change whose number of columns is
// not the schema snapshot's ("column count mismatch"), and records the drop
// in its ledger (stream_state.capture_skips). It happens when capture reads
// a statement late: the snapshot it takes then shows every table as the
// source has it NOW, and a row written before a later ALTER TABLE has
// another shape (#3851).
//
// An update folds the changes the index holds over the previous file. With
// such a change missing it published the table without it, as up to date:
// where a later statement undid the first (ADD COLUMN c, then DROP COLUMN c)
// nothing else refused, and the copy kept the row as it was before the
// change. So an update of a table with such a drop after the previous file's
// position refuses the table, as for a change of its columns
// (ErrSchemaChanged): only a read of the table from the source has the
// change.
//
// Only this reason. The others the ledger holds are standing conditions of a
// table or of the source (a table capture leaves out, a value it cannot
// decode, statement-format writes), which a read of the table does not end,
// and refusing over them would read the table again at every update.

// captureDroppedSince says why capture's ledger rules out updating
// schema.table from the changes after anchor, "" when it does not.
//
//   - skips is the ledger as stored. NULL or empty: no drop. One that does
//     not parse is not a reason: it names no table, and refusing every table
//     over it would end only when someone clears it.
//   - anchor is the binlog position the previous file reaches (its footer's),
//     nil when it recorded none; since is its time.
//
// The table's drops are placed by its own newest one (TableLast) when the
// ledger names the table, and by the newest drop the ledger does not name
// (UnnamedLast) when its list of tables is absent or cut short. A ledger
// written before those existed is read by the reason's newest drop of any
// table: it refuses more, never less.
//
// A drop is after the previous file when its position is past anchor, in the
// same sequence of binlog files. Where the two cannot be compared (no
// position on either side, another sequence) the daemon's clock decides,
// with PGSkipClockMargin: the drop is dated when capture READ the event,
// which is at or after when it was written, so this too refuses more, never
// less.
//
// Capture saves the ledger before it writes the rows that follow a drop
// (streamrun.saveSkipsAhead), so an update that folds a row past a drop
// reads a ledger that has it. A drop with nothing indexed after it yet is
// past this update's end, and the next update's window still starts before
// it. Pure.
func captureDroppedSince(skips sql.NullString, anchor *query.BinlogPos, since time.Time, schema, table string) string {
	if !skips.Valid || strings.TrimSpace(skips.String) == "" {
		return ""
	}
	ledger, ok := (&status.StreamStateInfo{CaptureSkips: skips}).ParseCaptureSkips()
	if !ok {
		return ""
	}
	sk, ok := ledger[status.CaptureSkipReasonColumnCountMismatch]
	if !ok || sk.Count == 0 {
		return ""
	}
	name := schema + "." + table
	named := false
	for _, t := range sk.Tables {
		if strings.EqualFold(t, name) {
			named, name = true, t
		}
	}
	last := status.CaptureSkipWhere{At: sk.LastAt, File: sk.LastFile, Pos: sk.LastPos}
	switch {
	case named:
		if w, ok := sk.TableLast[name]; ok {
			last = w
		}
	case len(sk.Tables) == 0 || sk.TablesTruncated:
		if sk.UnnamedLast != nil {
			last = *sk.UnnamedLast
		}
	default:
		return ""
	}
	switch {
	case anchor != nil && last.File != "" && last.Pos > 0 && sameBinlogSequence(last.File, anchor.File):
		if (query.BinlogPos{File: last.File, Pos: last.Pos}).AtOrBefore(*anchor) {
			return ""
		}
	case !last.At.IsZero() && !since.IsZero():
		if last.At.Before(since.Add(-PGSkipClockMargin)) {
			return ""
		}
	}
	where := last.At.UTC().Format(time.RFC3339)
	if last.File != "" {
		where = fmt.Sprintf("%s:%d", last.File, last.Pos)
	}
	whose := "of this table"
	if !named {
		whose = "that may be of this table (its record does not name every table)"
	}
	return fmt.Sprintf("capture dropped row changes %s after the previous copy (the newest at %s): their number of columns was not the schema snapshot's, "+
		"which happens when capture reads a change of a table's columns late. Those row changes are not in the index", whose, where)
}

// checkCaptureDropped refuses an update of schema.table whose window holds a
// row change capture dropped (captureDroppedSince), reading the ledger from
// db. A PostgreSQL index is not asked: its tables have their own check
// (PGNotCovered). No stream_state row (no capture ever ran) and an index
// without the ledger column are no drop; any other error fails the table.
func checkCaptureDropped(ctx context.Context, db *sql.DB, schema, table string, anchor *query.BinlogPos, since time.Time) error {
	var flavor string
	var raw sql.NullString
	err := db.QueryRowContext(ctx, `SELECT flavor, capture_skips FROM stream_state WHERE id = 1`).Scan(&flavor, &raw)
	var me *mysqldriver.MySQLError
	switch {
	case errors.Is(err, sql.ErrNoRows), errors.As(err, &me) && me.Number == 1054:
		return nil
	case err != nil:
		return fmt.Errorf("%s.%s: read the capture's record of dropped changes: %w", schema, table, err)
	}
	if flavor == "postgres" {
		return nil
	}
	if _, ok := (&status.StreamStateInfo{CaptureSkips: raw}).ParseCaptureSkips(); !ok && raw.Valid && strings.TrimSpace(raw.String) != "" {
		slog.Warn("reconstruct: capture's record of dropped changes is not readable, so this update cannot tell whether a change of the table was dropped",
			"schema", schema, "table", table)
	}
	why := captureDroppedSince(raw, anchor, since, schema, table)
	if why == "" {
		return nil
	}
	return fmt.Errorf("%w: %s.%s: %s, so the copy cannot be updated from the index and the table needs a read from the source", ErrSchemaChanged, schema, table, why)
}
