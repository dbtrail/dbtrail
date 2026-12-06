package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
	mysqldriver "github.com/go-sql-driver/mysql"
)

// A window read by id (#3497).
//
// A refresh reads the changes after a snapshot up to its cut. By binlog
// position that holds while capture reads ONE server's binary log. Behind a
// cluster address (Percona XtraDB Cluster or Galera behind a proxy) capture's
// connection can move to another node and back, by itself, and each node
// numbers its own binlog files: positions of two nodes do not compare. The
// cut, taken on one node, then drops every change capture read from the
// other, the next refresh starts past it, and both say they ended well.
//
// event_id does not have that problem. One capture writes the index, one
// batch at a time, in the order it reads the changes (the premise
// ResolveSnapshotCut, the event and DDL marks already rest on, checked for
// #3497 against an earlier run's batch that lands after a restart: its rows
// get lower ids than the replay, and are copies of what the replay indexes
// again). So on an index a stream alone wrote, a refresh that has its
// anchor's cut by id reads the ids after it up to its own cut, and decides
// which change of a row is the last one by id as well (foldOptions.byID).
//
// Where the anchor's id comes from:
//
//   - A file a refresh wrote with this rule carries its cut by id
//     (baseline.MetaKeyCutEventID).
//   - A full read carries the event mark it read BEFORE mydumper started
//     (dumpEventMarkFunc). Every event indexed after the mark is either in the
//     dump or after it, so the ids after the mark hold every change the dump
//     lacks, plus some it already holds. Those are laid over the dump again,
//     and that is harmless only once the window also holds every change up to
//     the read: then each row ends with its last change in the window, which
//     is the dump's own row or a newer one. While capture is still behind the
//     read, the window ends before it and would lay OLDER rows over the dump
//     (a row goes back to an earlier value, a deleted row comes back). So the
//     first update after a full read reads by id only once an event indexed in
//     its window shows capture has passed the read (fullReadPassed); until
//     then the table is carried forward as the read left it, footer included,
//     and the next update asks again (idWindow.postpone).
//     A schema change in the overlap is not harmless even then, a TRUNCATE
//     above all (the rows before it would come back), so a full read with a
//     schema change recorded after its DDL mark and near its time reads by
//     position, as before (ddlNearFullRead).
//   - Anything else (a file from an older build, a full read with no mark, a
//     file with no event mark at all) reads by position, as before. The file
//     this run writes carries the key, so the next refresh reads by id.

// fullReadMargin is how long after a full read started an event can still be
// inside the read: mydumper can wait for its locks, and the source's clock,
// which stamps the events, is not the clock that stamped the read. An event
// stamped later than that shows capture has passed the read
// (fullReadPassed); a schema change stamped no later than that may be inside
// it (ddlNearFullRead).
const fullReadMargin = 10 * time.Minute

// cutEventIDToStamp is the cut by id this run stamps on what it writes: only
// on an index a stream alone wrote and only beside a cut.
// stampsCutEventID is false only in tests that write snapshots the way a build
// before #3497 did, to keep the rule by position under test for them.
var stampsCutEventID = true

func cutEventIDToStamp(cfg *FullTableConfig) uint64 {
	if !stampsCutEventID || cfg == nil || !cfg.idOrder || cfg.cut == nil {
		return 0
	}
	return cfg.cutEventID
}

// idWindow is how a table's window is read by id: the id after which its
// changes are read, and repeats, when not "", why the window can hold
// changes the snapshot already holds (laid over it again, harmlessly once
// the window reaches past them, but counted by the refresh's arithmetic,
// which is then not checked).
//
// postpone is set, with ok false, for the first update after a full read
// while capture has not shown it passed the read: the table is carried
// forward as the read left it (postponeAfterFullRead), so nothing older than
// the read is laid over it and the next update starts from the read again.
type idWindow struct {
	after    uint64
	repeats  string
	postpone bool
}

// Why a window read by id can repeat changes (idWindow.repeats).
const (
	repeatsFullRead = "the window starts at the full read's event mark, a little before the read itself, so changes the read already holds are applied again"
	repeatsReplay   = "capture restarted after the snapshot was cut and indexed some of its changes again, so they are applied again"
)

// idWindowFloor returns how a table's changes are read by id, and ok when its
// window may be read that way. anchor is the footer the fetch resumes from;
// fromFullRead says it is the full read itself (no table delta after it),
// whose start was readAt.
//
// A table read again on its own (#2640) is asked the same: checkOverrideReached
// compares binlog positions, which on a cluster can belong to two nodes whose
// files are numbered apart, so it does not show capture passed the read (#3577).
//
// With ok false the window is read by position, as before, unless
// w.postpone is set: see idWindow.
func idWindowFloor(ctx context.Context, db *sql.DB, cfg *FullTableConfig, anchor baseline.DumpMetadata, fromFullRead bool, readAt time.Time) (w idWindow, ok bool, err error) {
	if !cfg.idOrder || anchor.BinlogFile == "" || anchor.BinlogPos <= 0 {
		return idWindow{}, false, nil
	}
	// Without an event mark nothing tells an index dropped and created again
	// that has grown past the anchor's id from the one the id was taken on
	// (eventIDFloorHolds says the same of the event-id floor), and a window
	// by id would then skip every new change below it. By position, as before.
	mark := ParseEventMark(anchor.EventMark)
	if mark == nil {
		return idWindow{}, false, nil
	}
	switch {
	// A cut by id, from a file a refresh wrote: the table file, or the newest
	// pair of a chain over any base (fetchFloor copies the pair's key, and
	// leaves Producer the base's, which for a chain over a full read is a dump).
	// A full read never writes this key.
	case anchor.CutEventID > 0:
		w.after = anchor.CutEventID
	case fromFullRead && anchor.Producer == baseline.ProducerDump:
		w.after, w.repeats = mark.ID, repeatsFullRead
	default:
		return idWindow{}, false, nil
	}
	still, gone, err := idsStillName(ctx, db, mark, w.after)
	if err != nil || !still {
		return idWindow{}, false, err
	}
	if w.repeats == repeatsFullRead {
		passed, err := fullReadPassed(ctx, db, mark.ID, cfg.cutEventID, AnchorOf(anchor), readAt)
		if err != nil {
			return idWindow{}, false, err
		}
		if !passed {
			return idWindow{postpone: true}, false, nil
		}
		near, err := ddlNearFullRead(ctx, db, ParseDDLMark(anchor.DDLMark), readAt)
		if err != nil || near {
			return idWindow{}, false, err
		}
	}
	if gone && w.repeats == "" {
		// The newest event the cut folded was deleted while the index went on:
		// a restarted capture's cleanup, which indexes it again above the cut.
		w.repeats = repeatsReplay
	}
	return w, true, nil
}

// fullReadPassed reports whether this run's window, the ids after the full
// read's event mark up to the run's cut by id, reaches past the read itself
// (at, the read's binlog place, and readAt, when it started). One capture
// indexes the changes in the order it reads them, so every change before an
// event past the read, the read's own among them, is indexed below it. Not
// past (capture behind the read, or a source that wrote nothing since): the
// window may end before the read.
//
// Two ways to tell, either is enough:
//
//   - The newest event of the window is at or after the read's place in the
//     same binary log numbering, and was stamped no earlier than the read
//     started. On one server that is exact, and an update right after a full
//     read is not held. The time is the belt for a cluster, where capture and
//     the read can be on two nodes whose files happen to share a name: a
//     capture still behind the read holds no event stamped after it started,
//     unless mydumper waited for its locks or the source's clock runs ahead.
//   - An event of the window was stamped later than the read started plus
//     fullReadMargin. Binlog positions play no part, so this holds across
//     nodes that number their files apart (#3497), as long as the source's
//     clock (which stamps the events) and the clock that stamped the read
//     differ by less than the margin, and mydumper did not wait longer than it.
func fullReadPassed(ctx context.Context, db *sql.DB, markID, cutID uint64, at *query.BinlogPos, readAt time.Time) (bool, error) {
	if cutID <= markID {
		return false, nil
	}
	if at != nil && !at.IsLSN() {
		var newest query.BinlogPos
		var ts time.Time
		err := db.QueryRowContext(ctx, `SELECT binlog_file, end_pos, event_timestamp FROM binlog_events
			WHERE event_id > ? AND event_id <= ? AND binlog_file IS NOT NULL AND end_pos IS NOT NULL
			ORDER BY event_id DESC LIMIT 1`, markID, cutID).Scan(&newest.File, &newest.Pos, &ts)
		switch {
		case err == nil:
			if sameBinlogSequence(newest.File, at.File) && at.AtOrBefore(newest) && !ts.Before(readAt.UTC().Truncate(time.Second)) {
				return true, nil
			}
		case !errors.Is(err, sql.ErrNoRows):
			return false, fmt.Errorf("read the newest event after the full read's event mark: %w", err)
		}
	}
	after := readAt.UTC().Add(fullReadMargin)
	// The TO_SECONDS bound names the partitions the time can be in, as
	// firstEventPastSQL does: the walk by id then stays inside them.
	q := fmt.Sprintf(`SELECT 1 FROM binlog_events
		WHERE TO_SECONDS(event_timestamp) >= %d AND event_timestamp > ?
		  AND event_id > ? AND event_id <= ?
		ORDER BY event_id ASC LIMIT 1`, toSeconds(after.Truncate(time.Hour)))
	var one int
	err := db.QueryRowContext(ctx, q, after, markID, cutID).Scan(&one)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	}
	return false, fmt.Errorf("look for an event that shows capture passed the full read: %w", err)
}

// idsStillName reports whether the ids the anchor recorded still name the
// events they named, by the rule the event-id floor uses (eventIDFloorHolds,
// #3527): an index dropped and created again restarts the ids, and a window
// by id from the old index's id would skip every change below it. gone says
// the mark's row was deleted while older rows stayed and the ids still hold:
// a restarted capture's cleanup, which indexes it again higher up.
func idsStillName(ctx context.Context, db *sql.DB, mark *EventMark, after uint64) (still, gone bool, err error) {
	still, _, err = eventIDFloorHolds(ctx, db, after, mark)
	if err != nil || !still {
		return false, false, err
	}
	var one int
	switch err := db.QueryRowContext(ctx, `SELECT 1 FROM binlog_events WHERE event_id = ?`, mark.ID).Scan(&one); {
	case err == nil:
		return true, false, nil
	case !errors.Is(err, sql.ErrNoRows):
		return false, false, fmt.Errorf("read the event the snapshot's event mark names: %w", err)
	}
	// Gone with older rows still there: a restarted capture's cleanup
	// (it deletes from its saved position on). Gone with every older
	// row: rotation dropped its hour, which repeats nothing.
	switch err := db.QueryRowContext(ctx, `SELECT 1 FROM binlog_events WHERE event_id < ? LIMIT 1`, mark.ID).Scan(&one); {
	case err == nil:
		return true, true, nil
	case !errors.Is(err, sql.ErrNoRows):
		return false, false, fmt.Errorf("read the events before the snapshot's event mark: %w", err)
	}
	return true, false, nil
}

// ddlNearFullRead reports whether a schema change was recorded after the full
// read's DDL mark (nil: any) with a time before the read started plus the
// margin: such a change may sit between the read's event mark and the read
// itself, where a window from the mark would lay older rows over it.
//
// The change's time is the source's clock and readAt is not. A source clock
// that runs ahead by more than the margin moves such a change out of reach
// here, but not out of CheckDestructiveDDL's window, which places it by the
// same time after the snapshot and refuses the update: a full read is asked
// for, no rows come back.
func ddlNearFullRead(ctx context.Context, db *sql.DB, mark *DDLMark, readAt time.Time) (bool, error) {
	var after uint64
	if mark != nil {
		after = mark.ID
	}
	var one int
	err := db.QueryRowContext(ctx, `SELECT 1 FROM schema_changes WHERE id > ? AND detected_at <= ? LIMIT 1`,
		after, readAt.UTC().Add(fullReadMargin)).Scan(&one)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	}
	var me *mysqldriver.MySQLError
	if errors.As(err, &me) && me.Number == 1146 {
		return false, nil
	}
	return false, fmt.Errorf("read the schema changes near the full read: %w", err)
}

// resumesFromFullRead reports whether the fetch resumes from the full read
// itself: the base is a dump and the anchor is the dump's own place, whether
// it was read off the base or off the first pair of a chain over it, which
// carries the base's footer (a chain's start marker). Seen on a real cluster
// (#3497): telling it by "no pair yet" missed that marker, and the first
// update after the full read read by position.
func resumesFromFullRead(base, anchor baseline.DumpMetadata) bool {
	return base.Producer == baseline.ProducerDump && anchor.CutEventID == 0 &&
		anchor.BinlogFile == base.BinlogFile && anchor.BinlogPos == base.BinlogPos && anchor.EventMark == base.EventMark
}

// postponeAfterFullRead publishes a table whose first update after a full read
// found capture still behind the read (idWindow.postpone): the read's file is
// carried forward as it is, footer included, so the new snapshot holds the
// table exactly as the read left it and the next update resumes from the read
// again. Nothing is folded. Folding by position instead would publish the
// right rows today, but stamp the run's cut, which is before the read, and the
// update after it would lay the changes between that cut and the read over the
// read's rows.
//
// A chain beside the read is left behind. Its newest pair still names the
// read's own place (resumesFromFullRead), which a pair is stamped with only
// when its update had no cut (an index that held no change) or, written by an
// older build, a cut at the read itself: either way its window was empty, so
// the chain holds no change. The views read a table with no chain as its file
// alone (#1918), as they read the read.
//
// The wait can last long on a cluster (#3577): when the read and capture are
// on nodes that number their files apart, only an event stamped later than the
// read plus fullReadMargin ends it. So it is said at Warn (once per read and
// hour, waitWarnDue) and in the update's outcome (rep.NotCovered), never as a
// table with no changes.
//
// done is false when the file cannot be carried (a snapshot read from S3):
// the caller reads that window by position, as before #3497.
func postponeAfterFullRead(ctx context.Context, cfg FullTableConfig, schema, table, basePath string, readAt time.Time, rep *TableReport) (done bool, err error) {
	if !carriesAsRead(basePath) {
		slog.Warn("capture has not passed the full read yet, and a snapshot read from S3 is not carried forward as it is; "+
			"this update reads the changes after the read by binlog position",
			"schema", schema, "table", table)
		return false, nil
	}
	linked, err := carryForward(ctx, basePath, cfg.snapshotDir, schema, table)
	if err != nil {
		return false, fmt.Errorf("carry %s.%s forward as the full read left it: %w", schema, table, err)
	}
	rep.CarriedForward = true
	rep.CarriedByLink = linked
	rep.Files = []string{filepath.Join(schema, table+".parquet")}
	why := fmt.Sprintf("waiting for capture to pass the read of %s.%s from %s; the table is published as that read left it, and the changes after it are applied at a later update",
		schema, table, readAt.UTC().Format(time.RFC3339))
	rep.NotCovered = why
	level := slog.LevelInfo
	if waitWarnDue(schema+"."+table, readAt, time.Now()) {
		level = slog.LevelWarn
	}
	slog.Log(ctx, level, why, "schema", schema, "table", table, "linked", linked)
	return true, nil
}

// waitWarnEvery is how often the same wait (one table, one read) is said
// again at Warn: an update runs every few minutes, and a Warn per update
// would bury every other line while saying nothing new.
const waitWarnEvery = time.Hour

// waitWarnMu guards waitWarned, the last Warn per table ("schema.table") and
// the read it was about. Tables fold in parallel goroutines; this lock is
// taken alone, never inside another, and held only for the map access.
var (
	waitWarnMu sync.Mutex
	waitWarned = map[string]waitWarn{}
)

type waitWarn struct{ readAt, at time.Time }

// waitWarnDue reports whether the wait for capture to pass key's read from
// readAt is said at Warn now: the first time, for another read, or once
// waitWarnEvery has gone by since the last Warn. Otherwise it is said at Info.
func waitWarnDue(key string, readAt, now time.Time) bool {
	waitWarnMu.Lock()
	defer waitWarnMu.Unlock()
	last, seen := waitWarned[key]
	if seen && last.readAt.Equal(readAt) && now.Sub(last.at) < waitWarnEvery {
		return false
	}
	waitWarned[key] = waitWarn{readAt: readAt, at: now}
	return true
}

// carriesAsRead says a table file can be carried forward as it is
// (postponeAfterFullRead): not one read from S3, which would be downloaded.
func carriesAsRead(basePath string) bool {
	return !strings.HasPrefix(basePath, "s3://")
}
