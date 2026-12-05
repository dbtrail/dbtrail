package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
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
//     lacks, plus a few it already holds. Laying a change the dump holds over
//     it again changes nothing: each row ends with the last change of the
//     window, a whole row image, exactly as the binary log left it. What would
//     not be harmless is a schema change in that overlap, a TRUNCATE above
//     all (the rows before it would come back). So a full read with any
//     schema change recorded after its DDL mark and near its time reads by
//     position, as before (ddlNearFullRead).
//   - Anything else (a file from an older build, a full read with no mark)
//     reads by position, as before. The file this run writes carries the key,
//     so the next refresh reads by id.

// ddlNearFullReadMargin is how long after a full read started a schema change
// still counts as possibly inside the read (mydumper can wait for its locks).
const ddlNearFullReadMargin = 10 * time.Minute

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
// changes the snapshot already holds (laid over it again, harmlessly, but
// counted by the refresh's arithmetic, which is then not checked).
type idWindow struct {
	after   uint64
	repeats string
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
func idWindowFloor(ctx context.Context, db *sql.DB, cfg *FullTableConfig, anchor baseline.DumpMetadata, fromFullRead bool, readAt time.Time) (w idWindow, ok bool, err error) {
	if !cfg.idOrder || anchor.BinlogFile == "" || anchor.BinlogPos <= 0 {
		return idWindow{}, false, nil
	}
	mark := ParseEventMark(anchor.EventMark)
	switch {
	// A cut by id, from a file a refresh wrote: the table file, or the newest
	// pair of a chain over any base (fetchFloor copies the pair's key, and
	// leaves Producer the base's, which for a chain over a full read is a dump).
	// A full read never writes this key.
	case anchor.CutEventID > 0:
		w.after = anchor.CutEventID
	case fromFullRead && anchor.Producer == baseline.ProducerDump && mark != nil:
		near, err := ddlNearFullRead(ctx, db, ParseDDLMark(anchor.DDLMark), readAt)
		if err != nil || near {
			return idWindow{}, false, err
		}
		w.after, w.repeats = mark.ID, repeatsFullRead
	default:
		return idWindow{}, false, nil
	}
	still, gone, err := idsStillName(ctx, db, mark, w.after)
	if err != nil || !still {
		return idWindow{}, false, err
	}
	if gone && w.repeats == "" {
		// The newest event the cut folded was deleted while the index went on:
		// a restarted capture's cleanup, which indexes it again above the cut.
		w.repeats = repeatsReplay
	}
	return w, true, nil
}

// idsStillName reports whether the ids the anchor recorded still name the
// events they named: the index was not dropped and created again, which
// restarts the ids. With a mark, its row is read back: the same event, yes;
// another event, no; gone (rotated, or deleted by a restarted capture's
// cleanup, which indexes it again higher up), yes while the index has reached
// its id. Without one, the index must have reached after. gone says the
// mark's row was deleted while older rows stayed: a restarted capture's
// cleanup.
func idsStillName(ctx context.Context, db *sql.DB, mark *EventMark, after uint64) (still, gone bool, err error) {
	reach := after
	if mark != nil {
		var file sql.NullString
		var end sql.NullInt64
		err := db.QueryRowContext(ctx, `SELECT binlog_file, end_pos FROM binlog_events WHERE event_id = ?`, mark.ID).Scan(&file, &end)
		switch {
		case err == nil:
			return file.String == mark.File && end.Valid && uint64(end.Int64) == mark.End, false, nil
		case !errors.Is(err, sql.ErrNoRows):
			return false, false, fmt.Errorf("read the event the snapshot's event mark names: %w", err)
		}
		reach = mark.ID
		// Gone with older rows still there: a restarted capture's cleanup
		// (it deletes from its saved position on). Gone with every older
		// row: rotation dropped its hour, which repeats nothing.
		var one int
		switch err := db.QueryRowContext(ctx, `SELECT 1 FROM binlog_events WHERE event_id < ? LIMIT 1`, mark.ID).Scan(&one); {
		case err == nil:
			gone = true
		case !errors.Is(err, sql.ErrNoRows):
			return false, false, fmt.Errorf("read the events before the snapshot's event mark: %w", err)
		}
	}
	var newest sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT MAX(event_id) FROM binlog_events`).Scan(&newest); err != nil {
		return false, false, fmt.Errorf("read the newest event id: %w", err)
	}
	return newest.Valid && uint64(newest.Int64) >= reach, gone, nil
}

// ddlNearFullRead reports whether a schema change was recorded after the full
// read's DDL mark (nil: any) with a time before the read started plus the
// margin: such a change may sit between the read's event mark and the read
// itself, where a window from the mark would lay older rows over it.
func ddlNearFullRead(ctx context.Context, db *sql.DB, mark *DDLMark, readAt time.Time) (bool, error) {
	var after uint64
	if mark != nil {
		after = mark.ID
	}
	var one int
	err := db.QueryRowContext(ctx, `SELECT 1 FROM schema_changes WHERE id > ? AND detected_at <= ? LIMIT 1`,
		after, readAt.UTC().Add(ddlNearFullReadMargin)).Scan(&one)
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
