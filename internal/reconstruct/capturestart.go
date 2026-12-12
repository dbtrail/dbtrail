package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/query"
)

// CaptureHistory is the index's partition history as the baseline gap check
// reads it (ReadCaptureHistory): what it records of where capture started
// (#2606), and whether that could be read.
type CaptureHistory struct {
	History indexer.PartitionHistory
	Err     error
}

// ReadCaptureHistory reads the index's partition history for the baseline
// gap check. An index database name that is not known (a DSN that did not
// parse) is a read that failed, not an index with no history: the check then
// says why it could not use it.
func ReadCaptureHistory(ctx context.Context, db *sql.DB, dbName string) CaptureHistory {
	if dbName == "" {
		return CaptureHistory{Err: errors.New("the index database name is not known")}
	}
	h, err := indexer.ReadPartitionHistory(ctx, db, dbName)
	return CaptureHistory{History: h, Err: err}
}

// SameBinlogBase reports whether two binary log names share a base name
// ("binlog" in "binlog.000008"), the only case in which they can be ordered.
// A name without a number, or an empty one, shares none.
func SameBinlogBase(a, b string) bool {
	base := func(name string) (string, bool) {
		i := strings.LastIndexByte(name, '.')
		if i <= 0 || i == len(name)-1 {
			return "", false
		}
		return name[:i], true
	}
	ab, ok1 := base(a)
	bb, ok2 := base(b)
	return ok1 && ok2 && ab == bb
}

// BinlogBefore reports whether a is strictly before b in binlog order: the
// file compared by length then lexically (binlog.000099 < binlog.000100), then
// the position. The same rule the index's positional predicates use.
func BinlogBefore(aFile string, aPos uint64, bFile string, bPos uint64) bool {
	if len(aFile) != len(bFile) {
		return len(aFile) < len(bFile)
	}
	if aFile != bFile {
		return aFile < bFile
	}
	return aPos < bPos
}

// BinlogCoverageReason is the rest of the baseline gap check for a MySQL or
// MariaDB source, once neither this table's first event nor the index's
// oldest event proves coverage (DecideBaselineGap said GapVerdictUnproven):
// "" when where capture STARTED does (#3613), otherwise why nothing does.
//
// The capture start (partition_history.capture_from_*, written by a capture
// with no checkpoint before its first one) is the proof a fresh install has:
// capture is started, the snapshot is taken, and the first change indexed
// after it is necessarily past the snapshot's position, as is the oldest
// event. It proves where capture began, not that it never stopped; losses
// after that are on record in stream_state and checked separately
// (CheckCaptureGap / CaptureGapStatus).
//
// It is trusted only while the index's history is known, as the console's
// LossBound does: restore-index keeps the start an earlier capture recorded,
// but the archives it rebuilt from may lack hours. The start and the anchor
// are compared as coordinates of one server (the snapshot records no server
// identity) and only under one base name: binlog.000001 and mysql-bin.000003
// have no order between them. Equal counts as covered.
//
// start/startOK are the index's oldest event (query.CoverageStart), used to
// say what it shows when the capture start cannot be used.
func BinlogCoverageReason(anchorFile string, anchorPos uint64, start query.IndexStart, startOK bool, hist CaptureHistory) string {
	at := fmt.Sprintf("%s:%d", anchorFile, anchorPos)
	h := hist.History
	if hist.Err == nil && h.Known && h.CaptureFromFile != "" {
		from := fmt.Sprintf("%s:%d", h.CaptureFromFile, h.CaptureFromPos)
		switch {
		case !SameBinlogBase(h.CaptureFromFile, anchorFile):
			return fmt.Sprintf("capture started at %s and the snapshot's position is %s, binary logs under two names that cannot be ordered", from, at)
		case !BinlogBefore(anchorFile, anchorPos, h.CaptureFromFile, h.CaptureFromPos):
			return ""
		default:
			return fmt.Sprintf("capture started at %s, after the snapshot's position %s, so changes made between the two may be in neither", from, at)
		}
	}
	var why string
	switch {
	case hist.Err != nil:
		why = fmt.Sprintf("where capture started could not be read (%v)", hist.Err)
	case h.CreatedAt.IsZero():
		why = "the index does not record where capture started (it was created by an older version)"
	case !h.Known:
		why = "the index's history is not known (it was restored from archives, or its event table was created again), so where capture started does not show what it holds"
	default:
		why = "the index does not record where capture started (it was built from binary log files, or capture could not read the source's position when it started)"
	}
	switch {
	case !startOK:
		return why + ", and its oldest event could not be read"
	case start.BinlogFile == "":
		return why + ", and its oldest event has no binary log position"
	default:
		return fmt.Sprintf("%s, and its oldest event, %s:%d, is after the snapshot's position %s (older events may have been rotated away)",
			why, start.BinlogFile, start.StartPos, at)
	}
}

// DecideBaselineGapWithHistory is DecideBaselineGapForTable with where
// capture started (#3613), and the reason when coverage stays unproven.
//
// For a MySQL or MariaDB source (any flavor but PostgreSQL), a verdict of
// GapVerdictUnproven is checked against the capture start
// (BinlogCoverageReason): a start at or before the snapshot's position makes
// it GapVerdictNone, and otherwise the reason says why nothing proves
// coverage. A PostgreSQL source, or an unknown flavor with an LSN in the
// snapshot (the lineage guard), already has its own capture start in start
// (query.CoverageStart) and is not compared with a binary log coordinate:
// its verdict is DecideBaselineGapForTable's, with no reason.
func DecideBaselineGapWithHistory(flavor string, bmeta baseline.DumpMetadata, first query.ResultRow, start query.IndexStart, startOK bool,
	entry query.CaptureEntry, hist CaptureHistory) (GapVerdict, string) {

	v := DecideBaselineGapForTable(flavor, bmeta, first, start, startOK, entry)
	if v != GapVerdictUnproven || flavor == "postgres" || (flavor == "" && bmeta.LSN != 0) {
		return v, ""
	}
	why := BinlogCoverageReason(bmeta.BinlogFile, uint64(max(bmeta.BinlogPos, 0)), start, startOK, hist)
	if why == "" {
		return GapVerdictNone, ""
	}
	return GapVerdictUnproven, why
}
