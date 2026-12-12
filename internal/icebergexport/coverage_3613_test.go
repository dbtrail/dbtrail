package icebergexport

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/query"
)

// #3613: the first window after a load warned "coverage between the dump and
// the start of capture is unproven" on almost every healthy install. It looked
// only at the index's oldest event, which on a fresh install is the first
// change made after the dump: always past the anchor. Where capture STARTED
// is recorded (partition_history.capture_from_*, #2606), and that is what
// proves there is no gap.
func TestCoverageGap(t *testing.T) {
	anchor := cursor{File: "binlog.000003", Pos: 4432525, At: t0, FromBaseline: true}
	// A first event past the anchor, as on every healthy run.
	first := query.ResultRow{BinlogFile: "binlog.000003", StartPos: 4500000}
	created := t0.Add(-time.Hour)
	rec := func(file string, pos uint64) indexer.PartitionHistory {
		return indexer.PartitionHistory{Known: true, CreatedAt: created, CaptureFromFile: file, CaptureFromPos: pos}
	}
	noRecord := indexer.PartitionHistory{Known: true, CreatedAt: created}
	oldestAfter := query.IndexStart{BinlogFile: "binlog.000003", StartPos: 4500000}
	for _, tc := range []struct {
		name    string
		first   query.ResultRow
		start   query.IndexStart
		startOK bool
		hist    indexer.PartitionHistory
		histErr error
		anchor  *cursor // nil: the anchor above
		want    string  // "" = no warning; otherwise a fragment of the reason
	}{
		// Proven, no warning.
		{name: "capture started before the anchor (the #3613 install)", first: first, start: oldestAfter, startOK: true,
			hist: rec("binlog.000003", 4000000)},
		{name: "capture started exactly at the anchor", first: first, start: oldestAfter, startOK: true,
			hist: rec("binlog.000003", 4432525)},
		{name: "capture started in an earlier file", first: first, start: oldestAfter, startOK: true,
			hist: rec("binlog.000002", 9000000)},
		{name: "capture started before a rollover past 999999", first: query.ResultRow{BinlogFile: "binlog.1000000", StartPos: 200},
			start: query.IndexStart{BinlogFile: "binlog.1000000", StartPos: 200}, startOK: true,
			anchor: &cursor{File: "binlog.1000000", Pos: 100, At: t0, FromBaseline: true},
			hist:   rec("binlog.999999", 4)},
		{name: "GTID-mode start: its position was read and is before the anchor", first: first, start: oldestAfter, startOK: true,
			hist: rec("binlog.000003", 4432000)},
		{name: "the first event is at the anchor", first: query.ResultRow{BinlogFile: "binlog.000003", StartPos: 4432525},
			start: oldestAfter, startOK: true, hist: noRecord},
		{name: "no record, but the oldest event reaches back to the anchor", first: first,
			start: query.IndexStart{BinlogFile: "binlog.000003", StartPos: 100}, startOK: true, hist: noRecord},
		{name: "a later start after the anchor, while events from before it remain", first: first,
			start: query.IndexStart{BinlogFile: "binlog.000002", StartPos: 100}, startOK: true, hist: rec("binlog.000004", 4)},

		// Not proven: a warning that says why.
		{name: "capture started after the anchor", first: first, start: oldestAfter, startOK: true,
			hist: rec("binlog.000003", 4432526),
			want: "capture started at binlog.000003:4432526, after the snapshot's position binlog.000003:4432525"},
		{name: "capture started in a later file", first: first, start: oldestAfter, startOK: true,
			hist: rec("binlog.000004", 4),
			want: "capture started at binlog.000004:4, after the snapshot's position"},
		{name: "binary logs under two names", first: first, start: oldestAfter, startOK: true,
			// Lexically "binlog" < "mysql-bin": a plain comparison would call
			// this start before the anchor.
			hist: rec("binlog.000001", 4),
			want: "two names"},
		{name: "no record: built from files, or a GTID start whose position was not read", first: first, start: oldestAfter, startOK: true,
			hist: noRecord,
			want: "the index does not record where capture started"},
		{name: "a restored index: a start before the anchor does not vouch for it", first: first, start: oldestAfter, startOK: true,
			hist: indexer.PartitionHistory{Known: false, CreatedAt: created, CaptureFromFile: "binlog.000003", CaptureFromPos: 4000000},
			want: "the index's history is not known"},
		{name: "a restored index with no capture start", first: first, start: oldestAfter, startOK: true,
			hist: indexer.PartitionHistory{Known: false, CreatedAt: created},
			want: "the index's history is not known"},
		{name: "no history row: an index an older version created", first: first, start: oldestAfter, startOK: true,
			hist: indexer.PartitionHistory{},
			want: "created by an older version"},
		{name: "the history could not be read", first: first, start: oldestAfter, startOK: true,
			histErr: errors.New("connection reset"),
			want:    "could not be read (connection reset)"},
		{name: "no record, and the oldest event could not be read", first: first, startOK: false, hist: noRecord,
			want: "its oldest event could not be read"},
		{name: "no record, and the oldest event has no position", first: first, start: query.IndexStart{}, startOK: true, hist: noRecord,
			want: "its oldest event has no binary log position"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := anchor
			if tc.anchor != nil {
				a = *tc.anchor
			}
			if tc.name == "binary logs under two names" {
				a.File = "mysql-bin.000003"
				tc.first.BinlogFile = "mysql-bin.000003"
				tc.start.BinlogFile = "mysql-bin.000003"
			}
			got := coverageGap("mysql", a, tc.first, tc.start, tc.startOK, tc.hist, tc.histErr)
			if got != "" {
				t.Logf("reason: %s", got)
			}
			switch {
			case tc.want == "" && got != "":
				t.Fatalf("reason = %q, want none (coverage is proven)", got)
			case tc.want != "" && !strings.Contains(got, tc.want):
				t.Fatalf("reason = %q, want one containing %q", got, tc.want)
			}
			if tc.want != "" && tc.startOK && tc.start.BinlogFile != "" && (tc.hist.CaptureFromFile == "" || !tc.hist.Known) &&
				!strings.Contains(got, "its oldest event, ") {
				t.Fatalf("reason = %q, want it to name the oldest event", got)
			}
		})
	}
}
