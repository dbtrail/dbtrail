package reconstruct

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/query"
)

// The reconstruct gap check warned "coverage cannot be proven" on almost every
// healthy fresh install of a MySQL or MariaDB source: it looked only at the
// index's oldest event, which there is the first change made after the
// snapshot, always past its position. Where capture STARTED is recorded
// (partition_history.capture_from_*, #2606) and proves it (#3613).
func TestDecideBaselineGapWithHistory_3613(t *testing.T) {
	bmeta := baseline.DumpMetadata{BinlogFile: "binlog.000003", BinlogPos: 4432525}
	// A first event past the anchor, as on every healthy run.
	first := query.ResultRow{BinlogFile: "binlog.000003", StartPos: 4500000}
	oldestAfter := query.IndexStart{BinlogFile: "binlog.000003", StartPos: 4500000}
	created := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	rec := func(file string, pos uint64) CaptureHistory {
		return CaptureHistory{History: indexer.PartitionHistory{Known: true, CreatedAt: created, CaptureFromFile: file, CaptureFromPos: pos}}
	}
	restored := func(file string, pos uint64) CaptureHistory {
		h := rec(file, pos)
		h.History.Known = false
		return h
	}
	noRecord := CaptureHistory{History: indexer.PartitionHistory{Known: true, CreatedAt: created}}
	pgMeta := baseline.DumpMetadata{LSN: 5000}
	pgFirst := query.ResultRow{BinlogFile: "0/2328", StartPos: 9000}
	pgAfter := query.IndexStart{BinlogFile: "0/1B00", StartPos: 6912}

	for _, tc := range []struct {
		name        string
		flavor      string
		bmeta       baseline.DumpMetadata
		first       query.ResultRow
		start       query.IndexStart
		startOK     bool
		entry       query.CaptureEntry
		hist        CaptureHistory
		wantVerdict GapVerdict
		want        string // a fragment of the reason; "" = no reason
	}{
		// Proven by where capture started.
		{name: "capture started before the anchor (the fresh install)", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: rec("binlog.000003", 4000000), wantVerdict: GapVerdictNone},
		{name: "capture started exactly at the anchor", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: rec("binlog.000003", 4432525), wantVerdict: GapVerdictNone},
		{name: "capture started in an earlier file", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: rec("binlog.000002", 9000000), wantVerdict: GapVerdictNone},
		{name: "capture started before a rollover past 999999", flavor: "mysql",
			bmeta: baseline.DumpMetadata{BinlogFile: "binlog.1000000", BinlogPos: 100},
			first: query.ResultRow{BinlogFile: "binlog.1000000", StartPos: 200},
			start: query.IndexStart{BinlogFile: "binlog.1000000", StartPos: 200}, startOK: true,
			hist: rec("binlog.999999", 4), wantVerdict: GapVerdictNone},
		{name: "mariadb: capture started before the anchor", flavor: "mariadb", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: rec("binlog.000003", 4000000), wantVerdict: GapVerdictNone},
		{name: "flavor not known, no LSN: read as binary logs", flavor: "", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: rec("binlog.000003", 4000000), wantVerdict: GapVerdictNone},

		// The older proofs still win, whatever the history says.
		{name: "the first event is at the anchor", flavor: "mysql", bmeta: bmeta,
			first: query.ResultRow{BinlogFile: "binlog.000003", StartPos: 4432525},
			start: oldestAfter, startOK: true, hist: CaptureHistory{Err: errors.New("boom")}, wantVerdict: GapVerdictNone},
		{name: "the oldest event reaches back to the anchor, the history unreadable", flavor: "mysql", bmeta: bmeta, first: first,
			start: query.IndexStart{BinlogFile: "binlog.000003", StartPos: 100}, startOK: true,
			hist: CaptureHistory{Err: errors.New("boom")}, wantVerdict: GapVerdictNone},
		{name: "a later start after the anchor while events from before it remain", flavor: "mysql", bmeta: bmeta, first: first,
			start: query.IndexStart{BinlogFile: "binlog.000002", StartPos: 100}, startOK: true,
			hist: rec("binlog.000004", 4), wantVerdict: GapVerdictNone},

		// Not proven: the reason says why.
		{name: "capture started after the anchor", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: rec("binlog.000003", 4432526), wantVerdict: GapVerdictUnproven,
			want: "capture started at binlog.000003:4432526, after the snapshot's position binlog.000003:4432525"},
		{name: "capture started in a later file", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: rec("binlog.000004", 4), wantVerdict: GapVerdictUnproven,
			want: "capture started at binlog.000004:4, after the snapshot's position"},
		{name: "binary logs under two names", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: rec("mysql-bin.000001", 4), wantVerdict: GapVerdictUnproven,
			want: "two names"},
		{name: "a restored index: a start before the anchor does not vouch for it", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: restored("binlog.000003", 4000000), wantVerdict: GapVerdictUnproven,
			want: "the index's history is not known"},
		{name: "a restored index with no capture start", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: restored("", 0), wantVerdict: GapVerdictUnproven,
			want: "the index's history is not known"},
		{name: "no capture start recorded", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: noRecord, wantVerdict: GapVerdictUnproven,
			want: "the index does not record where capture started (it was built from binary log files"},
		{name: "no history row: an index an older version created", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: CaptureHistory{}, wantVerdict: GapVerdictUnproven,
			want: "created by an older version"},
		{name: "the history could not be read", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: CaptureHistory{Err: errors.New("connection reset")}, wantVerdict: GapVerdictUnproven,
			want: "where capture started could not be read (connection reset)"},
		{name: "the index database name is not known", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: ReadCaptureHistory(context.Background(), nil, ""), wantVerdict: GapVerdictUnproven,
			want: "could not be read (the index database name is not known)"},
		{name: "the reason names the oldest event", flavor: "mysql", bmeta: bmeta, first: first,
			start: oldestAfter, startOK: true, hist: noRecord, wantVerdict: GapVerdictUnproven,
			want: "its oldest event, binlog.000003:4500000, is after the snapshot's position binlog.000003:4432525"},
		{name: "no record, and the oldest event could not be read", flavor: "mysql", bmeta: bmeta, first: first,
			startOK: false, hist: noRecord, wantVerdict: GapVerdictUnproven,
			want: "its oldest event could not be read"},

		// PostgreSQL has its own capture start (query.CoverageStart) and never
		// compares a binary log coordinate: the history is not consulted.
		{name: "postgres: a binlog start in the history changes nothing", flavor: "postgres", bmeta: pgMeta, first: pgFirst,
			start: pgAfter, startOK: true, hist: rec("binlog.000001", 4), wantVerdict: GapVerdictUnproven},
		{name: "flavor not known with an LSN: read as postgres", flavor: "", bmeta: pgMeta, first: pgFirst,
			start: pgAfter, startOK: true, hist: rec("binlog.000001", 4), wantVerdict: GapVerdictUnproven},
		{name: "postgres: a late entry stays a late entry", flavor: "postgres", bmeta: pgMeta, first: pgFirst,
			start: query.IndexStart{BinlogFile: "0/FA0", StartPos: 4000}, startOK: true,
			entry: query.CaptureEntry{Late: true, LSN: 7000}, hist: rec("binlog.000001", 4), wantVerdict: GapVerdictLateEntry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, why := DecideBaselineGapWithHistory(tc.flavor, tc.bmeta, tc.first, tc.start, tc.startOK, tc.entry, tc.hist)
			if v != tc.wantVerdict {
				t.Fatalf("verdict = %d, want %d (reason %q)", v, tc.wantVerdict, why)
			}
			switch {
			case tc.want == "" && why != "":
				t.Fatalf("reason = %q, want none", why)
			case tc.want != "" && !strings.Contains(why, tc.want):
				t.Fatalf("reason = %q, want one containing %q", why, tc.want)
			}
		})
	}
}

// The full-table warning goes quiet when capture started at or before the
// anchor, and otherwise carries the reason; its text stays what operators and
// other tests already match. Not parallel: it swaps the default logger.
func TestWarnBaselineFirstEventGap_captureStart_3613(t *testing.T) {
	bmeta := baseline.DumpMetadata{BinlogFile: "binlog.000042", BinlogPos: 1000}
	first := query.ResultRow{BinlogFile: "binlog.000042", StartPos: 5000, EventID: 7}
	oldestAfter := query.IndexStart{BinlogFile: "binlog.000042", StartPos: 5000}
	rec := func(pos uint64) CaptureHistory {
		return CaptureHistory{History: indexer.PartitionHistory{Known: true, CreatedAt: time.Unix(1, 0), CaptureFromFile: "binlog.000042", CaptureFromPos: pos}}
	}
	for _, tc := range []struct {
		name string
		hist CaptureHistory
		want []string // all in the log; nil = no gap warning
	}{
		{name: "capture started before the anchor: quiet", hist: rec(900)},
		{name: "capture started at the anchor: quiet", hist: rec(1000)},
		{name: "capture started after the anchor: warns with the reason", hist: rec(1001),
			want: []string{"possible gap between baseline and this table's first indexed event", msgUnproven,
				`reason="capture started at binlog.000042:1001, after the snapshot's position binlog.000042:1000`}},
		{name: "the history could not be read: warns with the reason", hist: CaptureHistory{Err: errors.New("boom")},
			want: []string{msgUnproven, `reason="where capture started could not be read (boom)`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
			defer slog.SetDefault(prev)
			WarnBaselineFirstEventGap("mysql", bmeta, first, oldestAfter, true, tc.hist, "s", "t")
			out := buf.String()
			if tc.want == nil && strings.Contains(out, "possible gap") {
				t.Fatalf("warned for a covered table:\n%s", out)
			}
			for _, w := range tc.want {
				if !strings.Contains(out, w) {
					t.Fatalf("the log lacks %q:\n%s", w, out)
				}
			}
		})
	}
}

// A PostgreSQL warning carries no binary log reason: its own capture start is
// already in the oldest-event evidence.
func TestWarnBaselineFirstEventGap_postgresHasNoReason_3613(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(prev)
	WarnBaselineFirstEventGap("postgres", baseline.DumpMetadata{LSN: 5000},
		query.ResultRow{BinlogFile: "0/2328", StartPos: 9000}, query.IndexStart{BinlogFile: "0/1B00", StartPos: 6912}, true,
		CaptureHistory{}, "public", "orders")
	out := buf.String()
	if !strings.Contains(out, msgUnproven) {
		t.Fatalf("no gap warning:\n%s", out)
	}
	if strings.Contains(out, "reason=") {
		t.Fatalf("a PostgreSQL warning carries a binary log reason:\n%s", out)
	}
}
