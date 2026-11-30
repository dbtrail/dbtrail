//go:build integration

package streamrun

import (
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/status"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestIntegrationGapLostFrom_firstLossStartIsKept pins where a recorded loss
// starts on a real MySQL index: at the last change the checkpoint had saved
// (the older of last_event_time and last_checkpoint), not at the detection;
// and a second loss moves the detection, never that start.
func TestIntegrationGapLostFrom_firstLossStartIsKept(t *testing.T) {
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	ctx := t.Context()
	advanced := func() *streamState {
		return &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000009", safeFile: "binlog.000009", safePos: 4}
	}
	read := func() *status.StreamStateInfo {
		t.Helper()
		st, err := status.LoadStreamState(ctx, indexDB)
		if err != nil || st == nil {
			t.Fatalf("LoadStreamState: %v, %v", st, err)
		}
		return st
	}

	testutil.MustExec(t, indexDB, `INSERT INTO stream_state (id, mode, binlog_file, binlog_position, server_id, last_event_time, last_checkpoint)
		VALUES (1, 'position', 'binlog.000001', 4, 1, '2026-01-01 10:00:00', '2026-01-01 10:05:00')`)
	if err := persistGapAutoAdvance(indexDB, advanced(), "first loss"); err != nil {
		t.Fatal(err)
	}
	st := read()
	want := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	if !st.GapLostFrom.Valid || !st.GapLossStart().Equal(want) {
		t.Fatalf("first loss starts at %v (valid %v), want the last saved change %v", st.GapLostFrom.Time, st.GapLostFrom.Valid, want)
	}

	// A second loss after capture ran on: newer last change and checkpoint,
	// and the first detection dated in the past so a moved stamp is visible.
	testutil.MustExec(t, indexDB, `UPDATE stream_state SET last_event_time = '2026-01-05 10:00:00',
		last_checkpoint = '2026-01-05 10:00:00', gap_lost_at = '2026-01-01 11:00:00' WHERE id = 1`)
	if err := persistGapAutoAdvance(indexDB, advanced(), "second loss"); err != nil {
		t.Fatal(err)
	}
	st = read()
	if !st.GapLossStart().Equal(want) {
		t.Errorf("a second loss moved the start to %v, want it kept at %v", st.GapLossStart(), want)
	}
	if !st.GapLostAt.Time.After(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)) || st.GapLostDetail.String != "second loss" {
		t.Errorf("the second loss must move the detection and detail: at %v detail %q", st.GapLostAt.Time, st.GapLostDetail.String)
	}
}

// TestIntegrationGapLostFrom_edgeRows covers the rows the start is read from.
func TestIntegrationGapLostFrom_edgeRows(t *testing.T) {
	cases := []struct {
		name string
		seed string // "" = no row
		want time.Time
		now  bool // the start is the stamp itself
	}{
		{name: "no row: the stamp seeds one and the start is the stamp", now: true},
		{name: "no change saved yet: the checkpoint is the start",
			seed: `INSERT INTO stream_state (id, mode, server_id, last_checkpoint) VALUES (1, 'position', 1, '2026-02-01 08:00:00')`,
			want: time.Date(2026, 2, 1, 8, 0, 0, 0, time.UTC)},
		{name: "a change dated after the checkpoint (two clocks): the older one",
			seed: `INSERT INTO stream_state (id, mode, server_id, last_event_time, last_checkpoint) VALUES (1, 'position', 1, '2026-02-01 09:00:00', '2026-02-01 08:30:00')`,
			want: time.Date(2026, 2, 1, 8, 30, 0, 0, time.UTC)},
		{name: "a loss stamped before the column existed keeps its own time as the start",
			seed: `INSERT INTO stream_state (id, mode, server_id, last_event_time, last_checkpoint, gap_lost_at) VALUES (1, 'position', 1, '2026-02-03 00:00:00', '2026-02-03 00:00:00', '2026-02-01 07:00:00')`,
			want: time.Date(2026, 2, 1, 7, 0, 0, 0, time.UTC)},
		{name: "a start left behind by a hand-cleared loss is not reused",
			seed: `INSERT INTO stream_state (id, mode, server_id, last_event_time, last_checkpoint, gap_lost_from) VALUES (1, 'position', 1, '2026-02-03 00:00:00', '2026-02-03 00:00:00', '2025-01-01 00:00:00')`,
			want: time.Date(2026, 2, 3, 0, 0, 0, 0, time.UTC)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			indexDB, _ := testutil.CreateTestDB(t)
			testutil.InitIndexTables(t, indexDB)
			if c.seed != "" {
				testutil.MustExec(t, indexDB, c.seed)
			}
			adv := &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000009", safeFile: "binlog.000009", safePos: 4}
			if err := persistGapAutoAdvance(indexDB, adv, "lost"); err != nil {
				t.Fatal(err)
			}
			st, err := status.LoadStreamState(t.Context(), indexDB)
			if err != nil || st == nil || !st.GapLostFrom.Valid {
				t.Fatalf("no start recorded: %+v, %v", st, err)
			}
			want := c.want
			if c.now {
				want = st.GapLostAt.Time
			}
			if !st.GapLostFrom.Time.Equal(want) {
				t.Errorf("start = %v, want %v", st.GapLostFrom.Time, want)
			}
		})
	}
}
