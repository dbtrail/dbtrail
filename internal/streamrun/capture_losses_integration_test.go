//go:build integration

package streamrun

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/status"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The MySQL stream's loss record on a real index: every loss keeps its own
// row, each starting at the newest time capture still had, so a window the
// register (one moment, the newest detection) no longer names is still
// refused.
func TestIntegrationCaptureLosses_everyLossKeepsItsWindow(t *testing.T) {
	ctx := context.Background()
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)

	// The last event capture indexed, ten hours ago; the loss is noticed now.
	t0 := time.Now().UTC().Add(-10 * time.Hour).Truncate(time.Second)
	running := &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000001", safeFile: "binlog.000001", safePos: 4,
		lastEventTime: sql.NullTime{Time: t0, Valid: true}}
	if err := saveCheckpoint(indexDB, running); err != nil {
		t.Fatal(err)
	}
	advanced := &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000005", safeFile: "binlog.000005", safePos: 4}
	if err := persistGapAutoAdvance(indexDB, advanced, "first loss"); err != nil {
		t.Fatal(err)
	}
	losses, present, err := status.LoadCaptureLosses(ctx, indexDB)
	if err != nil || !present || len(losses) != 1 {
		t.Fatalf("after one loss: %+v present=%v err=%v, want one row", losses, present, err)
	}
	if !losses[0].From.Valid || !losses[0].From.Time.Equal(t0) {
		t.Fatalf("first loss starts at %v, want the last indexed event %v", losses[0].From, t0)
	}

	// (c) A window around the last indexed event ends hours before the
	// detection: the register alone lets it through, the row does not.
	since, until := t0.Add(-time.Hour), t0.Add(time.Hour)
	ss, err := status.LoadStreamState(ctx, indexDB)
	if err != nil {
		t.Fatal(err)
	}
	if got := status.LossesInWindow(ss, nil, since, until, false); len(got) != 0 {
		t.Fatalf("setup: the register alone already refuses %+v", got)
	}
	if got := status.LossesInWindow(ss, losses, since, until, false); len(got) != 1 || got[0].Detail != "first loss" {
		t.Fatalf("a window before the detection holds the lost events and must be refused, got %+v", got)
	}

	// (a) A second loss overwrites the register; the first keeps its row.
	advanced2 := &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000009", safeFile: "binlog.000009", safePos: 4}
	if err := persistGapAutoAdvance(indexDB, advanced2, "second loss"); err != nil {
		t.Fatal(err)
	}
	if ss, err = status.LoadStreamState(ctx, indexDB); err != nil {
		t.Fatal(err)
	}
	if ss.GapLostDetail.String != "second loss" {
		t.Fatalf("setup: the register should name the newest loss, got %q", ss.GapLostDetail.String)
	}
	if losses, _, err = status.LoadCaptureLosses(ctx, indexDB); err != nil || len(losses) != 2 {
		t.Fatalf("after two losses: %+v err=%v, want two rows", losses, err)
	}
	if got := status.LossesInWindow(ss, losses, since, until, false); len(got) != 1 || got[0].Detail != "first loss" {
		t.Fatalf("the first loss must still refuse its window after a second one, got %+v", got)
	}
	// The second loss starts where the first advance left the checkpoint
	// (no event indexed since, so its last_checkpoint), not ten hours back.
	if !losses[1].From.Valid || !losses[1].From.Time.After(t0) {
		t.Errorf("second loss starts at %v, want after %v", losses[1].From, t0)
	}

	// The same loss detected again (the stamp landed, the checkpoint save did
	// not): one row, not two.
	if err := recordCaptureLoss(ctx, indexDB, "second loss"); err != nil {
		t.Fatal(err)
	}
	if losses, _, err = status.LoadCaptureLosses(ctx, indexDB); err != nil || len(losses) != 2 {
		t.Fatalf("a repeated detection added a row: %+v err=%v", losses, err)
	}
}

// With no stream_state row at all (a gap detected on the very first run), the
// loss has no known start: it reaches back over every window before it.
func TestIntegrationCaptureLosses_noRowMeansUnknownStart(t *testing.T) {
	ctx := context.Background()
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	advanced := &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000005", safeFile: "binlog.000005", safePos: 4}
	if err := persistGapAutoAdvance(indexDB, advanced, "first run loss"); err != nil {
		t.Fatal(err)
	}
	losses, _, err := status.LoadCaptureLosses(ctx, indexDB)
	if err != nil || len(losses) != 1 || losses[0].From.Valid {
		t.Fatalf("got %+v err=%v, want one row with no start", losses, err)
	}
	old := time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
	if got := status.LossesInWindow(nil, losses, old, old.Add(time.Hour), false); len(got) != 1 {
		t.Fatalf("a loss with no known start must refuse an old window, got %+v", got)
	}
}
