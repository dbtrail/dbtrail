//go:build integration

package streamrun

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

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
	if _, err := recordCaptureLoss(ctx, indexDB, "second loss"); err != nil {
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

// (QA 2) A source clock running ahead of the index's: last_event_time is later
// than last_checkpoint, and the loss starts at the earlier of the two.
func TestIntegrationCaptureLosses_sourceClockAheadStartsAtTheCheckpoint(t *testing.T) {
	ctx := context.Background()
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	ahead := time.Now().UTC().Add(3 * time.Hour).Truncate(time.Second)
	running := &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000001", safeFile: "binlog.000001", safePos: 4,
		lastEventTime: sql.NullTime{Time: ahead, Valid: true}}
	if err := saveCheckpoint(indexDB, running); err != nil {
		t.Fatal(err)
	}
	var checkpoint time.Time
	if err := indexDB.QueryRowContext(ctx, "SELECT last_checkpoint FROM stream_state WHERE id = 1").Scan(&checkpoint); err != nil {
		t.Fatal(err)
	}
	advanced := &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000005", safeFile: "binlog.000005", safePos: 4}
	if err := persistGapAutoAdvance(indexDB, advanced, "clock ahead"); err != nil {
		t.Fatal(err)
	}
	losses, _, err := status.LoadCaptureLosses(ctx, indexDB)
	if err != nil || len(losses) != 1 || !losses[0].From.Valid {
		t.Fatalf("got %+v err=%v", losses, err)
	}
	if !losses[0].From.Time.Equal(checkpoint) {
		t.Fatalf("loss starts at %v, want the checkpoint %v (the source's last event %v is ahead of the index clock)", losses[0].From.Time, checkpoint, ahead)
	}
}

// (QA 3) The same loss detected again, a second or more later: one row, its
// end moves, its start does not.
func TestIntegrationCaptureLosses_repeatedDetectionExtendsTheEnd(t *testing.T) {
	ctx := context.Background()
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	t0 := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	running := &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000001", safeFile: "binlog.000001", safePos: 4,
		lastEventTime: sql.NullTime{Time: t0, Valid: true}}
	if err := saveCheckpoint(indexDB, running); err != nil {
		t.Fatal(err)
	}
	if _, err := recordCaptureLoss(ctx, indexDB, "purged"); err != nil {
		t.Fatal(err)
	}
	first, _, err := status.LoadCaptureLosses(ctx, indexDB)
	if err != nil || len(first) != 1 {
		t.Fatalf("got %+v err=%v", first, err)
	}
	time.Sleep(1100 * time.Millisecond)
	if _, err := recordCaptureLoss(ctx, indexDB, "purged"); err != nil {
		t.Fatal(err)
	}
	again, _, err := status.LoadCaptureLosses(ctx, indexDB)
	if err != nil || len(again) != 1 {
		t.Fatalf("a repeated detection must reuse the row, got %+v err=%v", again, err)
	}
	if !again[0].At.After(first[0].At) {
		t.Errorf("the end did not move: %v then %v", first[0].At, again[0].At)
	}
	if !again[0].From.Time.Equal(t0) {
		t.Errorf("the start moved: %v, want %v", again[0].From, t0)
	}
}

// (QA 4) GTID mode saves the position at the last commit while
// last_event_time keeps moving inside the next transaction. The rows of that
// open transaction are in the index, past the dedup floor, when the loss is
// detected: the loss starts at the oldest of them, not at last_event_time.
func TestIntegrationCaptureLosses_openTransactionStartsTheWindow(t *testing.T) {
	ctx := context.Background()
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	now := time.Now().UTC().Truncate(time.Second)
	committed := now.Add(-5 * time.Hour) // a row of the last committed transaction
	open := now.Add(-3 * time.Hour)      // the first row of the open one
	last := now.Add(-2 * time.Hour)      // the newest event capture read
	for _, r := range []struct {
		id int64
		ts time.Time
	}{{100, committed}, {200, open}, {201, last}} {
		testutil.MustExec(t, indexDB, `INSERT INTO binlog_events
			(event_id, binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values)
			VALUES (?, 'binlog.000001', 4, 5, ?, 's', 't', 1, '1')`, r.id, r.ts)
	}
	running := &streamState{mode: "gtid", serverID: 1, gtidSet: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
		lastEventTime: sql.NullTime{Time: last, Valid: true}, dedupFloorID: 200}
	if err := saveCheckpoint(indexDB, running); err != nil {
		t.Fatal(err)
	}
	advanced := &streamState{mode: "gtid", serverID: 1, gtidSet: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-90"}
	if err := persistGapAutoAdvance(indexDB, advanced, "purged gtids"); err != nil {
		t.Fatal(err)
	}
	losses, _, err := status.LoadCaptureLosses(ctx, indexDB)
	if err != nil || len(losses) != 1 || !losses[0].From.Valid {
		t.Fatalf("got %+v err=%v", losses, err)
	}
	if !losses[0].From.Time.Equal(open) {
		t.Fatalf("loss starts at %v, want the open transaction's first row %v (last event %v, committed row %v)",
			losses[0].From.Time, open, last, committed)
	}
}

// (QA2 M3) Rows above the floor AND a source clock running ahead: the open
// transaction's rows carry the source's clock too, so the checkpoint, on the
// index's clock, is the oldest of the three and starts the loss.
func TestIntegrationCaptureLosses_openTransactionWithSourceClockAhead(t *testing.T) {
	ctx := context.Background()
	indexDB, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	now := time.Now().UTC().Truncate(time.Second)
	open := now.Add(2 * time.Hour)
	last := now.Add(3 * time.Hour)
	testutil.MustExec(t, indexDB, `INSERT INTO binlog_events
		(event_id, binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values)
		VALUES (200, 'binlog.000001', 4, 5, ?, 's', 't', 1, '1')`, open)
	running := &streamState{mode: "gtid", serverID: 1, gtidSet: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5",
		lastEventTime: sql.NullTime{Time: last, Valid: true}, dedupFloorID: 200}
	if err := saveCheckpoint(indexDB, running); err != nil {
		t.Fatal(err)
	}
	var checkpoint time.Time
	if err := indexDB.QueryRowContext(ctx, "SELECT last_checkpoint FROM stream_state WHERE id = 1").Scan(&checkpoint); err != nil {
		t.Fatal(err)
	}
	advanced := &streamState{mode: "gtid", serverID: 1, gtidSet: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-90"}
	if err := persistGapAutoAdvance(indexDB, advanced, "purged gtids"); err != nil {
		t.Fatal(err)
	}
	losses, _, err := status.LoadCaptureLosses(ctx, indexDB)
	if err != nil || len(losses) != 1 || !losses[0].From.Valid || !losses[0].From.Time.Equal(checkpoint) {
		t.Fatalf("got %+v err=%v, want one loss starting at the checkpoint %v (open row %v, last event %v)", losses, err, checkpoint, open, last)
	}
}

// (QA2 1) An account whose grants are per TABLE and leave capture_losses out.
// MySQL answers 1142 for that table whether it exists or not. Capture must do
// what it did before the table existed, stamp gap_lost_* and advance, instead
// of stopping with the register empty while the source goes on purging.
func TestIntegrationCaptureLosses_perTableGrantsWithoutTheTable(t *testing.T) {
	for _, present := range []bool{false, true} {
		t.Run(fmt.Sprintf("table present=%v", present), func(t *testing.T) {
			ctx := context.Background()
			root, dbName := testutil.CreateTestDB(t)
			testutil.InitIndexTables(t, root)
			if !present {
				testutil.MustExec(t, root, "DROP TABLE capture_losses")
			}
			user := fmt.Sprintf("lossrec_pt_%d", time.Now().UnixNano()%1_000_000_000)
			const pw = "lossrec-pt-pw-1"
			testutil.MustExec(t, root, fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY '%s'", user, pw))
			t.Cleanup(func() { _, _ = root.Exec(fmt.Sprintf("DROP USER IF EXISTS '%s'@'%%'", user)) })
			for _, tbl := range []string{"stream_state", "binlog_events"} {
				testutil.MustExec(t, root, fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE ON `%s`.`%s` TO '%s'@'%%'", dbName, tbl, user))
			}
			cfg, err := drivermysql.ParseDSN(testutil.IntegrationDSN(dbName))
			if err != nil {
				t.Fatal(err)
			}
			cfg.User, cfg.Passwd = user, pw
			capDB, err := sql.Open("mysql", cfg.FormatDSN())
			if err != nil {
				t.Fatal(err)
			}
			defer capDB.Close()

			running := &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000001", safeFile: "binlog.000001", safePos: 4}
			if err := saveCheckpoint(capDB, running); err != nil {
				t.Fatalf("setup: the account cannot save a checkpoint: %v", err)
			}
			advanced := &streamState{mode: "position", serverID: 1, binlogFile: "binlog.000007", safeFile: "binlog.000007", safePos: 4}
			if err := persistGapAutoAdvance(capDB, advanced, "purged while down"); err != nil {
				t.Fatalf("a capture_losses this account may not write must not stop capture: %v", err)
			}
			var detail sql.NullString
			var file string
			if err := root.QueryRowContext(ctx, "SELECT gap_lost_detail, binlog_file FROM stream_state WHERE id = 1").Scan(&detail, &file); err != nil {
				t.Fatal(err)
			}
			if detail.String != "purged while down" || file != "binlog.000007" {
				t.Fatalf("register %q, checkpoint file %q: want the loss stamped and the checkpoint advanced", detail.String, file)
			}
			// And the loss, missing from capture_losses, is marked in
			// stream_state: a window around it is not evaluable for readers.
			mark, set, err := status.LoadLossRecordIncomplete(ctx, root)
			if err != nil || !set {
				t.Fatalf("no incomplete-record mark after an unrecorded loss (set %v, err %v)", set, err)
			}
			now := time.Now().UTC()
			if !mark.Overlaps(now.Add(-time.Hour), now.Add(time.Hour), false) {
				t.Fatalf("the mark %+v does not cover the loss just recorded", mark)
			}
		})
	}
}
