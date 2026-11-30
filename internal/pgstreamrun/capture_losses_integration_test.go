//go:build integration

package pgstreamrun

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/status"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// (b) A lost slot is detected again on every supervisor retry. The register
// (gap_lost_at) moves forward each time; the loss row must keep its first
// detection and its start, so a window the first detection refused stays
// refused.
func TestIntegrationPersistSlotLostPG_retryKeepsTheWindow(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	indexDB, _ := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, indexDB, 4, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	logger := slog.New(slog.DiscardHandler)
	t0 := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	if _, err := indexDB.ExecContext(ctx, `
		INSERT INTO stream_state (id, mode, flavor, binlog_file, binlog_position, server_id, last_event_time, last_checkpoint)
		VALUES (1, 'gtid', 'postgres', '0/ABC', 2748, 5, ?, UTC_TIMESTAMP())`, t0); err != nil {
		t.Fatal(err)
	}

	persistSlotLostPG(indexDB, 5, "replication slot invalidated (wal_status=lost)", logger)
	first, _, err := status.LoadCaptureLosses(ctx, indexDB)
	if err != nil || len(first) != 1 {
		t.Fatalf("after the first detection: %+v err=%v", first, err)
	}
	if !first[0].From.Valid || !first[0].From.Time.Equal(t0) {
		t.Fatalf("loss starts at %v, want the last indexed change %v", first[0].From, t0)
	}
	var detected time.Time
	if err := indexDB.QueryRowContext(ctx, "SELECT detected_at FROM capture_losses").Scan(&detected); err != nil {
		t.Fatal(err)
	}

	// The retry, at least one DATETIME second later.
	time.Sleep(1100 * time.Millisecond)
	persistSlotLostPG(indexDB, 5, "replication slot invalidated (wal_status=lost)", logger)

	losses, _, err := status.LoadCaptureLosses(ctx, indexDB)
	if err != nil || len(losses) != 1 {
		t.Fatalf("a retry of the same lost slot must extend its row, got %+v err=%v", losses, err)
	}
	if !losses[0].At.After(first[0].At) {
		t.Errorf("the retry did not extend the end: %v then %v", first[0].At, losses[0].At)
	}
	if !losses[0].From.Time.Equal(t0) {
		t.Errorf("the retry moved the start: %v", losses[0].From)
	}
	var detected2 time.Time
	if err := indexDB.QueryRowContext(ctx, "SELECT detected_at FROM capture_losses").Scan(&detected2); err != nil {
		t.Fatal(err)
	}
	if !detected2.Equal(detected) {
		t.Errorf("the retry moved the first detection: %v then %v", detected, detected2)
	}

	// A window ending at the first detection: the register has moved past it.
	ss, err := status.LoadStreamState(ctx, indexDB)
	if err != nil {
		t.Fatal(err)
	}
	since, until := first[0].At.Add(-time.Second), first[0].At
	if got := status.LossesInWindow(ss, nil, since, until, false); len(got) != 0 {
		t.Fatalf("setup: the moved register still refuses %+v", got)
	}
	if got := status.LossesInWindow(ss, losses, since, until, false); len(got) != 1 {
		t.Fatalf("the window the first detection refused must stay refused, got %+v", got)
	}
}

// (QA 2) A source clock running ahead of the index's: the PostgreSQL loss
// starts at the earlier of last_event_time and last_checkpoint.
func TestIntegrationPersistSlotLostPG_sourceClockAhead(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()
	indexDB, _ := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, indexDB, 4, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if _, err := indexDB.ExecContext(ctx, `
		INSERT INTO stream_state (id, mode, flavor, binlog_file, binlog_position, server_id, last_event_time, last_checkpoint)
		VALUES (1, 'gtid', 'postgres', '0/ABC', 2748, 5, UTC_TIMESTAMP() + INTERVAL 3 HOUR, UTC_TIMESTAMP() - INTERVAL 1 HOUR)`); err != nil {
		t.Fatal(err)
	}
	var checkpoint time.Time
	if err := indexDB.QueryRowContext(ctx, "SELECT last_checkpoint FROM stream_state WHERE id = 1").Scan(&checkpoint); err != nil {
		t.Fatal(err)
	}
	persistSlotLostPG(indexDB, 5, "slot lost", slog.New(slog.DiscardHandler))
	losses, _, err := status.LoadCaptureLosses(ctx, indexDB)
	if err != nil || len(losses) != 1 || !losses[0].From.Valid || !losses[0].From.Time.Equal(checkpoint) {
		t.Fatalf("got %+v err=%v, want one loss starting at the checkpoint %v", losses, err, checkpoint)
	}
}
