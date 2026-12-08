//go:build integration

package pgstreamrun

import (
	"context"
	"database/sql"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3599: what a checkpoint acknowledges to the slot when the publication is
// quiet. The loop is fed events; no live PostgreSQL is needed.

type ackLog struct {
	mu  sync.Mutex
	got []uint64
}

func (a *ackLog) all() []uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.got)
}

func (a *ackLog) newest() uint64 {
	got := a.all()
	if len(got) == 0 {
		return 0
	}
	return slices.Max(got)
}

// startAckLoop is startSentLoop with a capturer, so checkpoints acknowledge,
// recorded in the returned log, and the capturer's start set to start.
func startAckLoop(t *testing.T, state *pgStreamState, start uint64) (send func(event.Event), finish func(), acks *ackLog, db *sql.DB) {
	t.Helper()
	return startAckLoopEvery(t, state, start, 10*time.Millisecond)
}

// startAckLoopEvery is startAckLoop with a checkpoint interval of its own.
func startAckLoopEvery(t *testing.T, state *pgStreamState, start uint64, every time.Duration) (send func(event.Event), finish func(), acks *ackLog, db *sql.DB) {
	t.Helper()
	acks = &ackLog{}
	prevAck, prevStart := ackCheckpoint, capturerStart
	t.Cleanup(func() { ackCheckpoint, capturerStart = prevAck, prevStart })
	ackCheckpoint = func(_ *pgcapture.Capturer, lsn uint64) {
		acks.mu.Lock()
		acks.got = append(acks.got, lsn)
		acks.mu.Unlock()
	}
	capturerStart = func(*pgcapture.Capturer) uint64 { return start }

	sqlDB, _ := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(context.Background(), sqlDB, 4, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	events := make(chan event.Event)
	done := make(chan error, 1)
	go func() {
		done <- streamLoopPG(context.Background(), events, indexer.New(sqlDB, 1000), sqlDB, pgcapture.New(pgcapture.Config{}),
			every, nil, time.Hour, state, slog.New(slog.DiscardHandler), nil)
	}()
	send = func(ev event.Event) {
		select {
		case events <- ev:
		case err := <-done:
			t.Fatalf("streamLoopPG ended early: %v", err)
		}
	}
	finish = func() {
		close(events)
		if err := <-done; err != nil {
			t.Fatalf("streamLoopPG: %v", err)
		}
	}
	return send, finish, acks, sqlDB
}

func waitAck(t *testing.T, acks *ackLog, want uint64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for acks.newest() < want {
		if time.Now().After(deadline) {
			got := acks.all()
			t.Fatalf("timed out waiting for %d to be acknowledged; acknowledged %d times, newest %d", want, len(got), acks.newest())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A resumed run on a quiet publication acknowledges the sent position, once
// saved; with rows of a transaction held, only its last commit; and at the
// next commit, that commit.
func TestIntegrationPGQuietCheckpointAcksSentPosition3599(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	state := &pgStreamState{lsn: 1500, serverID: 93599, resumed: true}
	send, finish, acks, db := startAckLoop(t, state, 1500)

	send(sentMarkerAt(3000))
	waitAck(t, acks, 3000)
	r := waitSentRow(t, db, "the sent position saved", func(r sentRow) bool { return r.sent.Int64 == 3000 })
	if r.pos.Int64 != 1500 || !r.tied {
		t.Fatalf("binlog_position %d (tied %v); want the commit, 1500, saved with the sent position it acknowledged", r.pos.Int64, r.tied)
	}

	// Rows of a transaction held, and a marker past it: saved, never
	// acknowledged while the rows wait for their commit.
	send(pgRow(1))
	send(sentMarkerAt(4000))
	send(pgRow(2))
	waitSentRow(t, db, "the mid-transaction sent position saved", func(r sentRow) bool { return r.sent.Int64 == 4000 })
	time.Sleep(50 * time.Millisecond) // five more checkpoints
	if got := acks.newest(); got != 3000 {
		t.Fatalf("acknowledged %d with rows of a transaction waiting for their commit; want no more than 3000 (%v)", got, acks.all())
	}

	send(event.Event{EventType: event.EventCommit, EndPos: 4500})
	waitAck(t, acks, 4500)
	finish()
	if got := acks.newest(); got != 4500 {
		t.Fatalf("acknowledged %d; want the commit, 4500 (%v)", got, acks.all())
	}
}

// A first run that has captured no change of the publication acknowledges
// the sent position once the walsender passed where it started, after
// recording it in pg_slot_acked_lsn, and saves no position: the next run is
// still a first run (#3468). From the first commit on, positions are saved
// as before.
func TestIntegrationPGQuietFirstRunAcksWithoutAPosition3599(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	send, finish, acks, db := startAckLoop(t, &pgStreamState{serverID: 93599}, 1000)

	// Not past the start: nothing recorded, nothing acknowledged.
	send(sentMarkerAt(900))
	send(sentMarkerAt(1000))
	time.Sleep(100 * time.Millisecond) // ten checkpoint intervals
	if got := acks.all(); len(got) != 0 {
		t.Fatalf("acknowledged %v with the walsender not past the start", got)
	}
	if acked, found := readSlotAcked(t, db); found {
		t.Fatalf("pg_slot_acked_lsn %+v with the walsender not past the start", acked)
	}

	send(sentMarkerAt(2000))
	waitAck(t, acks, 2000)
	if acked, _ := readSlotAcked(t, db); !acked.Valid || acked.Int64 != 2000 {
		t.Fatalf("pg_slot_acked_lsn %+v once 2000 was acknowledged; want 2000, recorded before it", acked)
	}
	if saved, err := loadStreamStatePG(db); err != nil || saved != nil {
		t.Fatalf("loadStreamStatePG = (%+v, %v); want no checkpoint: the next run is still a first run", saved, err)
	}

	// The first commit: its position saved, the sent position acknowledged.
	send(event.Event{EventType: event.EventCommit, EndPos: 3500})
	send(sentMarkerAt(5000))
	waitAck(t, acks, 5000)
	r := waitSentRow(t, db, "the sent position saved", func(r sentRow) bool { return r.sent.Int64 == 5000 })
	if r.pos.Int64 != 3500 || !r.tied {
		t.Fatalf("binlog_position %d (tied %v); want the commit, 3500", r.pos.Int64, r.tied)
	}
	finish()
}

// readSlotAcked reads pg_slot_acked_lsn; found is false with no row.
func readSlotAcked(t *testing.T, db *sql.DB) (sql.NullInt64, bool) {
	t.Helper()
	var v sql.NullInt64
	err := db.QueryRow("SELECT pg_slot_acked_lsn FROM stream_state WHERE id = 1").Scan(&v)
	if err == sql.ErrNoRows {
		return v, false
	}
	if err != nil {
		t.Fatalf("read pg_slot_acked_lsn: %v", err)
	}
	return v, true
}

// A first run holding rows of a transaction of the publication saves nothing
// and acknowledges nothing, whatever the walsender sent.
func TestIntegrationPGQuietFirstRunHoldingRowsSavesNothing3599(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	send, finish, acks, db := startAckLoop(t, &pgStreamState{serverID: 93599}, 1000)
	send(pgRow(1))
	send(sentMarkerAt(2000))
	send(pgRow(2))
	time.Sleep(100 * time.Millisecond)
	if r, found := readSentRow(t, db); found {
		t.Fatalf("a first run saved with rows waiting for their commit: %+v", r)
	}
	if got := acks.all(); len(got) != 0 {
		t.Fatalf("acknowledged %v with rows waiting for their commit", got)
	}
	if acked, found := readSlotAcked(t, db); found {
		t.Fatalf("pg_slot_acked_lsn %+v with rows waiting for their commit", acked)
	}
	finish()
}

// A resumed run keeps the saved sent position: its first save, before any
// keepalive, does not write 0 over the position the slot may stand at.
func TestIntegrationPGResumedRunKeepsSentThrough3599(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	state := &pgStreamState{lsn: 1500, serverID: 93599, resumed: true, sentThrough: 3000}
	_, finish, acks, db := startAckLoop(t, state, 1500)
	r := waitSentRow(t, db, "the resumed checkpoint saved", func(r sentRow) bool { return r.pos.Int64 == 1500 })
	if r.sent.Int64 != 3000 || !r.tied {
		t.Fatalf("pg_sent_through_lsn %+v (tied %v) at the resumed run's first save; want the saved 3000", r.sent, r.tied)
	}
	finish()
	if got := acks.newest(); got != 3000 {
		t.Fatalf("acknowledged %d; want 3000 (%v)", got, acks.all())
	}
}

// loadStreamStatePG reads the sent position only while it is the save's own,
// the rule every reader of it keeps.
func TestIntegrationPGLoadStateSentThroughTrusted3599(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	db, _ := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(context.Background(), db, 4, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if err := saveCheckpointPG(db, &pgStreamState{serverID: 93599, sentThrough: 3000}, 1500); err != nil {
		t.Fatalf("saveCheckpointPG: %v", err)
	}
	saved, err := loadStreamStatePG(db)
	if err != nil || saved == nil {
		t.Fatalf("loadStreamStatePG = (%+v, %v)", saved, err)
	}
	if saved.lsn != 1500 || saved.sentThrough != 3000 {
		t.Fatalf("loaded position %d, sent through %d; want 1500 and 3000", saved.lsn, saved.sentThrough)
	}
	// Another writer saved after it (an older capture, a reset): untrusted.
	if _, err := db.Exec("UPDATE stream_state SET last_checkpoint = last_checkpoint + INTERVAL 1 SECOND WHERE id = 1"); err != nil {
		t.Fatalf("update: %v", err)
	}
	if saved, err = loadStreamStatePG(db); err != nil || saved == nil || saved.sentThrough != 0 {
		t.Fatalf("loadStreamStatePG = (%+v, %v); want the sent position untrusted, 0", saved, err)
	}
}

// A busy source sends hundreds of keepalives a second. A first run records
// how far it acknowledges at most once per checkpointSoonest, as a save of
// the position is spaced: one write per keepalive left the loop behind them,
// and the slot with it.
func TestIntegrationPGQuietFirstRunAckIsSpaced3599(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	prevSoonest, prevStep := checkpointSoonest, beforeWrite
	t.Cleanup(func() { checkpointSoonest, beforeWrite = prevSoonest, prevStep })
	checkpointSoonest = 50 * time.Millisecond
	var mu sync.Mutex
	writes := 0
	beforeWrite = func(step string) {
		if step == "firstack" {
			mu.Lock()
			writes++
			mu.Unlock()
		}
	}
	// No interval save in the test's time: only saveSoon writes.
	send, finish, acks, _ := startAckLoopEvery(t, &pgStreamState{serverID: 93599}, 1000, time.Hour)
	started := time.Now()
	const n = 500
	for i := 1; i <= n; i++ {
		send(sentMarkerAt(1000 + uint64(i)*100))
	}
	waitAck(t, acks, 1000+n*100)
	elapsed := time.Since(started)
	finish()
	mu.Lock()
	got := writes
	mu.Unlock()
	if limit := int(elapsed/checkpointSoonest) + 3; got > limit {
		t.Fatalf("%d writes of pg_slot_acked_lsn for %d keepalives in %s; want at most %d, one per %s", got, n, elapsed.Round(time.Millisecond), limit, checkpointSoonest)
	}
	t.Logf("%d writes for %d keepalives in %s", got, n, elapsed.Round(time.Millisecond))
}

// With no saved position, a slot found between where it was first seen and
// pg_slot_acked_lsn is the same slot only when this run did not make it: a
// slot this run made is new whatever its position, which lands in that range
// when the source's positions went back (a standby promoted while behind, a
// restored backup, the index pointed at another server).
func TestIntegrationPGAckedRangeIsNotANewSlot3599(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, tc := range []struct {
		name     string
		created  bool
		wantLoss bool
	}{
		{"a slot this run made, in the range: a loss", true, true},
		{"the slot that was there, in the range: the same slot", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := lockIndex(t)
			token := mustClaim(t, db)
			if _, err := db.Exec(`INSERT INTO stream_state (id, mode, flavor, server_id, last_checkpoint, binlog_position, pg_slot_from_lsn, pg_slot_acked_lsn)
				VALUES (1, 'gtid', ?, 93599, UTC_TIMESTAMP(), 0, 1000, 5000)`, pgFlavor); err != nil {
				t.Fatalf("seed stream_state: %v", err)
			}
			if err := recordAttached(context.Background(), db, token, 93599, "bintrail_acked3599", 0, 3000, tc.created, slog.New(slog.DiscardHandler)); err != nil {
				t.Fatalf("recordAttached: %v", err)
			}
			var lost sql.NullTime
			var detail sql.NullString
			if err := db.QueryRow("SELECT gap_lost_at, gap_lost_detail FROM stream_state WHERE id = 1").Scan(&lost, &detail); err != nil {
				t.Fatalf("read stream_state: %v", err)
			}
			if lost.Valid != tc.wantLoss {
				t.Fatalf("loss recorded %v (%q); want %v", lost.Valid, detail.String, tc.wantLoss)
			}
		})
	}
}
