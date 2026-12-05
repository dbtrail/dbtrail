//go:build integration

package streamrun

import (
	"errors"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/indexer"
)

// A snapshot update that reads the changes after a snapshot by event_id
// (#3497) rests on this: the rows of an earlier run's batch that lands AFTER
// the next run's cleanup and replay (the case capture_owner.go says rows are
// not fenced against, which the look in cleanupwait.go prevents unless it
// cannot look) get LOWER ids than every row of the replay. Those rows are
// copies of changes the replay indexes again, so an update that reads them by
// id applies the replay's copy last, and an update whose cut is already past
// the replay never reads them. If they got higher ids, an update would apply
// the old copy after a later change of the same row.
//
// The orphan here is the real autocommit batch INSERT, held on a gap lock
// past its write deadline; the next start runs without the look (the case the
// look gives up on), so its replay queues behind the same lock.
func TestIntegrationOrphanBatchInsert_idsBelowTheReplay_3497(t *testing.T) {
	db, dsn := orphanSetup(t)
	idx := indexer.New(db, 10)
	if _, err := idx.InsertBatch(orphanEvents(1, 2, 3)); err != nil {
		t.Fatal(err)
	}
	earlier, id := earlierRunDB(t, dsn)
	w := indexer.NewTxnBatcher(indexer.New(earlier, 10), indexer.DefaultMaxTxnRows, indexer.DefaultMaxTxnOpen, indexer.TxnBatcherHooks{})
	for _, n := range []int{4, 5} {
		ev := floorEvent(n, "")
		ev.RowAfter = map[string]any{"id": int64(n), "amount": 9.5} // the orphan's copy
		if err := w.Add(ev); err != nil {
			t.Fatal(err)
		}
		if err := w.End(); err != nil {
			t.Fatal(err)
		}
	}
	release := holdGapLock(t, db)
	if err := withShortWriteDeadline(w.CommitComplete); !errors.Is(err, indexer.ErrWriteDeadline) {
		t.Fatalf("setup: the earlier run's write did not pass its deadline: %v", err)
	}
	waitOrphan(t, db, id, "INSERT INTO binlog_events")

	// The next start without the look: cleanup from 200, replay 2..5.
	if _, err := deleteEventsSinceCheckpoint(db, orphanFile, 200, 0); err != nil {
		t.Fatal(err)
	}
	replayed := make(chan error, 1)
	go func() {
		_, err := idx.InsertBatch(orphanEvents(2, 3, 4, 5))
		replayed <- err
	}()
	time.Sleep(500 * time.Millisecond) // the replay queues behind the lock too
	release()
	select {
	case err := <-replayed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the replay never finished")
	}
	waitThreadGone(t, db, id)

	var orphanMax, orphanN, replayMin int64
	if err := db.QueryRow(`SELECT COALESCE(MAX(event_id), 0), COUNT(*) FROM binlog_events
		WHERE JSON_EXTRACT(row_after, '$.amount') = 9.5`).Scan(&orphanMax, &orphanN); err != nil {
		t.Fatal(err)
	}
	if orphanN != 2 {
		t.Fatalf("setup: %d orphan rows landed, want 2 (the case this test measures did not happen)", orphanN)
	}
	if err := db.QueryRow(`SELECT MIN(event_id) FROM binlog_events
		WHERE start_pos >= 200 AND JSON_EXTRACT(row_after, '$.amount') <> 9.5`).Scan(&replayMin); err != nil {
		t.Fatal(err)
	}
	t.Logf("orphan rows: highest id %d; replay rows: lowest id %d", orphanMax, replayMin)
	if orphanMax >= replayMin {
		t.Fatalf("an orphan row got id %d, at or above the replay's first id %d: an update that reads by id would apply the old copy last", orphanMax, replayMin)
	}
}
