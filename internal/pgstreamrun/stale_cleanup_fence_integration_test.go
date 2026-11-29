//go:build integration

package pgstreamrun

import (
	"context"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// Run A claims the capture and stalls before its start cleanup. Run B takes
// over: it claims, indexes past A's position, saves that position (and so
// acknowledges it to the slot). A's cleanup then lands. It must remove
// nothing, since PostgreSQL never sends B's rows again, and end A as a
// refused save does.
func TestIntegrationPGStaleStartCleanupRemovesNothing(t *testing.T) {
	ctx := context.Background()
	for name, dropOwner := range map[string]bool{"another run claimed since": false, "the owner row is gone": true} {
		t.Run(name, func(t *testing.T) {
			db := lockIndex(t)
			leftAt(t, db, 0x100, 1)
			a := mustClaim(t, db)
			if err := saveCheckpointPG(db, &pgStreamState{serverID: 91, owner: a, eventsIndexed: 1}, 0x100); err != nil {
				t.Fatal(err)
			}
			// A stalls here, between its claim and its cleanup. B takes over.
			b := mustClaim(t, db)
			leftAt(t, db, 0x200, 2)
			leftAt(t, db, 0x300, 3)
			if err := saveCheckpointPG(db, &pgStreamState{serverID: 91, owner: b, eventsIndexed: 3}, 0x300); err != nil {
				t.Fatalf("B's save: %v", err)
			}
			if dropOwner {
				testutil.MustExec(t, db, `DELETE FROM capture_owner`)
			}

			n, floor, err := deleteEventsPastCheckpointPG(ctx, db, a, 0x100)
			if err != errCaptureOwnerChanged {
				t.Errorf("A's late cleanup returned %v, want errCaptureOwnerChanged as is", err)
			}
			if n != 0 || floor != 0 {
				t.Errorf("A's late cleanup reported %d row(s) removed, event %d; want 0 and 0", n, floor)
			}
			if got := pgCount(t, db); got != 3 {
				t.Errorf("the index holds %d row(s) after A's late cleanup, want B's 3", got)
			}
			var pos uint64
			if err := db.QueryRow(`SELECT binlog_position FROM stream_state WHERE id = 1`).Scan(&pos); err != nil {
				t.Fatal(err)
			}
			if pos != 0x300 {
				t.Errorf("the saved position is %X after A's late cleanup, want B's 300", pos)
			}
		})
	}
}

// The cleanup holds the owner row until its DELETE commits: a run that claims
// while the DELETE is still running waits for it, and then finds the rows
// past the position gone, not removed after it started indexing.
func TestIntegrationPGStartCleanupHoldsTheOwnerUntilItCommits(t *testing.T) {
	db := lockIndex(t)
	ctx := context.Background()
	leftAt(t, db, 0x100, 1)
	leftAt(t, db, 0x200, 2) // past the position: the cleanup removes it
	a := mustClaim(t, db)
	if err := saveCheckpointPG(db, &pgStreamState{serverID: 91, owner: a, eventsIndexed: 1}, 0x100); err != nil {
		t.Fatal(err)
	}

	// Another transaction holds the rows, so the DELETE waits on it after
	// the owner check.
	blocker, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = blocker.Rollback() })
	if _, err := blocker.Exec(`SELECT event_id FROM binlog_events FOR UPDATE`); err != nil {
		t.Fatal(err)
	}

	prev := beforeWrite
	t.Cleanup(func() { beforeWrite = prev })
	checked := make(chan struct{})
	beforeWrite = func(step string) {
		if step == "cleanup" {
			close(checked)
		}
	}
	type result struct {
		n   int64
		err error
	}
	cleaned := make(chan result, 1)
	go func() {
		n, _, err := deleteEventsPastCheckpointPG(ctx, db, a, 0x100)
		cleaned <- result{n, err}
	}()
	select {
	case <-checked:
	case r := <-cleaned:
		t.Fatalf("the cleanup returned %d, %v before its DELETE", r.n, r.err)
	case <-time.After(10 * time.Second):
		t.Fatal("the cleanup never reached its DELETE")
	}
	time.Sleep(200 * time.Millisecond) // the DELETE is now waiting on blocker

	claimed := make(chan error, 1)
	go func() {
		_, err := claimCaptureOwner(ctx, db)
		claimed <- err
	}()
	select {
	case err := <-claimed:
		t.Fatalf("run B's claim went through (%v) while run A's cleanup was still deleting", err)
	case <-time.After(500 * time.Millisecond):
	}
	if err := blocker.Rollback(); err != nil {
		t.Fatal(err)
	}
	r := <-cleaned
	if r.err != nil || r.n != 1 {
		t.Fatalf("the cleanup removed %d row(s), %v; want the 1 past 100", r.n, r.err)
	}
	if err := <-claimed; err != nil {
		t.Fatal(err)
	}
	if got := pgCount(t, db); got != 1 {
		t.Errorf("after B's claim the index holds %d row(s), want the 1 at the position", got)
	}
	if _, _, err := deleteEventsPastCheckpointPG(ctx, db, a, 0x100); err != errCaptureOwnerChanged {
		t.Errorf("A's cleanup after B's claim returned %v, want errCaptureOwnerChanged", err)
	}
}
