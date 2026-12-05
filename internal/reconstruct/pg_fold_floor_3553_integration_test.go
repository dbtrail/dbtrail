//go:build integration

package reconstruct_test

import (
	"context"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// #3553: an update of a PostgreSQL copy leaves where its search for the first
// change past its point ended, for the next update to start from.
func TestReconstructTables_PGFoldLeavesAFloor_3553(t *testing.T) {
	reconstruct.SetPGTableDeltas(t, false)
	reconstruct.ResetPGCutFloors()
	t.Cleanup(reconstruct.ResetPGCutFloors)
	f := newPGFixture(t)
	root := t.TempDir()
	f.baseline(root, f.at(10*time.Minute), 0x500, "", [2]string{"1", "paid"})
	f.other(0x600, 12*time.Minute)
	if _, _, _, err := f.run(root, pgRun{at: f.at(20 * time.Minute), carry: true, chainFloor: f.base}); err != nil {
		t.Fatal(err)
	}
	if n := reconstruct.PGCutFloorsHeld(); n != 1 {
		t.Fatalf("%d floors left by an update, want 1", n)
	}
	// The next update starts from that floor. The first change after it is
	// stamped past the update's point, the one after that before it: the
	// run must stop before the first, where a search from the start of the
	// hour stops.
	f.other(0x650, 25*time.Minute)
	f.other(0x660, 23*time.Minute)
	at := f.at(24 * time.Minute)
	if _, _, _, err := f.run(root, pgRun{at: at, carry: true, chainFloor: f.base}); err != nil {
		t.Fatal(err)
	}
	cut, found := f.runCut3084(root, at)
	if !found {
		t.Fatal("the second update recorded no run cut")
	}
	want, err := reconstruct.PGRunNextNoFloor(context.Background(), f.db, at)
	if err != nil {
		t.Fatal(err)
	}
	if want != 0x650 || cut.LSN != want {
		t.Fatalf("the second update ends with the next one starting at %X; a search from the start of the hour says %X (want 650)", cut.LSN, want)
	}
}
