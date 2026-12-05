//go:build integration

package reconstruct_test

import (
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
}
