//go:build integration

package reconstruct_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// The full-table fold of a PostgreSQL table, run the way a refresh runs it,
// holds the rows it changes as bytes (#3447), and the table it writes holds
// those rows: the inserted one and the updated one.
func TestReconstructTables_PGHoldsRowsAsBytes_3447(t *testing.T) {
	var put atomic.Int64
	defer reconstruct.CountPGRowsPutAwayForTest(&put)()
	f := newPGFixture(t)
	snap := f.at(10 * time.Minute)
	f.event(0x600, 9*time.Minute+30*time.Second, 2, "1", s("racer"))
	f.event(0x700, 15*time.Minute, 1, "3", s("newbie"))
	f.event(0x700, 15*time.Minute, 3, "2", nil)
	f.checkpoint(0x900)
	root := t.TempDir()
	f.baseline(root, snap, 0x500, "", [2]string{"1", "paid"}, [2]string{"2", "open"}, [2]string{"5", "keep"})
	at := f.at(30 * time.Minute)
	got, _, _, err := f.run(root, pgRun{at: at})
	if err != nil {
		t.Fatalf("fold to %s: %v", at, err)
	}
	if want := map[string]string{"1": "racer", "3": "newbie", "5": "keep"}; !sameRows(got, want) {
		t.Fatalf("rows at %s = %v, want %v", at, got, want)
	}
	if n := put.Load(); n < 2 {
		t.Fatalf("the fold held %d rows as bytes, want at least 2 (the update of 1 and the insert of 3)", n)
	}
}
