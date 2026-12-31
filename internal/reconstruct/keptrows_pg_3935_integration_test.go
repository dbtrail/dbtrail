//go:build integration

package reconstruct_test

import (
	"database/sql"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

func (f *pgFixture) kept(root string) string {
	f.t.Helper()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		f.t.Fatal(err)
	}
	defer duck.Close()
	var got string
	if err := duck.QueryRow("SELECT string_agg(id || '/' || status, ' ' ORDER BY id) FROM read_parquet('" +
		baseline.KeptGlob(root, "public", "orders") + "')").Scan(&got); err != nil {
		f.t.Fatal(err)
	}
	return got
}

// A PostgreSQL table updated by a chain of deltas keeps each deleted row once,
// and the ones an update without the option deleted: the time to read again
// starts at the last kept update, not at the chain's file, which is older.
func TestReconstructTables_PGKeepsDeletedRows_3935(t *testing.T) {
	reconstruct.SetPGTableDeltas(t, true)
	f := newPGFixture(t)
	root := t.TempDir()
	taken := f.at(10 * time.Minute)
	f.baseline(root, taken, 0x500, taken.Add(-time.Minute).Format(time.RFC3339), chainRows()...)
	f.other(0x600, 12*time.Minute)
	update := func(d time.Duration, keep bool) {
		t.Helper()
		if _, _, _, err := f.run(root, pgRun{at: f.at(d), carry: true, chainFloor: f.base, keep: keep}); err != nil {
			t.Fatal(err)
		}
		if len(f.pairFiles(root, f.at(d))) == 0 {
			t.Fatalf("the update at %s left no delta: this test is about a chain", d)
		}
	}
	f.event(0x700, 13*time.Minute, 3, "100", nil)
	f.checkpoint(0x700)
	update(14*time.Minute, true)
	if got := f.kept(root); got != "100/x" {
		t.Fatalf("kept %q", got)
	}
	f.event(0x800, 15*time.Minute, 3, "101", nil)
	f.checkpoint(0x800)
	update(18*time.Minute, false)
	f.event(0x900, 19*time.Minute, 3, "102", nil)
	f.checkpoint(0x900)
	update(22*time.Minute, true)
	if got := f.kept(root); got != "100/x 101/x 102/x" {
		t.Fatalf("after an update that kept nothing: kept %q", got)
	}
}
