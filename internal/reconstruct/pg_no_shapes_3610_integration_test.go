//go:build integration

package reconstruct_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3610: a new PostgreSQL install before its first captured write. Capture
// records a table's shape with the first change it carries of it, so the
// index records none at all, and every update used to fail on loading the
// shapes; the first failure was answered with a full read of the source.
// With no shape and no change, each table is published from the shape its
// own file records, as a single table with no shape already was.
func TestReconstructTables_PGIndexWithNoShapeYet_3610(t *testing.T) {
	f := newPGFixture(t)
	// No shape of any table: nothing has been written since capture began.
	testutil.MustExec(t, f.db, "DELETE FROM schema_snapshots")
	root := t.TempDir()
	rows := [][2]string{{"1", "paid"}, {"5", "keep"}}
	f.baseline(root, f.at(10*time.Minute), 0x500, "", rows...)
	// Capture is running and has confirmed a position past the file, with
	// nothing to index.
	f.checkpoint(0x600)

	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	at1 := f.at(20 * time.Minute)
	got, _, reps, err := f.run(root, pgRun{at: at1, carry: true})
	if err != nil {
		t.Fatalf("an update over an index with no shape yet: %v", err)
	}
	if len(reps) != 1 || !reps[0].PG || reps[0].EventsApplied != 0 || !sameRows(got, map[string]string{"1": "paid", "5": "keep"}) {
		t.Fatalf("first update: reports %d, rows %v; want the table published with its rows and no change applied", len(reps), got)
	}

	// The next update, still with no write: carried forward like any table
	// with no change, the same file.
	f.checkpoint(0x700)
	at2 := f.at(30 * time.Minute)
	got, _, reps, err = f.run(root, pgRun{at: at2, carry: true, chainFloor: f.base})
	if err != nil {
		t.Fatalf("the second update: %v", err)
	}
	if !reps[0].CarriedForward || !sameRows(got, map[string]string{"1": "paid", "5": "keep"}) {
		t.Fatalf("second update: carried %v rows %v; want the previous file", reps[0].CarriedForward, got)
	}
	if !f.sameFile(f.tableFile(root, at1), f.tableFile(root, at2)) {
		t.Fatal("the carried file is not the previous snapshot's file")
	}

	// Two updates in the same state: each line is said once at Info, the
	// table's again only at Debug.
	var runInfo, tableInfo, tableDebug int
	for _, line := range strings.Split(logs.String(), "\n") {
		switch {
		case strings.Contains(line, "the index records no table shape yet") && strings.Contains(line, "level=INFO"):
			runInfo++
		case strings.Contains(line, "the index records no shape of this table") && strings.Contains(line, "table=orders"):
			if strings.Contains(line, "level=INFO") {
				tableInfo++
			} else if strings.Contains(line, "level=DEBUG") {
				tableDebug++
			}
		}
	}
	if runInfo != 1 || tableInfo != 1 || tableDebug != 1 {
		t.Fatalf("over two updates: run notice at Info %d, table line at Info %d and at Debug %d; want 1, 1 and 1:\n%s",
			runInfo, tableInfo, tableDebug, logs.String())
	}
}

// A change in an index with no shape at all is refused as before, per table:
// it was captured under a shape no file says. The run does not go on as if
// nothing changed.
func TestReconstructTables_PGIndexWithNoShapeButAChange_3610(t *testing.T) {
	f := newPGFixture(t)
	testutil.MustExec(t, f.db, "DELETE FROM schema_snapshots")
	root := t.TempDir()
	f.baseline(root, f.at(10*time.Minute), 0x500, "", [2]string{"1", "paid"})
	f.event(0x600, 12*time.Minute, 2, "1", s("late"))
	f.checkpoint(0x600)
	_, _, _, err := f.run(root, pgRun{at: f.at(20 * time.Minute), carry: true})
	if err == nil || !strings.Contains(err.Error(), "not found in") {
		t.Fatalf("an update over a change with no shape in an index with none: %v; want the refusal", err)
	}
}
