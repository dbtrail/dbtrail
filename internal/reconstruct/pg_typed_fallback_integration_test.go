//go:build integration

package reconstruct_test

import (
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// An update that folds a table's chain into its file, whose typed write
// fails for a reason that is not a value, writes the table as text with
// the right rows, and the table's report says so; the update before it,
// typed, says nothing.
func TestReconstructTables_PGTypedFoldFallbackIsReported(t *testing.T) {
	reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
	folds := reconstruct.CountPGFoldsByEngine(t, true)
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x700)
	rep, _, _ := r.update(f.at(14 * time.Minute))
	if rep.PGTypedFallback != "" {
		t.Fatalf("an update that wrote nothing as text reports %q", rep.PGTypedFallback)
	}
	// The chain is past its age: this update folds it, and the fold's
	// typed write fails.
	f.event(0x800, 15*time.Minute, 2, "1", s("one again"))
	f.checkpoint(0x800)
	reconstruct.FailPGTypedWrites(t)
	rep, got, _ := r.update(f.at(18 * time.Minute))
	if *folds != 1 || got["1"] != "one again" {
		t.Fatalf("%d folds by the engine, 1=%q; want the chain folded and the newest value", *folds, got["1"])
	}
	if !strings.Contains(rep.PGTypedFallback, "folded with every column as text") {
		t.Fatalf("the report of a table folded as text says %q", rep.PGTypedFallback)
	}
}

// A chain that crosses the upgrade, through real updates and the check a
// chain passes before it is folded (#3362): a file of text, as an older
// version wrote it, with a pair; the fold this version writes, its integer
// key stored as a number; a pair on that file, and the fold of the two. Each
// update reads as a rewrite does. Then the same with the pair on the typed
// file missing the row it replaces: the fold that ends its chain is thrown
// away, and the table is written row by row.
func TestReconstructTables_PGChainAcrossTheUpgrade(t *testing.T) {
	for _, lose := range []bool{false, true} {
		t.Run(map[bool]string{false: "sound", true: "a pair on the typed file misses its row"}[lose], func(t *testing.T) {
			reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
			folds := reconstruct.CountPGFoldsByEngine(t, true)
			r := newChainRig(t)
			f := r.f
			// A pair on the file of text. It deletes the fixture's one key
			// that is not a whole number ("x|y"), so the fold that ends
			// the chain can store the integer key as a number.
			f.event(0x700, 12*time.Minute, 2, "1", s("one"))
			f.eventKey(0x710, 13*time.Minute, 3, `x\|y`, "x|y", nil)
			f.checkpoint(0x710)
			rep, _, _ := r.update(f.at(14 * time.Minute))
			if rep.PGChainFault != "" || r.pairs(f.at(14*time.Minute)) == 0 {
				t.Fatalf("the pair on the file of text: fault %q, %d pairs", rep.PGChainFault, r.pairs(f.at(14*time.Minute)))
			}
			// The chain past its age: folded by this version, typed.
			f.event(0x800, 15*time.Minute, 2, "3", s("three"))
			f.checkpoint(0x800)
			at2 := f.at(18 * time.Minute)
			rep, _, _ = r.update(at2)
			if rep.PGChainFault != "" || *folds != 1 {
				t.Fatalf("the fold: fault %q, %d folds", rep.PGChainFault, *folds)
			}
			md, err := baseline.ReadParquetMetadata(r.f.tableFile(r.on, at2))
			if err != nil {
				t.Fatal(err)
			}
			l, err := baseline.ParsePGTypedColumns(md.PGTypedColumns)
			if err != nil || len(l.Key) != 1 || l.Key[0] != "id" {
				t.Fatalf("the folded file's list %q reads as %+v, %v; want its key id under \"key\" (the report: typed fallback %q)", md.PGTypedColumns, l, err, rep.PGTypedFallback)
			}
			// A pair on the file with its key stored as a number.
			f.event(0x900, 19*time.Minute, 2, "1", s("one again"))
			f.event(0x910, 20*time.Minute, 3, "2", nil)
			f.checkpoint(0x910)
			if lose {
				reconstruct.LosePGPositionOnce(t, "1")
			}
			// The pair's update, in the folder with deltas on alone: one that
			// missed its row reads with that key twice until its chain ends.
			at3 := f.at(21 * time.Minute)
			if _, _, _, err := f.run(r.on, pgRun{at: at3, carry: true, chainFloor: f.base}); err != nil {
				t.Fatal(err)
			}
			if r.pairs(at3) != 1 {
				t.Fatalf("%d pairs on the typed file; want 1", r.pairs(at3))
			}
			reconstruct.SetPGChainMaxAge(t, time.Minute)
			f.event(0xa00, 22*time.Minute, 2, "3", s("three again"))
			f.checkpoint(0xa00)
			at4 := f.at(24 * time.Minute)
			rep, got, _ := r.update(at4)
			r.checkWrittenInFull(at4, rep, got)
			if got["1"] != "one again" || got["3"] != "three again" {
				t.Fatalf("1=%q 3=%q, want the newest values", got["1"], got["3"])
			}
			if _, there := got["2"]; there {
				t.Fatal("a deleted key is still there")
			}
			if want := map[bool]int{false: 2, true: 1}[lose]; *folds != want {
				t.Fatalf("missing its row %v: %d folds by the engine, want %d", lose, *folds, want)
			}
			if lose != (rep.PGChainFault != "") {
				t.Fatalf("missing its row %v: the report's fault is %q", lose, rep.PGChainFault)
			}
		})
	}
}

// Updates with PGSortedCopyEnv turned on, off and on again (#3392). On, the
// fold of a chain leaves the file in its key's order; a pair on that file,
// and the updates that carry it, leave it as it is with the switch off; the
// fold with it off and the one after with it on read as a rewrite does. The
// folder with deltas off, which is written row by row at every update, says
// the same. A sort that fails is in the table's report.
func TestReconstructTables_PGSortedCopyTurnedOnAndOff(t *testing.T) {
	reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
	folds := reconstruct.CountPGFoldsByEngine(t, true)
	r := newChainRig(t)
	f := r.f
	inOrder := func(at time.Time) bool { return reconstruct.PGFileInKeyOrder(t, f.tableFile(r.on, at)) }
	// Without the key that is not a whole number, the file stores it typed.
	f.eventKey(0x700, 12*time.Minute, 3, `x\|y`, "x|y", nil)
	f.event(0x710, 12*time.Minute, 1, "5000", s("new"))
	f.event(0x720, 12*time.Minute, 1, "-4", s("negative"))
	f.checkpoint(0x720)
	t.Setenv(reconstruct.PGSortedCopyEnv, "1")
	r.update(f.at(14 * time.Minute))
	f.event(0x800, 15*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x800)
	at2 := f.at(18 * time.Minute)
	rep, _, _ := r.update(at2)
	if *folds != 1 || rep.PGSortFallback != "" || !inOrder(at2) {
		t.Fatalf("on: %d folds, %q, in order %v", *folds, rep.PGSortFallback, inOrder(at2))
	}
	// Off: a pair on it, the file as it is.
	t.Setenv(reconstruct.PGSortedCopyEnv, "0")
	f.event(0x900, 19*time.Minute, 2, "3", s("three"))
	f.event(0x910, 19*time.Minute, 1, "-9", s("nine under"))
	f.checkpoint(0x910)
	at3 := f.at(20 * time.Minute)
	r.update(at3)
	if r.pairs(at3) != 1 || !f.sameFile(f.tableFile(r.on, at2), f.tableFile(r.on, at3)) {
		t.Fatalf("off: %d pairs; the file carried %v", r.pairs(at3), f.sameFile(f.tableFile(r.on, at2), f.tableFile(r.on, at3)))
	}
	f.event(0xa00, 23*time.Minute, 2, "2", s("two"))
	f.checkpoint(0xa00)
	at4 := f.at(26 * time.Minute)
	if rep, _, _ = r.update(at4); *folds != 2 || inOrder(at4) {
		t.Fatalf("off: %d folds, in order %v: the new key -9 is written last", *folds, inOrder(at4))
	}
	// On again, with a sort that fails, then one that does not.
	t.Setenv(reconstruct.PGSortedCopyEnv, "on")
	f.event(0xb00, 27*time.Minute, 2, "2", s("two again"))
	f.checkpoint(0xb00)
	r.update(f.at(28 * time.Minute))
	f.event(0xc00, 31*time.Minute, 2, "3", s("three again"))
	f.checkpoint(0xc00)
	at6 := f.at(35 * time.Minute)
	t.Run("a sort that fails", func(t *testing.T) {
		reconstruct.FailPGSorts(t)
		if rep, _, _ = r.update(at6); *folds != 3 || inOrder(at6) || !strings.Contains(rep.PGSortFallback, "turned off for this test") || rep.PGTypedFallback != "" {
			t.Fatalf("%d folds, in order %v, %q, %q", *folds, inOrder(at6), rep.PGSortFallback, rep.PGTypedFallback)
		}
	})
	f.event(0xd00, 36*time.Minute, 2, "2", s("two, once more"))
	f.checkpoint(0xd00)
	r.update(f.at(37 * time.Minute))
	f.event(0xe00, 40*time.Minute, 2, "3", s("three, once more"))
	f.checkpoint(0xe00)
	at8 := f.at(44 * time.Minute)
	if rep, _, _ = r.update(at8); *folds != 4 || rep.PGSortFallback != "" || !inOrder(at8) {
		t.Fatalf("on again: %d folds, %q, in order %v", *folds, rep.PGSortFallback, inOrder(at8))
	}
}
