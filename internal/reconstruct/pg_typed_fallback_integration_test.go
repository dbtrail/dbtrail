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

// A chain that crosses the upgrade, through real updates and the check each
// pair passes before it is published (#3371): a file of text, as an older
// version wrote it, with a pair; the fold this version writes, its integer
// key stored as a number; a pair on that file. Each update reads as a
// rewrite does, and none is refused. Then the same with the last pair
// missing the row it replaces: refused, never published.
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
			at3 := f.at(21 * time.Minute)
			rep, got, _ := r.update(at3)
			if got["1"] != "one again" {
				t.Fatalf("1=%q, want the newest value", got["1"])
			}
			if _, there := got["2"]; there {
				t.Fatal("a deleted key is still there")
			}
			if lose != (rep.PGChainFault != "") {
				t.Fatalf("missing its row %v: the report's fault is %q", lose, rep.PGChainFault)
			}
		})
	}
}
