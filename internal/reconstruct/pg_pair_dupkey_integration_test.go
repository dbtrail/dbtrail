//go:build integration

package reconstruct_test

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// dupLogs routes slog to a buffer for the test.
func dupLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

// checkWrittenInFull fails unless the snapshot at at is one table file and
// no pair, which holds one row per key: as many rows as the table reads
// with (got, a map of key to row).
func (r *chainRig) checkWrittenInFull(at time.Time, rep *reconstruct.TableReport, got map[string]string) {
	r.t.Helper()
	when := at.Format("15:04")
	if p := r.pairs(at); p != 0 || len(rep.Files) != 1 {
		r.t.Fatalf("at %s: %d pairs, files %v; want the table written in full, with no pair", when, p, rep.Files)
	}
	n, err := baseline.TableFileRows(r.f.tableFile(r.on, at))
	if err != nil {
		r.t.Fatal(err)
	}
	if n != int64(len(got)) || rep.RowsWritten != n {
		r.t.Fatalf("at %s the table file holds %d rows for %d keys (report: %d); a key is in it twice", when, n, len(got), rep.RowsWritten)
	}
}

// A chain that would hold a key twice is never published as a table: the
// window whose pair misses the row a change replaces (its .pgdead does not
// take the old row away) is the update that ends the chain. The engine's
// fold is thrown away, and the table is written row by row from its file
// and the chain before, which holds no key twice. With the key index off,
// the same: the check reads the files, not the index.
//
// The same for a delete: the window deletes key 3 and its pair misses the
// row, which would stay in the table.
func TestReconstructTables_PGPairFoldDuplicateKeyThisWindow(t *testing.T) {
	for _, tc := range []struct {
		name, index string
		del         bool
	}{{"change, key index on", "", false}, {"change, key index off", "0", false},
		{"delete, key index on", "", true}, {"delete, key index off", "0", true}} {
		index := tc.index
		t.Run(tc.name, func(t *testing.T) {
			if index != "" {
				t.Setenv(reconstruct.KeyIndexEnv, index)
			}
			reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
			folds := reconstruct.CountPGFoldsByEngine(t, true)
			r := newChainRig(t)
			f := r.f

			f.event(0x700, 12*time.Minute, 2, "1", s("one"))
			f.checkpoint(0x700)
			at1 := f.at(14 * time.Minute)
			rep, got, footer := r.update(at1)
			r.checkChain(at1, r.taken, 1, rep, got, footer)

			// The chain is past its age: this update ends it, and its own
			// pair misses the file's row of key 3.
			if tc.del {
				f.event(0x800, 15*time.Minute, 3, "3", nil)
			} else {
				f.event(0x800, 15*time.Minute, 2, "3", s("three"))
			}
			f.event(0x810, 16*time.Minute, 2, "1", s("one again"))
			f.checkpoint(0x810)
			logs := dupLogs(t)
			reconstruct.LosePGPositionOnce(t, "3")
			at2 := f.at(18 * time.Minute)
			rep, got, _ = r.update(at2)
			r.checkWrittenInFull(at2, rep, got)
			three, there := got["3"]
			if *folds != 0 || got["1"] != "one again" || (tc.del && there) || (!tc.del && three != "three") {
				t.Fatalf("%d folds by the engine, 3=%q (there %v) 1=%q; want the fold thrown away and the newest values", *folds, three, there, got["1"])
			}
			counts := []string{"duplicate_keys=1", "extra_rows=1", "deleted_keys_kept=0"}
			if tc.del {
				counts = []string{"duplicate_keys=0", "deleted_keys_kept=1", "deleted_rows_kept=1"}
			}
			line := logs.String()
			for _, want := range append([]string{"the fold is thrown away and the table is written row by row instead",
				"may have shown rows too many or rows already deleted",
				"table=orders"}, counts...) {
				if !strings.Contains(line, want) {
					t.Fatalf("the log does not say %q:\n%s", want, line)
				}
			}
		})
	}
}

// The pair that missed the row is one an update before wrote, and was
// published: the chain before this update holds the key twice too, so the
// table is not written from it either. It is written row by row from its
// file and every change since the file, and no pair is written beside it
// again (a pair would find its rows the way the one that missed a row did).
//
// The same for a delete an update before wrote: the row it missed is still
// in the chain before this update.
func TestReconstructTables_PGPairFoldDuplicateKeyEarlierPair(t *testing.T) {
	for _, del := range []bool{false, true} {
		t.Run(map[bool]string{false: "change", true: "delete"}[del], func(t *testing.T) { pgPairFoldFaultEarlierPair(t, del) })
	}
}

func pgPairFoldFaultEarlierPair(t *testing.T, del bool) {
	reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
	folds := reconstruct.CountPGFoldsByEngine(t, true)
	r := newChainRig(t)
	f := r.f

	// Pair 0 misses the file's row of key 1.
	if del {
		f.event(0x700, 12*time.Minute, 3, "1", nil)
	} else {
		f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	}
	f.event(0x710, 13*time.Minute, 2, "2", s("two"))
	f.checkpoint(0x710)
	at1 := f.at(14 * time.Minute)
	reconstruct.SetPGTableDeltas(t, false)
	if _, _, _, err := f.run(r.off, pgRun{at: at1, carry: true, chainFloor: f.base}); err != nil {
		t.Fatal(err)
	}
	reconstruct.SetPGTableDeltas(t, true)
	reconstruct.LosePGPositionOnce(t, "1")
	// Published unchecked but marked checked: only the fold's and the slow
	// path's own checks are left to find it.
	reconstruct.SkipPGPairCheckKeepMark(t)
	if _, _, _, err := f.run(r.on, pgRun{at: at1, carry: true, chainFloor: f.base}); err != nil {
		t.Fatal(err)
	}
	reconstruct.WithoutPGPairCheckOff(t)
	if r.pairs(at1) != 1 {
		t.Fatalf("%d pairs after the first update; want the pair that missed a row", r.pairs(at1))
	}

	f.event(0x800, 15*time.Minute, 2, "3", s("three"))
	f.checkpoint(0x800)
	logs := dupLogs(t)
	at2 := f.at(18 * time.Minute)
	rep, got, _ := r.update(at2)
	r.checkWrittenInFull(at2, rep, got)
	one, there := got["1"]
	if *folds != 0 || got["2"] != "two" || got["3"] != "three" || (del && there) || (!del && one != "one") {
		t.Fatalf("%d folds by the engine, 1=%q (there %v) 2=%q 3=%q; want no fold and every change", *folds, one, there, got["2"], got["3"])
	}
	// Every change since the file was read again, not only this window's.
	if rep.EventsApplied != 3 {
		t.Fatalf("%d events applied; want the 3 since the file", rep.EventsApplied)
	}
	line := logs.String()
	counts := []string{"duplicate_keys=1", "extra_rows=1"}
	if del {
		counts = []string{"deleted_keys_kept=1", "deleted_rows_kept=1"}
	}
	for _, want := range append([]string{
		"the fold is thrown away and the table is written row by row instead",
		"it is not used, and the table is written row by row from its file and every change since it",
		"since the pair that went wrong may have shown rows too many or rows already deleted",
		"table=orders"}, counts...) {
		if !strings.Contains(line, want) {
			t.Fatalf("the log does not say %q:\n%s", want, line)
		}
	}

	// The next update starts a chain beside the new file, as after any
	// table written in full.
	f.event(0x900, 19*time.Minute, 2, "4", s("four"))
	f.checkpoint(0x900)
	at3 := f.at(20 * time.Minute)
	rep, got, footer := r.update(at3)
	r.checkChain(at3, at2, 1, rep, got, footer)
}

// A key deleted by one pair and put back by a later one is in the table
// once, as the later pair left it: the fold is the engine's, with no warning.
func TestReconstructTables_PGPairFoldDeletedAndPutBack(t *testing.T) {
	reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
	folds := reconstruct.CountPGFoldsByEngine(t, true)
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 3, "1", nil)
	f.checkpoint(0x700)
	at1 := f.at(14 * time.Minute)
	rep, got, footer := r.update(at1)
	r.checkChain(at1, r.taken, 1, rep, got, footer)
	f.event(0x800, 15*time.Minute, 1, "1", s("back"))
	f.checkpoint(0x800)
	logs := dupLogs(t)
	at2 := f.at(18 * time.Minute)
	rep, got, _ = r.update(at2)
	r.checkWrittenInFull(at2, rep, got)
	if *folds != 1 || got["1"] != "back" {
		t.Fatalf("%d folds by the engine, 1=%q; want the engine's fold and the key back", *folds, got["1"])
	}
	if strings.Contains(logs.String(), "more than once") {
		t.Fatalf("a warning for a chain that holds every key rightly:\n%s", logs)
	}
}

// A fold whose rows do not meet the count the chain carried is not
// published: it is a chain that does not say what the table holds. The
// table is written row by row instead, and the engine's file is gone.
func TestReconstructTables_PGPairFoldCountOff(t *testing.T) {
	reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
	skewed := reconstruct.SkewPGFoldTotal(t)
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x700)
	at1 := f.at(14 * time.Minute)
	rep, got, footer := r.update(at1)
	r.checkChain(at1, r.taken, 1, rep, got, footer)
	f.event(0x800, 15*time.Minute, 2, "3", s("three"))
	f.checkpoint(0x800)
	logs := dupLogs(t)
	at2 := f.at(18 * time.Minute)
	rep, got, _ = r.update(at2)
	r.checkWrittenInFull(at2, rep, got)
	if *skewed != 1 || rep.DeltaCompacted == "" {
		t.Fatalf("%d folds by the engine, reason %q; want the one fold, thrown away, and the table written from the file and the delta", *skewed, rep.DeltaCompacted)
	}
	for _, want := range []string{"could not be folded into its file by the engine; the table is written row by row instead", "and the delta recorded"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("the log does not say %q:\n%s", want, logs)
		}
	}
	for _, n := range r.f.pairFiles(r.on, at2) {
		t.Fatalf("%s is left in the snapshot folder", n)
	}
	entries, err := os.ReadDir(filepath.Dir(r.f.tableFile(r.on, at2)))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), ".tmp") {
			t.Fatalf("%s is left in the snapshot folder", e.Name())
		}
	}
}
