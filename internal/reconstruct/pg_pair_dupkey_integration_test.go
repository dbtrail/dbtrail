//go:build integration

package reconstruct_test

import (
	"bytes"
	"log/slog"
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
func TestReconstructTables_PGPairFoldDuplicateKeyThisWindow(t *testing.T) {
	for _, index := range []string{"", "0"} {
		t.Run("key index "+map[string]string{"": "on", "0": "off"}[index], func(t *testing.T) {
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
			f.event(0x800, 15*time.Minute, 2, "3", s("three"))
			f.event(0x810, 16*time.Minute, 2, "1", s("one again"))
			f.checkpoint(0x810)
			logs := dupLogs(t)
			reconstruct.LosePGPositionOnce(t, "3")
			at2 := f.at(18 * time.Minute)
			rep, got, _ = r.update(at2)
			r.checkWrittenInFull(at2, rep, got)
			if *folds != 0 || got["3"] != "three" || got["1"] != "one again" {
				t.Fatalf("%d folds by the engine, 3=%q 1=%q; want the fold thrown away and the newest values", *folds, got["3"], got["1"])
			}
			line := logs.String()
			for _, want := range []string{"would hold some keys more than once; the fold is thrown away and the table is written row by row instead",
				"table=orders", "duplicate_keys=1", "extra_rows=1"} {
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
func TestReconstructTables_PGPairFoldDuplicateKeyEarlierPair(t *testing.T) {
	reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
	folds := reconstruct.CountPGFoldsByEngine(t, true)
	r := newChainRig(t)
	f := r.f

	// Pair 0 misses the file's row of key 1.
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.event(0x710, 13*time.Minute, 2, "2", s("two"))
	f.checkpoint(0x710)
	at1 := f.at(14 * time.Minute)
	reconstruct.SetPGTableDeltas(t, false)
	if _, _, _, err := f.run(r.off, pgRun{at: at1, carry: true, chainFloor: f.base}); err != nil {
		t.Fatal(err)
	}
	reconstruct.SetPGTableDeltas(t, true)
	reconstruct.LosePGPositionOnce(t, "1")
	if _, _, _, err := f.run(r.on, pgRun{at: at1, carry: true, chainFloor: f.base}); err != nil {
		t.Fatal(err)
	}
	if r.pairs(at1) != 1 {
		t.Fatalf("%d pairs after the first update; want the pair that missed a row", r.pairs(at1))
	}

	f.event(0x800, 15*time.Minute, 2, "3", s("three"))
	f.checkpoint(0x800)
	logs := dupLogs(t)
	at2 := f.at(18 * time.Minute)
	rep, got, _ := r.update(at2)
	r.checkWrittenInFull(at2, rep, got)
	if *folds != 0 || got["1"] != "one" || got["2"] != "two" || got["3"] != "three" {
		t.Fatalf("%d folds by the engine, 1=%q 2=%q 3=%q; want no fold and every change", *folds, got["1"], got["2"], got["3"])
	}
	// Every change since the file was read again, not only this window's.
	if rep.EventsApplied != 3 {
		t.Fatalf("%d events applied; want the 3 since the file", rep.EventsApplied)
	}
	line := logs.String()
	for _, want := range []string{
		"would hold some keys more than once; the fold is thrown away",
		"would hold some keys more than once; it is not used, and the table is written row by row from its file and every change since it",
		"table=orders", "duplicate_keys=1", "extra_rows=1"} {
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
