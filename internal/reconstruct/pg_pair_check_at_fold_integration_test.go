//go:build integration

package reconstruct_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// onlyRigWarnings fails on any warning in logs but the two the rig gives
// whatever the chain: its capture stops before the run's point, and its
// index holds no event between the snapshot and the first change.
func onlyRigWarnings(t *testing.T, logs string) {
	t.Helper()
	for _, l := range strings.Split(logs, "\n") {
		// The rig's table declares id integer and holds the key "x|y"
		// (pairRows): a rewrite of it cannot store the key as a number
		// (#3383), and is written as text by rule, which it says.
		if strings.Contains(l, "level=WARN") && !strings.Contains(l, "capture is behind the requested point") &&
			!strings.Contains(l, "possible gap between baseline and this table's first indexed event") &&
			!strings.Contains(l, "has no single spelling for; it is written with every column as text") {
			t.Fatalf("a warning on a chain with no fault: %s", l)
		}
	}
}

// pairMarked is whether any file of a pair beside the table of the snapshot
// at at, in root, says its keys were checked before it was published.
func pairMarked(t *testing.T, f *pgFixture, root string, at time.Time) bool {
	t.Helper()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	marked := false
	for _, n := range f.pairFiles(root, at) {
		md, err := pgdelta.Footer(context.Background(), duck, filepath.Join(filepath.Dir(f.tableFile(root, at)), n))
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := md["bintrail.pgdelta_keys_checked"]; ok {
			marked = true
		}
	}
	return marked
}

// The check of a chain's keys reads the file's key columns whole, 43 of the
// 61 seconds an update of a 60-million-row table took on 4 vCPUs under load
// (#3392), so no update runs it but the one that ends a chain: not the first
// pair, not one in the middle, not one on a chain an earlier version wrote
// (0.154.1's pairs say nothing of the check, as this version's do; 0.155.0's
// say they passed it), and not a table carried forward. A pair not checked
// does not say it was.
func TestReconstructTables_PGUpdatesDoNotCheckKeys(t *testing.T) {
	for _, mark := range []bool{false, true} {
		t.Run(map[bool]string{false: "pairs as this version and 0.154.1 write them", true: "a first pair as 0.155.0 writes it"}[mark], func(t *testing.T) {
			checks := reconstruct.CountPGChainChecks(t)
			folds := reconstruct.CountPGFoldsByEngine(t, true)
			r := newChainRig(t)
			f := r.f
			logs := dupLogs(t)
			none := func(when string) {
				t.Helper()
				if *checks != 0 {
					t.Fatalf("%s: the chain's keys were checked %d times; want none before the chain ends", when, *checks)
				}
			}
			f.event(0x700, 12*time.Minute, 2, "1", s("one"))
			f.checkpoint(0x700)
			at1 := f.at(14 * time.Minute)
			rep, got, footer := r.update(at1)
			r.checkChain(at1, r.taken, 1, rep, got, footer)
			none("the first pair")
			if pairMarked(t, f, r.on, at1) {
				t.Fatal("a pair that was not checked says it was")
			}
			if mark {
				dir := filepath.Dir(f.tableFile(r.on, at1))
				for _, n := range f.pairFiles(r.on, at1) {
					reconstruct.MarkPGPairKeysChecked(t, filepath.Join(dir, n))
				}
				if err := baselineintegrity.WriteManifest(filepath.Dir(dir)); err != nil {
					t.Fatal(err)
				}
				if !pairMarked(t, f, r.on, at1) {
					t.Fatal("the pair is not marked as 0.155.0 marks it")
				}
			}

			// Carried forward, on the first pair as that version left it.
			at2 := f.at(16 * time.Minute)
			rep, _, _ = r.update(at2)
			if !rep.CarriedForward || r.pairs(at2) != 1 {
				t.Fatalf("carried %v, %d pairs; want the file and its pair carried", rep.CarriedForward, r.pairs(at2))
			}
			none("a table carried forward")

			// A pair on that chain, and one in the middle after it.
			lsn, minute := uint64(0x800), 17*time.Minute
			for i := 2; i <= 9; i++ {
				f.event(lsn, minute, 2, "1", s("again"))
				f.event(lsn+0x10, minute, 2, string(rune('2'+i%5)), s("touched"))
				f.checkpoint(lsn + 0x10)
				at := f.at(minute + time.Minute)
				rep, got, footer = r.update(at)
				r.checkChain(at, r.taken, i, rep, got, footer)
				none("a pair on a chain")
				if _, marked := footer["bintrail.pgdelta_keys_checked"]; marked {
					t.Fatal("a pair that was not checked says it was")
				}
				lsn, minute = lsn+0x100, minute+2*time.Minute
			}
			carried := f.at(minute)
			rep, _, _ = r.update(carried)
			if !rep.CarriedForward || r.pairs(carried) != 9 {
				t.Fatalf("carried %v, %d pairs; want the file and its 9 pairs carried", rep.CarriedForward, r.pairs(carried))
			}
			none("a chain of 9 pairs carried forward")
			onlyRigWarnings(t, logs.String())

			// The update that ends the chain checks it, once.
			reconstruct.SetPGChainMaxAge(t, time.Minute)
			f.event(lsn, minute+time.Minute, 2, "3", s("three"))
			f.checkpoint(lsn)
			end := f.at(minute + 2*time.Minute)
			rep, got, _ = r.update(end)
			r.checkWrittenInFull(end, rep, got)
			if *checks != 1 || *folds != 1 || rep.PGChainFault != "" {
				t.Fatalf("%d checks, %d folds, fault %q; want the fold that ends the chain, checked once", *checks, *folds, rep.PGChainFault)
			}
		})
	}
}

// A pair whose .pgdead misses a row it replaces or deletes is published, and
// so are the updates after it, a table carried forward among them, however
// old the chain: until a change of the table meets a chain that is over.
// That update throws the fold away and writes the table row by row, one row
// per key, and its report, its outcome and its log say so; the update after
// it starts a chain beside the new file. Were an update before the end to
// check the keys, through whatever call, it would refuse the pair here.
func TestReconstructTables_PGFaultyPairStaysUntilTheChainEnds(t *testing.T) {
	for _, tc := range []struct {
		name string
		// before is how many healthy pairs the chain has before the one
		// that misses a row.
		before int
		del    bool
	}{
		{name: "the first pair, a change"}, {name: "the first pair, a delete", del: true},
		{name: "a pair in the middle, a change", before: 2}, {name: "a pair in the middle, a delete", before: 2, del: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			folds := reconstruct.CountPGFoldsByEngine(t, true)
			r := newChainRig(t)
			f := r.f
			logs := dupLogs(t)
			lsn, minute := uint64(0x700), 12*time.Minute
			for i := 0; i < tc.before; i++ {
				f.event(lsn, minute, 2, "1", s("one"))
				f.checkpoint(lsn)
				r.update(f.at(minute + time.Minute))
				lsn, minute = lsn+0x100, minute+2*time.Minute
			}
			// Only in the folder with deltas on: what it reads with a pair
			// that missed a row is not what a rewrite gives.
			on := func(pairs int, carried bool) {
				t.Helper()
				at := f.at(minute + time.Minute)
				reconstruct.SetPGTableDeltas(t, true)
				_, _, reps, err := f.run(r.on, pgRun{at: at, carry: true, chainFloor: f.base})
				if err != nil {
					t.Fatal(err)
				}
				if r.pairs(at) != pairs || reps[0].CarriedForward != carried || reps[0].PGChainFault != "" {
					t.Fatalf("%d pairs, carried %v, fault %q; want %d, %v and none", r.pairs(at), reps[0].CarriedForward, reps[0].PGChainFault, pairs, carried)
				}
				lsn, minute = lsn+0x100, minute+2*time.Minute
			}
			if tc.del {
				f.event(lsn, minute, 3, "3", nil)
			} else {
				f.event(lsn, minute, 2, "3", s("three"))
			}
			f.checkpoint(lsn)
			reconstruct.LosePGPositionOnce(t, "3")
			on(tc.before+1, false)
			f.event(lsn, minute, 2, "4", s("four"))
			f.checkpoint(lsn)
			on(tc.before+2, false)
			// Past its age, and no change of the table: carried as it is.
			reconstruct.SetPGChainMaxAge(t, time.Minute)
			on(tc.before+2, true)
			if strings.Contains(logs.String(), "level=ERROR") {
				t.Fatalf("an update before the chain ends logged an error:\n%s", logs)
			}

			f.event(lsn, minute, 2, "1", s("one last"))
			f.checkpoint(lsn)
			at := f.at(minute + time.Minute)
			rep, got, _ := r.update(at)
			r.checkWrittenInFull(at, rep, got)
			if three, there := got["3"]; tc.del == there || (!tc.del && three != "three") || got["4"] != "four" || got["1"] != "one last" || *folds != 0 {
				t.Fatalf("3=%q (there %v) 4=%q 1=%q, %d folds", three, there, got["4"], got["1"], *folds)
			}
			want := "hold 1 key more than once (1 row too many)"
			if tc.del {
				want = "still hold 1 key the delta deletes (1 row)"
			}
			if !strings.Contains(rep.PGChainFault, want) || !strings.Contains(logs.String(), "level=ERROR") ||
				!strings.Contains(logs.String(), "the fold is thrown away and the table is written row by row instead") {
				t.Fatalf("fault %q; log:\n%s", rep.PGChainFault, logs)
			}
			out := reconstruct.RefreshOutcomes([]string{"public.orders"}, []*reconstruct.TableReport{rep}, nil)
			if len(out) != 1 || out[0].Verdict != reconstruct.RefreshVerdictRefreshed ||
				!strings.HasPrefix(out[0].Detail, "written again in full, row by row: ") || !strings.Contains(out[0].Detail, want) {
				t.Fatalf("outcome %+v", out)
			}
			t.Logf("outcome detail: %s", out[0].Detail)

			reconstruct.SetPGChainMaxAge(t, 24*time.Hour)
			lsn, minute = lsn+0x100, minute+2*time.Minute
			f.event(lsn, minute, 2, "4", s("four again"))
			f.checkpoint(lsn)
			next := f.at(minute + time.Minute)
			rep, got, footer := r.update(next)
			r.checkChain(next, at, 1, rep, got, footer)
		})
	}
}

// A check that cannot run (memory, disk, a file it cannot read) when a chain
// ends is not a chain that holds keys wrongly: the table is written row by
// row, with a warning that says the check could not run and no claim of a
// fault.
func TestReconstructTables_PGChainCheckFailed(t *testing.T) {
	reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x700)
	r.update(f.at(14 * time.Minute))
	f.event(0x800, 15*time.Minute, 2, "2", s("two"))
	f.checkpoint(0x800)
	reconstruct.FailPGChainChecks(t)
	logs := dupLogs(t)
	at := f.at(18 * time.Minute)
	rep, got, _ := r.update(at)
	r.checkWrittenInFull(at, rep, got)
	for _, want := range []string{"check_failed=true", "could not be checked before it was folded into its file", "could not be checked; it is not used"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("the log does not say %q:\n%s", want, logs)
		}
	}
	if strings.Contains(logs.String(), "level=ERROR") {
		t.Fatalf("a check that could not run was logged as a fault:\n%s", logs)
	}
	if !strings.Contains(rep.PGChainFault, "could not be checked") || strings.Contains(rep.PGChainFault, "more than once") {
		t.Fatalf("the report says %q", rep.PGChainFault)
	}
}

// A cancel while a chain's keys are checked stops the update with the
// cancel, says nothing of a fault, and leaves nothing of the table in the
// snapshot's folder. The cancel comes from inside the check itself, so the
// test needs the check to be there.
func TestReconstructTables_PGChainCheckCancelled(t *testing.T) {
	reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x700)
	r.update(f.at(14 * time.Minute))
	f.event(0x800, 15*time.Minute, 2, "2", s("two"))
	f.checkpoint(0x800)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	checks := reconstruct.CancelInPGChainCheck(t, cancel)
	logs := dupLogs(t)
	at := f.at(18 * time.Minute)
	_, err := reconstruct.ReconstructTables(ctx, reconstruct.FullTableConfig{
		IndexDSN: f.dsn, BaselineSrc: r.on, Tables: []string{"public.orders"}, At: at, OutputDir: r.on,
		OutputFormat: reconstruct.OutputFormatParquet, CarryForwardUnchanged: true, Parallelism: 1, ChainStartFloor: f.base,
	})
	if !errors.Is(err, context.Canceled) || *checks != 1 {
		t.Fatalf("%v after %d checks; want the cancel from inside the one check", err, *checks)
	}
	for _, said := range []string{"the fold is thrown away", "could not be checked", "holds some keys more than once"} {
		if strings.Contains(logs.String(), said) {
			t.Fatalf("a cancel was logged as %q:\n%s", said, logs)
		}
	}
	dir := filepath.Join(r.on, reconstruct.SnapshotDirName(at), "public")
	if entries, rerr := os.ReadDir(dir); rerr == nil && len(entries) > 0 {
		t.Fatalf("%v left in the snapshot folder", entries)
	}
}

// A fold thrown away for a fault, and then the slow path failing for a reason
// of its own (no room for its temporary file): the table is read again from
// its file and still written row by row, with no pair, and its report says
// why.
func TestReconstructTables_PGFoldFaultThenSlowPathFails(t *testing.T) {
	reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x700)
	r.update(f.at(14 * time.Minute))
	f.event(0x800, 15*time.Minute, 2, "3", s("three"))
	f.checkpoint(0x800)
	checks, failed := reconstruct.CountPGChainChecks(t), false
	reconstruct.LosePGPositionOnce(t, "3")
	at := f.at(18 * time.Minute)
	reps, err := reconstruct.ReconstructTables(context.Background(), reconstruct.FullTableConfig{
		IndexDSN: f.dsn, BaselineSrc: r.on, Tables: []string{"public.orders"}, At: at, OutputDir: r.on,
		OutputFormat: reconstruct.OutputFormatParquet, CarryForwardUnchanged: true, Parallelism: 1, ChainStartFloor: f.base,
		SpaceCheck: func(string, int64) error {
			if *checks == 1 && !failed {
				failed = true
				return errors.New("no room (test)")
			}
			return nil
		},
	})
	if err != nil || !failed || *checks != 1 {
		t.Fatalf("%v, slow path refused %v, %d checks; want the fold's check and the slow path failing before its own", err, failed, *checks)
	}
	got, _ := f.state(r.on, at)
	r.checkWrittenInFull(at, reps[0], got)
	if got["1"] != "one" || got["3"] != "three" || !strings.Contains(reps[0].PGChainFault, "hold 1 key more than once") {
		t.Fatalf("1=%q 3=%q, fault %q", got["1"], got["3"], reps[0].PGChainFault)
	}
}

// A delta found to hold a key twice is not published again by the run that
// found it: with the index holding no change any more, the run from the file
// has nothing to write the table from, and refuses it with the fault instead
// of carrying the file and that delta.
func TestReconstructTables_PGFaultyChainNotCarriedByTheRunThatFoundIt(t *testing.T) {
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x700)
	reconstruct.SetPGTableDeltas(t, true)
	reconstruct.LosePGPositionOnce(t, "1")
	if _, _, _, err := f.run(r.on, pgRun{at: f.at(14 * time.Minute), carry: true, chainFloor: f.base}); err != nil {
		t.Fatal(err)
	}
	testutil.MustExec(t, f.db, "DELETE FROM binlog_events")
	reconstruct.SetPGChainMaxAge(t, time.Minute)
	checks := reconstruct.CountPGChainChecks(t)
	at := f.at(18 * time.Minute)
	// The file's bound (9 minutes) is past the line, so it is not carried
	// while its delta gives a newer one.
	_, _, reps, err := f.run(r.on, pgRun{at: at, carry: true, chainFloor: f.at(10 * time.Minute)})
	if err == nil || !strings.Contains(err.Error(), "hold 1 key more than once") || !strings.Contains(err.Error(), "is not published again") {
		t.Fatalf("%v, %d checks, reports %v; want the table refused with the fault", err, *checks, reps)
	}
	t.Logf("refusal: %v", err)
	if _, serr := os.Stat(f.tableFile(r.on, at)); serr == nil {
		t.Fatal("the table is in the snapshot folder of the refused update")
	}
}
