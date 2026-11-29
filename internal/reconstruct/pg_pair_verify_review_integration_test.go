//go:build integration

package reconstruct_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// newChainRigAnchored is newChainRig over a full read's file: its rows are
// of the source at anchor (pgHeldForFullRead).
func newChainRigAnchored(t *testing.T, anchor uint64) *chainRig {
	t.Helper()
	f := newPGFixture(t)
	f.anchor = anchor
	r := &chainRig{t: t, f: f, on: t.TempDir(), off: t.TempDir(), taken: f.at(10 * time.Minute)}
	for _, root := range []string{r.on, r.off} {
		f.baseline(root, r.taken, 0x500, r.taken.Add(-time.Minute).Format(time.RFC3339), chainRows()...)
	}
	f.other(0x600, 12*time.Minute)
	return r
}

// copyPath is one of the three ways a table is published as its file and
// the chain beside it, as they are.
type copyPath struct {
	name   string
	anchor uint64
	// setup makes the update at the second run take this path; the index
	// then holds no change of the table, so nothing can write it again.
	setup func(t *testing.T, f *pgFixture)
}

var copyPaths = []copyPath{
	{name: "no change in the window", setup: func(t *testing.T, f *pgFixture) {}},
	{name: "a full read capture has not passed", anchor: 0x800, setup: func(t *testing.T, f *pgFixture) {}},
	{name: "capture dropped changes of the table", setup: func(t *testing.T, f *pgFixture) {
		testutil.MustExec(t, f.db, "UPDATE stream_state SET capture_skips = ? WHERE id = 1",
			`{"replica_identity_not_full":{"count":1,"last_at":"`+f.at(20*time.Minute).UTC().Format(time.RFC3339)+`","last_pos":4096,"tables":["public.orders"],"last_detail":"replica identity 'd'"}}`)
	}},
}

// oldChain is a chain beside the file that holds a key twice, written as a
// build before the check of each pair: unchecked and unmarked. The update
// after it reads it past every early return of pgPrevPairOf that skips its
// own check.
type oldChain struct {
	name string
	// before runs before the faulty pair is written; at before the update
	// that must refuse it.
	before, at func(t *testing.T)
}

var oldChains = []oldChain{
	{name: "deltas turned off at the next update", before: func(t *testing.T) {}, at: func(t *testing.T) { reconstruct.SetPGTableDeltas(t, false) }},
	{name: "a pair with no count of rows", before: func(t *testing.T) { reconstruct.OmitPGPairRows(t) }, at: func(t *testing.T) {}},
}

// makeOldBadChain writes, in r.on at 14 minutes, a pair that misses the
// file's row of key 1, unchecked and unmarked, as the build before the check
// did; then it removes the table's changes from the index.
func makeOldBadChain(t *testing.T, r *chainRig, oc oldChain, lsn uint64) time.Time {
	t.Helper()
	f := r.f
	f.event(lsn, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(lsn)
	oc.before(t)
	reconstruct.WithoutPGPairCheck(t)
	reconstruct.SetPGTableDeltas(t, true)
	reconstruct.LosePGPositionOnce(t, "1")
	at1 := f.at(14 * time.Minute)
	if _, _, _, err := f.run(r.on, pgRun{at: at1, carry: true, chainFloor: f.base}); err != nil {
		t.Fatal(err)
	}
	if r.pairs(at1) != 1 {
		t.Fatalf("%d pairs; want the unchecked pair that missed a row", r.pairs(at1))
	}
	reconstruct.WithoutPGPairCheckOff(t)
	if _, err := f.db.Exec("DELETE FROM binlog_events WHERE table_name = 'orders'"); err != nil {
		t.Fatal(err)
	}
	return at1
}

// A chain from a build before the check, holding a key twice, is never
// published again: on each of the three paths that publish a table as its
// file and chain as they are, and whatever early return kept pgPrevPairOf
// from checking it, the table is refused, out of the snapshot, with the
// named refusal and its count.
func TestReconstructTables_PGOldBadChainNotCopied(t *testing.T) {
	for _, cp := range copyPaths {
		for _, oc := range oldChains {
			t.Run(cp.name+", "+oc.name, func(t *testing.T) {
				r := newChainRigAnchored(t, cp.anchor)
				lsn := uint64(0x700)
				if cp.anchor != 0 {
					lsn = 0x900 // past the read, so the first update is not held
				}
				makeOldBadChain(t, r, oc, lsn)
				cp.setup(t, r.f)
				oc.at(t)
				at2 := r.f.at(18 * time.Minute)
				_, _, _, err := r.f.run(r.on, pgRun{at: at2, carry: true, chainFloor: r.f.base})
				if !errors.Is(err, reconstruct.ErrPGBadChain) || errors.Is(err, reconstruct.ErrPGChainUnverified) {
					t.Fatalf("%v; want the chain refused as bad", err)
				}
				for _, want := range []string{"hold 1 key more than once (1 row too many)", "public.orders", "at most once a day"} {
					if !strings.Contains(err.Error(), want) {
						t.Fatalf("the refusal does not say %q: %v", want, err)
					}
				}
				if _, serr := os.Stat(r.f.tableFile(r.on, at2)); serr == nil {
					t.Fatal("the table is in the snapshot folder of the refused update")
				}
			})
		}
	}
}

// A chain pgPrevPairOf found holding a key twice is refused on the copy
// that follows with that fault, not checked a second time: the check reads
// the file's key columns, seconds on a large table, and the answer is
// already known.
func TestReconstructTables_PGBadChainCheckedOnceBeforeCopy(t *testing.T) {
	checks := reconstruct.CountPGChainChecks(t)
	r := newChainRig(t)
	makeOldBadChain(t, r, oldChain{name: "read and checked", before: func(*testing.T) {}, at: func(*testing.T) {}}, 0x700)
	at2 := r.f.at(18 * time.Minute)
	_, _, _, err := r.f.run(r.on, pgRun{at: at2, carry: true, chainFloor: r.f.base})
	if !errors.Is(err, reconstruct.ErrPGBadChain) {
		t.Fatalf("%v; want the chain refused", err)
	}
	if *checks != 1 {
		t.Fatalf("the chain was checked %d times; want once, when it was read", *checks)
	}
	if _, serr := os.Stat(r.f.tableFile(r.on, at2)); serr == nil {
		t.Fatal("the table is in the snapshot folder of the refused update")
	}
}

// A check that cannot run (memory, disk, a file it cannot read) is not a
// chain that holds keys wrongly. Where the table can be written again, it is,
// row by row, with a warning that says the check could not run and no claim
// of a fault; where it cannot (a copy), the table is refused as unverified,
// to be tried again, never as a bad chain.
func TestReconstructTables_PGChainCheckFailed(t *testing.T) {
	notBad := func(t *testing.T, logs string) {
		t.Helper()
		if !strings.Contains(logs, "check_failed=true") && !strings.Contains(logs, "could not be checked") {
			t.Fatalf("the log does not say the check could not run:\n%s", logs)
		}
		if strings.Contains(logs, "level=ERROR") {
			t.Fatalf("a check that could not run was logged as a fault:\n%s", logs)
		}
	}
	t.Run("the check of a pair before it is published", func(t *testing.T) {
		r := newChainRig(t)
		f := r.f
		f.event(0x700, 12*time.Minute, 2, "1", s("one"))
		f.checkpoint(0x700)
		reconstruct.FailPGChainChecks(t)
		logs := dupLogs(t)
		at1 := f.at(14 * time.Minute)
		rep, got, _ := r.update(at1)
		r.checkWrittenInFull(at1, rep, got)
		notBad(t, logs.String())
		if !strings.Contains(rep.PGChainFault, "could not be checked") {
			t.Fatalf("the report says %q", rep.PGChainFault)
		}
	})
	t.Run("the check of an unmarked chain when it is read", func(t *testing.T) {
		r := newChainRig(t)
		f := r.f
		f.event(0x700, 12*time.Minute, 2, "1", s("one"))
		f.checkpoint(0x700)
		reconstruct.WithoutPGPairCheck(t)
		at1 := f.at(14 * time.Minute)
		r.update(at1)
		reconstruct.WithoutPGPairCheckOff(t)
		f.event(0x800, 15*time.Minute, 2, "2", s("two"))
		f.checkpoint(0x800)
		reconstruct.FailPGChainChecks(t)
		logs := dupLogs(t)
		at2 := f.at(18 * time.Minute)
		rep, got, _ := r.update(at2)
		r.checkWrittenInFull(at2, rep, got)
		notBad(t, logs.String())
	})
	t.Run("the slow path's second check", func(t *testing.T) {
		reconstruct.SetPGChainMaxAge(t, 6*time.Minute)
		r := newChainRig(t)
		f := r.f
		f.event(0x700, 12*time.Minute, 2, "1", s("one"))
		f.checkpoint(0x700)
		at1 := f.at(14 * time.Minute)
		r.update(at1)
		f.event(0x800, 15*time.Minute, 2, "2", s("two"))
		f.checkpoint(0x800)
		reconstruct.FailPGChainChecks(t)
		logs := dupLogs(t)
		at2 := f.at(18 * time.Minute)
		rep, got, _ := r.update(at2)
		r.checkWrittenInFull(at2, rep, got)
		notBad(t, logs.String())
	})
	t.Run("a copy of an unmarked chain", func(t *testing.T) {
		r := newChainRig(t)
		f := r.f
		f.event(0x700, 12*time.Minute, 2, "1", s("one"))
		f.checkpoint(0x700)
		reconstruct.WithoutPGPairCheck(t)
		reconstruct.SetPGTableDeltas(t, true)
		at1 := f.at(14 * time.Minute)
		if _, _, _, err := f.run(r.on, pgRun{at: at1, carry: true, chainFloor: f.base}); err != nil {
			t.Fatal(err)
		}
		reconstruct.WithoutPGPairCheckOff(t)
		if _, err := f.db.Exec("DELETE FROM binlog_events WHERE table_name = 'orders'"); err != nil {
			t.Fatal(err)
		}
		reconstruct.FailPGChainChecks(t)
		at2 := f.at(18 * time.Minute)
		_, _, _, err := f.run(r.on, pgRun{at: at2, carry: true, chainFloor: f.base})
		if !errors.Is(err, reconstruct.ErrPGChainUnverified) || errors.Is(err, reconstruct.ErrPGBadChain) {
			t.Fatalf("%v; want the table refused as unverified", err)
		}
		msg := err.Error()
		if !strings.Contains(msg, "could not verify") || !strings.Contains(msg, "Out of Memory") || !strings.Contains(msg, "the next update tries again") {
			t.Fatalf("the refusal says %q", msg)
		}
		for _, claim := range []string{"more than once", "new snapshot", "bintrail-pg baseline"} {
			if strings.Contains(msg, claim) {
				t.Fatalf("an unverified chain's refusal claims %q: %s", claim, msg)
			}
		}
		if _, serr := os.Stat(f.tableFile(r.on, at2)); serr == nil {
			t.Fatal("the table is in the snapshot folder of the refused update")
		}
	})
}

// A cancel while an unmarked chain is checked when it is read ends the
// update with the cancel, with no line saying the chain is not continued.
func TestReconstructTables_PGUnmarkedCheckCancelled(t *testing.T) {
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x700)
	reconstruct.WithoutPGPairCheck(t)
	r.update(f.at(14 * time.Minute))
	reconstruct.WithoutPGPairCheckOff(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	checks := reconstruct.CancelInPGUnmarkedCheck(t, cancel)
	logs := dupLogs(t)
	_, err := reconstruct.ReconstructTables(ctx, reconstruct.FullTableConfig{
		IndexDSN: f.dsn, BaselineSrc: r.on, Tables: []string{"public.orders"}, At: f.at(18 * time.Minute), OutputDir: r.on,
		OutputFormat: reconstruct.OutputFormatParquet, CarryForwardUnchanged: true, Parallelism: 1, ChainStartFloor: f.base,
	})
	if !errors.Is(err, context.Canceled) || *checks != 1 {
		t.Fatalf("%v after %d checks; want the cancel from inside the one check", err, *checks)
	}
	for _, said := range []string{"is not continued", "could not be checked", "holds some keys more than once"} {
		if strings.Contains(logs.String(), said) {
			t.Fatalf("a cancel was logged as %q:\n%s", said, logs)
		}
	}
}

// A pair refused whose files cannot all be taken back leaves no pair in the
// folder either: the second removal (removePGPair) takes them, and the
// update fails rather than publish anything.
func TestReconstructTables_PGRefusedPairRemovedWhenUnmakeFails(t *testing.T) {
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x700)
	reconstruct.SetPGTableDeltas(t, true)
	reconstruct.LosePGPositionOnce(t, "1")
	reconstruct.FailPGUnmakeOnce(t)
	at := f.at(14 * time.Minute)
	if _, _, _, err := f.run(r.on, pgRun{at: at, carry: true, chainFloor: f.base}); err == nil {
		t.Fatal("the update went on after a refused pair could not be taken back")
	}
	if left := r.f.pairFiles(r.on, at); len(left) > 0 {
		t.Fatalf("%v left in the snapshot folder", left)
	}
}

// The refusal and the rewrite say what happened where an operator looks: a
// refused pair is an Error line, and the table's report carries the fault,
// which RefreshOutcomes shows as the refreshed table's detail.
func TestReconstructTables_PGRefusedPairReported(t *testing.T) {
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x700)
	reconstruct.LosePGPositionOnce(t, "1")
	logs := dupLogs(t)
	at := f.at(14 * time.Minute)
	rep, got, _ := r.update(at)
	r.checkWrittenInFull(at, rep, got)
	if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(rep.PGChainFault, "1 key more than once") {
		t.Fatalf("report %q; log:\n%s", rep.PGChainFault, logs)
	}
	out := reconstruct.RefreshOutcomes([]string{"public.orders"}, []*reconstruct.TableReport{rep}, nil)
	if len(out) != 1 || out[0].Verdict != reconstruct.RefreshVerdictRefreshed || !strings.Contains(out[0].Detail, "1 key more than once") {
		t.Fatalf("outcome %+v", out)
	}
	t.Logf("outcome detail: %s", out[0].Detail)
}
