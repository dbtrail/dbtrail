//go:build integration

package reconstruct_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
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

// checkPairRefused fails unless logs say pair seq of orders was not
// published for a fault (dup: a key twice; else a deleted row kept).
func checkPairRefused(t *testing.T, logs string, seq string, del bool) {
	t.Helper()
	want := []string{"the pair is not published and the table is written row by row instead", "table=orders", "pair=" + seq}
	if del {
		want = append(want, "deleted_keys_kept=1")
	} else {
		want = append(want, "duplicate_keys=1")
	}
	for _, w := range want {
		if !strings.Contains(logs, w) {
			t.Fatalf("the log does not say %q:\n%s", w, logs)
		}
	}
}

// Every pair is checked before it is published, not only when its chain
// ends: a pair whose .pgdead misses a row it replaces or deletes is never in
// a snapshot. The first pair, one in the middle of a chain and the last one
// before the chain ends are each refused, and the table is written row by
// row instead, one row per key, as a rewrite leaves it.
func TestReconstructTables_PGPairCheckedBeforeItIsPublished(t *testing.T) {
	for _, tc := range []struct {
		name string
		// before is how many healthy pairs the chain has before the one
		// that misses a row; closing ends the chain at the update after.
		before  int
		closing bool
		del     bool
	}{
		{name: "the first pair, a change"}, {name: "the first pair, a delete", del: true},
		{name: "a pair in the middle, a change", before: 2}, {name: "a pair in the middle, a delete", before: 2, del: true},
		{name: "the last pair before the chain ends", before: 3, closing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.closing {
				// The file's rows stand at 9 minutes: the faulty pair's
				// update (26) sees a chain of 17 minutes, which may still
				// grow, and the update after it (30) would see one of 21,
				// which ends. The faulty pair is the chain's last.
				reconstruct.SetPGChainMaxAge(t, 20*time.Minute)
			}
			r := newChainRig(t)
			f := r.f
			lsn := uint64(0x700)
			minute := 12 * time.Minute
			for i := 0; i < tc.before; i++ {
				f.event(lsn, minute, 2, "1", s("one again"))
				f.checkpoint(lsn)
				at := f.at(minute + 2*time.Minute)
				rep, got, footer := r.update(at)
				r.checkChain(at, r.taken, i+1, rep, got, footer)
				lsn, minute = lsn+0x100, minute+4*time.Minute
			}
			if tc.del {
				f.event(lsn, minute, 3, "3", nil)
			} else {
				f.event(lsn, minute, 2, "3", s("three"))
			}
			f.checkpoint(lsn)
			logs := dupLogs(t)
			reconstruct.LosePGPositionOnce(t, "3")
			at := f.at(minute + 2*time.Minute)
			rep, got, _ := r.update(at)
			r.checkWrittenInFull(at, rep, got)
			if _, there := got["3"]; tc.del == there {
				t.Fatalf("key 3 there %v after a %s", there, map[bool]string{false: "change", true: "delete"}[tc.del])
			}
			checkPairRefused(t, logs.String(), map[int]string{0: "0", 2: "2", 3: "3"}[tc.before], tc.del)
			// The next update starts a chain beside the file this one wrote.
			lsn, minute = lsn+0x100, minute+4*time.Minute
			f.event(lsn, minute, 2, "4", s("four"))
			f.checkpoint(lsn)
			next := f.at(minute + 2*time.Minute)
			rep, got, footer := r.update(next)
			r.checkChain(next, at, 1, rep, got, footer)
		})
	}
}

// A long chain with no fault: every pair is checked and published, none is
// refused, and no warning is given. Its pairs are marked checked, so reading
// the chain at the next update does not check it again.
func TestReconstructTables_PGPairCheckedLongHealthyChain(t *testing.T) {
	checks := reconstruct.CountPGChainChecks(t)
	r := newChainRig(t)
	f := r.f
	logs := dupLogs(t)
	lsn, minute := uint64(0x700), 12*time.Minute
	for i := 0; i < 10; i++ {
		f.event(lsn, minute, 2, "1", s("again"))
		f.event(lsn+0x10, minute, 2, string(rune('2'+i%5)), s("touched"))
		if i%3 == 2 {
			f.event(lsn+0x20, minute, 3, "1"+string(rune('0'+i)), nil)
		}
		f.checkpoint(lsn + 0x20)
		at := f.at(minute + time.Minute)
		rep, got, footer := r.update(at)
		r.checkChain(at, r.taken, i+1, rep, got, footer)
		lsn, minute = lsn+0x100, minute+2*time.Minute
	}
	onlyRigWarnings(t, logs.String())
	if *checks != 0 {
		t.Fatalf("a chain of checked pairs was checked %d times when read; want none", *checks)
	}
}

// A cancel while the pair is checked stops the update with the cancel, and
// leaves no pair in the snapshot's folder. The cancel comes from inside the
// check itself, so the test needs the check to be there.
func TestReconstructTables_PGPairCheckCancelled(t *testing.T) {
	r := newChainRig(t)
	f := r.f
	f.event(0x700, 12*time.Minute, 2, "1", s("one"))
	f.checkpoint(0x700)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reconstruct.SetPGTableDeltas(t, true)
	checks := reconstruct.CancelInPGPairCheck(t, cancel)
	logs := dupLogs(t)
	at := f.at(14 * time.Minute)
	_, err := reconstruct.ReconstructTables(ctx, reconstruct.FullTableConfig{
		IndexDSN: f.dsn, BaselineSrc: r.on, Tables: []string{"public.orders"}, At: at, OutputDir: r.on,
		OutputFormat: reconstruct.OutputFormatParquet, CarryForwardUnchanged: true, Parallelism: 1, ChainStartFloor: f.base,
	})
	if !errors.Is(err, context.Canceled) || *checks != 1 {
		t.Fatalf("%v after %d checks; want the cancel from inside the one check", err, *checks)
	}
	// A cancel is not a pair that failed its check.
	if strings.Contains(logs.String(), "the pair is not published") {
		t.Fatalf("a cancel was logged as a pair that failed its check:\n%s", logs)
	}
	dir := filepath.Join(r.on, reconstruct.SnapshotDirName(at), "public")
	if entries, err := os.ReadDir(dir); err == nil {
		for _, e := range entries {
			if strings.Contains(e.Name(), ".pg") {
				t.Fatalf("%s is left in the snapshot folder", e.Name())
			}
		}
	}
}

// A chain a build before this check wrote is not marked checked. Read beside
// the previous file it is checked once: a sound one is continued and carried
// as before, and not checked again while it is carried; one that holds a key
// wrongly is neither continued nor carried, and the table is written row by
// row from its file and every change since it.
func TestReconstructTables_PGPairUnmarkedChain(t *testing.T) {
	t.Run("sound", func(t *testing.T) {
		checks := reconstruct.CountPGChainChecks(t)
		r := newChainRig(t)
		f := r.f
		f.event(0x700, 12*time.Minute, 2, "1", s("one"))
		f.checkpoint(0x700)
		reconstruct.WithoutPGPairCheck(t)
		at1 := f.at(14 * time.Minute)
		rep, got, footer := r.update(at1)
		r.checkChain(at1, r.taken, 1, rep, got, footer)
		reconstruct.WithoutPGPairCheckOff(t)
		logs := dupLogs(t)
		for i, at := range []time.Time{f.at(16 * time.Minute), f.at(18 * time.Minute)} {
			rep, _, _ = r.update(at)
			if !rep.CarriedForward || r.pairs(at) != 1 {
				t.Fatalf("update %d: carried %v, %d pairs; want the file and its pair carried", i, rep.CarriedForward, r.pairs(at))
			}
		}
		if *checks != 1 {
			t.Fatalf("the unmarked chain was checked %d times; want once", *checks)
		}
		onlyRigWarnings(t, logs.String())
	})
	t.Run("holds a key twice", func(t *testing.T) {
		r := newChainRig(t)
		f := r.f
		f.event(0x700, 12*time.Minute, 2, "1", s("one"))
		f.checkpoint(0x700)
		reconstruct.WithoutPGPairCheck(t)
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
			t.Fatalf("%d pairs; want the unchecked pair that missed a row", r.pairs(at1))
		}
		reconstruct.WithoutPGPairCheckOff(t)
		// No change since: the chain would be carried as it is.
		logs := dupLogs(t)
		at2 := f.at(18 * time.Minute)
		rep, got, _ := r.update(at2)
		r.checkWrittenInFull(at2, rep, got)
		if rep.CarriedForward || got["1"] != "one" {
			t.Fatalf("carried %v, 1=%q; want the table written row by row with the change", rep.CarriedForward, got["1"])
		}
		for _, w := range []string{"it is not continued nor carried, and the table is written row by row from its file and every change since it", "table=orders", "hold 1 key more than once"} {
			if !strings.Contains(logs.String(), w) {
				t.Fatalf("the log does not say %q:\n%s", w, logs)
			}
		}
	})
	t.Run("holds a key twice, and the index holds no change since the file", func(t *testing.T) {
		r := newChainRig(t)
		f := r.f
		f.event(0x700, 12*time.Minute, 2, "1", s("one"))
		f.checkpoint(0x700)
		reconstruct.WithoutPGPairCheck(t)
		reconstruct.SetPGTableDeltas(t, true)
		reconstruct.LosePGPositionOnce(t, "1")
		at1 := f.at(14 * time.Minute)
		if _, _, _, err := f.run(r.on, pgRun{at: at1, carry: true, chainFloor: f.base}); err != nil {
			t.Fatal(err)
		}
		reconstruct.WithoutPGPairCheckOff(t)
		// The changes the chain holds are gone from the index: the table
		// cannot be written again from them, and the chain is not carried.
		if _, err := f.db.Exec("DELETE FROM binlog_events WHERE table_name = 'orders'"); err != nil {
			t.Fatal(err)
		}
		at2 := f.at(18 * time.Minute)
		_, _, _, err := f.run(r.on, pgRun{at: at2, carry: true, chainFloor: f.base})
		if !errors.Is(err, reconstruct.ErrPGBadChain) || !strings.Contains(err.Error(), "so it is not published") {
			t.Fatalf("%v; want the chain refused", err)
		}
		if _, serr := os.Stat(f.tableFile(r.on, at2)); serr == nil {
			t.Fatal("the table is in the snapshot folder of the refused update")
		}
	})
}
