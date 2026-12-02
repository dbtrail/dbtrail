//go:build integration

package reconstruct_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A window whose changes go over the fold's memory budget, and are written
// to disk, is published as its file and a pair, like one held in memory,
// where it used to be written in full row by row. Three copies of the same
// file get the same three updates: one folded in memory, one folded to
// disk, and one folded to disk with the table deltas off, which writes the
// table in full, the way every spilled update was written before. The
// second update continues the chain, and the third ends it, which the
// engine then writes in full from the file and the chain. The three hold
// the same rows after each update, those the changes leave; the two pairs
// hold the same rows, in the same order, and kill the same rows of the
// file; and the spilled update's line says it read its changes back sorted.
func TestReconstructTables_PGPairFromSpilledFold(t *testing.T) {
	f := newPGFixture(t)
	taken := f.at(10 * time.Minute)
	roots := map[string]string{"memory": t.TempDir(), "spilled": t.TempDir(), "rewritten": t.TempDir()}
	for _, root := range roots {
		f.baseline(root, taken, 0x500, taken.Add(-time.Minute).Format(time.RFC3339), pairRows()...)
	}
	f.other(0x600, 12*time.Minute)
	want := rowsMap(pairRows())

	// change is one change in the index, and in want.
	lsn := uint64(0x700)
	change := func(d time.Duration, typ uint8, id string, after *string) {
		t.Helper()
		lsn += 0x10
		pk := strings.ReplaceAll(id, "|", `\|`)
		f.eventKey(lsn, d, typ, pk, id, after)
		if after == nil {
			delete(want, id)
		} else {
			want[id] = *after
		}
	}

	var logs bytes.Buffer
	prevLog := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prevLog) })

	// ended: the update ends the chain, so no pair is left beside the file.
	ended := false
	update := func(at time.Time) {
		t.Helper()
		f.checkpoint(lsn)
		for _, mode := range []string{"memory", "spilled", "rewritten"} {
			logs.Reset()
			reconstruct.SetPGTableDeltas(t, mode != "rewritten")
			cfg := reconstruct.FullTableConfig{
				IndexDSN: f.dsn, BaselineSrc: roots[mode], Tables: []string{"public.orders"}, At: at, OutputDir: roots[mode],
				OutputFormat: reconstruct.OutputFormatParquet, CarryForwardUnchanged: true, Parallelism: 1,
				ChainStartFloor: f.base,
			}
			if mode != "memory" {
				// Every key past the fourth goes to disk, and is read back
				// four keys a pass; the byte budget leaves room for the
				// window's keys (pgSpillKeysFit).
				cfg.MaxTouchedRows, cfg.MaxChangeBytes = 4, 1<<20
			}
			if _, err := reconstruct.ReconstructTables(context.Background(), cfg); err != nil {
				t.Fatalf("%s, the update at %s: %v", mode, at.Format("15:04"), err)
			}
			line := logs.String()
			spilled := strings.Contains(line, "more changes than this fold holds in memory")
			if spilled != (mode != "memory") {
				t.Fatalf("%s, the update at %s: the fold went to disk %v\n%s", mode, at.Format("15:04"), spilled, line)
			}
			published := `msg="table published as its previous file and a delta"`
			if ended {
				published = `msg="table written in full from its previous file and its delta"`
			}
			paired := strings.Contains(line, published)
			if paired != (mode != "rewritten") {
				t.Fatalf("%s, the update at %s: %s %v, want %v\n%s", mode, at.Format("15:04"), published, paired, mode != "rewritten", line)
			}
			if sorted := strings.Contains(line, "spill_sort_ms="); sorted != (mode == "spilled") {
				t.Fatalf("%s, the update at %s: its line says it sorted its changes on disk %v\n%s", mode, at.Format("15:04"), sorted, line)
			}
			if got, _ := f.state(roots[mode], at); !sameRows(got, want) {
				t.Fatalf("%s, after the update at %s the copy holds %v, want %v", mode, at.Format("15:04"), got, want)
			}
		}
		mem, spill := pairContents(t, roots["memory"], at), pairContents(t, roots["spilled"], at)
		if (len(mem) == 0) != ended || !reflect.DeepEqual(mem, spill) {
			t.Fatalf("after the update at %s the pairs differ:\nin memory %v\nspilled   %v", at.Format("15:04"), mem, spill)
		}
	}

	// Updates, deletions and new rows, keys whose text sorts unlike their
	// number ("10" before "9"), and the key with a pipe.
	for i := 1; i <= 9; i++ {
		change(13*time.Minute, 2, fmt.Sprint(i), s(fmt.Sprintf("u%d", i)))
	}
	for i := 10; i <= 13; i++ {
		change(14*time.Minute, 3, fmt.Sprint(i), nil)
	}
	for i := 30; i <= 41; i++ {
		change(15*time.Minute, 1, fmt.Sprint(i), s(fmt.Sprintf("new%d", i)))
	}
	change(16*time.Minute, 2, "x|y", s("piped again"))
	update(f.at(20 * time.Minute))

	// The next window continues the chain: a pair after the first.
	for i := 1; i <= 5; i++ {
		change(22*time.Minute, 2, fmt.Sprint(i), s(fmt.Sprintf("v%d", i)))
	}
	for i := 30; i <= 33; i++ {
		change(23*time.Minute, 3, fmt.Sprint(i), nil)
	}
	for i := 50; i <= 55; i++ {
		change(24*time.Minute, 1, fmt.Sprint(i), s(fmt.Sprintf("later%d", i)))
	}
	update(f.at(30 * time.Minute))

	// The chain has its two pairs, the most it is given here: the third
	// window ends it, and the table is written in full from its file, the
	// chain and the window's pair, by the engine, from memory and from disk
	// alike, where a spilled window used to be merged row by row.
	reconstruct.SetPGChainMaxPairs(t, 2)
	folds := reconstruct.CountPGFoldsByEngine(t, true)
	for i := 6; i <= 8; i++ {
		change(26*time.Minute, 2, fmt.Sprint(i), s(fmt.Sprintf("w%d", i)))
	}
	for i := 60; i <= 64; i++ {
		change(27*time.Minute, 1, fmt.Sprint(i), s(fmt.Sprintf("last%d", i)))
	}
	ended = true
	update(f.at(40 * time.Minute))
	if *folds != 2 {
		t.Fatalf("the engine wrote %d tables in full from a file and its delta, want 2 (in memory and spilled)", *folds)
	}
}

// pairContents is every pair beside the table file of the snapshot at at:
// each one's rows in its file's order, and the file's rows it kills.
func pairContents(t *testing.T, root string, at time.Time) []string {
	t.Helper()
	dst := filepath.Join(root, reconstruct.SnapshotDirName(at), "public", "orders.parquet")
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	var out []string
	for seq := 0; ; seq++ {
		dead, rows, err := pgdelta.Paths(dst, seq)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pgdelta.ReadDead(context.Background(), duck, dead); err != nil {
			break
		}
		positions, err := pgdelta.ReadDead(context.Background(), duck, dead)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("pair %d kills %v", seq, positions))
		if err := pgdelta.EachNew(context.Background(), duck, rows, []string{"id", "status"}, func(c pgdelta.Change) error {
			out = append(out, fmt.Sprintf("pair %d %q delete=%v %q %v", seq, c.Key, c.Delete, c.Values, c.Nulls))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// A column added after the file, in changes that went to disk, is refused
// as the merge refuses it (ErrSchemaChanged): the pair reads the spilled
// changes through the merge's check on each pass, and without it the pair
// would be written with the new column's values dropped.
func TestReconstructTables_PGPairFromSpilledFoldColumnAdded(t *testing.T) {
	for _, mode := range []string{"memory", "spilled"} {
		t.Run(mode, func(t *testing.T) {
			f := newPGFixture(t)
			root := t.TempDir()
			taken := f.at(10 * time.Minute)
			f.baseline(root, taken, 0x500, taken.Add(-time.Minute).Format(time.RFC3339), pairRows()...)
			f.other(0x600, 12*time.Minute)
			lsn := uint64(0x700)
			for i := 1; i <= 12; i++ {
				lsn += 0x10
				id := fmt.Sprint(i)
				img, _ := json.Marshal(map[string]string{"id": id, "status": "s", "added": "a"})
				before, _ := json.Marshal(map[string]string{"id": id, "status": "x"})
				testutil.InsertEvent(t, f.db, lsnString(lsn), lsn, lsn, f.at(13*time.Minute).Format("2006-01-02 15:04:05"), nil,
					"public", "orders", 2, id, nil, before, img)
			}
			f.checkpoint(lsn)
			reconstruct.SetPGTableDeltas(t, true)
			cfg := reconstruct.FullTableConfig{
				IndexDSN: f.dsn, BaselineSrc: root, Tables: []string{"public.orders"}, At: f.at(20 * time.Minute), OutputDir: root,
				OutputFormat: reconstruct.OutputFormatParquet, CarryForwardUnchanged: true, Parallelism: 1,
				ChainStartFloor: f.base,
			}
			if mode == "spilled" {
				cfg.MaxTouchedRows, cfg.MaxChangeBytes = 4, 1<<20
			}
			_, err := reconstruct.ReconstructTables(context.Background(), cfg)
			if !errors.Is(err, reconstruct.ErrSchemaChanged) {
				t.Fatalf("got %v, want the refusal of a column added after the file", err)
			}
			entries, _ := os.ReadDir(filepath.Join(root, reconstruct.SnapshotDirName(f.at(20*time.Minute)), "public"))
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), pgdelta.DeadSuffix) || strings.HasSuffix(e.Name(), pgdelta.NewSuffix) {
					t.Fatalf("delta file left: %s", e.Name())
				}
			}
		})
	}
}
