package baseline

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// slotsFree waits for every slot to be given back: a group's goroutine gives
// its slot back when it has encoded, which can be after the writer returned
// from a failed conversion.
func slotsFree(t *testing.T, slots chan struct{}, held int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(slots) != held {
		if time.Now().After(deadline) {
			t.Fatalf("%d slots taken, want %d", len(slots), held)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestGroupSlots_writesWhatTheSerialWriterWrites(t *testing.T) {
	for _, rows := range []int{5200, 5237, 800, 801, 799, 60} {
		// Groups of 100 rows, the change to groups of their own after 8:
		// whole groups only, a last group that is not whole, a table that
		// ends at the change, one row past it, one row short of it, and
		// a table smaller than one group.
		tf := table3852(t, dumpFile3852(0, rows/2, 37), dumpFile3852(rows/2, rows, 37))
		cfg := WriterConfig{Compression: "zstd", RowGroupSize: 100, TextDictionary: true}
		serialPath := filepath.Join(t.TempDir(), "serial.parquet")
		if n, err := processTable(context.Background(), tf, serialPath, cfg); err != nil || n != int64(rows) {
			t.Fatalf("serial: %d rows, %v", n, err)
		}
		want := readBack3852(t, serialPath)

		for _, tc := range []struct {
			name        string
			slots, held int
			gate        int // -1: no gate
		}{
			{"free slots", 4, 0, -1},
			{"two slots", 2, 0, -1},
			{"one slot left", 4, 3, -1},
			// Every slot of the run is taken by other tables: the
			// table's own goroutine encodes each group.
			{"no slot left", 4, 4, -1},
			// While mydumper dumps (#3822): no CPU for groups, or one.
			{"gate closed", 4, 0, 0},
			{"gate of one", 4, 0, 1},
		} {
			t.Run(fmt.Sprintf("%d rows, %s", rows, tc.name), func(t *testing.T) {
				slots := make(chan struct{}, tc.slots)
				for range tc.held {
					slots <- struct{}{}
				}
				c := cfg
				c.GroupSlots = slots
				if tc.gate >= 0 {
					c.GroupGate = newSlotGate(tc.gate)
				}
				path := filepath.Join(t.TempDir(), "groups.parquet")
				n, err := processTableOn(context.Background(), tf, path, c, pool3852(t, 4, 700))
				if err != nil || n != int64(rows) {
					t.Fatalf("%d rows, %v", n, err)
				}
				slotsFree(t, slots, tc.held)
				if g := c.GroupGate; g != nil {
					g.mu.Lock()
					busy := g.busy
					g.mu.Unlock()
					if busy != 0 {
						t.Fatalf("%d places of the gate were not given back", busy)
					}
				}
				got := readBack3852(t, path)
				if got.groups != want.groups || got.digest != want.digest || got.rowCount != want.rowCount {
					t.Fatalf("groups %d digest %s rows %s, want %d %s %s", got.groups, got.digest, got.rowCount, want.groups, want.digest, want.rowCount)
				}
				if len(got.rows) != len(want.rows) {
					t.Fatalf("%d rows in the file, want %d", len(got.rows), len(want.rows))
				}
				for i := range want.rows {
					if got.rows[i] != want.rows[i] {
						t.Fatalf("row %d is %s, want %s", i, got.rows[i], want.rows[i])
					}
				}
			})
		}
	}
}

// A conversion that fails part way gives every slot back, so the tables after
// it are not left without.
func TestGroupSlots_givenBackAfterAFailure(t *testing.T) {
	good := dumpFile3852(0, 3000, 37)
	bad := good + "INSERT INTO `t` VALUES (1,2\n"
	tf := table3852(t, good, bad)
	slots := make(chan struct{}, 4)
	cfg := WriterConfig{Compression: "zstd", RowGroupSize: 100, TextDictionary: true, GroupSlots: slots}
	if _, err := processTableOn(context.Background(), tf, filepath.Join(t.TempDir(), "t.parquet"), cfg, pool3852(t, 4, 700)); err == nil {
		t.Fatal("a dump cut inside a statement converted")
	}
	slotsFree(t, slots, 0)
}

// A table changes over only after ParallelGroupsAfter groups: a small one
// never takes a slot, and never holds a group of rows before encoding it.
func TestGroupSlots_changeOverAfterEightGroups(t *testing.T) {
	cols := []Column{{Name: "d", MySQLType: "date", ParquetType: mysqlToParquetNode("date", false)}}
	for _, tc := range []struct {
		rows int
		want bool
	}{{1, false}, {799, false}, {800, true}, {801, true}, {5200, true}} {
		for _, dict := range []bool{false, true} {
			// With TextDictionary the first rows are held as a sample
			// and written when the file opens: they count too.
			w, err := NewWriter(filepath.Join(t.TempDir(), "t.parquet"), cols,
				WriterConfig{Compression: "none", RowGroupSize: 100, TextDictionary: dict, GroupSlots: make(chan struct{}, 4)})
			if err != nil {
				t.Fatal(err)
			}
			for range tc.rows {
				if err := w.WriteRow([]string{"2026-12-26"}, []bool{false}); err != nil {
					t.Fatal(err)
				}
				if w.groupsOn && w.serialRows != ParallelGroupsAfter*100 {
					t.Fatalf("%d rows: changed over after %d rows, want %d", tc.rows, w.serialRows, ParallelGroupsAfter*100)
				}
			}
			on := w.groupsOn
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if on != tc.want {
				t.Errorf("%d rows, dictionary sample %v: groups encoded apart = %v, want %v", tc.rows, dict, on, tc.want)
			}
		}
	}
}

func TestSlotGate_tryTake(t *testing.T) {
	g := newSlotGate(1)
	if !g.tryTake() {
		t.Fatal("a free place was refused")
	}
	if g.tryTake() {
		t.Fatal("a second place was given past the limit")
	}
	g.free()
	if !g.tryTake() {
		t.Fatal("a freed place was refused")
	}
	g.setLimit(0)
	g.free()
	if g.tryTake() {
		t.Fatal("a place was given with the limit at 0")
	}
}

// A read that converts while mydumper dumps (#3822) encodes a large table's
// groups apart too, and gives the same snapshot: with no CPU for it during
// the dump, and with every one.
func TestGroupSlots_earlyConversion(t *testing.T) {
	plainIn, plainOut := t.TempDir(), t.TempDir()
	dump3822(t, plainIn)
	t.Setenv(TableWorkersEnv, "1") // one goroutine, no groups apart
	if _, err := Run(context.Background(), Config{InputDir: plainIn, OutputDir: plainOut, Timestamp: at3822, Compression: "none", RowGroupSize: 100}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := readBack3852(t, filepath.Join(plainOut, snap3822, "d", "t.parquet"))
	if want.groups != 20 {
		t.Fatalf("the plain run wrote %d groups, want 20", want.groups)
	}
	t.Setenv(TableWorkersEnv, "4")
	for name, dumpWorkers := range map[string]int{"every worker during the dump": -1, "none during the dump": 0, "one during the dump": 1} {
		t.Run(name, func(t *testing.T) {
			in, out := t.TempDir(), t.TempDir()
			names := dump3822(t, in)
			e, err := StartEarlyConversion(context.Background(), EarlyConfig{
				InputDir: in, SnapDir: filepath.Join(out, snap3822), Compression: "none", RowGroupSize: 100, DumpWorkers: dumpWorkers})
			if err != nil {
				t.Fatal(err)
			}
			if cap(e.groupSlots) != 4 {
				t.Fatalf("%d group slots, want 4", cap(e.groupSlots))
			}
			e.FileWritten("d.t-schema.sql")
			for _, n := range names[:3] {
				e.FileWritten(n)
			}
			// The table is past its eighth group before the dump ends.
			deadline := time.Now().Add(10 * time.Second)
			for e.BytesConverted() == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			e.DumpEnded()
			if _, err := Run(context.Background(), Config{InputDir: in, OutputDir: out, Timestamp: at3822, Compression: "none", RowGroupSize: 100, Early: e}); err != nil {
				t.Fatalf("Run: %v", err)
			}
			got := readBack3852(t, filepath.Join(out, snap3822, "d", "t.parquet"))
			if got.groups != want.groups {
				t.Errorf("%d groups, want %d", got.groups, want.groups)
			}
			sameSnapshot3822(t, got, want)
			slotsFree(t, e.groupSlots, 0)
			e.gate.mu.Lock()
			busy := e.gate.busy
			e.gate.mu.Unlock()
			if busy != 0 {
				t.Errorf("%d places of the gate were not given back", busy)
			}
		})
	}
}
