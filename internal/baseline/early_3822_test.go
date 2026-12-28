package baseline

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// #3822: a dump converted while it is being written must give the snapshot
// the conversion after the dump gives: the same rows, the same content
// digest and row count. The rows of a table are in the order mydumper
// finished its files, where the conversion after the dump reads the files
// by name.

var at3822 = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

const snap3822 = "2026-01-02T03-04-05Z"

// dump3822 writes a dump of table d.t in four files, as mydumper
// --chunk-filesize names them, and returns their names in the order
// mydumper finishes them.
func dump3822(t *testing.T, dir string) []string {
	t.Helper()
	writeFile(t, dir, "metadata", sampleMetadata)
	writeFile(t, dir, "d.t-schema.sql", schema3852)
	names := []string{"d.t.00000.sql", "d.t.00000.00001.sql", "d.t.00000.00002.sql", "d.t.00001.sql"}
	for i, name := range names {
		writeFile(t, dir, name, dumpFile3852(i*500, (i+1)*500, 40))
	}
	return names
}

func plainRun3822(t *testing.T) written3852 {
	t.Helper()
	in, out := t.TempDir(), t.TempDir()
	dump3822(t, in)
	if _, err := Run(context.Background(), Config{InputDir: in, OutputDir: out, Timestamp: at3822, Compression: "none"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	return readBack3852(t, filepath.Join(out, snap3822, "d", "t.parquet"))
}

func start3822(t *testing.T, in, out string, dumpWorkers int) *EarlyConversion {
	t.Helper()
	e, err := StartEarlyConversion(context.Background(), EarlyConfig{
		InputDir: in, SnapDir: filepath.Join(out, snap3822), Compression: "none", DumpWorkers: dumpWorkers})
	if err != nil {
		t.Fatalf("StartEarlyConversion: %v", err)
	}
	return e
}

func sameSnapshot3822(t *testing.T, got, want written3852) {
	t.Helper()
	if len(want.rows) != 2000 {
		t.Fatalf("the plain run wrote %d rows, want 2000", len(want.rows))
	}
	slices.Sort(got.rows)
	slices.Sort(want.rows)
	if !reflect.DeepEqual(got.rows, want.rows) {
		t.Errorf("rows differ from the conversion after the dump: %d rows, want %d", len(got.rows), len(want.rows))
	}
	if got.digest != want.digest || got.rowCount != want.rowCount {
		t.Errorf("digest %q rows %q, want %q and %q", got.digest, got.rowCount, want.digest, want.rowCount)
	}
}

func TestEarlyConversion_sameSnapshotAsAfterTheDump(t *testing.T) {
	want := plainRun3822(t)
	for name, dumpWorkers := range map[string]int{"every worker during the dump": -1, "none during the dump": 0} {
		t.Run(name, func(t *testing.T) {
			in, out := t.TempDir(), t.TempDir()
			names := dump3822(t, in)
			e := start3822(t, in, out, dumpWorkers)
			// A data file named before its table's schema file waits for it.
			e.FileWritten(names[0])
			e.FileWritten("metadata.header")
			e.FileWritten("d-schema-create.sql")
			e.FileWritten("d.t-schema.sql")
			e.FileWritten(names[1])
			e.FileWritten(names[2])
			// names[3] is never named: Run reads it.
			e.DumpEnded()
			stats, err := Run(context.Background(), Config{InputDir: in, OutputDir: out, Timestamp: at3822, Compression: "none", Early: e})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if stats.RowsWritten != 2000 {
				t.Errorf("rows written = %d, want 2000", stats.RowsWritten)
			}
			sameSnapshot3822(t, readBack3852(t, filepath.Join(out, snap3822, "d", "t.parquet")), want)
			if _, err := os.Stat(filepath.Join(out, snap3822, EarlyDir)); !os.IsNotExist(err) {
				t.Errorf("the early conversion's folder is still in the snapshot: %v", err)
			}
			if !SnapshotComplete(filepath.Join(out, snap3822)) {
				t.Error("the snapshot is not marked complete")
			}
			if e.BytesConverted() == 0 {
				t.Error("no dump file was emptied")
			}
		})
	}
}

// A file that was read is emptied and keeps its name, so the dump still
// lists its table.
func TestEarlyConversion_emptiesWhatItRead(t *testing.T) {
	in, out := t.TempDir(), t.TempDir()
	names := dump3822(t, in)
	e := start3822(t, in, out, -1)
	e.FileWritten("d.t-schema.sql")
	e.FileWritten(names[0])
	e.wait()
	fi, err := os.Stat(filepath.Join(in, names[0]))
	if err != nil || fi.Size() != 0 {
		t.Errorf("the file that was read: %v, size %v; want it there and empty", err, fi)
	}
	if fi, err := os.Stat(filepath.Join(in, names[1])); err != nil || fi.Size() == 0 {
		t.Errorf("a file that was not named was touched: %v", err)
	}
	e.Abort()
}

func TestEarlyConversion_abortLeavesNoSnapshot(t *testing.T) {
	in, out := t.TempDir(), t.TempDir()
	names := dump3822(t, in)
	e := start3822(t, in, out, -1)
	e.FileWritten("d.t-schema.sql")
	e.FileWritten(names[0])
	e.Abort()
	if entries, _ := os.ReadDir(out); len(entries) != 0 {
		t.Errorf("an aborted early conversion left %d entries in the output folder", len(entries))
	}
	// Abort twice, and names after it, are harmless.
	e.FileWritten(names[1])
	e.Abort()
}

// A data file the early conversion cannot read fails the run, with no
// snapshot published.
func TestEarlyConversion_aBadFileFailsTheRun(t *testing.T) {
	in, out := t.TempDir(), t.TempDir()
	names := dump3822(t, in)
	writeFile(t, in, names[1], "INSERT INTO `t` VALUES(1,\"a\"\n") // cut short
	e := start3822(t, in, out, -1)
	e.FileWritten("d.t-schema.sql")
	e.FileWritten(names[0])
	e.FileWritten(names[1])
	e.DumpEnded()
	_, err := Run(context.Background(), Config{InputDir: in, OutputDir: out, Timestamp: at3822, Compression: "none", Early: e})
	if err == nil {
		t.Fatal("Run succeeded over a data file that is cut short")
	}
	if SnapshotComplete(filepath.Join(out, snap3822)) {
		t.Error("the snapshot of a failed run reads as complete")
	}
	if _, serr := os.Stat(filepath.Join(out, snap3822, "d", "t.parquet")); !os.IsNotExist(serr) {
		t.Errorf("the failed table has a file in the snapshot: %v", serr)
	}
}

// A nil conversion is what a read without one passes around.
func TestEarlyConversion_nilIsNoConversion(t *testing.T) {
	var e *EarlyConversion
	e.FileWritten("d.t.00000.sql")
	e.DumpEnded()
	e.Abort()
	if e.BytesConverted() != 0 || e.take("d.t-schema.sql") != nil {
		t.Error("a nil conversion did something")
	}
}

func TestSlotGate_theLimitHoldsAndCanBeRaised(t *testing.T) {
	g := newSlotGate(0)
	took := make(chan struct{}, 3)
	for range 3 {
		go func() { g.take(); took <- struct{}{} }()
	}
	select {
	case <-took:
		t.Fatal("a slot was taken under a limit of 0")
	case <-time.After(50 * time.Millisecond):
	}
	g.setLimit(2)
	<-took
	<-took
	select {
	case <-took:
		t.Fatal("three slots were taken under a limit of 2")
	case <-time.After(50 * time.Millisecond):
	}
	g.free()
	<-took
}

// With --stream mydumper leaves the "Started dump at" line out of metadata
// and writes it to metadata.header.
func TestParseMetadata_startedAtFromTheHeaderFile(t *testing.T) {
	dir := t.TempDir()
	_, rest, _ := strings.Cut(sampleMetadata, "\n")
	writeFile(t, dir, "metadata", rest)
	if _, err := ParseMetadata(dir); err == nil {
		t.Fatal("metadata with no start line and no header file was accepted")
	}
	writeFile(t, dir, MetadataHeaderFile, "# Started dump at: 2025-02-28 00:00:00\n[config]\nquote_character = BACKTICK\n")
	m, err := ParseMetadata(dir)
	if err != nil {
		t.Fatalf("ParseMetadata: %v", err)
	}
	if want := time.Date(2025, 2, 28, 0, 0, 0, 0, time.UTC); !m.StartedAt.Equal(want) {
		t.Errorf("StartedAt = %v, want %v", m.StartedAt, want)
	}
}
