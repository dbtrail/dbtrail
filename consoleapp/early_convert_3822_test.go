package consoleapp

import (
	"context"
	"slices"
	"testing"

	"github.com/dbtrail/dbtrail/internal/mydumperlock"
)

func TestStreamedFileName(t *testing.T) {
	for line, want := range map[string]string{
		"-- shop.orders.00000.sql 0":          "shop.orders.00000.sql",
		"-- shop.orders.00000.00001.sql 0":    "shop.orders.00000.00001.sql",
		"-- shop.orders-schema.sql 123":       "shop.orders-schema.sql",
		"-- a name with spaces.00000.sql 0":   "a name with spaces.00000.sql",
		"":                                    "",
		"-- ":                                 "",
		"-- shop.orders.00000.sql":            "",
		"-- shop.orders.00000.sql x":          "",
		"INSERT INTO `t` VALUES (1,'-- a 0')": "",
	} {
		got, ok := streamedFileName(line)
		if got != want || ok != (want != "") {
			t.Errorf("streamedFileName(%q) = %q, %v; want %q", line, got, ok, want)
		}
	}
}

// mydumper's output comes in pieces that end anywhere.
func TestFileNameWriter_namesAcrossWrites(t *testing.T) {
	var got []string
	w := &fileNameWriter{fn: func(name string) { got = append(got, name) }}
	for _, piece := range []string{"\n-- d.t-sch", "ema.sql 0\n\n-- d.t.00000.sql 0\n", "\n-- d.t.00000.00001.sql", " 0\n", "\n-- metadata 0"} {
		if n, err := w.Write([]byte(piece)); n != len(piece) || err != nil {
			t.Fatalf("Write = %d, %v", n, err)
		}
	}
	// The last line has no end yet: it is not a name until it has one.
	want := []string{"d.t-schema.sql", "d.t.00000.sql", "d.t.00000.00001.sql"}
	if !slices.Equal(got, want) {
		t.Errorf("names = %q, want %q", got, want)
	}
}

// --outputdir and its value stay last: a wrapper script reads the folder
// there.
func TestWithFileNames_keepsTheOutputFolderLast(t *testing.T) {
	got := withFileNames([]string{"--threads", "4", "--outputdir", "/x/dump"})
	want := []string{"--threads", "4", "--chunk-filesize", "64", "--stream=NO_STREAM_AND_NO_DELETE", "--outputdir", "/x/dump"}
	if !slices.Equal(got, want) {
		t.Errorf("args = %q, want %q", got, want)
	}
}

// The dump step is never traded for a shorter read: below earlyMinCPUs
// nothing is parsed beside mydumper, and above it mydumper's threads and
// the writer keep a CPU each.
func TestEarlyDumpWorkers(t *testing.T) {
	for cpus, want := range map[int]int{1: 0, 2: 0, 4: 0, 7: 0, 8: 3, 16: 11, 64: 59} {
		if got := earlyDumpWorkers(cpus); got != want {
			t.Errorf("earlyDumpWorkers(%d) = %d, want %d", cpus, got, want)
		}
		if got := earlyDumpWorkers(cpus); got > 0 && got+mydumperThreads >= cpus {
			t.Errorf("earlyDumpWorkers(%d) = %d leaves no CPU beside mydumper's %d threads", cpus, got, mydumperThreads)
		}
	}
}

func TestBaselineEarlyConvertFromEnv(t *testing.T) {
	for value, want := range map[string]bool{"": true, "1": true, "true": true, "0": false, "false": false, " false ": false, "nonsense": true} {
		t.Setenv("BINTRAIL_CONSOLE_BASELINE_EARLY_CONVERT", value)
		if got := baselineEarlyConvertFromEnv(); got != want {
			t.Errorf("with %q: %v, want %v", value, got, want)
		}
	}
}

// A mydumper older than the one measured, or of unknown version, runs the
// dump as before.
func TestDumpFilesFrom_onlyAMydumperKnownToNameItsFiles(t *testing.T) {
	ctx := withDumpFiles(context.Background(), func(string) {})
	for name, tc := range map[string]struct {
		ctx  context.Context
		plan mydumperPlan
		want bool
	}{
		"1.0.3":           {ctx, mydumperPlan{versionKnown: true, version: mydumperlock.Version{Major: 1, Minor: 0, Patch: 3}}, true},
		"newer":           {ctx, mydumperPlan{versionKnown: true, version: mydumperlock.Version{Major: 1, Minor: 2, Patch: 0}}, true},
		"0.19":            {ctx, mydumperPlan{versionKnown: true, version: mydumperlock.Version{Major: 0, Minor: 19, Patch: 3}}, false},
		"unknown version": {ctx, mydumperPlan{}, false},
		"not asked":       {context.Background(), mydumperPlan{versionKnown: true, version: mydumperlock.Version{Major: 1, Minor: 0, Patch: 3}}, false},
	} {
		if got := dumpFilesFrom(tc.ctx, tc.plan) != nil; got != tc.want {
			t.Errorf("%s: names asked for = %v, want %v", name, got, tc.want)
		}
	}
}
