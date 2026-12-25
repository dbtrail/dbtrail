package consoleapp

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/mydumperlock"
)

// The dump of a full read is written compressed when the build and the host
// can do it, and plain, with the reason, when they cannot (#3821).
func TestPlanDumpCompression_3821(t *testing.T) {
	oldOn, oldLook := upConsoleBaselineDumpCompress, lookZstd
	t.Cleanup(func() { upConsoleBaselineDumpCompress, lookZstd = oldOn, oldLook })
	found := func() (string, error) { return "/usr/bin/zstd", nil }
	missing := func() (string, error) { return "", errors.New("executable file not found in $PATH") }
	v := func(major, minor, patch int) mydumperPlan {
		return mydumperPlan{versionKnown: true, version: mydumperlock.Version{Major: major, Minor: minor, Patch: patch}}
	}

	for _, tc := range []struct {
		name string
		on   bool
		look func() (string, error)
		plan mydumperPlan
		want bool
		why  string
	}{
		{"the pinned build", true, found, v(1, 0, 3), true, ""},
		{"a newer build", true, found, v(1, 2, 0), true, ""},
		{"turned off", false, found, v(1, 0, 3), false, "BINTRAIL_CONSOLE_BASELINE_DUMP_COMPRESS"},
		{"version not read", true, found, mydumperPlan{}, false, "could not be read"},
		{"an older build", true, found, v(0, 19, 3), false, "0.19.3 is older than 1.0.3"},
		{"no zstd program", true, missing, v(1, 0, 3), false, "install the zstd package"},
	} {
		upConsoleBaselineDumpCompress, lookZstd = tc.on, tc.look
		got, why := planDumpCompression(tc.plan)
		if got != tc.want || !strings.Contains(why, tc.why) || (got && why != "") {
			t.Errorf("%s: got %v, %q; want %v with %q", tc.name, got, why, tc.want, tc.why)
		}
	}
}

// --outputdir stays last: docker wrapper scripts read the last argument.
func TestWithDumpCompression_3821(t *testing.T) {
	got := withDumpCompression([]string{"--host", "h", "--database", "shop", "--outputdir", "/out"})
	want := []string{"--host", "h", "--database", "shop", "--compress", "zstd", "--outputdir", "/out"}
	if !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
	in := []string{"--host", "h", "--outputdir", "/out"}
	_ = withDumpCompression(in)
	if !slices.Equal(in, []string{"--host", "h", "--outputdir", "/out"}) {
		t.Errorf("the arguments given were changed: %q", in)
	}
}

func TestBaselineDumpCompressFromEnv_3821(t *testing.T) {
	for v, want := range map[string]bool{
		"":      true,
		"  ":    true,
		"1":     true,
		"true":  true,
		"0":     false,
		"false": false,
		" 0 ":   false,
		"FALSE": false,
		"off":   true, // not a value it takes: logged, stays on
		"no":    true,
	} {
		t.Setenv("BINTRAIL_CONSOLE_BASELINE_DUMP_COMPRESS", v)
		if got := baselineDumpCompressFromEnv(); got != want {
			t.Errorf("%q: got %v, want %v", v, got, want)
		}
	}
}

// A compressed dump is not measured against the estimate, which is of the
// plain one: the line gives what is written and its pace, no total and no
// time left.
func TestProgressLine_compressedDump_3821(t *testing.T) {
	const gib = int64(1) << 30
	got := progressLine(progressSample{step: console.ReadStepDump, tables: 167, bytesDone: 12 * gib, elapsed: 47 * time.Minute, compressed: true})
	for _, want := range []string{"12.0 GiB written, compressed", "/min", "the copy is written from them next"} {
		if !strings.Contains(got, want) {
			t.Errorf("line %q: want it to hold %q", got, want)
		}
	}
	for _, not := range []string{" of about ", " left"} {
		if strings.Contains(got, not) {
			t.Errorf("line %q: holds %q, which compares a compressed size with the estimate of the plain one", got, not)
		}
	}
}

func TestDumpFolderCompressed_3821(t *testing.T) {
	dir := t.TempDir()
	if dumpFolderCompressed(dir) {
		t.Error("an empty folder reads as compressed")
	}
	if err := os.WriteFile(filepath.Join(dir, "shop.orders-schema.sql"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if dumpFolderCompressed(dir) {
		t.Error("a plain dump reads as compressed")
	}
	if err := os.WriteFile(filepath.Join(dir, "shop.orders.00000.sql.zst"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if !dumpFolderCompressed(dir) {
		t.Error("a folder with a .zst file does not read as compressed")
	}
	if dumpFolderCompressed(filepath.Join(dir, "absent")) {
		t.Error("a folder that is not there reads as compressed")
	}
}
