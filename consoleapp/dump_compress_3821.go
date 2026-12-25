package consoleapp

import (
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"

	"github.com/dbtrail/dbtrail/internal/mydumperlock"
)

// The dump of a full read is kept compressed in the working folder (#3821).
//
// mydumper writes the whole database into the working folder before any of
// it becomes Parquet, and uncompressed that dump is close to the size of the
// data: the DBTrail host needed about the room of the source for a file it
// deletes when the read ends. With --compress zstd mydumper pipes each file
// through the zstd program as it writes it, and baseline.Run reads the
// files as they are, so the plain dump is never on disk.
//
// The compression runs on the DBTrail host, not on the source. That is the
// difference from --compress-protocol (#3521), which made the source
// compress on its own processors and stays off.

// upConsoleBaselineDumpCompress is BINTRAIL_CONSOLE_BASELINE_DUMP_COMPRESS:
// on unless set to 0 or false.
var upConsoleBaselineDumpCompress = true

// dumpCompressFloor is the oldest mydumper measured to write a dump with
// --compress zstd that baseline.Run converts to the same snapshot as the
// plain one (1.0.3-1, the build the images ship). Older builds spell the
// option otherwise or were not tried, so they keep the plain dump.
var dumpCompressFloor = mydumperlock.Version{Major: 1, Minor: 0, Patch: 3}

// lookZstd finds the zstd program mydumper runs for --compress zstd: it
// stops with "zstd was not found in PATH" without one. A seam for the tests.
var lookZstd = func() (string, error) { return exec.LookPath("zstd") }

// baselineDumpCompressFromEnv reads BINTRAIL_CONSOLE_BASELINE_DUMP_COMPRESS:
// unset is on, a value strconv.ParseBool takes sets it. Any other value is
// said in the log and leaves it on; both ways make the same snapshot, so a
// typo does not stop one.
func baselineDumpCompressFromEnv() bool {
	v := strings.TrimSpace(os.Getenv("BINTRAIL_CONSOLE_BASELINE_DUMP_COMPRESS"))
	if v == "" {
		return true
	}
	on, err := strconv.ParseBool(v)
	if err != nil {
		slog.Warn("console: BINTRAIL_CONSOLE_BASELINE_DUMP_COMPRESS is not 1, true, 0 or false; the dump of a full read stays compressed in the working folder",
			"value", v)
		return true
	}
	return on
}

// planDumpCompression says whether this dump is written compressed, and
// when it is not, why, in words for the log. It never fails a read: the
// plain dump makes the same snapshot and only needs more room.
func planDumpCompression(plan mydumperPlan) (bool, string) {
	switch {
	case !upConsoleBaselineDumpCompress:
		return false, "BINTRAIL_CONSOLE_BASELINE_DUMP_COMPRESS turns it off"
	case !plan.versionKnown:
		return false, "the version of mydumper could not be read"
	case plan.version.Less(dumpCompressFloor):
		return false, fmt.Sprintf("mydumper %s is older than %s, the oldest build DBTrail asks for a compressed dump", plan.version, dumpCompressFloor)
	}
	if _, err := lookZstd(); err != nil {
		return false, fmt.Sprintf("the zstd program is not on the PATH of the DBTrail process (%v); install the zstd package", err)
	}
	return true, ""
}

// withDumpCompression adds --compress zstd to args, before --outputdir:
// docker wrapper scripts read the last argument for the mount.
func withDumpCompression(args []string) []string {
	n := len(args)
	if n < 2 || args[n-2] != "--outputdir" {
		return append(args, "--compress", "zstd")
	}
	out := make([]string, 0, n+2)
	out = append(out, args[:n-2]...)
	out = append(out, "--compress", "zstd")
	return append(out, args[n-2:]...)
}
