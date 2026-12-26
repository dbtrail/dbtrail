package consoleapp

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/mydumperlock"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// A full read writes its copy while mydumper is still dumping (#3822).
//
// mydumper is run so that it names, on its standard output, every file it
// has finished (--stream=NO_STREAM_AND_NO_DELETE: the names only, nothing
// streamed, nothing deleted), with --chunk-filesize so that a large table is
// many files. Each name goes to a baseline.EarlyConversion, which converts
// the file and empties it. baseline.Run then finishes the snapshot as it
// always did. See internal/baseline/early.go for what is and is not
// published by whom.
//
// Why: the conversion used to wait for the whole dump. Started with the
// dump, on the CPUs mydumper leaves free (earlyDumpWorkers), the read ends
// sooner and the working folder holds less of the dump at once. mydumper is
// not held back.

// upConsoleBaselineEarlyConvert is BINTRAIL_CONSOLE_BASELINE_EARLY_CONVERT:
// on unless set to 0 or false.
var upConsoleBaselineEarlyConvert = true

// earlyConvertFloor is the oldest mydumper measured to name its finished
// files this way (1.0.3-1, the build the images ship). An older build runs
// the dump as before and the copy is written after it.
var earlyConvertFloor = mydumperlock.Version{Major: 1, Minor: 0, Patch: 3}

// earlyChunkFileMB is --chunk-filesize: how much of a table mydumper writes
// before it closes the file and starts the next. Measured against no limit
// on a 2.1 GB dump, it did not change how long the dump takes.
const earlyChunkFileMB = 64

// earlyConvertEnv names the setting that turns the early conversion off.
const earlyConvertEnv = "BINTRAIL_CONSOLE_BASELINE_EARLY_CONVERT"

// baselineEarlyConvertFromEnv reads BINTRAIL_CONSOLE_BASELINE_EARLY_CONVERT:
// unset is on, a value strconv.ParseBool takes sets it. Any other value is
// said in the log and leaves it on; both ways make the same snapshot.
func baselineEarlyConvertFromEnv() bool {
	v := strings.TrimSpace(os.Getenv(earlyConvertEnv))
	if v == "" {
		return true
	}
	on, err := strconv.ParseBool(v)
	if err != nil {
		slog.Warn("console: the setting is not 1, true, 0 or false; a full read writes its copy while the dump runs",
			"setting", earlyConvertEnv, "value", v)
		return true
	}
	return on
}

type dumpFilesKey struct{}

// withDumpFiles asks runMydumper to have mydumper name each file it
// finishes, and to hand each name to fn. fn must not block: mydumper waits
// for its output to be read before it goes on.
func withDumpFiles(ctx context.Context, fn func(name string)) context.Context {
	return context.WithValue(ctx, dumpFilesKey{}, fn)
}

// dumpFilesFrom is the function withDumpFiles handed, nil without one or
// when this mydumper cannot name its files.
func dumpFilesFrom(ctx context.Context, plan mydumperPlan) func(string) {
	fn, _ := ctx.Value(dumpFilesKey{}).(func(string))
	if fn == nil || !plan.versionKnown || plan.version.Less(earlyConvertFloor) {
		return nil
	}
	return fn
}

// withFileNames adds the options that make mydumper name its finished
// files, before --outputdir: docker wrapper scripts read the last argument
// for the mount.
func withFileNames(args []string) []string {
	extra := []string{"--chunk-filesize", strconv.Itoa(earlyChunkFileMB), "--stream=NO_STREAM_AND_NO_DELETE"}
	n := len(args)
	if n < 2 || args[n-2] != "--outputdir" {
		return append(args, extra...)
	}
	out := make([]string, 0, n+len(extra))
	out = append(out, args[:n-2]...)
	out = append(out, extra...)
	return append(out, args[n-2:]...)
}

// fileNameWriter is mydumper's standard output under --stream: for each
// finished file a line "-- <name> <size>", the size 0 when nothing is
// streamed, between empty lines. Each name is handed to fn.
type fileNameWriter struct {
	fn   func(name string)
	rest []byte
}

func (w *fileNameWriter) Write(p []byte) (int, error) {
	w.rest = append(w.rest, p...)
	for {
		nl := bytes.IndexByte(w.rest, '\n')
		if nl < 0 {
			return len(p), nil
		}
		line := string(w.rest[:nl])
		w.rest = w.rest[nl+1:]
		if name, ok := streamedFileName(line); ok {
			w.fn(name)
		}
	}
}

// streamedFileName reads the file name of a "-- <name> <size>" line.
func streamedFileName(line string) (string, bool) {
	rest, ok := strings.CutPrefix(line, "-- ")
	if !ok {
		return "", false
	}
	sp := strings.LastIndexByte(rest, ' ')
	if sp <= 0 {
		return "", false
	}
	if _, err := strconv.ParseUint(rest[sp+1:], 10, 64); err != nil {
		return "", false
	}
	return rest[:sp], true
}

// startEarlyConversion starts the early conversion of a full read whose
// dump is about to start, nil when this read does not get one: the setting
// is off, the server has no local folder, or the snapshot folder this read
// would write already holds something (then it is not this read's alone,
// and nothing is written into it before the dump has ended). ownSnapshot is
// the snapshot folder's name when this read owns it. A failure to start is
// logged and the read goes on as before.
func (s *baselineSupervisor) startEarlyConversion(req console.BaselineRequest, dumpDir string, at time.Time) (early *baseline.EarlyConversion, ownSnapshot string) {
	if !upConsoleBaselineEarlyConvert || req.LocalDir == "" {
		return nil, ""
	}
	name := reconstruct.SnapshotDirName(at)
	snapDir := filepath.Join(req.LocalDir, name)
	if vacant, err := reconstruct.SnapshotDirVacant(snapDir); err != nil || !vacant {
		return nil, ""
	}
	journalDir(req, req.LocalDir, name)
	// The same codec dumpBaselineConfig gives baseline.Run.
	e, err := baseline.StartEarlyConversion(soloLaneCtx(s.ctx, laneSnapshot), baseline.EarlyConfig{
		InputDir: dumpDir, SnapDir: snapDir, Compression: "zstd", DumpWorkers: earlyDumpWorkers(runtime.NumCPU())})
	if err != nil {
		slog.Warn("console snapshot: could not start writing the copy while the dump runs; it is written after the dump",
			"server", req.ServerID, "error", err)
		return nil, ""
	}
	if earlyConversionStarted != nil {
		earlyConversionStarted(e)
	}
	return e, name
}

// earlyConversionStarted is told each early conversion that starts; a test
// sets it to see that a read had one.
var earlyConversionStarted func(*baseline.EarlyConversion)

// mydumperThreads is the --threads the full read gives mydumper.
const mydumperThreads = 4

// earlyMinCPUs is the fewest CPUs with which any of the dump is parsed
// while mydumper runs. Measured on 4 CPUs, parsing beside mydumper made the
// dump step 13 to 37% longer; on 16, with 12 parsing, it did not. Between
// the two nothing is measured, so below this the parsing waits for the dump
// to end.
const earlyMinCPUs = 8

// earlyDumpWorkers is how many of the read's workers parse while mydumper
// runs, on a host with cpus CPUs: those its threads leave free, less one
// for the goroutines that write the Parquet files, which are not counted
// among the workers. 0 below earlyMinCPUs: the files mydumper finishes are
// queued and emptied as they are read, once the dump has ended. The dump
// step comes first: how long the source's snapshot stays open is not
// traded for a shorter read.
func earlyDumpWorkers(cpus int) int {
	if cpus < earlyMinCPUs {
		return 0
	}
	return cpus - mydumperThreads - 1
}
