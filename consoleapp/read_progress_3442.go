package consoleapp

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgbaseline"
)

// How far a full read has got (#3442), and how big it is before it starts.
//
// The first snapshot of a real database can take hours, and all `snapshot
// run` said meanwhile was how long it had been waiting, so a slow read and a
// stuck one looked the same. A full read now carries a progress line on its
// status, which `snapshot run`, `snapshot status` and the Snapshots page all
// show as the daemon wrote it.
//
// What is measured, and why nothing else:
//
//   - Nothing new is asked of the source. The totals are the estimate the
//     read's disk check already takes before it starts (checkDumpDisk,
//     checkPGCopyDisk), and the rest comes from what the read has written.
//   - MySQL and MariaDB read in two steps. While mydumper runs ("dump"), the
//     measure is the size of its folder. No table can be counted as done
//     then: mydumper 1.0.3 writes a table in several files at once, keeps
//     writing to the first ones after the next have started, and names the
//     tables it finished only in the metadata it writes at the very end
//     (watched on a real dump for #3442). Then the copy is written from that
//     folder ("write"): a table counts once its Parquet file is closed
//     (baseline.Config.TableWritten), and since each table's dump files are
//     removed once it is written, the folder shrinking is the pace.
//   - PostgreSQL copies each table straight into the snapshot ("copy"). A
//     table counts once its file is closed (pgbaseline.Config.TableWritten),
//     and adds its own size from the estimate, so what is done and the total
//     are in the same unit. The Parquet's bytes are not that unit: measured
//     against the table's size they run from 0.007x to 1.22x (#3029).
//
// A table being written is never counted, so a pace over tables lags behind
// the work. While less than a tenth of the read is counted, no pace and no
// time left are said: with one big table still in progress they would say
// years.

// readProgressEvery is how often a running full read's progress is measured.
var readProgressEvery = 5 * time.Second

// readProgressNow is the progress clock; a test sets it.
var readProgressNow = time.Now

// testHookReadProgressWrite is handed each measurement between its taking
// and its write: the seam a test holds a measurement in, to see what stop
// does to it, or records every line a real read produced. Never set in
// production.
var testHookReadProgressWrite func(*console.ReadProgress)

// progressPaceAfter: a pace measured over less than this says nothing.
const progressPaceAfter = 30 * time.Second

// firstSnapshotRate and firstSnapshotSlowRate are the two ends of the time
// `server add` gives for the first snapshot, in bytes per second, in the
// binary units the sizes are printed in. firstSnapshotRate is the 100 MB/s of
// #3442, the fast end. firstSnapshotSlowRate is the slowest full read
// measured on AWS for the 0.162.0 recording: 503 MiB of MySQL in 34 s, about
// 14.8 MiB/s, rounded to 15. The PostgreSQL read of the same recording, 638
// MiB in 16.6 s, ran at about 38 MiB/s, inside the range. A single time at
// 100 MiB/s promised several times too little.
const (
	firstSnapshotRate     = 100 << 20
	firstSnapshotSlowRate = 15 << 20
)

// shortReadBelow is the size under which `server add` gives no time for the
// first snapshot and calls it a short read: what takes under a minute even at
// firstSnapshotSlowRate (900 MiB). Measured at the slow end, so no size
// called short is one the range above it would put at several minutes.
const shortReadBelow = 60 * firstSnapshotSlowRate

// readTracker measures one full read while it runs. It is created by run()
// before the read starts and stopped before the read's end is recorded.
//
// Locks: t.mu guards the fields below it, written by the read's own
// goroutine (beginStep, noteEstimate) and by baseline.Run's and
// pgbaseline.Run's workers (tableWritten), and read by the measuring
// goroutine. The status the line goes on (own) is written under s.mu, like
// every other field of a job's status. The two locks are never held together:
// publish copies what it needs under t.mu, lets go, measures the folder with
// no lock held, and only then takes s.mu.
type readTracker struct {
	s        *baselineSupervisor
	serverID string
	// own is the status entry Trigger wrote for this read. The line is
	// written there only while its state is "running".
	own *console.BaselineStatus

	mu         sync.Mutex
	step       string
	since      time.Time
	dir        string
	startBytes int64 // "write": the dump folder's size as the step began
	tables     int
	bytes      int64
	sizes      map[string]int64 // PostgreSQL: each table's size, by pgbaseline.CopySizeKey
	tablesDone int
	bytesDone  int64 // "copy": the estimated size of the tables copied

	cancel   context.CancelFunc
	done     chan struct{}
	stopOnce sync.Once
}

// startReadProgress starts measuring the full read of req, whose status
// entry Trigger wrote. nil when there is none (a run driven without
// Trigger), and every method of a nil tracker does nothing.
func (s *baselineSupervisor) startReadProgress(req console.BaselineRequest) *readTracker {
	s.mu.Lock()
	defer s.mu.Unlock()
	own := s.jobs[req.ServerID]
	if own == nil || own.State != "running" {
		return nil
	}
	parent := s.ctx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	t := &readTracker{s: s, serverID: req.ServerID, own: own, cancel: cancel, done: make(chan struct{})}
	if s.readProgress == nil {
		s.readProgress = map[string]*readTracker{}
	}
	s.readProgress[req.ServerID] = t
	go t.loop(ctx)
	return t
}

// readTrackerFor is the tracker of the full read running for serverID, nil
// when none is: a read of some tables alone, which an update starts (#2640),
// has none, so it never takes a whole server's total for its own.
func (s *baselineSupervisor) readTrackerFor(serverID string) *readTracker {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readProgress[serverID]
}

func (t *readTracker) loop(ctx context.Context) {
	defer close(t.done)
	tick := time.NewTicker(readProgressEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			t.publish()
		}
	}
}

// stop ends the measuring and takes the line off the status. It waits for
// the measuring goroutine to return first. Without the wait, a measurement
// that read the folder before the stop could write its line after it, onto a
// status that is still "running" until the read's end is recorded, and that
// line would stay on the finished read's status. run() calls it before
// completeDump; a second call does nothing.
func (t *readTracker) stop() {
	if t == nil {
		return
	}
	t.stopOnce.Do(func() {
		t.cancel()
		<-t.done
		t.s.mu.Lock()
		defer t.s.mu.Unlock()
		t.own.Progress = nil
		if t.s.readProgress[t.serverID] == t {
			delete(t.s.readProgress, t.serverID)
		}
	})
}

// noteEstimate keeps the read's totals. An estimate of no tables is no
// estimate: nothing to compare with.
func (t *readTracker) noteEstimate(tables int, bytes int64, sizes map[string]int64) {
	if t == nil || tables <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.tables, t.bytes, t.sizes = tables, max(bytes, 0), sizes
}

// beginStep starts a step over again: a retry of the dump (#1986) writes a
// new folder from nothing, and the step after the dump measures from its
// own start. dir is the dump folder ("dump" and "write"), "" for "copy".
func (t *readTracker) beginStep(step, dir string) {
	if t == nil {
		return
	}
	var start int64
	if step == console.ReadStepWrite {
		start, _ = dumpFolderBytes(dir)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.step, t.dir, t.since, t.startBytes = step, dir, readProgressNow(), start
	t.tablesDone, t.bytesDone = 0, 0
}

// tableWritten counts a table whose file is written and closed.
func (t *readTracker) tableWritten(schema, table string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.tablesDone++
	t.bytesDone += t.sizes[pgbaseline.CopySizeKey(schema, table)]
}

// publish measures once and puts the line on the read's status.
func (t *readTracker) publish() {
	t.mu.Lock()
	p := progressSample{step: t.step, tables: t.tables, bytes: t.bytes, tablesDone: t.tablesDone, elapsed: readProgressNow().Sub(t.since)}
	dir, start, copied := t.dir, t.startBytes, t.bytesDone
	if t.step == console.ReadStepCopy && len(t.sizes) == 0 {
		p.bytes = 0 // tables alone: no size of each to add up
	}
	t.mu.Unlock()
	switch p.step {
	case "":
		return // nothing is being read yet (a disk check, a wait for a quiet source)
	case console.ReadStepDump:
		n, err := dumpFolderBytes(dir)
		if err != nil {
			return
		}
		p.bytesDone = n
		if dumpFolderCompressed(dir) {
			// #3821: what is in the folder is compressed and the estimate
			// is not, so the two say nothing about each other: no total
			// and no time left for this part.
			p.bytes, p.compressed = 0, true
		}
	case console.ReadStepWrite:
		n, err := dumpFolderBytes(dir)
		if err != nil {
			return
		}
		p.bytesLeft, p.bytesDone = n, max(start-n, 0)
	case console.ReadStepCopy:
		p.bytesDone = copied
	}
	rp := &console.ReadProgress{Step: p.step, Tables: p.tables, TablesDone: p.tablesDone, Line: progressLine(p)}
	if p.step != console.ReadStepWrite {
		rp.Bytes, rp.BytesDone = p.bytes, p.bytesDone
	}
	if testHookReadProgressWrite != nil {
		testHookReadProgressWrite(rp)
	}
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	if t.own.State == "running" {
		t.own.Progress = rp
	}
}

// dumpFolderBytes is the size of the files directly in dir: mydumper writes
// its dump flat. A file removed while it is listed adds nothing: the copy
// removes each table's dump files once it is written, so a file going away
// mid-listing is the normal case, not a reason to skip the measurement
// (dirBytes, the export's, fails on it).
func dumpFolderBytes(dir string) (int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	var n int64
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		if fi, err := e.Info(); err == nil {
			n += fi.Size()
		}
	}
	return n, nil
}

// dumpFolderCompressed reports whether mydumper is writing this dump
// compressed (#3821): any file there ends in .zst. Its schema files come
// first, so this is known from the dump's first seconds.
func dumpFolderCompressed(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".zst") {
			return true
		}
	}
	return false
}

// progressSample is one measurement of a step, everything progressLine
// says. tables and bytes are the estimate, 0 when not known. In "write",
// bytesDone is how much of the dump is written into the copy and bytesLeft
// how much is not yet.
type progressSample struct {
	step       string
	tables     int
	bytes      int64
	tablesDone int
	bytesDone  int64
	bytesLeft  int64
	elapsed    time.Duration
	compressed bool // "dump": the folder holds a compressed dump (#3821)
}

// progressLine says a measurement in words. Each part is said only when it
// can be told: "of" only under a total that was not passed, a pace only
// after progressPaceAfter, a time left only beside a pace.
func progressLine(p progressSample) string {
	switch p.step {
	case console.ReadStepDump:
		line := "reading the tables: " + sizeOfAbout(p.bytesDone, p.bytes) + " read"
		if p.compressed {
			line = "reading the tables: " + humanSize(p.bytesDone) + " written, compressed"
		}
		if pace, ok := paceOf(p.bytesDone, p.elapsed); ok {
			line += " (about " + humanSize(int64(pace)) + "/min)"
			if p.bytes > 0 && p.bytesDone < p.bytes {
				line += ", " + timeLeft(minutesAt(p.bytes-p.bytesDone, pace), " left for this part")
			}
		}
		return line + "; the copy is written from them next"
	case console.ReadStepWrite:
		line := "the tables are read; writing the copy: " + tablesOf(p.tablesDone, p.tables, "written")
		if pace, ok := paceOf(p.bytesDone, p.elapsed); ok && counted(p.bytesDone, p.bytesDone+p.bytesLeft) {
			line += ", " + timeLeft(minutesAt(p.bytesLeft, pace), " left")
		}
		return line
	case console.ReadStepCopy:
		line := tablesOf(p.tablesDone, p.tables, "copied")
		if p.bytes <= 0 {
			return line
		}
		line += ", " + sizeOfAbout(p.bytesDone, p.bytes)
		if pace, ok := paceOf(p.bytesDone, p.elapsed); ok && counted(p.bytesDone, p.bytes) {
			line += " (about " + humanSize(int64(pace)) + "/min)"
			if p.bytesDone < p.bytes {
				line += ", " + timeLeft(minutesAt(p.bytes-p.bytesDone, pace), " left")
			}
		}
		return line
	}
	return ""
}

// sizeOfAbout is "52.0 GiB of about 180.0 GiB", or the size alone with no
// total or once the total is passed: never "190 of 180".
func sizeOfAbout(done, total int64) string {
	if total > 0 && done < total {
		return humanSize(done) + " of about " + humanSize(total)
	}
	return humanSize(done)
}

// tablesOf is "40 of 167 tables", or "40 tables <verb>" with no total or past
// it (tables created after the estimate was read).
func tablesOf(done, total int, verb string) string {
	if total > 0 && done <= total {
		return fmt.Sprintf("%d of %s", done, plural(total, "table"))
	}
	return plural(done, "table") + " " + verb
}

// paceOf is bytes per minute, once there is a pace to tell.
func paceOf(done int64, elapsed time.Duration) (float64, bool) {
	if done <= 0 || elapsed < progressPaceAfter {
		return 0, false
	}
	return float64(done) / elapsed.Minutes(), true
}

// counted: at least a tenth of the total is counted, see the note at the top.
func counted(done, total int64) bool { return total > 0 && done*10 >= total }

func minutesAt(left int64, perMinute float64) time.Duration {
	return time.Duration(float64(left) / perMinute * float64(time.Minute))
}

// timeLeft is a time left in words, tail after it ("about 20 minutes left").
// The last stretch says no time at all: under a minute it is "almost done",
// "almost done with this part" for a part ("left for this part").
func timeLeft(d time.Duration, tail string) string {
	if d < time.Minute {
		if strings.HasSuffix(tail, " for this part") {
			return "almost done with this part"
		}
		return "almost done"
	}
	return aboutDuration(d) + tail
}

// aboutDuration is a duration in round words: minutes under an hour, hours
// to the half under two days, days after.
func aboutDuration(d time.Duration) string {
	if d < time.Minute {
		return "less than a minute"
	}
	n, unit := roundDuration(d)
	return "about " + countOf(n, unit)
}

// roundDuration is d rounded as aboutDuration says it, d a minute or more:
// how many, and of which unit.
func roundDuration(d time.Duration) (float64, string) {
	if m := math.Round(d.Minutes()); m < 60 {
		return m, "minute"
	}
	if h := math.Round(d.Hours()*2) / 2; h < 48 {
		return h, "hour"
	}
	return math.Round(d.Hours() / 24), "day"
}

// countOf is "1 hour", "1.5 hours", "34 minutes".
func countOf(n float64, unit string) string {
	if n != 1 {
		unit += "s"
	}
	return strconv.FormatFloat(n, 'f', -1, 64) + " " + unit
}

// aboutRange is a range of durations in round words: "between about 5 and 34
// minutes", "between about 31 minutes and 3.5 hours", or one time when both
// ends round to the same words. An end under a minute counts as a minute:
// no range starts in seconds.
func aboutRange(lo, hi time.Duration) string {
	nl, ul := roundDuration(max(lo, time.Minute))
	nh, uh := roundDuration(max(hi, time.Minute))
	switch {
	case nl == nh && ul == uh:
		return "about " + countOf(nh, uh)
	case ul == uh:
		return "between about " + strconv.FormatFloat(nl, 'f', -1, 64) + " and " + countOf(nh, uh)
	}
	return "between about " + countOf(nl, ul) + " and " + countOf(nh, uh)
}

// stillReadingLine is what `snapshot run` prints while it waits: the
// daemon's progress line, or, from a DBTrail that measures none (older, or a
// read not yet started), how long it has waited.
func stillReadingLine(b console.BaselineStatus, waited time.Duration) string {
	if b.Progress != nil && strings.TrimSpace(b.Progress.Line) != "" {
		return "still reading: " + b.Progress.Line
	}
	return fmt.Sprintf("still reading (%s)", waited.Round(time.Minute))
}

// readProgressTail is the same line for `snapshot status`, "" without one.
func readProgressTail(b console.BaselineStatus) string {
	if b.Progress != nil && strings.TrimSpace(b.Progress.Line) != "" {
		return ": " + b.Progress.Line
	}
	return ""
}

// ReadEstimate sizes the full read of req (#3442) with the very question,
// over the very tables, that the read's disk check asks before it starts,
// so what `server add` says is the total the read's progress counts to.
func (s *baselineSupervisor) ReadEstimate(ctx context.Context, req console.BaselineRequest) (console.ReadEstimate, error) {
	if req.Flavor == console.FlavorPostgres {
		ctx, cancel := context.WithTimeout(ctx, pgbaseline.CopyEstimateTimeout)
		defer cancel()
		est, err := pgCopyEstimateOf(ctx, req)
		if err != nil {
			return console.ReadEstimate{}, err
		}
		return console.ReadEstimate{Tables: est.Tables, Bytes: est.Bytes, Unsized: est.Unsized}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, dumpEstimateTimeout)
	defer cancel()
	est, err := dumpSizeEstimateFn(ctx, req.SourceDSN, req.SourceSSL, req.Schemas)
	if err != nil {
		return console.ReadEstimate{}, err
	}
	return console.ReadEstimate{Tables: est.Tables, Bytes: est.Bytes, Unsized: est.Unsized}, nil
}

// pgCopyEstimateOf is the estimate of req's snapshot, narrowed as
// pgBaselineConfig narrows the snapshot.
func pgCopyEstimateOf(ctx context.Context, req console.BaselineRequest) (pgbaseline.CopyEstimate, error) {
	filters := cliutil.BuildIndexFilters(strings.Join(req.Schemas, ","), "")
	return pgCopyEstimateFn(ctx, req.SourceDSN, req.Publication, filters)
}

// firstSnapshotEstimateLine is what `server add` says before the first
// snapshot: how big it is and roughly how long it takes.
func firstSnapshotEstimateLine(name string, est console.ReadEstimate) string {
	switch {
	case est.Tables <= 0:
		return name + ": DBTrail sees no tables to copy yet."
	case est.Bytes <= 0:
		return fmt.Sprintf("%s: %s. The source gave no size for them, so how long the first snapshot takes is not known.",
			name, plural(est.Tables, "table"))
	}
	line := fmt.Sprintf("%s: %s, about %s by the sizes the source reports, an estimate. ",
		name, plural(est.Tables, "table"), humanSize(est.Bytes))
	switch {
	case est.Bytes >= shortReadBelow:
		fast := time.Duration(float64(est.Bytes) / firstSnapshotRate * float64(time.Second))
		slow := time.Duration(float64(est.Bytes) / firstSnapshotSlowRate * float64(time.Second))
		line += fmt.Sprintf("The first snapshot reads all of it once; at 100 down to 15 MiB/s that takes %s, longer on a busy server.",
			aboutRange(fast, slow))
	case est.Unsized > 0:
		// A table with no size can be of any size: not called short.
		line += "The first snapshot reads all of it once."
	default:
		line += "The first snapshot reads all of it once; at this size that is a short read, longer on a busy server."
	}
	if est.Unsized > 0 {
		line += fmt.Sprintf(" The source gave no size for %d of them, so there is more.", est.Unsized)
	}
	return line
}

// firstSnapshotMachineNote is said by `server add` for a MySQL or MariaDB
// server before its first snapshot (#3521). Measured: with the dump on the
// source's own machine, the application stalled for seconds whatever the
// dump's settings; with DBTrail on another machine it did not.
const firstSnapshotMachineNote = "Run DBTrail on a different machine from the source: the first snapshot reads with 4 connections at once, and on the source's own machine it takes processors from your application."

// printFirstSnapshotNext ends `server add` (#3442): how big the first
// snapshot is and roughly how long it takes, note when it is not "", then
// the command that takes it.
// The size is asked of the daemon, which reads it on the source as the read
// itself will. A DBTrail that does not answer it (older, snapshots not
// enabled, a source that did not say) leaves the size out: the add worked,
// and an estimate is not worth an error.
func printFirstSnapshotNext(ctx context.Context, c *ctlClient, res ctlCheckResponse, note string, out io.Writer) {
	if res.Server != nil && res.Server.ID != "" {
		var got struct {
			Estimate *console.ReadEstimate `json:"estimate"`
		}
		if err := c.do(ctx, http.MethodGet, snapshotRoute(res.Server.ID)+"/estimate", nil, &got); err == nil && got.Estimate != nil {
			fmt.Fprintln(out, firstSnapshotEstimateLine(res.Name, *got.Estimate))
		}
	}
	if note != "" {
		fmt.Fprintln(out, note)
	}
	fmt.Fprintf(out, "Next, the first copy of its tables:  %sbintrail-console snapshot run %s\n", sudoPrefix(), res.Name)
}
