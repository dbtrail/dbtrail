package consoleapp

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgbaseline"
)

// slowProgress keeps the measuring goroutine from measuring by itself, so a
// test decides when each measurement is taken (publish).
func slowProgress(t *testing.T) {
	t.Helper()
	old := readProgressEvery
	readProgressEvery = time.Hour
	t.Cleanup(func() { readProgressEvery = old })
}

// progressClock makes readProgressNow return *at.
func progressClock(t *testing.T, at *time.Time) {
	t.Helper()
	old := readProgressNow
	readProgressNow = func() time.Time { return *at }
	t.Cleanup(func() { readProgressNow = old })
}

// runningRead is a supervisor holding one running full read of "id1", and
// its tracker.
func runningRead(t *testing.T) (*baselineSupervisor, *readTracker) {
	t.Helper()
	s := &baselineSupervisor{ctx: context.Background(), jobs: map[string]*console.BaselineStatus{
		"id1": {State: "running", Since: "2026-12-03T05:00:00Z"},
	}}
	tr := s.startReadProgress(console.BaselineRequest{ServerID: "id1"})
	if tr == nil {
		t.Fatal("no tracker for a running read")
	}
	t.Cleanup(tr.stop)
	return s, tr
}

func progressOf(s *baselineSupervisor) *console.ReadProgress { return s.Status("id1").Progress }

func writeSized3442(t *testing.T, dir, name string, size int) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), make([]byte, size), 0o644); err != nil {
		t.Fatal(err)
	}
}

// A mydumper 1.0.3 folder half written, as watched on a real dump for #3442:
// the schema files first, a table in several files at once (big), one
// renamed (mydumper_0 for a table named "we.ird"), metadata.partial until
// the end. Its bytes are counted; no table is counted as done, even one whose
// files have stopped growing: only the final metadata names those.
func TestReadProgressHalfWrittenDump(t *testing.T) {
	slowProgress(t)
	at := time.Date(2026, 12, 3, 5, 0, 0, 0, time.UTC)
	progressClock(t, &at)
	s, tr := runningRead(t)
	dir := t.TempDir()
	for name, size := range map[string]int{
		"metadata.partial":             456,
		"p3442x-schema-create.sql":     404,
		"p3442x.big-schema.sql":        451,
		"p3442x.big.00000.sql":         7000,
		"p3442x.big.00001.sql":         6000,
		"p3442x.small1-schema.sql":     415,
		"p3442x.small1.00000.sql":      306,
		"p3442x.mydumper_0-schema.sql": 383,
		"p3442x.mydumper_0.00000.sql":  289,
		"p3442x.empty1-schema.sql":     383,
	} {
		writeSized3442(t, dir, name, size)
	}
	if err := os.Mkdir(filepath.Join(dir, "not-a-file"), 0o755); err != nil {
		t.Fatal(err)
	}
	tr.noteEstimate(5, 100_000, nil)

	tr.publish()
	if p := progressOf(s); p != nil {
		t.Fatalf("a line before mydumper started writing: %+v", p)
	}
	tr.beginStep(console.ReadStepDump, dir)
	at = at.Add(2 * time.Minute)
	tr.publish()
	p := progressOf(s)
	const sum = 456 + 404 + 451 + 7000 + 6000 + 415 + 306 + 383 + 289 + 383
	if p == nil || p.Step != console.ReadStepDump || p.BytesDone != sum || p.Bytes != 100_000 || p.Tables != 5 || p.TablesDone != 0 {
		t.Fatalf("progress = %+v, want %d of 100000 bytes and no table done", p, sum)
	}
	if want := "reading the tables: 15.7 KiB of about 97.7 KiB read (about 7.9 KiB/min), about 10 minutes left for this part; the copy is written from them next"; p.Line != want {
		t.Errorf("line\n got %q\nwant %q", p.Line, want)
	}
	// big keeps growing in its first file while its next one is written.
	writeSized3442(t, dir, "p3442x.big.00000.sql", 9000)
	writeSized3442(t, dir, "p3442x.big.00002.sql", 100)
	tr.publish()
	if p := progressOf(s); p.BytesDone != sum+2000+100 || p.TablesDone != 0 {
		t.Fatalf("after more was written: %+v", p)
	}
}

// The copy is written from the dump: a table counts once baseline.Run says
// its file is closed, never because its dump files are there or gone, and
// the folder shrinking is the pace.
func TestReadProgressWriteStep(t *testing.T) {
	slowProgress(t)
	at := time.Date(2026, 12, 3, 6, 0, 0, 0, time.UTC)
	progressClock(t, &at)
	s, tr := runningRead(t)
	dir := t.TempDir()
	writeSized3442(t, dir, "shop.a.00000.sql", 3000)
	writeSized3442(t, dir, "shop.b.00000.sql", 1000)
	writeSized3442(t, dir, "metadata", 100)
	tr.noteEstimate(2, 5000, nil)
	tr.beginStep(console.ReadStepWrite, dir)
	at = at.Add(time.Minute)
	tr.publish()
	if p := progressOf(s); p.TablesDone != 0 || p.Line != "the tables are read; writing the copy: 0 of 2 tables" {
		t.Fatalf("before any table: %+v", p)
	}
	// a's files are gone (its file written), and the run has not said so
	// yet: not counted.
	if err := os.Remove(filepath.Join(dir, "shop.a.00000.sql")); err != nil {
		t.Fatal(err)
	}
	tr.publish()
	if p := progressOf(s); p.TablesDone != 0 {
		t.Fatalf("a table counted before its file was said closed: %+v", p)
	}
	tr.tableWritten("shop", "a")
	tr.publish()
	p := progressOf(s)
	if p.TablesDone != 1 || p.Bytes != 0 || p.BytesDone != 0 {
		t.Fatalf("after a: %+v", p)
	}
	if want := "the tables are read; writing the copy: 1 of 2 tables, less than a minute left"; p.Line != want {
		t.Errorf("line\n got %q\nwant %q", p.Line, want)
	}
}

// A retry of the dump with lock-all (#1986) writes a new folder from
// nothing: the bytes start over, and so does the clock.
func TestReadProgressRetryStartsOver(t *testing.T) {
	slowProgress(t)
	at := time.Date(2026, 12, 3, 7, 0, 0, 0, time.UTC)
	progressClock(t, &at)
	s, tr := runningRead(t)
	first, second := t.TempDir(), t.TempDir()
	writeSized3442(t, first, "shop.a.00000.sql", 5000)
	tr.beginStep(console.ReadStepDump, first)
	at = at.Add(time.Minute)
	tr.publish()
	if p := progressOf(s); p.BytesDone != 5000 {
		t.Fatalf("first attempt: %+v", p)
	}
	writeSized3442(t, second, "shop.a.00000.sql", 1000)
	tr.beginStep(console.ReadStepDump, second)
	at = at.Add(10 * time.Second)
	tr.publish()
	if p := progressOf(s); p.BytesDone != 1000 || p.Line != "reading the tables: 1000 B read; the copy is written from them next" {
		t.Fatalf("the retry kept the first attempt's bytes or pace: %+v", p)
	}
}

// PostgreSQL: nothing is said before the snapshot folder exists (the slot
// may be waited for), then each table closed adds its own size from the
// estimate, by its exact names.
func TestReadProgressPostgres(t *testing.T) {
	slowProgress(t)
	at := time.Date(2026, 12, 3, 8, 0, 0, 0, time.UTC)
	progressClock(t, &at)
	s, tr := runningRead(t)
	sizes := map[string]int64{
		pgbaseline.CopySizeKey("Shop", "Orders"): 600,
		pgbaseline.CopySizeKey("shop", "orders"): 300,
		pgbaseline.CopySizeKey("a.b", "c"):       100,
	}
	tr.noteEstimate(3, 1000, sizes)
	tr.publish()
	if p := progressOf(s); p != nil {
		t.Fatalf("a line before the copy started: %+v", p)
	}
	tr.beginStep(console.ReadStepCopy, "")
	at = at.Add(time.Minute)
	tr.tableWritten("Shop", "Orders")
	tr.tableWritten("a", "b.c") // not in the estimate: a table, no bytes
	tr.publish()
	p := progressOf(s)
	if p.Step != console.ReadStepCopy || p.TablesDone != 2 || p.BytesDone != 600 || p.Bytes != 1000 {
		t.Fatalf("progress = %+v", p)
	}
	if want := "2 of 3 tables, 600 B of about 1000 B (about 600 B/min), less than a minute left"; p.Line != want {
		t.Errorf("line\n got %q\nwant %q", p.Line, want)
	}
	for _, w := range []string{"MySQL", "mydumper", "dump"} {
		if strings.Contains(p.Line, w) {
			t.Errorf("a PostgreSQL line says %q: %s", w, p.Line)
		}
	}
}

// A size that could not be read leaves the line with what is known.
func TestReadProgressWithoutEstimate(t *testing.T) {
	slowProgress(t)
	at := time.Date(2026, 12, 3, 8, 0, 0, 0, time.UTC)
	progressClock(t, &at)
	s, tr := runningRead(t)
	tr.noteEstimate(0, 0, nil) // an estimate of no tables is none
	tr.beginStep(console.ReadStepCopy, "")
	tr.tableWritten("shop", "orders")
	tr.publish()
	if p := progressOf(s); p.Line != "1 table copied" || p.Tables != 0 || p.Bytes != 0 {
		t.Fatalf("progress = %+v", p)
	}
}

// A read whose end is recorded gets no line, whatever a measurement still
// in flight holds.
func TestReadProgressNotOnAFinishedRead(t *testing.T) {
	slowProgress(t)
	s, tr := runningRead(t)
	tr.beginStep(console.ReadStepCopy, "")
	s.mu.Lock()
	s.jobs["id1"].State = "failed"
	s.mu.Unlock()
	tr.publish()
	if p := progressOf(s); p != nil {
		t.Fatalf("a failed read shows progress: %+v", p)
	}
}

// stop waits for a measurement in flight before it takes the line off. The
// sequence it prevents: the goroutine measures, stop clears the line, the
// measurement writes it back on a status that is still "running" until the
// read's end is recorded, and the finished read keeps it.
func TestReadProgressStopWaitsForTheMeasurement(t *testing.T) {
	old := readProgressEvery
	readProgressEvery = time.Millisecond
	t.Cleanup(func() { readProgressEvery = old })
	entered, release := make(chan struct{}), make(chan struct{})
	var once bool
	testHookReadProgressWrite = func(*console.ReadProgress) {
		if once {
			return
		}
		once = true
		close(entered)
		<-release
	}
	t.Cleanup(func() { testHookReadProgressWrite = nil })
	s := &baselineSupervisor{ctx: context.Background(), jobs: map[string]*console.BaselineStatus{"id1": {State: "running"}}}
	tr := s.startReadProgress(console.BaselineRequest{ServerID: "id1"})
	tr.beginStep(console.ReadStepCopy, "")
	<-entered
	stopped := make(chan struct{})
	go func() { tr.stop(); close(stopped) }()
	time.Sleep(50 * time.Millisecond) // stop has had time to clear, were it not waiting
	close(release)
	<-stopped
	// The measuring goroutine has returned (with the wait, before stop did),
	// so a late write, had there been one, has landed.
	<-tr.done
	if p := progressOf(s); p != nil {
		t.Fatalf("a measurement taken before stop came back after it: %+v", p)
	}
	if s.readTrackerFor("id1") != nil {
		t.Fatal("the stopped tracker is still the server's")
	}
}

// Through Trigger: a full read that fails halfway ends failed and with no
// progress, and one that ends well too.
func TestReadProgressEndsWithTheRead(t *testing.T) {
	old := readProgressEvery
	readProgressEvery = 5 * time.Millisecond
	t.Cleanup(func() { readProgressEvery = old })
	for _, fail := range []bool{true, false} {
		sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
		sup.history = openHistoryForTest(t)
		dump := t.TempDir()
		writeSized3442(t, dump, "shop.a.00000.sql", 2048)
		local := t.TempDir()
		at := time.Now().UTC().Truncate(time.Second)
		seen := make(chan *console.ReadProgress, 1)
		sup.produce = func(req console.BaselineRequest) (dumpOutcome, error) {
			tr := sup.readTrackerFor(req.ServerID)
			tr.noteEstimate(1, 4096, nil)
			tr.beginStep(console.ReadStepDump, dump)
			deadline := time.Now().Add(10 * time.Second)
			for sup.Status(req.ServerID).Progress == nil {
				if time.Now().After(deadline) {
					return dumpOutcome{}, errors.New("no progress while it ran")
				}
				time.Sleep(time.Millisecond)
			}
			seen <- sup.Status(req.ServerID).Progress
			if fail {
				return dumpOutcome{}, errors.New("dump: mydumper failed: lost connection halfway")
			}
			return dumpOutcomeAt(t, req.LocalDir, at), nil
		}
		if err := sup.Trigger(console.BaselineRequest{ServerID: "id1", ServerName: "shop", LocalDir: local}); err != nil {
			t.Fatal(err)
		}
		st := waitForTerminalState(t, func() console.BaselineStatus { return sup.Status("id1") })
		p := <-seen
		if p.BytesDone != 2048 || !strings.HasPrefix(p.Line, "reading the tables: 2.0 KiB of about 4.0 KiB read") {
			t.Errorf("while it ran: %+v", p)
		}
		if st.Progress != nil {
			t.Errorf("fail=%v: the read ended %s and still shows progress: %+v", fail, st.State, st.Progress)
		}
		if want := map[bool]string{true: "failed", false: "succeeded"}[fail]; st.State != want {
			t.Errorf("state %s, want %s (%s)", st.State, want, st.LastError)
		}
		if sup.readTrackerFor("id1") != nil {
			t.Error("the tracker outlived the read")
		}
	}
}

// Later measurements of a read must not touch the status copies already
// handed out: a measurement replaces the pointer, never what it points to.
func TestReadProgressCopiesAreStable(t *testing.T) {
	slowProgress(t)
	at := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)
	progressClock(t, &at)
	s, tr := runningRead(t)
	tr.beginStep(console.ReadStepCopy, "")
	tr.publish()
	before := s.Status("id1")
	line := before.Progress.Line
	tr.tableWritten("s", "t")
	tr.publish()
	if before.Progress.Line != line || before.Progress.TablesDone != 0 {
		t.Fatalf("a copy changed under its reader: %+v", before.Progress)
	}
}
