package consoleapp

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/streamrun"
)

// watch's main source (`watch --source-dsn`, compose's SOURCE_DSN) gets the
// same word on the status line as a server of the list: WARN state=failed
// retrying=true with the reason while its source is lost or its stream
// restarts after an index write deadline, and the usual line again once it
// saves progress.

const mainID = "8f3c2a10-7b2e-11ef-9d41-0242ac120002" // the main stream's label is its server identity

func setMainSourceStatus(t *testing.T, l *mainSourceLine) {
	t.Helper()
	prev := mainSourceStatus
	mainSourceStatus = l
	t.Cleanup(func() { mainSourceStatus = prev })
}

func TestMainSourceLine_3549(t *testing.T) {
	since := time.Now().Add(-90 * time.Second)
	now := time.Now()

	t.Run("nothing to say before anything happens", func(t *testing.T) {
		if got := (&mainSourceLine{}).line(now); got != (captureLineState{}) {
			t.Fatalf("line = %+v", got)
		}
	})
	t.Run("lost, counted once, back on progress", func(t *testing.T) {
		l := &mainSourceLine{}
		h := withMainSourceLine(nil, l)
		h.OnMetricsSource(mainID)
		h.OnCheckpoint()
		h.OnSourceLost(since, lostRefused)
		h.OnSourceLost(since, lostDenied)
		got := l.line(now)
		if got.state != "failed" || !got.retrying || got.failures != 1 ||
			!strings.HasPrefix(got.reason, "no data from the source for 1 minute and 30 seconds (since ") || !strings.Contains(got.reason, "Access denied") {
			t.Fatalf("line = %+v", got)
		}
		h.OnCheckpoint()
		if got := l.line(now); got.state != "" || got.reason != "" {
			t.Fatalf("after progress: %+v", got)
		}
		h.OnSourceLost(since, lostRefused)
		h.OnIndexed(3)
		if got := l.line(now); got.state != "" || got.failures != 2 {
			t.Fatalf("after indexed rows: %+v (a second outage counts once more)", got)
		}
	})
	t.Run("a restarted run says its error until it saves", func(t *testing.T) {
		l := &mainSourceLine{}
		l.sourceLost(since, lostRefused)
		l.failed("index write deadline exceeded (retrying)", true)
		got := l.line(now)
		if got.state != "failed" || !got.retrying || got.reason != "index write deadline exceeded (retrying)" || got.failures != 2 {
			t.Fatalf("line = %+v (the failed run's error, not the outage of the run that ended)", got)
		}
		l.progress()
		if got := l.line(now); got.state != "" {
			t.Fatalf("after progress: %+v", got)
		}
	})
	t.Run("the restarted run loses its source: its outage first", func(t *testing.T) {
		l := &mainSourceLine{}
		l.failed("index write deadline exceeded (retrying)", true)
		l.sourceLost(since, lostRefused)
		if got := l.line(now); !strings.Contains(got.reason, "connection refused") {
			t.Fatalf("line = %+v", got)
		}
	})
	t.Run("given up: not retrying", func(t *testing.T) {
		l := &mainSourceLine{}
		l.failed("index write deadline exceeded", false)
		if got := l.line(now); got.state != "failed" || got.retrying {
			t.Fatalf("line = %+v", got)
		}
	})
	t.Run("the caller's hooks still run", func(t *testing.T) {
		var calls []string
		h := withMainSourceLine(&streamrun.Hooks{
			OnCheckpoint:     func() { calls = append(calls, "checkpoint") },
			OnIndexed:        func(int64) { calls = append(calls, "indexed") },
			OnSourceLost:     func(time.Time, string) { calls = append(calls, "lost") },
			OnMetricsSource:  func(string) { calls = append(calls, "label") },
			OnFlavorResolved: func(string) { calls = append(calls, "flavor") },
		}, &mainSourceLine{})
		h.OnCheckpoint()
		h.OnIndexed(1)
		h.OnSourceLost(since, "x")
		h.OnMetricsSource(mainID)
		h.OnFlavorResolved("mysql")
		if got := strings.Join(calls, ","); got != "checkpoint,indexed,lost,label,flavor" {
			t.Fatalf("caller's hooks: %s", got)
		}
		if withMainSourceLine(nil, nil) != nil {
			t.Fatal("no line: the hooks must be left as they are")
		}
	})
}

// The status logger: the main source and a server of the list, side by
// side. The main source is answered by its line only for its own id, and
// only once it has one; the list's servers by the supervisor.
func TestCaptureStatusLogger_mainSource_3549(t *testing.T) {
	main := &mainSourceLine{}
	down := &monitorJob{}
	down.beginRun()
	down.fail("boom (retrying)", "", true)
	m := &monitorSupervisor{jobs: map[string]*monitorJob{"e102dc38f5b61814": down}}
	state, ids := captureLineWithMain(m.captureLine, m.captureLineIDs, main)

	if got := ids(); len(got) != 1 {
		t.Fatalf("ids before the main stream has a label: %v", got)
	}
	// A main source with something to say and no label yet answers for no
	// id, the empty one included (a metric with an empty source label).
	early := &mainSourceLine{}
	early.failed("index write deadline exceeded (retrying)", true)
	earlyState, _ := captureLineWithMain(m.captureLine, m.captureLineIDs, early)
	if got := earlyState(""); got != (captureLineState{}) {
		t.Fatalf("an empty id matched the label-less main source: %+v", got)
	}

	var out statusLines
	at := time.Unix(1060, 0)
	c := &captureStatusLogger{
		nameOf: func(id string) string { return id }, every: time.Minute, last: map[string]captureCounts{},
		now: func() time.Time { return at }, state: state, ids: ids, log: out.log,
		gather: captureRegistry(t, map[string]float64{mainID: 100}, nil, map[string]float64{mainID: 1}, map[string]float64{mainID: 1000}),
	}
	var all []string
	write := func(g prometheus.Gatherer) []statusLine {
		c.gather = g
		c.write()
		lines := out.take()
		for _, l := range lines {
			all = append(all, l.text)
		}
		return lines
	}
	defer func() { t.Logf("\n%s", strings.Join(all, "\n")) }()
	gather := func(n float64) prometheus.Gatherer {
		return captureRegistry(t, map[string]float64{mainID: n}, nil, map[string]float64{mainID: 1}, map[string]float64{mainID: 1000})
	}

	// Before the label is known the main source's metrics line is the usual one.
	lines := write(gather(100))
	healthy := "level=INFO msg=status service=capture server=" + mainID + " interval=1m0s changes=100 errors=0 behind_s=1 since_last_save_s=60"
	if text := lineFor(lines, mainID); text != healthy {
		t.Errorf("main source before its label:\n got %s\nwant %s", text, healthy)
	}

	h := withMainSourceLine(nil, main)
	h.OnMetricsSource(mainID)
	h.OnSourceLost(time.Now().Add(-75*time.Second), lostRefused)
	lines = write(gather(100))
	got := lineFor(lines, mainID)
	if !strings.HasPrefix(got, "level=WARN msg=status service=capture server="+mainID+" interval=1m0s state=failed changes=0 errors=1 ") ||
		!strings.Contains(got, "retrying=true reason=\"no data from the source for 1 minute and 15 seconds") {
		t.Errorf("main source cut off from its source:\n got %s", got)
	}
	if other := lineFor(lines, "e102dc38f5b61814"); !strings.Contains(other, "reason=\"boom (retrying)\"") {
		t.Errorf("the list's server lost its own line: %s", other)
	}

	h.OnCheckpoint()
	lines = write(gather(130))
	if text := lineFor(lines, mainID); text != strings.Replace(healthy, "changes=100", "changes=30", 1) {
		t.Errorf("main source back:\n got %s", text)
	}
}

func lineFor(lines []statusLine, id string) string {
	for _, l := range lines {
		if strings.Contains(l.text, " server="+id+" ") {
			return l.text
		}
	}
	return ""
}

// Through the main source's real restart loop: the stream loses its source,
// then fails on an index write deadline and is restarted; the line says each
// in turn, with no DSN in it, and is healthy once the restarted run saves.
func TestMainSourceLineThroughTheRestartLoop_3549(t *testing.T) {
	shrinkMonitorBackoff(t)
	main := &mainSourceLine{}
	setMainSourceStatus(t, main)
	prev := mainStreamFn
	t.Cleanup(func() { mainStreamFn = prev })

	const dsn = "repl:s3cret@tcp(db1:3306)/"
	seen := map[string]captureLineState{}
	calls := 0
	mainStreamFn = func(ctx context.Context, cfg streamrun.Config) error {
		calls++
		cfg.Hooks.OnMetricsSource(mainID)
		if calls == 1 {
			cfg.Hooks.OnCheckpoint()
			cfg.Hooks.OnSourceLost(time.Now().Add(-2*time.Minute), lostRefused)
			seen["lost"] = main.line(time.Now())
			return fmt.Errorf("flush batch on %s: %w", dsn, indexer.ErrWriteDeadline)
		}
		seen["restarted"] = main.line(time.Now())
		cfg.Hooks.OnCheckpoint()
		seen["saved"] = main.line(time.Now())
		return nil
	}
	if err := runMainStreamWithWriteDeadlineRetry(context.Background(), streamrun.Config{SourceDSN: dsn}); err != nil {
		t.Fatalf("run: %v", err)
	}
	t.Logf("lost: %+v\nrestarted: %+v\nsaved: %+v", seen["lost"], seen["restarted"], seen["saved"])
	if l := seen["lost"]; l.state != "failed" || !strings.Contains(l.reason, "connection refused") {
		t.Errorf("lost: %+v", l)
	}
	if l := seen["restarted"]; l.state != "failed" || !l.retrying || !strings.HasSuffix(l.reason, "(retrying)") ||
		!strings.Contains(l.reason, "index write") || strings.Contains(l.reason, "s3cret") {
		t.Errorf("restarted: %+v", l)
	}
	if l := seen["saved"]; l.state != "" {
		t.Errorf("saved: %+v", l)
	}
}

// watch sets the line before its status log and main stream start; nothing
// else in this package builds a main source line. Read from the source,
// since running watch takes a whole stack.
func TestWatchSetsTheMainSourceLine_3549(t *testing.T) {
	src, err := os.ReadFile("watch.go")
	if err != nil {
		t.Fatal(err)
	}
	body := string(src)
	start := strings.Index(body, "func runUpStreamWithConsole(")
	set := strings.Index(body, "mainSourceStatus = &mainSourceLine{}")
	statusLog := strings.Index(body[start:], "supervisor.startCaptureStatusLog(")
	stream := strings.Index(body[start:], "runMainStreamWithWriteDeadlineRetry(ctx, streamCfg)")
	if start < 0 || set < start || statusLog < 0 || stream < 0 || set > start+statusLog || set > start+stream {
		t.Fatal("runUpStreamWithConsole must set mainSourceStatus before it starts the status log and the main stream")
	}
	if strings.Count(body, "mainSourceStatus = ") != 1 {
		t.Error("mainSourceStatus is set more than once in watch.go")
	}
}

// The status log the daemon starts (the supervisor's own method) asks the
// main source's line: no metric needed, the line names the main source.
func TestSupervisorStartCaptureStatusLog_mainSource_3549(t *testing.T) {
	t.Setenv(statusLogIntervalEnv, "1s")
	var buf syncBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	main := &mainSourceLine{}
	main.setID("wired-main-3549")
	main.failed("index write deadline exceeded (retrying)", true)
	setMainSourceStatus(t, main)
	m := &monitorSupervisor{jobs: map[string]*monitorJob{}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.startCaptureStatusLog(ctx, func(id string) string { return "srv-" + id })

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, line := range strings.Split(buf.String(), "\n") {
			if strings.Contains(line, "server=srv-wired-main-3549 ") {
				if !strings.Contains(line, "level=WARN msg=status") || !strings.Contains(line, `reason="index write deadline exceeded (retrying)"`) {
					t.Fatalf("the daemon's line: %s", line)
				}
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no line for the main source:\n%s", buf.String())
}

// A stream the loop gives up on says so: not retrying.
func TestMainSourceLineWhenTheLoopGivesUp_3549(t *testing.T) {
	shrinkMonitorBackoff(t)
	monitorGiveUpAfter = 0
	main := &mainSourceLine{}
	setMainSourceStatus(t, main)
	prev := mainStreamFn
	t.Cleanup(func() { mainStreamFn = prev })
	mainStreamFn = func(ctx context.Context, cfg streamrun.Config) error {
		cfg.Hooks.OnMetricsSource(mainID)
		return fmt.Errorf("flush: %w", indexer.ErrWriteDeadline)
	}
	if err := runMainStreamWithWriteDeadlineRetry(context.Background(), streamrun.Config{}); err == nil {
		t.Fatal("the loop did not give up")
	}
	if l := main.line(time.Now()); l.state != "failed" || l.retrying || strings.HasSuffix(l.reason, "(retrying)") {
		t.Fatalf("line after the loop gave up: %+v", l)
	}
}

// A main stream that returns without a restart is over: while watch waits to
// take the capture lock back (another process captures, for hours maybe), its
// line must not keep saying the source has been unreachable for hours. A
// failed run's error, when there is one, stays.
func TestMainSourceLineWhenTheRunEnds_3549(t *testing.T) {
	shrinkMonitorBackoff(t)
	for _, c := range []struct {
		name string
		end  func(cancel context.CancelFunc) error
	}{
		{"the capture lock was lost (context cancelled)", func(cancel context.CancelFunc) error { cancel(); return context.Canceled }},
		{"another process took the capture", func(context.CancelFunc) error { return streamrun.ErrCaptureOwnerChanged }},
		{"the stream ended cleanly", func(context.CancelFunc) error { return nil }},
	} {
		t.Run(c.name, func(t *testing.T) {
			main := &mainSourceLine{}
			setMainSourceStatus(t, main)
			prev := mainStreamFn
			t.Cleanup(func() { mainStreamFn = prev })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var during captureLineState
			mainStreamFn = func(ctx context.Context, cfg streamrun.Config) error {
				cfg.Hooks.OnMetricsSource(mainID)
				cfg.Hooks.OnSourceLost(time.Now().Add(-3*time.Hour), lostRefused)
				during = main.line(time.Now())
				return c.end(cancel)
			}
			_ = runMainStreamWithWriteDeadlineRetry(ctx, streamrun.Config{})
			if during.state != "failed" {
				t.Fatalf("during the run: %+v", during)
			}
			if got := main.line(time.Now()); got.state != "" || got.reason != "" {
				t.Fatalf("after the run ended: %+v, want nothing said about an outage of a stream that no longer runs", got)
			}
		})
	}
	t.Run("a given-up run keeps its error", func(t *testing.T) {
		main := &mainSourceLine{}
		setMainSourceStatus(t, main)
		monitorGiveUpAfter = 0
		prev := mainStreamFn
		t.Cleanup(func() { mainStreamFn = prev })
		mainStreamFn = func(ctx context.Context, cfg streamrun.Config) error {
			cfg.Hooks.OnMetricsSource(mainID)
			cfg.Hooks.OnSourceLost(time.Now().Add(-time.Minute), lostRefused)
			return fmt.Errorf("flush: %w", indexer.ErrWriteDeadline)
		}
		_ = runMainStreamWithWriteDeadlineRetry(context.Background(), streamrun.Config{})
		if got := main.line(time.Now()); got.state != "failed" || got.retrying || strings.Contains(got.reason, "no data from the source") {
			t.Fatalf("after giving up: %+v", got)
		}
	})
}

// A main stream whose server identity could not be resolved writes its
// series under "default" (observe.ForSource); its line is found under that
// name too.
func TestCaptureStatusLogger_mainSourceWithoutIdentity_3549(t *testing.T) {
	main := &mainSourceLine{}
	withMainSourceLine(nil, main).OnMetricsSource("default")
	main.sourceLost(time.Now().Add(-2*time.Minute), lostRefused)
	m := &monitorSupervisor{jobs: map[string]*monitorJob{}}
	state, ids := captureLineWithMain(m.captureLine, m.captureLineIDs, main)
	var out statusLines
	c := &captureStatusLogger{
		nameOf: func(id string) string { return id }, every: time.Minute, last: map[string]captureCounts{},
		now: func() time.Time { return time.Unix(1060, 0) }, state: state, ids: ids, log: out.log,
		gather: captureRegistry(t, map[string]float64{"default": 5}, nil, map[string]float64{"default": 1}, map[string]float64{"default": 1000}),
	}
	c.write()
	lines := out.take()
	if got := lineFor(lines, "default"); !strings.Contains(got, "level=WARN") || !strings.Contains(got, "state=failed") {
		t.Fatalf("the unidentified main source's line: %q", got)
	}
}
