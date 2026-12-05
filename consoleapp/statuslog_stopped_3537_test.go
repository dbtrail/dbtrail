package consoleapp

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
)

// statusLine is one line the capture status logger wrote, rendered as the
// service's log renders it (without the time).
type statusLine struct {
	level slog.Level
	text  string
}

func renderStatus(level slog.Level, msg string, attrs []any) string {
	var buf bytes.Buffer
	slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		},
	})).Log(context.Background(), level, msg, attrs...)
	return strings.TrimSpace(buf.String())
}

type statusLines struct {
	mu    sync.Mutex
	lines []statusLine
}

func (s *statusLines) log(level slog.Level, msg string, attrs ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lines = append(s.lines, statusLine{level, renderStatus(level, msg, attrs)})
}

func (s *statusLines) take() []statusLine {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.lines
	s.lines = nil
	return out
}

// A healthy capture's line is the line it was before #3537, byte for byte,
// at INFO, with a supervisor that has nothing to say about it.
func TestCaptureStatusLine_healthyUnchanged_3537(t *testing.T) {
	at := time.Unix(1060, 0)
	before := captureCounts{recorded: 5000, errors: 1}
	now := captureCounts{recorded: 5321, errors: 3, behind: 2.4, hasBehind: true, lastSave: 1000}
	got := renderStatus(slog.LevelInfo, statusLogMsg, captureStatusAttrs("shop", time.Minute, now, before, at, captureLineState{}))
	want := "level=INFO msg=status service=capture server=shop interval=1m0s changes=321 errors=2 behind_s=2 since_last_save_s=60"
	if got != want {
		t.Errorf("\n got %s\nwant %s", got, want)
	}

	var out statusLines
	c := &captureStatusLogger{
		gather: captureRegistry(t, map[string]float64{"a": 10}, nil, map[string]float64{"a": 1}, map[string]float64{"a": 1000}),
		nameOf: func(id string) string { return "name-" + id },
		every:  time.Minute, last: map[string]captureCounts{}, now: func() time.Time { return at },
		state: func(string) captureLineState { return captureLineState{} },
		log:   out.log,
	}
	c.write()
	lines := out.take()
	want = "level=INFO msg=status service=capture server=name-a interval=1m0s changes=10 errors=0 behind_s=1 since_last_save_s=60"
	if len(lines) != 1 || lines[0].level != slog.LevelInfo || lines[0].text != want {
		t.Errorf("healthy line through the logger:\n got %+v\nwant %s", lines, want)
	}
}

// What a job reports for the line, through every transition the supervisor
// makes it go through.
func TestMonitorJobCaptureLine_3537(t *testing.T) {
	j := &monitorJob{}
	j.beginRun()
	if l := j.captureLine(); l.state != "" {
		t.Fatalf("a job that never failed: %+v", l)
	}
	j.fail("slot lost (retrying)", "", true)
	l := j.captureLine()
	if l.state != "failed" || l.reason != "slot lost (retrying)" || !l.retrying || l.failures != 1 {
		t.Fatalf("after a failure: %+v", l)
	}
	// The retry clears the job's error: the line still says it failed.
	j.beginRun()
	if l := j.captureLine(); l.state != "failed" || l.reason != "slot lost (retrying)" || !l.retrying {
		t.Fatalf("during the retry: %+v", l)
	}
	j.fail("slot lost (retrying)", "", true)
	if l := j.captureLine(); l.failures != 2 {
		t.Fatalf("second failure not counted: %+v", l)
	}
	// A run that reached the source but proved nothing yet is not healthy.
	j.beginRun()
	j.markSourceConnected()
	if l := j.captureLine(); l.state != "failed" {
		t.Fatalf("connected, no progress: %+v", l)
	}
	// Real progress ends it.
	j.progress()
	if l := j.captureLine(); l.state != "" || l.failures != 2 {
		t.Fatalf("after progress: %+v", l)
	}
	// Given up: failed, not retrying.
	j.fail("slot lost (gave up after 6 hours of crash-looping; fix the issue, then press Start to retry)", "", false)
	if l := j.captureLine(); l.state != "failed" || l.retrying || l.failures != 3 {
		t.Fatalf("given up: %+v", l)
	}
	// A failure of the start itself (Start's own fail).
	k := &monitorJob{}
	k.set("pending", "")
	k.set("failed", "cannot reach the index")
	if l := k.captureLine(); l.state != "failed" || l.reason != "cannot reach the index" || l.retrying || l.failures != 1 {
		t.Fatalf("start failed: %+v", l)
	}
	// Stopped is stopped, whatever failed before.
	j.set("stopped", "")
	if l := j.captureLine(); l.state != "stopped" || l.reason != "" {
		t.Fatalf("stopped: %+v", l)
	}
}

// The supervisor's answer: a job it runs, a server it knows and does not run
// (stopped by the operator), and a source that is not one of its servers
// (watch's own --source-dsn stream, labelled "default").
func TestSupervisorCaptureLine_3537(t *testing.T) {
	reg := testRegistryWithEntries(t, console.ServerEntry{Name: "idle", DSN: "dsn-idle"})
	idle := reg.List()[0].ID
	down := &monitorJob{}
	down.beginRun()
	down.fail("boom (retrying)", "", true)
	m := &monitorSupervisor{registry: reg, jobs: map[string]*monitorJob{"down": down}}
	if l := m.captureLine("down"); l.state != "failed" || l.reason != "boom (retrying)" {
		t.Errorf("running job: %+v", l)
	}
	if l := m.captureLine(idle); l.state != "stopped" {
		t.Errorf("a server the operator stopped: %+v", l)
	}
	if l := m.captureLine("default"); l != (captureLineState{}) {
		t.Errorf("a source the supervisor does not run: %+v", l)
	}
	if l := (&monitorSupervisor{jobs: map[string]*monitorJob{}}).captureLine("x"); l != (captureLineState{}) {
		t.Errorf("no registry: %+v", l)
	}
}

// Several servers, one down: the line of the one down says so at WARN, with
// its reason and its failed runs counted; the others are unchanged. When it
// recovers its line is the normal one again. A stopped server says stopped.
func TestCaptureStatusLogger_oneServerDown_3537(t *testing.T) {
	states := map[string]captureLineState{}
	var mu sync.Mutex
	var out statusLines
	at := time.Unix(1060, 0)
	c := &captureStatusLogger{
		nameOf: func(id string) string { return "name-" + id },
		every:  time.Minute, last: map[string]captureCounts{}, now: func() time.Time { return at },
		state: func(id string) captureLineState {
			mu.Lock()
			defer mu.Unlock()
			return states[id]
		},
		log: out.log,
	}
	set := func(id string, l captureLineState) {
		mu.Lock()
		defer mu.Unlock()
		states[id] = l
	}
	gauges := func(a, b float64) prometheus.Gatherer {
		return captureRegistry(t, map[string]float64{"a": a, "b": b, "c": 4}, nil,
			map[string]float64{"a": 1, "b": 2588, "c": 0}, map[string]float64{"a": 1000, "b": 982, "c": 900})
	}

	c.gather = gauges(10, 7)
	set("b", captureLineState{failures: 1})
	c.write()
	out.take()

	c.gather = gauges(25, 7)
	set("b", captureLineState{state: "failed", reason: `pgcapture: replication slot "s" is invalidated (retrying)`, retrying: true, failures: 3})
	set("c", captureLineState{state: "stopped"})
	c.write()
	lines := out.take()
	if len(lines) != 3 {
		t.Fatalf("%d lines: %+v", len(lines), lines)
	}
	wantA := "level=INFO msg=status service=capture server=name-a interval=1m0s changes=15 errors=0 behind_s=1 since_last_save_s=60"
	if lines[0].text != wantA {
		t.Errorf("healthy server beside one down:\n got %s\nwant %s", lines[0].text, wantA)
	}
	wantB := `level=WARN msg=status service=capture server=name-b interval=1m0s state=failed changes=0 errors=2 behind_s=2588 since_last_save_s=78 retrying=true reason="pgcapture: replication slot \"s\" is invalidated (retrying)"`
	if lines[1].level != slog.LevelWarn || lines[1].text != wantB {
		t.Errorf("server down:\n got %s\nwant %s", lines[1].text, wantB)
	}
	if lines[2].level != slog.LevelInfo || !strings.Contains(lines[2].text, "state=stopped") || strings.Contains(lines[2].text, "fail") {
		t.Errorf("server stopped by the operator: %s", lines[2].text)
	}

	// b recovers.
	c.gather = gauges(30, 40)
	set("b", captureLineState{failures: 3})
	set("c", captureLineState{})
	c.write()
	lines = out.take()
	wantB = "level=INFO msg=status service=capture server=name-b interval=1m0s changes=33 errors=0 behind_s=2588 since_last_save_s=78"
	if lines[1].level != slog.LevelInfo || lines[1].text != wantB {
		t.Errorf("after recovery:\n got %s\nwant %s", lines[1].text, wantB)
	}
}

// Through the supervisor's real run loop: the stream fails as a lost slot
// fails, the loop retries (pending, its error cleared) and the line still
// says failed until the retried run proves progress. The lines are printed
// with -v: they are the text the daemon writes.
func TestCaptureStatusLine_throughTheRunLoop_3537(t *testing.T) {
	oldBase, oldCap := monitorBackoffBase, monitorBackoffCap
	monitorBackoffBase, monitorBackoffCap = 20*time.Millisecond, 20*time.Millisecond
	defer func() { monitorBackoffBase, monitorBackoffCap = oldBase, oldCap }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &monitorSupervisor{baseCtx: ctx, jobs: map[string]*monitorJob{}}
	job := &monitorJob{cancel: cancel, done: make(chan struct{})}
	job.set("pending", "")
	m.jobs["e102dc38f5b61814"] = job
	lost := fmt.Errorf("pgcapture: replication slot %q is invalidated (wal_status=lost; max_slot_wal_keep_size exceeded) — the WAL it needs is gone; re-baseline rather than resume: %w", "bintrail_tpcc_a", pgcapture.ErrSlotLost)
	retried := make(chan struct{})
	release := make(chan struct{})
	var calls int
	m.wg.Add(1)
	go m.run(ctx, job, console.ServerEntry{ID: "e102dc38f5b61814", Name: "tpccpg"}, console.FlavorPostgres, func(c context.Context) error {
		calls++
		if calls == 1 {
			return lost
		}
		close(retried)
		select {
		case <-release:
			job.progress()
		case <-c.Done():
		}
		<-c.Done()
		return c.Err()
	})

	var out statusLines
	at := time.Unix(1060, 0)
	c := &captureStatusLogger{
		gather: captureRegistry(t, map[string]float64{"e102dc38f5b61814": 2_400_000}, nil,
			map[string]float64{"e102dc38f5b61814": 2588}, map[string]float64{"e102dc38f5b61814": 982}),
		nameOf: func(string) string { return "tpccpg" },
		every:  time.Minute, last: map[string]captureCounts{}, now: func() time.Time { return at },
		state:  m.captureLine,
		log:    out.log,
	}
	c.write() // the first reading: every number is new

	select {
	case <-retried:
	case <-time.After(5 * time.Second):
		t.Fatal("the loop did not retry")
	}
	if st := job.snapshot(); st.State != "pending" || st.LastError != "" {
		t.Fatalf("during the retry the job reads %+v, want pending with no error", st)
	}
	c.write()
	close(release)
	deadline := time.Now().Add(5 * time.Second)
	for job.snapshot().State != "running" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	c.write()
	cancel()
	<-job.done
	c.write()

	lines := out.take()
	var all []string
	for _, l := range lines {
		all = append(all, l.text)
	}
	t.Logf("\n%s", strings.Join(all, "\n"))
	if len(lines) != 4 {
		t.Fatalf("%d lines", len(lines))
	}
	if l := lines[1]; l.level != slog.LevelWarn || !strings.Contains(l.text, "state=failed") || !strings.Contains(l.text, "is invalidated") || !strings.Contains(l.text, "retrying=true") {
		t.Errorf("during the retry: %s", l.text)
	}
	if l := lines[2]; l.level != slog.LevelInfo || strings.Contains(l.text, "state=") {
		t.Errorf("after progress: %s", l.text)
	}
	if l := lines[3]; !strings.Contains(l.text, "state=stopped") {
		t.Errorf("after the daemon stopped it: %s", l.text)
	}
}
