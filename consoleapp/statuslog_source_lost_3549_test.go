package consoleapp

import (
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dbtrail/dbtrail/internal/console"
)

// #3549: a MySQL stream whose source is down keeps running (the replication
// client reconnects by itself), so the supervisor hears of it only through
// the OnSourceLost hook. The status line, the console and the capture alert
// must read it as a failure capture retries, and go back to healthy only when
// the stream reports progress again.

const (
	lostRefused = "the connection to the source is lost and reconnecting fails: dial tcp 10.0.0.9:3306: connect: connection refused"
	lostDenied  = "the connection to the source is lost and reconnecting fails: ERROR 1045 (28000): Access denied for user 'repl'@'10.0.0.5' (using password: YES)"
)

func runningJob() *monitorJob {
	j := &monitorJob{}
	j.beginRun()
	j.progress()
	return j
}

func TestMonitorJobSourceLost_3549(t *testing.T) {
	since := time.Now().Add(-3 * time.Minute)
	// The status line says for how long; the console's text does not, as it
	// would change on every read.
	wantMsg := func(reason string) string {
		return "no data from the source for 3 minutes (since " + since.UTC().Format(time.RFC3339) + "): " + reason +
			". Capture reconnects by itself and resumes from where it stopped when the source is back (retrying)"
	}
	wantConsole := func(reason string) string {
		return "no data from the source (since " + since.UTC().Format(time.RFC3339) + "): " + reason +
			". Capture reconnects by itself and resumes from where it stopped when the source is back (retrying)"
	}

	t.Run("lost: a failure capture retries, counted once per outage", func(t *testing.T) {
		j := runningJob()
		j.streamHooks().OnSourceLost(since, lostRefused)
		l := j.captureLine()
		if l.state != "failed" || !l.retrying || l.reason != wantMsg(lostRefused) || l.failures != 1 {
			t.Fatalf("captureLine = %+v\nwant failed, retrying, reason %q, one failure", l, wantMsg(lostRefused))
		}
		// The next checkpoints of the same outage: the reason follows the
		// client's latest error (the source is up again but the password
		// changed); the outage is not counted again.
		j.streamHooks().OnSourceLost(since, lostDenied)
		j.streamHooks().OnSourceLost(since, lostDenied)
		if l := j.captureLine(); l.reason != wantMsg(lostDenied) || l.failures != 1 {
			t.Fatalf("after more checkpoints of the same outage: %+v", l)
		}
	})

	t.Run("console and alert: failed and retrying, never stalled", func(t *testing.T) {
		j := runningJob()
		// Long enough without progress that a connected stream would read
		// stalled ("connected but not advancing", restart it by hand).
		j.mu.Lock()
		j.lastProgress = time.Now().Add(-2 * monitorStalledAfter)
		j.mu.Unlock()
		j.sourceLost(since, lostRefused)
		st := j.snapshot()
		if st.State != "failed" || !st.Retrying || st.ErrorCode != console.MonitorErrSourceLost ||
			st.LastError != wantConsole(lostRefused) || st.Since != since.UTC().Format(time.RFC3339) {
			t.Fatalf("snapshot = %+v", st)
		}
		// The console's text is the same on every read of one outage.
		time.Sleep(1100 * time.Millisecond)
		if again := j.snapshot(); again.LastError != st.LastError {
			t.Errorf("the console's text changed between two reads: %q then %q", st.LastError, again.LastError)
		}
		if r := readCapture(st, time.Now()); r != captureRetrying {
			t.Errorf("capture alert reads %v, want captureRetrying (not stalled: nothing needs pressing)", r)
		}
		if got := ioRunning(st); got != "Connecting" {
			t.Errorf("Replica_IO_Running = %q, want Connecting, as MySQL's own IO thread says while it reconnects", got)
		}
	})

	t.Run("lost before the first checkpoint", func(t *testing.T) {
		j := &monitorJob{}
		j.beginRun()
		j.sourceLost(since, lostRefused)
		if st := j.snapshot(); st.State != "failed" || !st.Retrying {
			t.Fatalf("pending stream cut off from its source: %+v", st)
		}
	})

	t.Run("back: progress ends it, and the line is the usual one", func(t *testing.T) {
		j := runningJob()
		j.sourceLost(since, lostRefused)
		j.streamHooks().OnCheckpoint()
		if l := j.captureLine(); l.state != "" || l.reason != "" {
			t.Fatalf("after progress: %+v", l)
		}
		if st := j.snapshot(); st.State != "running" || st.LastError != "" || st.ErrorCode != "" {
			t.Fatalf("after progress: %+v", st)
		}
		j.sourceLost(since, lostRefused)
		j.streamHooks().OnIndexed(5)
		if l := j.captureLine(); l.state != "" {
			t.Fatalf("after indexed rows: %+v", l)
		}
	})

	t.Run("a new run starts clean", func(t *testing.T) {
		j := runningJob()
		j.sourceLost(since, lostRefused)
		j.beginRun()
		if l := j.captureLine(); l.state != "" {
			t.Fatalf("new run: %+v", l)
		}
		if st := j.snapshot(); st.State != "pending" {
			t.Fatalf("new run: %+v", st)
		}
	})

	t.Run("a run that failed says its own error", func(t *testing.T) {
		j := runningJob()
		j.sourceLost(since, lostRefused)
		j.fail("ERROR 1236 (HY000): Could not find first log file name in binary log index file (retrying)", "", true)
		l := j.captureLine()
		if l.state != "failed" || !strings.HasPrefix(l.reason, "ERROR 1236") || l.failures != 2 {
			t.Fatalf("failed run after a lost source: %+v", l)
		}
		if st := j.snapshot(); !strings.HasPrefix(st.LastError, "ERROR 1236") {
			t.Fatalf("failed run after a lost source: %+v", st)
		}
	})

	t.Run("stopped beats a late report from the run it stopped", func(t *testing.T) {
		j := runningJob()
		j.set("stopped", "")
		j.sourceLost(since, lostRefused)
		if l := j.captureLine(); l.state != "stopped" {
			t.Fatalf("stopped: %+v", l)
		}
		if st := j.snapshot(); st.State != "stopped" {
			t.Fatalf("stopped: %+v", st)
		}
	})
}

// Two MySQL servers through the supervisor, one whose source goes down for
// minutes and comes back. The lines are printed with -v: they are the text
// the daemon writes.
func TestCaptureStatusLogger_sourceLost_3549(t *testing.T) {
	shop, crm := runningJob(), runningJob()
	m := &monitorSupervisor{jobs: map[string]*monitorJob{"shop": shop, "crm": crm}}
	var out statusLines
	var mu sync.Mutex
	at := time.Unix(1060, 0)
	gather := func(shopN, crmN float64) prometheus.Gatherer {
		return captureRegistry(t, map[string]float64{"shop": shopN, "crm": crmN}, nil,
			map[string]float64{"shop": 1, "crm": 0}, map[string]float64{"shop": 1000, "crm": 1050})
	}
	c := &captureStatusLogger{
		nameOf: func(id string) string { return id },
		every:  time.Minute, last: map[string]captureCounts{},
		now:   func() time.Time { mu.Lock(); defer mu.Unlock(); return at },
		state: m.captureLine, ids: m.captureLineIDs,
		log: out.log,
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

	write(gather(100, 40))
	// The shop source goes down: the replication client reconnects, the
	// checkpoint keeps saving the same position and reports the lost source.
	since := time.Now().Add(-90 * time.Second)
	shop.streamHooks().OnSourceLost(since, lostRefused)
	lines := write(gather(100, 52))
	if len(lines) != 2 {
		t.Fatalf("%d lines", len(lines))
	}
	// Sorted by id: crm, then shop.
	wantCrm := "level=INFO msg=status service=capture server=crm interval=1m0s changes=12 errors=0 behind_s=0 since_last_save_s=10"
	if lines[0].level != slog.LevelInfo || lines[0].text != wantCrm {
		t.Errorf("the other server:\n got %s\nwant %s", lines[0].text, wantCrm)
	}
	shopPrefix := "level=WARN msg=status service=capture server=shop interval=1m0s state=failed changes=0 errors=1 behind_s=1 since_last_save_s=60 retrying=true reason=\"no data from the source for 1 minute and 30 seconds (since "
	if lines[1].level != slog.LevelWarn || !strings.HasPrefix(lines[1].text, shopPrefix) || !strings.Contains(lines[1].text, "connection refused") {
		t.Errorf("the server whose source is down:\n got %s\nwant prefix %s", lines[1].text, shopPrefix)
	}

	// Still down a minute later: still WARN, the outage not counted again.
	shop.streamHooks().OnSourceLost(since, lostRefused)
	lines = write(gather(100, 60))
	if lines[1].level != slog.LevelWarn || !strings.Contains(lines[1].text, "state=failed changes=0 errors=0 ") {
		t.Errorf("still down: %s", lines[1].text)
	}

	// Back: the stream received again and saved a checkpoint.
	shop.streamHooks().OnCheckpoint()
	lines = write(gather(130, 60))
	wantShop := "level=INFO msg=status service=capture server=shop interval=1m0s changes=30 errors=0 behind_s=1 since_last_save_s=60"
	if lines[1].level != slog.LevelInfo || lines[1].text != wantShop {
		t.Errorf("back:\n got %s\nwant %s", lines[1].text, wantShop)
	}
}

// A recorded data loss is never hidden behind an outage: Stop acknowledges
// the loss, and the outage's fix says "press Stop". Both are said, and the
// state stays lost_position, a live state with Stop on every screen.
func TestSourceLostKeepsALostPositionVisible_3549(t *testing.T) {
	since := time.Now().Add(-3 * time.Minute)
	gap := "binlog.000003 was purged before capture read it; the changes in it are lost"
	j := runningJob()
	j.streamHooks().OnGapAutoAdvance(gap)
	j.sourceLost(since, lostRefused)
	st := j.snapshot()
	if st.State != "lost_position" || !strings.HasPrefix(st.LastError, gap) || !strings.Contains(st.LastError, "connection refused") {
		t.Fatalf("snapshot = %+v, want lost_position saying the loss first and the outage too", st)
	}
	if st.ErrorCode == console.MonitorErrSourceLost {
		t.Errorf("the loss's state carries the outage's code: %+v", st)
	}
	t.Logf("console: %s: %s", st.State, st.LastError)
	// The status line, which acknowledges nothing, still says the outage.
	if l := j.captureLine(); l.state != "failed" || !strings.Contains(l.reason, "connection refused") {
		t.Errorf("captureLine = %+v", l)
	}
	// Back: lost_position as before, with the loss alone.
	j.progress()
	if st := j.snapshot(); st.State != "lost_position" || st.LastError != gap {
		t.Errorf("after the source is back: %+v", st)
	}
}

// failReason outlives its run until progress (#3537). A new run that loses
// its source says that, on the line as in the console, not the old error.
func TestSourceLostBeatsAnEarlierRunsError_3549(t *testing.T) {
	since := time.Now().Add(-3 * time.Minute)
	j := runningJob()
	j.fail("index write deadline exceeded (retrying)", "", true)
	j.set("pending", "") // the supervisor's retry: failReason stays until progress
	j.sourceLost(since, lostRefused)
	l, st := j.captureLine(), j.snapshot()
	if !strings.Contains(l.reason, "connection refused") || l.reason == "index write deadline exceeded (retrying)" {
		t.Errorf("the line says %q, want the outage of this run", l.reason)
	}
	if !strings.Contains(st.LastError, "connection refused") {
		t.Errorf("the console says %q", st.LastError)
	}
}
