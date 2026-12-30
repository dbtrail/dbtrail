package pgshim

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// #3923: the first statement the copy runs for a server in a process, on a
// connection the source answered, ran twice (#3905): once only to start the
// server's recent changes, its answer dropped, and once after the wait. A
// host that can start them without running the statement (Binding.CopyStarts,
// RunOptions.StartOnly) is asked to: the statement runs once.

// startingLogin is coldLogin over a host that takes StartOnly: its copy is
// warm once a statement was started or run.
func startingLogin(t *testing.T, then CopyWaitOutcome) (*costLogin, *coldWait, *fakeSource) {
	t.Helper()
	l, w, src := coldLogin(t, then)
	l.starts = true
	w.started = func() bool { return l.startedOnly.Load() > 0 || w.reports.Load() > w.coldAt.Load() }
	return l, w, src
}

const (
	startedLine  = "level=DEBUG msg=\"pgshim: the copy started the server's recent changes before it ran the statement, and waited for the source's position\""
	ranTwiceLine = "level=DEBUG msg=\"pgshim: the copy ran the statement twice"
)

func TestColdCopy_3923_startedThenRunOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := startingLogin(t, CopyReached)
	logs := &syncBuf{}
	c := coldPortConn(t, ctx, l, logs)
	wantLSN, _ := parseLSN(fakeWALPosition)

	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	notes := l.noteCount()
	if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
		t.Errorf("the first report for the copy: %+v, want %+v", got, tablesOnCopy)
	}
	if d := l.noteCount() - notes; d != 1 {
		t.Errorf("%d route notes for one statement, want 1", d)
	}
	if runs, started := l.runs.Load(), l.startedOnly.Load(); runs != 1 || started != 1 {
		t.Errorf("the copy ran it %d times and started it %d times, want once each", runs, started)
	}
	n, nowait, lsns, left := w.asked()
	if n != 2 || nowait != 1 {
		t.Fatalf("waited %d times, %d with nothing to wait on; want twice, the first with nothing", n, nowait)
	}
	for i, lsn := range lsns {
		if lsn != wantLSN {
			t.Errorf("wait %d was for %x, want %x", i, lsn, wantLSN)
		}
	}
	if left[1] <= 0 || left[1] > copyWaitLimit {
		t.Errorf("the second wait was given %v, want within %v", left[1], copyWaitLimit)
	}
	if ranOnSource(src, coldReport) {
		t.Errorf("the source ran the report: %q", src.ran())
	}

	// Warm now: the next report waits once, runs once, and starts nothing.
	if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
		t.Errorf("the next report: %+v, want %+v", got, tablesOnCopy)
	}
	if n, _, _, _ := w.asked(); n != 3 || l.runs.Load() != 2 || l.startedOnly.Load() != 1 {
		t.Errorf("the next report: %d waits, %d runs and %d starts in all, want 3, 2 and 1", n, l.runs.Load(), l.startedOnly.Load())
	}
	out := logs.String()
	if n := strings.Count(out, startedLine); n != 1 {
		t.Errorf("started without running %d times by the log, want once:\n%s", n, out)
	}
	if strings.Contains(out, ranTwiceLine) {
		t.Errorf("the copy ran a statement twice:\n%s", out)
	}
}

// The same through a prepared statement.
func TestColdCopy_3923_aPreparedReport(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := startingLogin(t, CopyReached)
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	if _, err := c.Prepare(ctx, "rep", coldReport, nil); err != nil {
		t.Fatal(err)
	}
	res := c.ExecPrepared(ctx, "rep", nil, nil, nil).Read()
	if res.Err != nil || len(res.Rows) != 1 || string(res.Rows[0][0]) != "7" {
		t.Fatalf("the prepared report: %v %q, want the copy's 7", res.Err, res.Rows)
	}
	// Not a Describe's probe, which reads no rows.
	if runs, started := w.reports.Load(), l.startedOnly.Load(); runs != 1 || started != 1 {
		t.Errorf("the copy ran it %d times and started it %d times, want once each", runs, started)
	}
	if ranOnSource(src, coldReport) {
		t.Errorf("the source ran the report: %q", src.ran())
	}
}

// Recent changes that start and do not reach the source's position: the
// source answers, and the copy never ran the statement.
func TestColdCopy_3923_notReachedGoesToTheSource(t *testing.T) {
	forgetCopyOlderLine()
	t.Cleanup(forgetCopyOlderLine)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := startingLogin(t, CopyNotReached)
	logs := &syncBuf{}
	c := coldPortConn(t, ctx, l, logs)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	tooOld := costOutcome{"42", "", RouteSource, ReasonCopyTooOld}
	if got := costSimple(ctx, c, l, coldReport); got != tooOld {
		t.Errorf("%+v, want %+v", got, tooOld)
	}
	if runs, started := l.runs.Load(), l.startedOnly.Load(); runs != 0 || started != 1 {
		t.Errorf("the copy ran it %d times and started it %d times, want 0 and 1", runs, started)
	}
	if n, nowait, _, _ := w.asked(); n != 2 || nowait != 1 {
		t.Errorf("%d waits, %d with nothing to wait on; want 2 and 1", n, nowait)
	}
	if !ranOnSource(src, coldReport) {
		t.Errorf("the source did not run the report: %q", src.ran())
	}
	out := logs.String()
	const line = "pgshim: a statement went to the source: the copy did not reach what the source already answered its connection in time (said once a minute)"
	if !strings.Contains(out, "level=INFO msg=\""+line+"\" why=\"waited again after the copy's first run: capture is behind\"") {
		t.Errorf("not said at info with why:\n%s", out)
	}
}

// Started, and there is still nothing to wait on (a capture in its first
// moments, whose change was not indexed yet when they were started): the
// statement runs as it did before #3923, and the wait is asked once more
// after that run. Warm by then, the copy runs it again and answers; never
// warm, the source answers. It is started once.
func TestColdCopy_3923_stillNothingToWaitOn(t *testing.T) {
	t.Run("warm after the run", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		l, w, src := coldLogin(t, CopyReached)
		l.starts = true // warm only once a statement ran, as coldLogin has it
		logs := &syncBuf{}
		c := coldPortConn(t, ctx, l, logs)
		if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
			t.Fatalf("the read by key: %+v", got)
		}
		if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
			t.Errorf("%+v, want %+v", got, tablesOnCopy)
		}
		if runs, started := l.runs.Load(), l.startedOnly.Load(); runs != 2 || started != 1 {
			t.Errorf("the copy ran it %d times and started it %d times, want 2 and 1", runs, started)
		}
		n, nowait, _, left := w.asked()
		if n != 3 || nowait != 2 {
			t.Fatalf("%d waits, %d with nothing to wait on; want 3 and 2", n, nowait)
		}
		if left[2] <= 0 || left[2] > left[1] {
			t.Errorf("the third wait was given %v after a second of %v, want less and more than nothing", left[2], left[1])
		}
		if ranOnSource(src, coldReport) {
			t.Errorf("the source ran the report: %q", src.ran())
		}
		if n := strings.Count(logs.String(), ranTwiceLine); n != 1 {
			t.Errorf("the copy ran a statement twice %d times by the log, want once:\n%s", n, logs.String())
		}
	})
	t.Run("never warm", func(t *testing.T) {
		forgetCopyOlderLine()
		t.Cleanup(forgetCopyOlderLine)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		l, w, src := startingLogin(t, CopyReached)
		w.never = true
		c := costPortConn(t, ctx, l)
		if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
			t.Fatalf("the read by key: %+v", got)
		}
		tooOld := costOutcome{"42", "", RouteSource, ReasonCopyTooOld}
		if got := costSimple(ctx, c, l, coldReport); got != tooOld {
			t.Errorf("%+v, want %+v", got, tooOld)
		}
		if runs, started := l.runs.Load(), l.startedOnly.Load(); runs != 1 || started != 1 {
			t.Errorf("the copy ran it %d times and started it %d times, want once each", runs, started)
		}
		if n, nowait, _, _ := w.asked(); n != 3 || nowait != 3 {
			t.Errorf("%d waits, %d with nothing to wait on; want 3 and 3", n, nowait)
		}
		if !ranOnSource(src, coldReport) {
			t.Errorf("the source did not run the report: %q", src.ran())
		}
	})
}

// A statement refused before it would run, while it is only started (its
// recent changes not ready): the source answers, with one wait, as before.
func TestColdCopy_3923_refusedWhileStarting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := startingLogin(t, CopyReached)
	l.tailsPending.Store(true)
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	tooOld := costOutcome{"42", "", RouteSource, ReasonCopyTooOld}
	if got := costSimple(ctx, c, l, coldReport); got != tooOld {
		t.Errorf("%+v, want %+v", got, tooOld)
	}
	if n, nowait, _, _ := w.asked(); n != 1 || nowait != 1 || l.runs.Load() != 0 || l.startedOnly.Load() != 0 {
		t.Errorf("%d waits (%d with nothing), %d runs, %d starts; want 1, 1, 0, 0", n, nowait, l.runs.Load(), l.startedOnly.Load())
	}
	if !ranOnSource(src, coldReport) {
		t.Errorf("the source did not run the report: %q", src.ran())
	}
}

// With no answer of the source on the connection nothing waits, and nothing
// is started without being run.
func TestColdCopy_3923_noAnswerOfTheSourceStartsNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, _ := startingLogin(t, CopyReached)
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, coldReport); got.side != RouteCopy || got.answer != "7" {
		t.Errorf("%+v, want the copy's 7", got)
	}
	if n, _, _, _ := w.asked(); n != 0 || l.runs.Load() != 1 || l.startedOnly.Load() != 0 {
		t.Errorf("%d waits, %d runs, %d starts; want 0, 1, 0", n, l.runs.Load(), l.startedOnly.Load())
	}
}

// Cold again after it was warm (the follower stopped for want of
// statements): started again, and run once.
func TestColdCopy_3923_coldAgainAfterItWasWarm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, _ := startingLogin(t, CopyReached)
	// Warm once a statement was started since the copy last went cold.
	var coldAt atomic.Int32
	w.started = func() bool { return l.startedOnly.Load() > coldAt.Load() }
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	for i := range 2 {
		coldAt.Store(l.startedOnly.Load())
		if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
			t.Errorf("round %d: %+v, want %+v", i, got, tablesOnCopy)
		}
		if runs, started := l.runs.Load(), l.startedOnly.Load(); int(runs) != i+1 || int(started) != i+1 {
			t.Errorf("round %d: %d runs and %d starts in all, want %d each", i, runs, started, i+1)
		}
	}
}
