package pgshim

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// #3905: the first statement the copy runs for a server in a process, on a
// connection the source answered, found no recent changes kept for the
// server (CopyNoWait): its run is what starts them, so it could not have
// waited for them, and its answer went to the source as copy_too_old. The
// wait is now asked again after that run, and when the copy reaches the
// source's position the statement runs on the copy once more.

// coldWait is a CopyWait over a server whose recent changes are kept only
// once the copy ran a statement (started): before, nothing to wait on. After,
// then is the outcome, or with block it waits until its context ends. never
// keeps it with nothing to wait on (fast mode, or recent changes that cannot
// start).
type coldWait struct {
	started func() bool
	mu      sync.Mutex
	then    CopyWaitOutcome
	block   bool
	never   bool
	lsns    []uint64
	left    []time.Duration
	nowait  int
	// reports counts the copy's runs of a statement, not of a Describe's
	// probe (dbtrail_describe), which reads no rows.
	reports atomic.Int32
}

func (w *coldWait) wait(ctx context.Context, lsn uint64) (CopyWaitOutcome, string) {
	w.mu.Lock()
	w.lsns = append(w.lsns, lsn)
	if d, ok := ctx.Deadline(); ok {
		w.left = append(w.left, time.Until(d))
	}
	then, block, never := w.then, w.block, w.never
	cold := never || !w.started()
	if cold {
		w.nowait++
	}
	w.mu.Unlock()
	switch {
	case cold:
		return CopyNoWait, "no recent changes are kept for this server yet"
	case block:
		<-ctx.Done()
		return CopyNotReached, "the wait ran out before capture reached the source's position"
	}
	return then, "capture is behind"
}

func (w *coldWait) asked() (n, nowait int, lsns []uint64, left []time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.lsns), w.nowait, append([]uint64(nil), w.lsns...), append([]time.Duration(nil), w.left...)
}

// coldLogin is a costLogin whose copy is cold until it runs a statement (not
// a Describe's probe), its answers' data reaching an instant (tails over every
// table it read).
func coldLogin(t *testing.T, then CopyWaitOutcome) (*costLogin, *coldWait, *fakeSource) {
	t.Helper()
	knob := &copyAgeKnob{}
	knob.at(time.Now().Add(-time.Hour))
	src := startFakeSource(t, costPlans)
	l := &costLogin{src: src, age: knob.age}
	w := &coldWait{then: then}
	w.started = func() bool { return w.reports.Load() > 0 }
	l.copyErr = func(st string) error {
		if !strings.Contains(st, "dbtrail_describe") {
			w.reports.Add(1)
		}
		return nil
	}
	l.wait = w.wait
	return l, w, src
}

// coldPortConn is costPortConn with the port's log written to logs.
func coldPortConn(t *testing.T, ctx context.Context, l *costLogin, logs *syncBuf) *pgconn.PgConn {
	t.Helper()
	cfg := Config{Login: l.login}
	if logs != nil {
		cfg.Logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	addr := serveAddrCfg(t, cfg)
	c, err := pgconn.Connect(ctx, fmt.Sprintf("host=%s port=%s user=orders password=%s sslmode=disable", hostOf(addr), portOf(addr), portPassword))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(context.Background()) })
	return c
}

func forgetCopyOlderLine() {
	loggedAt.mu.Lock()
	delete(loggedAt.at, copyOlderLogKey)
	loggedAt.mu.Unlock()
}

const coldReport = "SELECT sum(n) FROM big"

// ranOnSource says whether the source ran stmt itself (not its plan).
func ranOnSource(src *fakeSource, stmt string) bool {
	for _, q := range src.ran() {
		if strings.Contains(q, stmt) && !strings.Contains(strings.ToUpper(q), "EXPLAIN") {
			return true
		}
	}
	return false
}

// The bug: a cheap read the source answers, then a report for the copy that
// is the first statement the copy runs. The copy answers it.
func TestColdCopy_3905_theFirstReportIsTheCopys(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := coldLogin(t, CopyReached)
	c := costPortConn(t, ctx, l)
	wantLSN, _ := parseLSN(fakeWALPosition)

	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
		t.Errorf("the first report the copy runs: %+v, want %+v", got, tablesOnCopy)
	}
	if n := l.runs.Load(); n != 2 {
		t.Errorf("the copy ran it %d times, want 2: once to start its recent changes, once after the wait", n)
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

	// Warm now: the next report waits once and runs once.
	if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
		t.Errorf("the next report: %+v, want %+v", got, tablesOnCopy)
	}
	if n, _, _, _ := w.asked(); n != 3 || l.runs.Load() != 3 {
		t.Errorf("the next report: %d waits and %d runs in all, want 3 and 3", n, l.runs.Load())
	}
}

// The same through a prepared statement (the extended protocol's portal).
func TestColdCopy_3905_aPreparedReport(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := coldLogin(t, CopyReached)
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	if _, err := c.Prepare(ctx, "rep", coldReport, nil); err != nil {
		t.Fatal(err)
	}
	res := c.ExecPrepared(ctx, "rep", nil, nil, nil).Read()
	if res.Err != nil || len(res.Rows) != 1 || string(res.Rows[0][0]) != "7" {
		t.Errorf("prepared, cold: %v %q, want the copy's 7", res.Err, res.Rows)
	}
	if n := l.last(); n.Side != RouteCopy {
		t.Errorf("prepared, cold: answered by %s (%s), want the copy", n.Side, n.Reason)
	}
	if n, nowait, _, _ := w.asked(); n != 2 || nowait != 1 || w.reports.Load() != 2 {
		t.Errorf("prepared, cold: %d waits (%d with nothing), %d runs of the statement; want 2, 1, 2", n, nowait, w.reports.Load())
	}
	if ranOnSource(src, coldReport) {
		t.Errorf("the source ran the report: %q", src.ran())
	}
}

// A connection the source never answered waits for nothing, cold or not.
func TestColdCopy_3905_noAnswerOfTheSourceNoWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, _ := coldLogin(t, CopyReached)
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
		t.Errorf("before the source answered: %+v, want %+v", got, tablesOnCopy)
	}
	if n, _, _, _ := w.asked(); n != 0 || l.runs.Load() != 1 {
		t.Errorf("before the source answered: %d waits and %d runs, want 0 and 1", n, l.runs.Load())
	}
}

// Recent changes that do not start (fast mode, an error): nothing to wait on
// after the run either, so the source answers, once, and an operator is told
// at info level once a minute.
func TestColdCopy_3905_theyDoNotStart(t *testing.T) {
	forgetCopyOlderLine()
	t.Cleanup(forgetCopyOlderLine)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := coldLogin(t, CopyReached)
	w.never = true
	logs := &syncBuf{}
	c := coldPortConn(t, ctx, l, logs)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	tooOld := costOutcome{"42", "", RouteSource, ReasonCopyTooOld}
	for i := range 3 {
		runs := l.runs.Load()
		if got := costSimple(ctx, c, l, coldReport); got != tooOld {
			t.Errorf("report %d: %+v, want %+v", i, got, tooOld)
		}
		if d := l.runs.Load() - runs; d != 1 {
			t.Errorf("report %d: the copy ran it %d times, want once", i, d)
		}
	}
	if n, nowait, _, _ := w.asked(); n != 6 || nowait != 6 {
		t.Errorf("%d waits, %d with nothing to wait on; want 6 and 6 (before and after each run)", n, nowait)
	}
	if !ranOnSource(src, coldReport) {
		t.Errorf("the source did not run the report: %q", src.ran())
	}
	out := logs.String()
	const line = "pgshim: a statement went to the source: the copy could not show its answer was as new as what the source already answered its connection (said once a minute)"
	if n := strings.Count(out, "level=INFO msg=\""+line+"\""); n != 1 {
		t.Errorf("said at info %d times, want once:\n%s", n, out)
	}
	if n := strings.Count(out, "level=DEBUG msg=\""+line+"\""); n != 2 {
		t.Errorf("said at debug %d times, want twice (the other two):\n%s", n, out)
	}
	if !strings.Contains(out, `why="the copy did not wait for what the source answered this connection before"`) {
		t.Errorf("the line does not say why:\n%s", out)
	}
	t.Logf("the port's log:\n%s", out)
}

// They start, but the copy does not reach the position within the limit:
// the source answers, and the answer of the copy's run is never given.
func TestColdCopy_3905_theyStartButDoNotReachIt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	tooOld := costOutcome{"42", "", RouteSource, ReasonCopyTooOld}

	t.Run("not reached", func(t *testing.T) {
		l, w, src := coldLogin(t, CopyNotReached)
		c := costPortConn(t, ctx, l)
		if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
			t.Fatalf("the read by key: %+v", got)
		}
		if got := costSimple(ctx, c, l, coldReport); got != tooOld {
			t.Errorf("%+v, want %+v", got, tooOld)
		}
		if n, nowait, _, _ := w.asked(); n != 2 || nowait != 1 || l.runs.Load() != 1 {
			t.Errorf("%d waits (%d with nothing), %d runs; want 2, 1, 1", n, nowait, l.runs.Load())
		}
		if !ranOnSource(src, coldReport) {
			t.Errorf("the source did not run the report: %q", src.ran())
		}
	})

	t.Run("the limit runs out", func(t *testing.T) {
		was := copyWaitLimit
		copyWaitLimit = 400 * time.Millisecond
		t.Cleanup(func() { copyWaitLimit = was })
		l, w, _ := coldLogin(t, CopyReached)
		w.block = true
		c := costPortConn(t, ctx, l)
		if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
			t.Fatalf("the read by key: %+v", got)
		}
		start := time.Now()
		if got := costSimple(ctx, c, l, coldReport); got != tooOld {
			t.Errorf("%+v, want %+v", got, tooOld)
		}
		if took := time.Since(start); took < 300*time.Millisecond || took > 3*time.Second {
			t.Errorf("answered after %v, want about the 400ms limit and the source's answer", took)
		}
		_, _, _, left := w.asked()
		if len(left) != 2 || left[1] > 400*time.Millisecond || left[1] <= 0 {
			t.Errorf("the waits were given %v, the second want within what was left of 400ms", left)
		}
		if l.runs.Load() != 1 {
			t.Errorf("%d runs, want 1", l.runs.Load())
		}
	})
}

// A statement stopped while the second wait runs (its statement_timeout) is
// stopped: 57014, the source runs nothing, and no connection to the source
// is left held.
func TestColdCopy_3905_stoppedWhileItWaitsAgain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := coldLogin(t, CopyReached)
	w.block = true
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	if _, err := c.Exec(ctx, "SET statement_timeout = '150ms'").ReadAll(); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if got := costSimple(ctx, c, l, coldReport); got.code != "57014" {
		t.Errorf("stopped while it waited again: %+v, want 57014", got)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("answered after %v, past the statement's 150ms", took)
	}
	if n, nowait, _, _ := w.asked(); n != 2 || nowait != 1 || l.runs.Load() != 1 {
		t.Errorf("%d waits (%d with nothing), %d runs; want 2, 1, 1", n, nowait, l.runs.Load())
	}
	if ranOnSource(src, coldReport) {
		t.Errorf("the source ran a statement that was stopped: %q", src.ran())
	}
	if h := l.held.Load(); h != 0 {
		t.Errorf("%d connections to the source held after the statement ended", h)
	}
	if c.TxStatus() != 'I' {
		t.Errorf("status %c", c.TxStatus())
	}
	// The connection still works.
	if _, err := c.Exec(ctx, "SET statement_timeout = 0").ReadAll(); err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	w.block = false
	w.mu.Unlock()
	if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
		t.Errorf("the next report: %+v, want %+v", got, tablesOnCopy)
	}
}

// Two connections cold at once: whichever runs on the copy first starts the
// recent changes, and each is answered by the copy, proven by a wait that
// reached the position (run under -race).
func TestColdCopy_3905_twoConnectionsAtOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := coldLogin(t, CopyReached)
	conns := []*pgconn.PgConn{costPortConn(t, ctx, l), costPortConn(t, ctx, l)}
	for _, c := range conns {
		if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
			t.Fatalf("the read by key: %+v", got)
		}
	}
	for round := range 20 {
		var wg sync.WaitGroup
		answers := make([]string, len(conns))
		errs := make([]error, len(conns))
		for i, c := range conns {
			wg.Add(1)
			go func() {
				defer wg.Done()
				res, err := c.Exec(ctx, coldReport).ReadAll()
				errs[i] = err
				if err == nil && len(res) > 0 && len(res[0].Rows) > 0 {
					answers[i] = string(res[0].Rows[0][0])
				}
			}()
		}
		wg.Wait()
		for i := range conns {
			if errs[i] != nil || answers[i] != "7" {
				t.Errorf("round %d, connection %d: %v %q, want the copy's 7", round, i, errs[i], answers[i])
			}
		}
	}
	n, nowait, _, _ := w.asked()
	// Each statement waited once or twice; only a first wait before any run
	// finds nothing, so at most the two first statements.
	if nowait < 1 || nowait > 2 || n != 40+nowait {
		t.Errorf("%d waits, %d with nothing to wait on; want 40 plus one for each with nothing (1 or 2)", n, nowait)
	}
	if runs := l.runs.Load(); runs != int32(n) {
		t.Errorf("%d runs for %d waits: a run follows each wait", runs, n)
	}
	if ranOnSource(src, coldReport) {
		t.Errorf("the source ran the report: %q", src.ran())
	}
}
