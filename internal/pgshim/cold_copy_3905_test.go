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

	"github.com/dbtrail/dbtrail/internal/audittest"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// #3905: the first statement the copy runs for a server in a process, on a
// connection the source answered, found no recent changes kept for the
// server (CopyNoWait): its run is what starts them, so it could not have
// waited for them, and its answer went to the source as copy_too_old. The
// wait is now asked again after that run, and when the copy reaches the
// source's position the statement runs on the copy once more.

// coldWait is a CopyWait over a server whose recent changes are kept only
// once the copy ran a statement after coldAt runs (started): before, nothing
// to wait on. After, then is the outcome, or with block it waits until its
// context ends. never keeps it with nothing to wait on (fast mode, or recent
// changes that cannot start). firstDelay is how long its first wait takes
// before it says there is nothing to wait on.
type coldWait struct {
	started    func() bool
	mu         sync.Mutex
	then       CopyWaitOutcome
	block      bool
	never      bool
	firstDelay time.Duration
	lsns       []uint64
	left       []time.Duration
	nowait     int
	// reports counts the copy's runs of a statement, not of a Describe's
	// probe (dbtrail_describe), which reads no rows; coldAt is the count
	// after which the copy is warm (goCold sets it: the idle follower).
	reports atomic.Int32
	coldAt  atomic.Int32
	// blocked is told each time a blocking wait begins.
	blocked chan struct{}
	// unblocked is told each time a blocking wait sees its context end.
	unblocked chan struct{}
	// fail, when set, is what the copy's run of a statement answers, by its
	// count (1 for the first); ages, when set, the age of that run's data.
	fail func(n int32) error
	ages func(n int32) CopyAge
}

func (w *coldWait) wait(ctx context.Context, lsn uint64) (CopyWaitOutcome, string) {
	w.mu.Lock()
	first := len(w.lsns) == 0
	w.lsns = append(w.lsns, lsn)
	if d, ok := ctx.Deadline(); ok {
		w.left = append(w.left, time.Until(d))
	}
	then, block, never, delay := w.then, w.block, w.never, w.firstDelay
	cold := never || !w.started()
	if cold {
		w.nowait++
	}
	w.mu.Unlock()
	switch {
	case cold:
		if first && delay > 0 {
			time.Sleep(delay)
		}
		return CopyNoWait, "no recent changes are kept for this server yet"
	case block:
		if w.blocked != nil {
			w.blocked <- struct{}{}
		}
		<-ctx.Done()
		if w.unblocked != nil {
			w.unblocked <- struct{}{}
		}
		return CopyNotReached, "the wait ran out before capture reached the source's position"
	}
	return then, "capture is behind"
}

// goCold makes the copy cold again, as a follower that stopped for want of
// statements leaves it: the next run starts its recent changes again.
func (w *coldWait) goCold() { w.coldAt.Store(w.reports.Load()) }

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
	w := &coldWait{then: then}
	l := &costLogin{src: src, age: func() CopyAge {
		if w.ages != nil {
			return w.ages(w.reports.Load())
		}
		return knob.age()
	}}
	w.started = func() bool { return w.reports.Load() > w.coldAt.Load() }
	l.copyErr = func(st string) error {
		if strings.Contains(st, "dbtrail_describe") {
			return nil
		}
		n := w.reports.Add(1)
		if w.fail != nil {
			return w.fail(n)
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
	delete(loggedAt.at, copyNotReachedLogKey)
	loggedAt.mu.Unlock()
}

// notes is how many route notes the port gave.
func (l *costLogin) noteCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.notes)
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
	logs := &syncBuf{}
	c := coldPortConn(t, ctx, l, logs)
	wantLSN, _ := parseLSN(fakeWALPosition)

	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	notes := l.noteCount()
	if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
		t.Errorf("the first report the copy runs: %+v, want %+v", got, tablesOnCopy)
	}
	if d := l.noteCount() - notes; d != 1 {
		t.Errorf("%d route notes for one statement, want 1", d)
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
	if n := strings.Count(logs.String(), "level=DEBUG msg=\"pgshim: the copy ran the statement twice"); n != 1 {
		t.Errorf("the copy ran a statement twice %d times by the log, want once:\n%s", n, logs.String())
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
	// It says what the wait asked again found, and why the first answer was
	// not given.
	if !strings.Contains(out, line+`" why="waited again after the copy's first run: no recent changes are kept for this server yet" answer="the copy did not wait for what the source answered this connection before"`) {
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
	rec := audittest.Install(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := coldLogin(t, CopyReached)
	w.block = true
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	if _, err := c.Exec(ctx, "SET statement_timeout = '2s'").ReadAll(); err != nil {
		t.Fatal(err)
	}
	rec.Reset()
	start := time.Now()
	if got := costSimple(ctx, c, l, coldReport); got.code != "57014" {
		t.Errorf("stopped while it waited again: %+v, want 57014", got)
	}
	// The first run's answer never reached the client: no record of it as the
	// copy's failure (#3256).
	wantRecords(t, "stopped while it waited again", rec)
	if took := time.Since(start); took < 1900*time.Millisecond || took > 4*time.Second {
		t.Errorf("answered after %v, want about the statement's 2s", took)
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

// The wait asked again reaches the position, but the second run's answer is
// not proven either (it read a table from its snapshot alone): the source
// answers, after exactly two runs and two waits, never a third.
func TestColdCopy_3905_theSecondRunIsUnproven(t *testing.T) {
	tooOld := costOutcome{"42", "", RouteSource, ReasonCopyTooOld}
	for _, tc := range []struct {
		name string
		ages func(n int32) CopyAge
	}{
		{"the second run read a snapshot alone", func(n int32) CopyAge {
			if n == 1 {
				return CopyAge{Read: true, Through: time.Now()}
			}
			return CopyAge{Read: true}
		}},
		{"both runs read a snapshot alone", func(int32) CopyAge { return CopyAge{Read: true} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Short: a loop that runs again and again must fail here, not
			// hang the package.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			l, w, _ := coldLogin(t, CopyReached)
			w.ages = tc.ages
			forgetCopyOlderLine()
			t.Cleanup(forgetCopyOlderLine)
			logs := &syncBuf{}
			c := coldPortConn(t, ctx, l, logs)
			if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
				t.Fatalf("the read by key: %+v", got)
			}
			if got := costSimple(ctx, c, l, coldReport); got != tooOld {
				t.Errorf("%+v, want %+v", got, tooOld)
			}
			if n, nowait, _, _ := w.asked(); n != 2 || nowait != 1 || w.reports.Load() != 2 {
				t.Errorf("%d waits (%d with nothing), %d runs; want 2, 1, 2", n, nowait, w.reports.Load())
			}
			// The line says the copy ran it twice, the second answer unproven too.
			if out := logs.String(); !strings.Contains(out, "level=INFO msg=\"pgshim: a statement went to the source: the copy could not show its answer was as new as what the source already answered its connection (said once a minute)\" why=") || !strings.Contains(out, "ran_twice=true") {
				t.Errorf("the line does not say the copy ran it twice:\n%s", out)
			}
		})
	}
}

// A copy warm, then cold again (its follower stopped for want of
// statements): the next report is the copy's again, after two waits and two
// runs.
func TestColdCopy_3905_coldAgainAfterItWasWarm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := coldLogin(t, CopyReached)
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	for range 2 {
		if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
			t.Fatalf("warming: %+v, want %+v", got, tablesOnCopy)
		}
	}
	n0, nowait0, _, _ := w.asked()
	runs0 := w.reports.Load()
	w.goCold()
	if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
		t.Errorf("cold again: %+v, want %+v", got, tablesOnCopy)
	}
	n, nowait, _, _ := w.asked()
	if n-n0 != 2 || nowait-nowait0 != 1 || w.reports.Load()-runs0 != 2 {
		t.Errorf("cold again: %d waits (%d with nothing), %d runs; want 2, 1, 2", n-n0, nowait-nowait0, w.reports.Load()-runs0)
	}
	if ranOnSource(src, coldReport) {
		t.Errorf("the source ran the report: %q", src.ran())
	}
}

// The second wait gets what was left of the limit when the first ended: a
// first wait that took 200 ms leaves it less than the whole limit.
func TestColdCopy_3905_whatWasLeftOfTheLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, _ := coldLogin(t, CopyReached)
	w.firstDelay = 200 * time.Millisecond
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
		t.Errorf("%+v, want %+v", got, tablesOnCopy)
	}
	_, _, _, left := w.asked()
	if len(left) != 2 {
		t.Fatalf("the waits were given %v, want two", left)
	}
	if left[1] <= 0 || left[1] >= copyWaitLimit-150*time.Millisecond {
		t.Errorf("the second wait was given %v, want what was left of %v after a first wait of 200ms", left[1], copyWaitLimit)
	}
}

// A first run that fails while the copy is cold (its recent changes not
// ready, refused before it runs) is not retried: one wait, and the source
// answers.
func TestColdCopy_3905_theFirstRunFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := coldLogin(t, CopyReached)
	l.tailsPending.Store(true)
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	tooOld := costOutcome{"42", "", RouteSource, ReasonCopyTooOld}
	if got := costSimple(ctx, c, l, coldReport); got != tooOld {
		t.Errorf("%+v, want %+v", got, tooOld)
	}
	if n, nowait, _, _ := w.asked(); n != 1 || nowait != 1 || l.runs.Load() != 0 {
		t.Errorf("%d waits (%d with nothing), %d runs; want 1, 1, 0", n, nowait, l.runs.Load())
	}
	if !ranOnSource(src, coldReport) {
		t.Errorf("the source did not run the report: %q", src.ran())
	}
}

// The second run refused before it runs, after a first run that went well:
// the copy busy, the client gets the busy refusal and nothing runs on the
// source (where the source answered before #3905); no memory, the source
// answers. Neither leaves a record of the copy's first run.
func TestColdCopy_3905_theSecondRunIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name         string
		err          error
		code, side   string
		reason       string
		sourceRuns   bool
		wantRecorded []map[string]string
	}{
		{"the copy is busy", sqlsandbox.ErrBusy, busyCode, RouteRefused, ReasonCopyQueueFull, false, nil},
		{"no memory for it", &NoMemoryError{Waited: time.Second}, "", RouteSource, ReasonCopyNoMemory, true,
			[]map[string]string{{"sql": coldReport, "route": RouteSource, "route_reason": ReasonCopyNoMemory, "rows": "1"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := audittest.Install(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			l, w, src := coldLogin(t, CopyReached)
			w.fail = func(n int32) error {
				if n == 2 {
					return tc.err
				}
				return nil
			}
			c := costPortConn(t, ctx, l)
			if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
				t.Fatalf("the read by key: %+v", got)
			}
			rec.Reset()
			got := costSimple(ctx, c, l, coldReport)
			if got.code != tc.code || got.side != tc.side || got.reason != tc.reason {
				t.Errorf("%+v, want code %q, %s, %s", got, tc.code, tc.side, tc.reason)
			}
			if ranOnSource(src, coldReport) != tc.sourceRuns {
				t.Errorf("the source ran the report: %v, want %v (%q)", !tc.sourceRuns, tc.sourceRuns, src.ran())
			}
			if n, _, _, _ := w.asked(); n != 2 || w.reports.Load() != 2 {
				t.Errorf("%d waits, %d runs; want 2 and 2", n, w.reports.Load())
			}
			wantRecords(t, tc.name, rec, tc.wantRecorded...)
		})
	}
}

// The client leaves while the second wait runs: nothing is sent to the
// source, and nothing is said at info level.
func TestColdCopy_3905_theClientLeavesWhileItWaitsAgain(t *testing.T) {
	forgetCopyOlderLine()
	t.Cleanup(forgetCopyOlderLine)
	rec := audittest.Install(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := coldLogin(t, CopyReached)
	w.block = true
	w.blocked = make(chan struct{}, 1)
	w.unblocked = make(chan struct{}, 1)
	logs := &syncBuf{}
	c := coldPortConn(t, ctx, l, logs)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	rec.Reset()
	notes := l.noteCount()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = c.Exec(ctx, coldReport).ReadAll()
	}()
	select {
	case <-w.blocked:
	case <-ctx.Done():
		t.Fatal("the second wait never began")
	}
	_ = c.Conn().Close()
	<-done
	// The port's side: its wait sees its context end, then the statement
	// ends with its route note.
	select {
	case <-w.unblocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the second wait did not see its client leave within 5s")
	}
	for deadline := time.Now().Add(5 * time.Second); l.noteCount() == notes && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	if l.noteCount() == notes {
		t.Fatal("the statement did not end within 5s of its wait")
	}
	if ranOnSource(src, coldReport) {
		t.Errorf("the source ran the statement of a client that left: %q", src.ran())
	}
	out := logs.String()
	if strings.Contains(out, "level=INFO msg=\"pgshim: a statement went to the source") {
		t.Errorf("said at info for a client that left:\n%s", out)
	}
	if n, _, _, _ := w.asked(); n != 2 || w.reports.Load() != 1 {
		t.Errorf("%d waits, %d runs; want 2 and 1", n, w.reports.Load())
	}
	// The first run's answer never reached the client: no record of it.
	wantRecords(t, "a client that left", rec)
}

// The two ways a statement goes to the source here are said at info each on
// its own: a refusal after the run does not hide, for a minute, the wait
// before the run that did not reach the position.
func TestColdCopy_3905_twoLinesNotOne(t *testing.T) {
	forgetCopyOlderLine()
	t.Cleanup(forgetCopyOlderLine)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, _, _ := coldLogin(t, CopyNotReached)
	logs := &syncBuf{}
	c := coldPortConn(t, ctx, l, logs)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	tooOld := costOutcome{"42", "", RouteSource, ReasonCopyTooOld}
	// Cold: refused after the run. Then warm: the wait before the run does
	// not reach the position.
	for i := range 2 {
		if got := costSimple(ctx, c, l, coldReport); got != tooOld {
			t.Errorf("report %d: %+v, want %+v", i, got, tooOld)
		}
	}
	out := logs.String()
	for _, line := range []string{
		"pgshim: a statement went to the source: the copy could not show its answer was as new as what the source already answered its connection (said once a minute)",
		"pgshim: a statement went to the source: the copy did not reach what the source already answered its connection in time (said once a minute)",
	} {
		if n := strings.Count(out, "level=INFO msg=\""+line+"\""); n != 1 {
			t.Errorf("%q said at info %d times, want once:\n%s", line, n, out)
		}
	}
}

// The run between the two waits is not counted against the limit: a first
// run that takes longer than the whole limit still leaves the second wait
// what was left when the first one ended.
func TestColdCopy_3905_theRunBetweenIsNotCounted(t *testing.T) {
	was := copyWaitLimit
	copyWaitLimit = 300 * time.Millisecond
	t.Cleanup(func() { copyWaitLimit = was })
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, _ := coldLogin(t, CopyReached)
	w.fail = func(n int32) error {
		if n == 1 {
			time.Sleep(500 * time.Millisecond)
		}
		return nil
	}
	c := costPortConn(t, ctx, l)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
		t.Errorf("a first run of 500ms under a limit of 300ms: %+v, want %+v", got, tablesOnCopy)
	}
	_, _, _, left := w.asked()
	if len(left) != 2 || left[1] <= 0 || left[1] > 300*time.Millisecond {
		t.Errorf("the waits were given %v, the second want more than 0 and at most 300ms", left)
	}
}

// Nothing left of the limit when the first wait ended: no second wait, the
// source answers, and the line says why.
func TestColdCopy_3905_nothingWasLeft(t *testing.T) {
	forgetCopyOlderLine()
	t.Cleanup(forgetCopyOlderLine)
	was := copyWaitLimit
	copyWaitLimit = 100 * time.Millisecond
	t.Cleanup(func() { copyWaitLimit = was })
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	l, w, src := coldLogin(t, CopyReached)
	w.firstDelay = 150 * time.Millisecond
	logs := &syncBuf{}
	c := coldPortConn(t, ctx, l, logs)
	if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
		t.Fatalf("the read by key: %+v", got)
	}
	tooOld := costOutcome{"42", "", RouteSource, ReasonCopyTooOld}
	if got := costSimple(ctx, c, l, coldReport); got != tooOld {
		t.Errorf("%+v, want %+v", got, tooOld)
	}
	if n, _, _, _ := w.asked(); n != 1 || w.reports.Load() != 1 {
		t.Errorf("%d waits, %d runs; want 1 and 1", n, w.reports.Load())
	}
	if !ranOnSource(src, coldReport) {
		t.Errorf("the source did not run the report: %q", src.ran())
	}
	if out := logs.String(); !strings.Contains(out, `level=INFO msg="pgshim: a statement went to the source: the copy could not show its answer was as new as what the source already answered its connection (said once a minute)" why="nothing was left of the wait for the copy when the first one ended" answer=`) {
		t.Errorf("the line does not say nothing was left:\n%s", out)
	}
}

// A run that may be dropped teaches nothing of its shape: a slow first run
// neither marks it slow nor is a trial in the order written, and the run
// after the wait, the one answered, marks it (#3905).
func TestColdCopy_3905_aDroppedRunTeachesNothing(t *testing.T) {
	setup := func(t *testing.T, ctx context.Context) (*costLogin, *coldWait, *pgconn.PgConn) {
		l, w, _ := coldLogin(t, CopyReached)
		l.orders = &WrittenOrders{SlowAfter: 10 * time.Millisecond}
		l.elapsed = 50 * time.Millisecond
		c := costPortConn(t, ctx, l)
		if got := costSimple(ctx, c, l, "SELECT n FROM t WHERE id = 1"); got.side != RouteSource {
			t.Fatalf("the read by key: %+v", got)
		}
		return l, w, c
	}
	order := func(l *costLogin) []bool {
		var out []bool
		for _, r := range l.joinRuns() {
			out = append(out, r.keepOrder)
		}
		return out
	}

	t.Run("a slow first run does not mark its shape", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		l, _, c := setup(t, ctx)
		if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
			t.Fatalf("cold: %+v, want %+v", got, tablesOnCopy)
		}
		// Both runs in the copy's own order: the first did not mark the
		// shape, so the second was not tried in the order written.
		if o := order(l); len(o) != 2 || o[0] || o[1] {
			t.Fatalf("the runs in the order written: %v, want [false false]", o)
		}
		// The second run marked it: the next is the trial.
		if got := costSimple(ctx, c, l, coldReport); got.side != RouteCopy {
			t.Fatalf("warm: %+v, want the copy", got)
		}
		if o := order(l); len(o) < 3 || !o[2] {
			t.Errorf("the runs in the order written: %v, want the third a trial: the second run marks the shape", o)
		}
	})

	t.Run("a pending trial is not taken by a run that may be dropped", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		l, w, c := setup(t, ctx)
		// Cold, answered by the second run, which marks the shape slow.
		if got := costSimple(ctx, c, l, coldReport); got != tablesOnCopy {
			t.Fatalf("cold: %+v, want %+v", got, tablesOnCopy)
		}
		w.goCold()
		if got := costSimple(ctx, c, l, coldReport); got.side != RouteCopy {
			t.Fatalf("cold again: %+v, want the copy", got)
		}
		// Runs 3 and 4 are that statement's: the dropped one in the copy's
		// own order, the trial after the wait.
		if o := order(l); len(o) < 4 || o[2] || !o[3] {
			t.Errorf("the runs in the order written: %v, want the third false and the fourth a trial", o)
		}
	})
}
