package consoleapp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil/mysqlwire"
)

func TestParseDrainTimeout_3585(t *testing.T) {
	for _, c := range []struct {
		in   string
		want time.Duration
		err  string
	}{
		{"", defaultDrainTimeout, ""},
		{"   ", defaultDrainTimeout, ""},
		{"0", 0, ""},
		{"0s", 0, ""},
		{" 45s ", 45 * time.Second, ""},
		{"2m", 2 * time.Minute, ""},
		{"30", 0, "has no unit"},
		{"-5s", 0, "negative"},
		{"-5", 0, "negative"},
		{"soon", 0, "is not a time"},
		{"2h", 0, "more than 1h0m0s"},
	} {
		got, err := parseDrainTimeout("--drain-timeout", c.in)
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) || !strings.Contains(err.Error(), "--drain-timeout") {
				t.Errorf("%q: err %v, want one naming the flag and saying %q", c.in, err, c.err)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%q: got %v, %v; want %v", c.in, got, err, c.want)
		}
	}
}

// The default is 30 seconds, as decided for #3585, and the flag and the
// variable of each router reach it.
func TestDrainTimeoutFlagAndEnv_3585(t *testing.T) {
	if defaultDrainTimeout != 30*time.Second {
		t.Fatalf("default drain timeout %v, want 30s", defaultDrainTimeout)
	}
	t.Setenv("BINTRAIL_ROUTER_DRAIN_TIMEOUT", "12s")
	st, err := routerSettingsFrom(routerTestCmd(t))
	if err != nil || st.DrainTimeout != 12*time.Second {
		t.Fatalf("router with BINTRAIL_ROUTER_DRAIN_TIMEOUT=12s: %v, %v", st.DrainTimeout, err)
	}
	t.Setenv("BINTRAIL_ROUTER_DRAIN_TIMEOUT", "12")
	if _, err := routerSettingsFrom(routerTestCmd(t)); err == nil || !strings.Contains(err.Error(), "BINTRAIL_ROUTER_DRAIN_TIMEOUT") {
		t.Fatalf("a bare number from the variable: %v, want a refusal naming it", err)
	}
	t.Setenv("BINTRAIL_PG_ROUTER_DRAIN_TIMEOUT", "0")
	pst, err := pgRouterSettingsFrom(pgRouterTestCmd(t))
	if err != nil || pst.DrainTimeout != 0 {
		t.Fatalf("pg-router with BINTRAIL_PG_ROUTER_DRAIN_TIMEOUT=0: %v, %v", pst.DrainTimeout, err)
	}
}

// The startup lines say what a stop does, with the real numbers. Logged so
// the text can be read as a user sees it.
func TestDrainStartupLines_3585(t *testing.T) {
	mysql := routerStartupLines(routerStartup{Listen: "127.0.0.1:3309", MetricsAddr: "127.0.0.1:9091", DrainTimeout: 30 * time.Second, ServersExists: true})
	pg := pgRouterStartupLines(pgRouterSettings{Listen: "127.0.0.1:5433", StatusAddr: "127.0.0.1:9092", DrainTimeout: 0, Workers: 2, Threads: 1, MaxConns: 10}, "2GB", "the default", nil, 1, true)
	for _, want := range []string{"up to 30s to finish (--drain-timeout)", "error 1053 (server shutdown)", "A second SIGTERM", "http://127.0.0.1:9091/readyz"} {
		if !strings.Contains(mysql, want) {
			t.Errorf("MySQL router's startup lines lack %q", want)
		}
	}
	for _, want := range []string{"stops the statements still running at once", "57P01 (admin_shutdown)", "http://127.0.0.1:9092/readyz"} {
		if !strings.Contains(pg, want) {
			t.Errorf("pg-router's startup lines lack %q", want)
		}
	}
	for _, l := range strings.Split(mysql+pg, "\n") {
		if strings.Contains(l, "SIGTERM") || strings.Contains(l, "readyz") {
			t.Log(l)
		}
	}
}

// The first signal begins the drain BEFORE the context ends, so whatever
// sees the context end sees the drain begun; the second cuts it short.
func TestDrainOnSignals_3585(t *testing.T) {
	d := newPortDrain(time.Hour)
	sigs := make(chan os.Signal, 2)
	parent, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	ctx, stop := drainOnSignals(parent, d, sigs, "test router")
	defer stop()
	if d.draining() {
		t.Fatal("draining before any signal")
	}
	sigs <- syscall.SIGTERM
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the context did not end at the first signal")
	}
	if !d.draining() {
		t.Fatal("the context ended and the drain had not begun")
	}
	select {
	case <-d.now:
		t.Fatal("the drain was cut short by the first signal alone")
	default:
	}
	sigs <- syscall.SIGTERM
	select {
	case <-d.now:
	case <-time.After(5 * time.Second):
		t.Fatal("a second signal did not cut the drain short")
	}
}

// fakeConn3585 is one connection as flashbackDrain sees it: closed and its
// statement stopped by the drain, gone when the test says.
type fakeConn3585 struct {
	cd     *connDrain
	closed atomic.Bool
	cutBy  atomic.Value // error
	gone   sync.Once
}

func addFake3585(p *flashbackDrain, onClose, onCut func(f *fakeConn3585)) *fakeConn3585 {
	f := &fakeConn3585{}
	f.cd = p.add(func() {
		f.closed.Store(true)
		if onClose != nil {
			onClose(f)
		}
	}, func(err error) {
		f.cutBy.Store(err)
		if onCut != nil {
			onCut(f)
		}
	})
	return f
}

func (f *fakeConn3585) end(p *flashbackDrain) { f.gone.Do(func() { p.remove(f.cd) }) }

func runDrain3585(t *testing.T, p *flashbackDrain) (took time.Duration, closedAll bool) {
	t.Helper()
	began := time.Now()
	var all atomic.Bool
	done := make(chan struct{})
	go func() {
		p.run(slog.New(slog.DiscardHandler), func() { all.Store(true) })
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the drain did not end")
	}
	return time.Since(began), all.Load()
}

// An idle connection is closed at once; nothing is stopped.
func TestFlashbackDrain_idleIsClosedAtOnce_3585(t *testing.T) {
	p := newFlashbackDrain(newPortDrain(time.Hour))
	var f *fakeConn3585
	f = addFake3585(p, func(*fakeConn3585) { go f.end(p) }, nil)
	took, _ := runDrain3585(t, p)
	if !f.closed.Load() || f.cutBy.Load() != nil {
		t.Fatalf("idle connection: closed %v, stopped %v; want closed and not stopped", f.closed.Load(), f.cutBy.Load())
	}
	if took > 2*time.Second {
		t.Fatalf("an idle connection held the drain %v", took)
	}
	if p.idleClosed != 1 {
		t.Fatalf("idle_closed = %d, want 1", p.idleClosed)
	}
}

// A statement that finishes within the timeout is let finish: not stopped,
// and the connection is told to end only after its answer (Leave false).
func TestFlashbackDrain_aStatementThatFinishesInTimeIsNotStopped_3585(t *testing.T) {
	p := newFlashbackDrain(newPortDrain(10 * time.Second))
	f := addFake3585(p, nil, nil)
	if !f.cd.Enter() {
		t.Fatal("Enter refused before any drain")
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		if f.cd.Leave() {
			t.Error("Leave said go on during the drain: the connection would read another command")
		}
		f.end(p)
	}()
	took, _ := runDrain3585(t, p)
	if f.cutBy.Load() != nil || f.closed.Load() {
		t.Fatalf("a statement that finished in time was stopped (%v) or its connection closed (%v)", f.cutBy.Load(), f.closed.Load())
	}
	if took > 5*time.Second {
		t.Fatalf("the drain waited %v for a statement that took 300ms", took)
	}
	if p.finished != 1 || p.stopped != 0 {
		t.Fatalf("finished=%d stopped=%d, want 1 and 0", p.finished, p.stopped)
	}
}

// A statement that does not finish is stopped at the timeout with the
// shutdown's cause, and its answer is marked as cut (1053).
func TestFlashbackDrain_aStatementPastTheTimeoutIsStopped_3585(t *testing.T) {
	p := newFlashbackDrain(newPortDrain(200 * time.Millisecond))
	var f *fakeConn3585
	f = addFake3585(p, nil, func(*fakeConn3585) {
		go func() {
			if !f.cd.Cut() {
				t.Error("Cut is false after the drain stopped the statement: its answer would not be 1053")
			}
			f.cd.Leave()
			f.end(p)
		}()
	})
	f.cd.Enter()
	took, _ := runDrain3585(t, p)
	if err, _ := f.cutBy.Load().(error); !errors.Is(err, errPortShutdown) {
		t.Fatalf("stopped with %v, want errPortShutdown", err)
	}
	if took < 200*time.Millisecond || took > 3*time.Second {
		t.Fatalf("stopped after %v, want right after the 200ms timeout", took)
	}
	if p.stopped != 1 {
		t.Fatalf("stopped = %d, want 1", p.stopped)
	}
}

// --drain-timeout 0: a running statement is stopped at once, still with the
// shutdown's cause.
func TestFlashbackDrain_zeroTimeoutStopsAtOnce_3585(t *testing.T) {
	p := newFlashbackDrain(newPortDrain(0))
	var f *fakeConn3585
	f = addFake3585(p, nil, func(*fakeConn3585) { go f.end(p) })
	f.cd.Enter()
	took, _ := runDrain3585(t, p)
	if err, _ := f.cutBy.Load().(error); !errors.Is(err, errPortShutdown) || took > time.Second {
		t.Fatalf("timeout 0: stopped with %v after %v, want errPortShutdown at once", err, took)
	}
}

// A second signal (cutNow) ends the wait at once, long before the timeout.
func TestFlashbackDrain_secondSignalStopsAtOnce_3585(t *testing.T) {
	stop := newPortDrain(time.Hour)
	p := newFlashbackDrain(stop)
	var f *fakeConn3585
	f = addFake3585(p, nil, func(*fakeConn3585) { go f.end(p) })
	f.cd.Enter()
	go func() { time.Sleep(200 * time.Millisecond); stop.cutNow() }()
	took, _ := runDrain3585(t, p)
	if err, _ := f.cutBy.Load().(error); !errors.Is(err, errPortShutdown) || took > 3*time.Second {
		t.Fatalf("after a second signal: stopped with %v after %v, want errPortShutdown right away", err, took)
	}
}

// A statement that ignores the stop does not hold the router: drainHardStop
// later every connection is closed.
func TestFlashbackDrain_aStatementThatIgnoresTheStopIsClosed_3585(t *testing.T) {
	p := newFlashbackDrain(newPortDrain(100 * time.Millisecond))
	p.hardStop = 200 * time.Millisecond
	f := addFake3585(p, nil, nil)
	f.cd.Enter()
	took, closedAll := runDrain3585(t, p)
	if !closedAll || took > 3*time.Second {
		t.Fatalf("closed all %v after %v, want every connection closed after the hard stop", closedAll, took)
	}
	if p.unspoken != 1 {
		t.Fatalf("closed_without_a_word = %d, want 1", p.unspoken)
	}
}

// A connection accepted as the listener closed is closed at once, and its
// first command is refused (Enter false).
func TestFlashbackDrain_aConnectionAddedDuringTheDrainIsClosed_3585(t *testing.T) {
	p := newFlashbackDrain(newPortDrain(time.Hour))
	p.mu.Lock()
	p.draining = true
	p.mu.Unlock()
	f := addFake3585(p, nil, nil)
	if !f.closed.Load() {
		t.Fatal("a connection added during the drain was not closed")
	}
	if f.cd.Enter() {
		t.Fatal("a connection added during the drain took a command")
	}
}

// portListener3585 is the listener a test serves the port on. It says
// whether the port closed it, and its Close returns only once the socket is
// gone (closeOnceListener, as the daemon wraps its own listener).
type portListener3585 struct {
	closeOnceListener
	closeCalled atomic.Bool
}

func (l *portListener3585) Close() error {
	l.closeCalled.Store(true)
	return l.closeOnceListener.Close()
}

// stoppedListening reports whether the port itself closed its listener, and
// returns once that close is finished. It does not dial the address to find
// out (#3882): the address is free for any other process from the moment
// the socket is gone, and Accept returns net.ErrClosed, and serveFlashback
// with it, a moment before the first Close has released the socket (#2149),
// so a dial there can connect with nothing wrong in the port.
func (l *portListener3585) stoppedListening() bool {
	byThePort := l.closeCalled.Load()
	_ = l.Close()
	return byThePort
}

// servePort3585 serves the MySQL port with cfg until the returned cancel.
func servePort3585(t *testing.T, cfg flashbackConfig) (addr string, cancel func(), served <-chan struct{}, port *portListener3585) {
	t.Helper()
	srv := newFlashbackConsole(t, "tok")
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := &portListener3585{closeOnceListener: closeOnceListener{Listener: raw}}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = serveFlashback(ctx, srv, ln, cfg); close(done) }()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("serveFlashback did not return")
		}
	})
	return ln.Addr().String(), stop, done, ln
}

// closedSoon reports whether the port closed c within d.
func closedSoon(c *mysqlwire.Conn, d time.Duration) bool {
	res := make(chan error, 1)
	go func() { _, err := c.Exec("SELECT 1"); res <- err }()
	select {
	case err := <-res:
		var me *mysqlwire.Error
		return err != nil && !errors.As(err, &me)
	case <-time.After(d):
		return false
	}
}

// Over the wire, with the router's drain begun: an idle logged-in client is
// closed at once (no unasked packet), the port stops listening, and
// serveFlashback returns.
func TestFlashbackPort_drainClosesIdleConnections_3585(t *testing.T) {
	d := newPortDrain(time.Hour)
	addr, cancel, served, port := servePort3585(t, flashbackConfig{Drain: d})
	c, err := mysqlwire.Dial(addr, "no-such-server", "tok", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	d.begin()
	cancel()
	select {
	case <-served:
	case <-time.After(5 * time.Second):
		t.Fatal("with only an idle connection, the drain did not end the port within 5s (its timeout is an hour)")
	}
	if !closedSoon(c, 3*time.Second) {
		t.Fatal("the idle connection was not closed")
	}
	if !port.stoppedListening() {
		t.Fatal("the port did not close its listener after the drain")
	}
}

// Drain set but not begun (the password withdrawn, the port turned off):
// the context ending closes the connections at once, as before.
func TestFlashbackPort_withoutTheDrainBegunConnectionsCloseAtOnce_3585(t *testing.T) {
	addr, cancel, served, _ := servePort3585(t, flashbackConfig{Drain: newPortDrain(time.Hour)})
	c, err := mysqlwire.Dial(addr, "no-such-server", "tok", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	cancel()
	select {
	case <-served:
	case <-time.After(5 * time.Second):
		t.Fatal("a withdrawal waited on the drain")
	}
	if !closedSoon(c, 3*time.Second) {
		t.Fatal("the connection was not closed")
	}
}

// Only the router drains: routerFlashbackConfig carries its drain, and the
// port inside watch (flashbackConfig without Drain) has none.
func TestOnlyTheRouterDrains_3585(t *testing.T) {
	d := newPortDrain(time.Second)
	if routerFlashbackConfig(routerSettings{drain: d}).Drain != d {
		t.Fatal("the router's port config does not carry its drain")
	}
	if (flashbackConfig{}).withDefaults().Drain != nil {
		t.Fatal("a port config with no drain set got one from its defaults")
	}
}

// The PostgreSQL port's grace is the router's timeout only once the stop
// began; a close before that (a password withdrawn) keeps pgshim's own.
func TestPGDrainGrace_3585(t *testing.T) {
	d := newPortDrain(45 * time.Second)
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	g := pgDrainGrace(ctx, d)
	if _, set := g(); set {
		t.Fatal("before the stop the router's timeout applies: a withdrawn password would keep serving for it")
	}
	d.begin()
	if got, set := g(); !set || got != 45*time.Second {
		t.Fatalf("during the stop: %v, %v; want 45s", got, set)
	}
	// The port was closed from the web interface first, the stop began a
	// moment after: pgshim's own grace, not the router's.
	cancel(errPortWithdrawn)
	if _, set := g(); set {
		t.Fatal("a port withdrawn just before the stop got the router's timeout")
	}
}

// A withdrawal (password replaced, port turned off) during the router's stop
// stops the running statements now; before any stop it does not touch the
// drain. MySQL port and PostgreSQL port alike.
func TestWithdrawalDuringTheStopCutsNow_3585(t *testing.T) {
	closedNow := func(d *portDrain) bool {
		select {
		case <-d.now:
			return true
		default:
			return false
		}
	}
	d := newPortDrain(time.Hour)
	stopped := 0
	p := &routerPort{cfg: flashbackConfig{Drain: d}, stop: func() { stopped++ }}
	p.withdraw()
	if stopped != 1 || closedNow(d) {
		t.Fatalf("before the stop: port stopped %d times, drain cut %v; want 1 and false", stopped, closedNow(d))
	}
	d.begin()
	p.withdraw()
	if !closedNow(d) {
		t.Fatal("MySQL port: a withdrawal during the stop did not stop the running statements")
	}

	pd := newPortDrain(time.Hour)
	pp := &pgRouterPort{srv: newFlashbackConsole(t, "tok"), drain: pd, passwords: []string{"old"}, stop: func() {}}
	pp.withdrawn()
	if closedNow(pd) {
		t.Fatal("PostgreSQL port: a withdrawal before any stop cut the drain")
	}
	pd.begin()
	pp.withdrawn()
	if !closedNow(pd) {
		t.Fatal("PostgreSQL port: a withdrawal during the stop did not stop the running statements")
	}
}

// readiness3585 is a router that is ready, with each input a test can turn.
type readiness3585 struct {
	listening string
	readAt    time.Time
	drain     *portDrain
	copies    *routerCopySnapshots
}

func (f *readiness3585) r(now time.Time) *portReadiness {
	return &portReadiness{drain: f.drain, listening: func() string { return f.listening },
		settingsReadAt: func() time.Time { return f.readAt }, copies: f.copies, now: func() time.Time { return now }}
}

func TestPortReadiness_3585(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	ready := func() *readiness3585 {
		c := &routerCopySnapshots{}
		c.setAll(map[string]time.Time{"a": now}, nil, 1, now.Add(-time.Second))
		return &readiness3585{listening: "127.0.0.1:3309", readAt: now.Add(-2 * time.Second), drain: newPortDrain(time.Second), copies: c}
	}
	if doc := ready().r(now).check(); !doc.Ready || len(doc.Reasons) != 0 {
		t.Fatalf("control: %+v, want ready", doc)
	}
	for _, c := range []struct {
		name string
		turn func(f *readiness3585)
		want string
	}{
		{"stopping", func(f *readiness3585) { f.drain.begin() }, "stopping"},
		{"port off", func(f *readiness3585) { f.listening = "" }, "not listening"},
		{"settings never read", func(f *readiness3585) { f.readAt = time.Time{} }, "have not been read yet"},
		{"settings stale", func(f *readiness3585) { f.readAt = now.Add(-31 * time.Second) }, "were last read 31s ago"},
		{"copies never checked", func(f *readiness3585) { f.copies = &routerCopySnapshots{} }, "have not been checked yet"},
		{"copies check stale", func(f *readiness3585) { f.copies.setAll(nil, nil, 0, now.Add(-2*time.Minute)) }, "last checked 2m0s ago"},
		{"the one copy unreadable", func(f *readiness3585) {
			f.copies.setAll(nil, map[string]string{"srv1": "boom"}, 0, now)
		}, "the one copy with a snapshot cannot be read here; see the router's log"},
		{"every copy unreadable", func(f *readiness3585) {
			f.copies.setAll(nil, map[string]string{"srv1": "boom", "srv2": "bang"}, 0, now)
		}, "none of the 2 copies with a snapshot can be read here"},
	} {
		f := ready()
		c.turn(f)
		doc := f.r(now).check()
		if doc.Ready || len(doc.Reasons) != 1 || !strings.Contains(doc.Reasons[0], c.want) {
			t.Errorf("%s: %+v, want not ready with one reason saying %q", c.name, doc, c.want)
		}
	}
}

// /readyz answers with no password, and in Kubernetes from the pod network:
// it must never carry an error's text or a server's name or id. Those go to
// the router's log. Driven through followCopyStates, which is what fills
// what /readyz reads in the routers.
func TestReadyzDoesNotLeakServerNamesOrErrors_3585(t *testing.T) {
	const secret = "open /var/lib/dbtrail/snapshots/orders-prod-secret/current: permission denied"
	last := &routerCopySnapshots{}
	ctx, cancel := context.WithCancel(context.Background())
	read := func(context.Context) (map[string]time.Time, map[string]error) {
		return nil, map[string]error{"orders-prod-id": errors.New(secret), "pg-billing-id": errors.New("pg " + secret)}
	}
	keep := func(id string) bool { return id != "pg-billing-id" }
	done := make(chan struct{})
	go func() { followCopyStates(ctx, read, keep, time.Hour, last, nil); close(done) }()
	for deadline := time.Now().Add(5 * time.Second); ; {
		if _, _, _, at := last.getAll(); !at.IsZero() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("followCopyStates never read")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	_, bad, _, _ := last.getAll()
	if _, ok := bad["pg-billing-id"]; ok || len(bad) != 1 {
		t.Fatalf("kept %v: the other family's server must not count", bad)
	}
	r := &portReadiness{drain: newPortDrain(time.Second), listening: func() string { return "x" },
		settingsReadAt: time.Now, copies: last}
	rec := httptest.NewRecorder()
	r.handler().ServeHTTP(rec, httptest.NewRequest("GET", readyzPath, nil))
	body, _ := io.ReadAll(rec.Body)
	if rec.Code != 503 {
		t.Fatalf("status %d, want 503", rec.Code)
	}
	for _, leak := range []string{"permission denied", "/var/lib", "orders-prod", "pg-billing", "secret"} {
		if strings.Contains(string(body), leak) {
			t.Errorf("/readyz carries %q: %s", leak, body)
		}
	}
	var doc portReadyDoc
	if err := json.Unmarshal(body, &doc); err != nil || doc.Ready {
		t.Fatalf("body %s: %v", body, err)
	}
	t.Logf("/readyz -> %d %s", rec.Code, strings.TrimSpace(string(body)))
	// And 200 when ready.
	last.setAll(nil, nil, 0, time.Now())
	rec = httptest.NewRecorder()
	r.handler().ServeHTTP(rec, httptest.NewRequest("GET", readyzPath, nil))
	if rec.Code != 200 {
		t.Fatalf("ready: status %d, body %s", rec.Code, rec.Body)
	}
	t.Logf("/readyz -> %d %s", rec.Code, strings.TrimSpace(rec.Body.String()))
}

// One copy unreadable among readable ones leaves the router ready (#3585):
// with several routers on one disk it is unreadable for all of them, and
// failing them all would close the port for every server over one. It is in
// /status instead, by id, without its error.
func TestReadyzOneUnreadableCopyAmongReadableOnes_3585(t *testing.T) {
	now := time.Now()
	last := &routerCopySnapshots{}
	last.setAll(map[string]time.Time{"good": now}, map[string]string{"bad-id": "open /secret: permission denied"}, 1, now)
	r := &portReadiness{drain: newPortDrain(time.Second), listening: func() string { return "x" }, settingsReadAt: time.Now, copies: last}
	if doc := r.check(); !doc.Ready {
		t.Fatalf("one unreadable copy among readable ones: %+v, want ready", doc)
	}
	doc := routerStatus(routerSettings{}, console.RouterNumbers{}, last)
	if len(doc.CopiesUnreadable) != 1 || doc.CopiesUnreadable[0] != "bad-id" {
		t.Fatalf("/status copies_unreadable = %v, want [bad-id]", doc.CopiesUnreadable)
	}
	stats := newPGRouteStats(now, false)
	stats.copies = last
	if got := stats.doc("x").CopiesUnreadable; len(got) != 1 || got[0] != "bad-id" {
		t.Fatalf("pg-router /status copies_unreadable = %v, want [bad-id]", got)
	}
	b, _ := json.Marshal(doc)
	if strings.Contains(string(b), "permission denied") {
		t.Fatalf("/status carries the error's text: %s", b)
	}
	// The family filter counts readable copies too: a readable copy of the
	// other family does not make this port ready.
	other := &routerCopySnapshots{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		followCopyStates(ctx, func(context.Context) (map[string]time.Time, map[string]error) {
			return map[string]time.Time{"pg-one": now}, map[string]error{"my-one": errors.New("x")}
		}, func(id string) bool { return id != "pg-one" }, time.Hour, other, nil)
		close(done)
	}()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, _, _, at := other.getAll(); !at.IsZero() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("followCopyStates never read")
		}
	}
	cancel()
	<-done
	r.copies = other
	if doc := r.check(); doc.Ready {
		t.Fatal("this port's only copy is unreadable, the readable one is the other family's: want not ready")
	}
}

// statements_stopped_1053 counts a stopped statement only when its 1053 was
// written to the client (Leave after the cut): one whose connection ended
// without the answer is not counted as told.
func TestFlashbackDrain_countsOnlyTold1053_3585(t *testing.T) {
	p := newFlashbackDrain(newPortDrain(0))
	var told, untold *fakeConn3585
	told = addFake3585(p, nil, func(*fakeConn3585) { go func() { told.cd.Leave(); told.end(p) }() })
	untold = addFake3585(p, nil, func(*fakeConn3585) { go untold.end(p) })
	told.cd.Enter()
	untold.cd.Enter()
	runDrain3585(t, p)
	if p.stopped != 1 {
		t.Fatalf("statements_stopped_1053 = %d, want 1: only the client that was answered", p.stopped)
	}
}
