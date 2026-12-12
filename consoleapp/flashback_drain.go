package consoleapp

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/shim"
)

// The MySQL port's side of a router's stop (port_drain.go, #3585). Only the
// router turns it on (flashbackConfig.Drain); the port inside watch closes
// every connection with its context, as before.
//
// Locks: flashbackDrain.mu guards its set of connections and its counts;
// connDrain.mu guards one connection's state. A connection's lock is never
// taken while the port's is held for longer than reading the set, and the
// port's is never taken under a connection's, so the two cannot wait on each
// other. Closing a socket or stopping a statement happens outside both.

// errPortShutdown is the cause a statement stopped by the drain ends with.
var errPortShutdown = errors.New("the port is shutting down")

// flashbackDrain is one serveFlashback's connections, for its drain.
type flashbackDrain struct {
	stop *portDrain
	// hardStop is drainHardStop; a test shortens it.
	hardStop time.Duration

	mu    sync.Mutex
	conns map[*connDrain]struct{}
	// left is signalled each time a connection ends.
	left     chan struct{}
	draining bool
	// What the drain did, for the line it logs.
	idleClosed, finished, stopped, unspoken int
}

func newFlashbackDrain(stop *portDrain) *flashbackDrain {
	return &flashbackDrain{stop: stop, hardStop: drainHardStop, conns: map[*connDrain]struct{}{}, left: make(chan struct{}, 1)}
}

// connDrain is one connection's state for the drain: whether a command is
// being answered, and whether the drain began. It is the connection's
// shim.Drainer.
type connDrain struct {
	closeConn func()
	cutStmt   context.CancelCauseFunc
	// sourceKill ends, on the source, the statement a connection forwarded
	// there (setSourceKill); nil for one that forwards nothing.
	sourceKill func(context.Context) error

	mu       sync.Mutex
	busy     bool // a command is being answered
	draining bool // the drain began: no next command
	cut      bool // the drain stopped the command being answered
	// busyAtStart: a command was being answered when the drain began.
	busyAtStart bool
}

// add registers a connection. One that arrives after the drain began (it was
// accepted as the listener closed) is closed at once: nothing is running on
// it yet.
func (p *flashbackDrain) add(closeConn func(), cutStmt context.CancelCauseFunc) *connDrain {
	cd := &connDrain{closeConn: closeConn, cutStmt: cutStmt}
	p.mu.Lock()
	p.conns[cd] = struct{}{}
	late := p.draining
	p.mu.Unlock()
	if late {
		cd.mu.Lock()
		cd.draining = true
		cd.mu.Unlock()
		closeConn()
	}
	return cd
}

// remove is the connection ending, however it ends.
func (p *flashbackDrain) remove(cd *connDrain) {
	cd.mu.Lock()
	busyAtStart, cut := cd.busyAtStart, cd.cut
	cd.mu.Unlock()
	p.mu.Lock()
	delete(p.conns, cd)
	if p.draining && busyAtStart && !cut {
		p.finished++
	}
	p.mu.Unlock()
	select {
	case p.left <- struct{}{}:
	default:
	}
}

func (p *flashbackDrain) snapshot() []*connDrain {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*connDrain, 0, len(p.conns))
	for cd := range p.conns {
		out = append(out, cd)
	}
	return out
}

func (p *flashbackDrain) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}

// waitEmpty waits for every connection to end, or for a or b to be closed
// (nil never is). True: every one ended.
func (p *flashbackDrain) waitEmpty(a, b <-chan struct{}) bool {
	for p.count() > 0 {
		select {
		case <-p.left:
		case <-a:
			return p.count() == 0
		case <-b:
			return p.count() == 0
		}
	}
	return true
}

// run is the drain, once the port's listener is closed: idle connections
// are closed, running statements have the drain's timeout (or until a second
// signal) to finish, and are then stopped and answered with 1053; a
// statement that does not give its connection back drainHardStop later has
// its connection closed. closeAll closes every connection left.
func (p *flashbackDrain) run(logger *slog.Logger, closeAll func()) {
	p.mu.Lock()
	p.draining = true
	p.mu.Unlock()
	for _, cd := range p.snapshot() {
		if cd.begin() {
			p.mu.Lock()
			p.idleClosed++
			p.mu.Unlock()
		}
	}
	timeout := make(chan struct{})
	t := time.AfterFunc(p.stop.timeout, func() { close(timeout) })
	defer t.Stop()
	var kills sync.WaitGroup
	defer kills.Wait()
	if !p.waitEmpty(timeout, p.stop.now) {
		for _, cd := range p.snapshot() {
			stopped, kill := cd.stopStatement()
			if !stopped {
				continue
			}
			p.mu.Lock()
			p.stopped++
			p.mu.Unlock()
			if kill == nil {
				continue
			}
			// Beside the client's answer, not before it: a source that is
			// slow to take the KILL does not hold the 1053.
			kills.Add(1)
			go func() {
				defer kills.Done()
				ctx, cancel := context.WithTimeout(context.Background(), sourceKillTimeout)
				defer cancel()
				if err := kill(ctx); err != nil {
					logger.Warn("router: a statement stopped by the shutdown could not be ended on its source; it runs there until it finishes or the source notices the closed connection", "error", err)
				}
			}()
		}
		hard := make(chan struct{})
		h := time.AfterFunc(p.hardStop, func() { close(hard) })
		defer h.Stop()
		if !p.waitEmpty(hard, nil) {
			p.mu.Lock()
			p.unspoken = len(p.conns)
			p.mu.Unlock()
			logger.Warn("router: a statement did not stop when the port shut down; its connection is closed without being told why", "connections", p.count(), "waited", p.stop.timeout+p.hardStop)
		}
	}
	closeAll()
	p.mu.Lock()
	idle, finished, stopped, unspoken := p.idleClosed, p.finished, p.stopped, p.unspoken
	p.mu.Unlock()
	if idle+finished+stopped+unspoken > 0 {
		logger.Info("router: the MySQL port shut down", "idle_closed", idle, "statements_finished", finished,
			"statements_stopped_1053", stopped, "closed_without_a_word", unspoken, "drain_timeout", p.stop.timeout)
	}
}

// begin marks the connection draining, and closes it when no command is
// being answered. True: it was idle and is closed.
func (cd *connDrain) begin() bool {
	cd.mu.Lock()
	cd.draining = true
	idle := !cd.busy
	cd.busyAtStart = cd.busy
	cd.mu.Unlock()
	if idle {
		cd.closeConn()
	}
	return idle
}

// setSourceKill sets what ends this connection's statement on the source.
// nil-safe: a port that does not drain has no connDrain.
func (cd *connDrain) setSourceKill(kill func(context.Context) error) {
	if cd == nil {
		return
	}
	cd.mu.Lock()
	cd.sourceKill = kill
	cd.mu.Unlock()
}

// stopStatement stops the command being answered, if any. stopped: one was;
// kill, when set, ends it on the source as well, and is the caller's to run.
func (cd *connDrain) stopStatement() (stopped bool, kill func(context.Context) error) {
	cd.mu.Lock()
	stopped = cd.busy && !cd.cut
	if stopped {
		cd.cut = true
		kill = cd.sourceKill
	}
	cd.mu.Unlock()
	if stopped {
		cd.cutStmt(errPortShutdown)
	}
	return stopped, kill
}

// sourceKillTimeout bounds the KILLs the drain sends the sources.
const sourceKillTimeout = 5 * time.Second

// Enter, Leave and Cut are shim.Drainer.
func (cd *connDrain) Enter() bool {
	cd.mu.Lock()
	defer cd.mu.Unlock()
	if cd.draining {
		return false
	}
	cd.busy = true
	return true
}

func (cd *connDrain) Leave() bool {
	cd.mu.Lock()
	defer cd.mu.Unlock()
	cd.busy = false
	return !cd.draining
}

func (cd *connDrain) Cut() bool {
	cd.mu.Lock()
	defer cd.mu.Unlock()
	return cd.cut
}

var _ shim.Drainer = (*connDrain)(nil)
