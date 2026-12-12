package pgshim

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// What a connection hears when the port shuts down (#3320).
//
// PostgreSQL ends each connection of a server that stops with FATAL 57P01,
// "terminating connection due to administrator command", and a client, a
// driver or a pool reads that code as the server going away on purpose. The
// port closed every socket at once instead, so a router restart (an upgrade,
// docker compose up -d) read on the client's side as a broken network: EOF
// in the middle of whatever it was doing.
//
// A connection that has been told its login succeeded now ends the same way
// PostgreSQL's does: one waiting for its next message is told 57P01 and
// closed; one running a statement has drainGrace to finish it, and is then
// told. A statement still running after that is stopped (on the copy, or by
// a cancel request to the source), answered with 57P01, and the connection is
// told and closed. One that does not give the connection back drainHardStop
// later is closed without a word, and that is logged as a warning. A
// connection that has not been told its login succeeded is closed at once,
// as before: it was never let in. With the default grace the whole shutdown
// stays inside Docker's 10 s stop: drainGrace + drainHardStop + drainWrite
// (TestDrain_fitsDockerStop). A port given its own grace (Config.DrainGrace,
// the PostgreSQL router's --drain-timeout, #3585) takes that instead, and
// whatever stops it must wait for it.

// The production values; tests lower drainGrace, never these.
const (
	defaultDrainGrace = 5 * time.Second
	drainHardStop     = 2 * time.Second
	// drainWrite bounds the 57P01 itself: a client that reads nothing does
	// not hold the shutdown for the port's 60 s write timeout.
	drainWrite = time.Second
)

// drainGrace is how long a statement already running when the port shuts
// down has to finish. A variable so a test can shorten it.
var drainGrace = defaultDrainGrace

// drainWaitHook, when set by a test, runs as a shutdown starts to wait for a
// session the command loop holds. nil in production. It is one variable for
// the whole package: a test that sets it must not run beside another (no
// t.Parallel), or the two would take each other's hook.
var drainWaitHook func()

// errAdminShutdown is the cause of a statement the port's shutdown stopped.
var errAdminShutdown = errors.New("terminating connection due to administrator command")

// adminShutdown says whether ctx was ended by the port's shutdown.
func adminShutdown(ctx context.Context) bool {
	return ctx != nil && errors.Is(context.Cause(ctx), errAdminShutdown)
}

// drainStats counts what a shutdown did, for the one line it logs.
type drainStats struct {
	told        atomic.Int64 // connections the 57P01 reached
	waited      atomic.Int64 // of them, running a statement that ended in the grace
	stopped     atomic.Int64 // of them, running a statement that was stopped
	unspoken    atomic.Int64 // closed without a word: the statement did not give the connection back
	writeFailed atomic.Int64 // the 57P01 could not be written (the client had left, or read nothing)
	beforeLogin atomic.Int64 // closed before their login was confirmed, as before
	grace       atomic.Int64 // the grace the shutdown gave, as a time.Duration
	graceSet    atomic.Bool  // grace was stored: a connection's shutdown began
}

func (d *drainStats) log(logger *slog.Logger) {
	if d == nil {
		return
	}
	told, unspoken, failed, before := d.told.Load(), d.unspoken.Load(), d.writeFailed.Load(), d.beforeLogin.Load()
	if told+unspoken+failed+before == 0 {
		return
	}
	grace := drainGrace
	if d.graceSet.Load() {
		grace = time.Duration(d.grace.Load())
	}
	args := []any{"connections", told + unspoken + failed + before, "told", told,
		"statements_finished", d.waited.Load(), "statements_stopped", d.stopped.Load(),
		"closed_without_a_word", unspoken, "not_told_write_failed", failed, "closed_before_login", before,
		"grace", grace}
	if unspoken+failed > 0 {
		logger.Warn("pgshim: the port shut down; some connections could not be told so (57P01)", args...)
		return
	}
	logger.Info("pgshim: the port shut down; its connections were told so (57P01)", args...)
}

// drain holds a session between messages and the port's shutdown: the
// command loop takes gate while it handles a message, the shutdown takes it to
// speak, so the two never write to the client at once.
type drain struct {
	gate    chan struct{} // full while one side holds it
	done    chan struct{} // closed once the shutdown took the session
	ended   chan struct{} // closed once the shutdown has run to its end
	holding bool          // the command loop holds gate (its goroutine only)
	// replied is set once the command loop has queued the ReadyForQuery that
	// ends its answer, and cleared when it takes the session for the next
	// message. The loop still holds gate for a moment after that (it flushes
	// the answer, ends the statement's context, gives gate back), so a
	// shutdown that begins then waits for gate although the client already
	// has, or is being sent, everything it asked for: that wait is for no
	// statement, and is not counted as one that finished in the grace. A
	// message that sends no ReadyForQuery (a Parse, Bind or Execute before
	// the client's Sync) never sets it, so a shutdown that waits for one
	// still counts a statement that finished.
	replied atomic.Bool
	// entered counts the messages the command loop took the session for. A
	// shutdown that read replied set skips its count only if no message was
	// taken in between: the loop can give the session back and take it for
	// the client's next statement before the shutdown starts to wait.
	entered atomic.Uint64
	stop    func()                  // closes the connection
	cut     context.CancelCauseFunc // stops the session's statements
	// graceFor and now are the port's Config.DrainGrace and DrainNow.
	graceFor func() (time.Duration, bool)
	now      <-chan struct{}
	stats   *drainStats
	logger  *slog.Logger
	who     []any // remote and user, for a warning about this connection
}

func newDrain(stop func(), cut context.CancelCauseFunc, stats *drainStats, logger *slog.Logger, who ...any) *drain {
	if stats == nil {
		stats = &drainStats{}
	}
	return &drain{gate: make(chan struct{}, 1), done: make(chan struct{}), ended: make(chan struct{}),
		stop: stop, cut: cut, stats: stats, logger: logger, who: who}
}

// grace is how long a running statement has to finish: the port's own when
// it set one, else drainGrace.
func (d *drain) grace() time.Duration {
	if d.graceFor != nil {
		if g, ok := d.graceFor(); ok {
			return g
		}
	}
	return drainGrace
}

// enter is the command loop taking the session for what it is about to write
// or handle; false when the port is shutting down and it is not to be done.
func (d *drain) enter() bool {
	if d == nil {
		return true
	}
	// Cleared before gate is taken: a shutdown that finds gate held by
	// this message must not read the previous answer's mark. Counted after
	// the clear, so a shutdown that reads this count then reads the clear.
	d.replied.Store(false)
	d.entered.Add(1)
	select {
	case <-d.done:
		return false
	default:
	}
	select {
	case d.gate <- struct{}{}:
	case <-d.done:
		return false
	}
	select {
	case <-d.done:
		<-d.gate
		return false
	default:
	}
	d.holding = true
	return true
}

// answered records that the command loop has queued the ReadyForQuery that
// ends its answer to the client (see replied).
func (d *drain) answered() {
	if d == nil {
		return
	}
	d.replied.Store(true)
}

// leave gives the session back, before the command loop waits for the next
// message, and when it returns.
func (d *drain) leave() {
	if d == nil || !d.holding {
		return
	}
	d.holding = false
	<-d.gate
}

// shutdown runs once, when the port's context ends: it waits for the
// statement running, if any, up to drainGrace, stops it past that, then tells
// the client and closes the connection.
func (d *drain) shutdown(be *pgproto3.Backend) {
	defer close(d.ended)
	grace := d.grace()
	d.stats.grace.Store(int64(grace))
	d.stats.graceSet.Store(true)
	select {
	case d.gate <- struct{}{}:
	default:
		// Read as the shutdown begins: a statement that is still being
		// answered now is one the grace waits for, whatever the loop has
		// done by the time it gives the session back.
		seq := d.entered.Load()
		answeredBefore := d.replied.Load()
		// counted says whether the wait is for a statement: one was still
		// being answered as the shutdown began, or the loop took the
		// session for another message since.
		counted := func() bool { return !answeredBefore || d.entered.Load() != seq }
		if hook := drainWaitHook; hook != nil {
			hook()
		}
		t := time.NewTimer(grace)
		cutNow := false
		select {
		case d.gate <- struct{}{}:
		case <-t.C:
			cutNow = true
		case <-d.now:
			cutNow = true
		}
		t.Stop()
		if !cutNow && counted() {
			d.stats.waited.Add(1)
		}
		if cutNow {
			d.cut(errAdminShutdown)
			hard := time.NewTimer(drainHardStop)
			select {
			case d.gate <- struct{}{}:
				hard.Stop()
				if counted() {
					d.stats.stopped.Add(1)
				}
			case <-hard.C:
				d.stats.unspoken.Add(1)
				d.logger.Warn("pgshim: a statement did not stop when the port shut down; its connection is closed without being told why",
					append([]any{"waited", grace + drainHardStop}, d.who...)...)
				close(d.done)
				d.stop()
				return
			}
		}
	}
	close(d.done)
	// The 57P01 has drainWrite to leave: past it the connection is closed.
	cutWrite := time.AfterFunc(drainWrite, d.stop)
	be.Send(&pgproto3.ErrorResponse{Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: "57P01", Message: errAdminShutdown.Error()})
	err := be.Flush()
	cutWrite.Stop()
	if err != nil {
		d.stats.writeFailed.Add(1)
	} else {
		d.stats.told.Add(1)
	}
	d.stop()
	// gate stays held: the command loop's next enter sees done and returns.
}
