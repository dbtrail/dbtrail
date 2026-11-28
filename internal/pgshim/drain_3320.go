package pgshim

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"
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
// A connection that has logged in now ends the same way PostgreSQL's does:
// one waiting for its next message is told 57P01 and closed; one running a
// statement has drainGrace to finish it, and is then told. A statement still
// running after that is stopped, answered with 57P01, and the connection is
// told and closed. A connection that has not logged in yet is closed as
// before: there is no session to tell.

// drainGrace is how long a statement already running when the port shuts down
// has to finish. Under docker stop's 10 s, so the port says what it has to
// before Docker kills it. A variable so a test can shorten it.
var drainGrace = 5 * time.Second

// drainHardStop is how long a stopped statement has to give its connection
// back before the socket is closed without a word.
var drainHardStop = 2 * time.Second

// errAdminShutdown is the cause of a statement the port's shutdown stopped.
var errAdminShutdown = errors.New("terminating connection due to administrator command")

// drainStats counts what a shutdown did, for the one line it logs.
type drainStats struct {
	told     atomic.Int64 // connections told 57P01
	waited   atomic.Int64 // of them, running a statement that ended in the grace
	stopped  atomic.Int64 // of them, running a statement that was stopped
	unspoken atomic.Int64 // closed without a word: the statement did not give the connection back
}

func (d *drainStats) log(logger *slog.Logger) {
	if d == nil {
		return
	}
	told, unspoken := d.told.Load(), d.unspoken.Load()
	if told == 0 && unspoken == 0 {
		return
	}
	logger.Info("pgshim: the port shut down; its connections were told so (57P01)",
		"connections", told+unspoken, "told", told,
		"statements_finished", d.waited.Load(), "statements_stopped", d.stopped.Load(),
		"closed_without_a_word", unspoken, "grace", drainGrace)
}

// drain holds a session between messages and the port's shutdown: the
// command loop takes gate while it handles a message, the shutdown takes it to
// speak, so the two never write to the client at once.
type drain struct {
	gate    chan struct{}           // full while one side holds it
	done    chan struct{}           // closed once the shutdown has spoken
	ended   chan struct{}           // closed once the shutdown has run to its end
	holding bool                    // the command loop holds gate (its goroutine only)
	stop    func()                  // closes the connection
	cut     context.CancelCauseFunc // stops the session's statements
	stats   *drainStats
}

func newDrain(stop func(), cut context.CancelCauseFunc, stats *drainStats) *drain {
	return &drain{gate: make(chan struct{}, 1), done: make(chan struct{}), ended: make(chan struct{}), stop: stop, cut: cut, stats: stats}
}

// enter is the command loop taking the session for a message it received;
// false when the port is shutting down and the message is not to be handled.
func (d *drain) enter() bool {
	if d == nil {
		return true
	}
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
func (d *drain) shutdown(s *session) {
	defer close(d.ended)
	select {
	case d.gate <- struct{}{}:
	default:
		t := time.NewTimer(drainGrace)
		select {
		case d.gate <- struct{}{}:
			t.Stop()
			d.stats.waited.Add(1)
		case <-t.C:
			d.cut(errAdminShutdown)
			hard := time.NewTimer(drainHardStop)
			select {
			case d.gate <- struct{}{}:
				hard.Stop()
				d.stats.stopped.Add(1)
			case <-hard.C:
				d.stats.unspoken.Add(1)
				close(d.done)
				d.stop()
				return
			}
		}
	}
	close(d.done)
	sendFatal(s.be, "57P01", errAdminShutdown.Error())
	d.stats.told.Add(1)
	d.stop()
	// gate stays held: the command loop's next enter sees done and returns.
}
