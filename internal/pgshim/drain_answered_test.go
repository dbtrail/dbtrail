package pgshim

import (
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// pipeBackend is a backend whose client side is read and thrown away.
func pipeBackend(t *testing.T) (*pgproto3.Backend, net.Conn) {
	t.Helper()
	srv, cli := net.Pipe()
	t.Cleanup(func() { _ = cli.Close(); _ = srv.Close() })
	go func() { _, _ = io.Copy(io.Discard, cli) }()
	return pgproto3.NewBackend(srv, srv), srv
}

// The command loop queues and flushes a statement's ReadyForQuery, and only
// then gives the session back. A shutdown that begins in between waits for
// the session, but the client already has its answer: that wait was for no
// statement, and the shutdown's line must not count one as finished in the
// grace (TestDrain_anIdleConnectionIsToldTheServerStopped read
// statements_finished=1 on CI when its shutdown landed there). A statement
// still being answered when the shutdown begins is still counted, also when
// its answer is queued while the shutdown waits.
func TestDrain_aShutdownAfterTheAnswerCountsNoStatement(t *testing.T) {
	for _, tc := range []struct {
		name string
		// answeredBefore: the answer is queued before the shutdown begins;
		// answeredDuring: while the shutdown waits for the session.
		answeredBefore, answeredDuring bool
		want                           int64
	}{
		{"the answer was queued", true, false, 0},
		{"the statement was still running", false, false, 1},
		{"the answer was queued while the shutdown waited", false, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func(h func()) { drainWaitHook = h }(drainWaitHook)
			waiting := make(chan struct{})
			drainWaitHook = func() { close(waiting) }

			be, srv := pipeBackend(t)
			stats := &drainStats{}
			d := newDrain(func() { _ = srv.Close() }, func(error) {}, stats, slog.New(slog.DiscardHandler))
			if !d.enter() {
				t.Fatal("the command loop could not take the session")
			}
			if tc.answeredBefore {
				d.answered()
			}
			go d.shutdown(be)
			select {
			case <-waiting:
			case <-time.After(10 * time.Second):
				t.Fatal("the shutdown never started waiting for the session the loop holds")
			}
			if tc.answeredDuring {
				d.answered()
			}
			d.leave()
			select {
			case <-d.ended:
			case <-time.After(10 * time.Second):
				t.Fatal("the shutdown did not end after the loop gave the session back")
			}
			if got := stats.waited.Load(); got != tc.want {
				t.Errorf("statements_finished = %d, want %d", got, tc.want)
			}
			if got := stats.told.Load(); got != 1 {
				t.Errorf("told = %d, want 1: the connection is told 57P01 either way", got)
			}
		})
	}
}

// The shutdown read the answer's mark, and before it waited the loop gave
// the session back and took it for the client's next statement: that one is
// still counted.
func TestDrain_aStatementTakenBeforeTheShutdownWaitsIsCounted(t *testing.T) {
	defer func(h func()) { drainWaitHook = h }(drainWaitHook)
	reached, resume := make(chan struct{}), make(chan struct{})
	drainWaitHook = func() {
		close(reached)
		<-resume
	}
	be, srv := pipeBackend(t)
	stats := &drainStats{}
	d := newDrain(func() { _ = srv.Close() }, func(error) {}, stats, slog.New(slog.DiscardHandler))
	d.enter()
	d.answered()
	go d.shutdown(be)
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("the shutdown never started waiting for the session the loop holds")
	}
	d.leave()
	if !d.enter() {
		t.Fatal("the loop could not take the session for the next statement")
	}
	close(resume)
	d.leave()
	select {
	case <-d.ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the shutdown did not end after the loop gave the session back")
	}
	if got := stats.waited.Load(); got != 1 {
		t.Errorf("statements_finished = %d, want 1: the shutdown waited for the next statement", got)
	}
}

// The next message clears what the last answer set: a statement running
// after an earlier answer is counted when a shutdown waits for it.
func TestDrain_theNextMessageIsNotTakenForAnswered(t *testing.T) {
	d := newDrain(func() {}, func(error) {}, nil, slog.New(slog.DiscardHandler))
	d.enter()
	d.answered()
	d.leave()
	if !d.enter() {
		t.Fatal("the command loop could not take the session again")
	}
	if d.replied.Load() {
		t.Fatal("taking the session for the next message left it marked answered")
	}
	d.leave()
}

// The two places that send the client its ReadyForQuery, the end of every
// answer and of the login, mark the session answered.
func TestDrain_eachReadyForQueryMarksTheSessionAnswered(t *testing.T) {
	for name, send := range map[string]func(*session) error{
		"readyFlush": func(s *session) error { return s.readyFlush() },
		"welcome": func(s *session) error {
			s.welcome()
			return s.be.Flush()
		},
	} {
		t.Run(name, func(t *testing.T) {
			be, _ := pipeBackend(t)
			s := &session{be: be, logger: slog.New(slog.DiscardHandler),
				drain: newDrain(func() {}, func(error) {}, nil, slog.New(slog.DiscardHandler))}
			s.drain.enter()
			if err := send(s); err != nil {
				t.Fatal(err)
			}
			if !s.drain.replied.Load() {
				t.Fatalf("%s sent ReadyForQuery without marking the session answered", name)
			}
		})
	}
}
