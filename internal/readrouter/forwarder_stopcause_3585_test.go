package readrouter

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// #3585: the router's stop cancels a forwarded statement with a cause that
// wraps ErrStopOnSource. It is stopped on the source as a deadline is: a
// KILL QUERY of this connection's thread, after the same checks.

// stopCause is the cause the router's stop uses, wrapped as it wraps it.
var stopCause = fmt.Errorf("the port is shutting down: %w", ErrStopOnSource)

func cancelledBy(t *testing.T, cause error, after time.Duration) context.Context {
	ctx, cancel := context.WithCancelCause(context.Background())
	tm := time.AfterFunc(after, func() { cancel(cause) })
	t.Cleanup(func() { tm.Stop(); cancel(nil) })
	return ctx
}

func TestForwarder_stopCauseKillsQueryOnTheSource_3585(t *testing.T) {
	src := newSlowSource(t)
	fw := newDeadlineForwarder(t, src, 30*time.Second)
	if _, err := fw.Forward(context.Background(), "SELECT 1", &BufferSink{}); err != nil {
		t.Fatal(err)
	}
	id := fw.ThreadID()
	_, err := fw.Forward(cancelledBy(t, stopCause, 300*time.Millisecond), "SELECT SLEEP(25)", &BufferSink{})
	if err == nil {
		t.Fatal("the stopped statement answered as if it had finished")
	}
	if got := src.kills(); !slices.Equal(got, []string{"KILL QUERY " + threadText(id)}) {
		t.Fatalf("the source was sent %q, want only a KILL QUERY of this connection (%d)", got, id)
	}
}

// The thread id is reused by another connection of the same account (the
// source restarted, or a balancer sent the side connection elsewhere): the
// process list shows another statement under that id, and nothing is
// killed.
func TestForwarder_stopCauseDoesNotKillAReusedThread_3585(t *testing.T) {
	for name, show := range map[string]func(uint32, running) [][]any{
		"another statement of the same account": func(uint32, running) [][]any { return [][]any{{"u", "Query", "SELECT * FROM orders"}} },
		"no such thread":                        func(uint32, running) [][]any { return nil },
		"another account":                       func(_ uint32, r running) [][]any { return [][]any{{"other", r.command, r.info}} },
	} {
		t.Run(name, func(t *testing.T) {
			src := newSlowSource(t)
			src.processlist = show
			fw := newDeadlineForwarder(t, src, 30*time.Second)
			_, err := fw.Forward(cancelledBy(t, stopCause, 300*time.Millisecond), "SELECT SLEEP(25)", &BufferSink{})
			if err == nil {
				t.Fatal("the stopped statement answered as if it had finished")
			}
			if got := src.kills(); len(got) != 0 {
				t.Fatalf("the source was sent %q, want no KILL", got)
			}
		})
	}
}

// A cancellation with any other cause still kills nothing.
func TestForwarder_otherCauseDoesNotKill_3585(t *testing.T) {
	src := newSlowSource(t)
	fw := newDeadlineForwarder(t, src, 30*time.Second)
	_, err := fw.Forward(cancelledBy(t, errors.New("the client left"), 300*time.Millisecond), "SELECT SLEEP(25)", &BufferSink{})
	if !IsLost(err) {
		t.Fatalf("answered %v, want the lost connection", err)
	}
	if got := src.kills(); len(got) != 0 {
		t.Fatalf("the source was sent %q, want nothing", got)
	}
}
