package parser

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
)

// #3549: WaitingSince says since when Run has been waiting for the next
// packet from the source. A capture supervisor reads a long wait as a stream
// cut off from its source, so it must count only the wait for the source,
// start over at every packet, and never count the time Run is held on its
// way out by a slow consumer.

// eventually polls cond for up to two seconds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestWaitingSince_3549(t *testing.T) {
	t.Run("zero before Run asks for anything", func(t *testing.T) {
		if got := NewStreamParser(nil, Filters{}, nil).WaitingSince(); !got.IsZero() {
			t.Fatalf("WaitingSince = %v before Run, want zero", got)
		}
	})

	t.Run("set while waiting, starts over at every packet, zero after Run", func(t *testing.T) {
		sp := NewStreamParser(nil, Filters{}, nil)
		streamer := replication.NewBinlogStreamer()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		before := time.Now()
		go func() { done <- sp.Run(ctx, streamer, make(chan Event, 8)) }()

		eventually(t, "Run waits for the first packet", func() bool { return !sp.WaitingSince().IsZero() })
		first := sp.WaitingSince()
		// Monotonic, so a wall clock step does not change how long the wait
		// reads (time.Time prints its monotonic reading as "m=").
		if !strings.Contains(first.String(), "m=") {
			t.Errorf("WaitingSince = %v carries no monotonic reading", first)
		}
		if first.Before(before) {
			t.Fatalf("WaitingSince = %v, before Run started (%v)", first, before)
		}
		// A long wait stays at its start: the supervisor measures from it.
		time.Sleep(20 * time.Millisecond)
		if got := sp.WaitingSince(); !got.Equal(first) {
			t.Fatalf("WaitingSince moved while nothing arrived: %v then %v", first, got)
		}
		// A packet, even one the parser drops, ends the wait; the next wait
		// starts after it.
		if err := streamer.AddEventToStreamer(makeOtherAt(100)); err != nil {
			t.Fatal(err)
		}
		eventually(t, "a new wait after the packet", func() bool { return sp.WaitingSince().After(first) })

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run: %v", err)
		}
		if got := sp.WaitingSince(); !got.IsZero() {
			t.Fatalf("WaitingSince = %v after Run returned, want zero", got)
		}
	})

	t.Run("zero while held by a consumer that does not read", func(t *testing.T) {
		// Two heartbeats at the same place, each after a full period of
		// silence, make Run emit EventCaughtUp; out is unbuffered and nobody
		// reads it, so Run sits in the send, as behind a slow index.
		sp := NewStreamParser(nil, Filters{}, nil)
		sp.SetHeartbeatPeriod(testHeartbeatPeriod)
		streamer := replication.NewBinlogStreamer()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		out := make(chan Event)
		done := make(chan error, 1)
		go func() { done <- sp.Run(ctx, streamer, out) }()
		go func() {
			for range 2 {
				time.Sleep(testHeartbeatPeriod)
				if err := streamer.AddEventToStreamer(makeHeartbeat("binlog.000001", 500, false)); err != nil {
					t.Errorf("AddEventToStreamer: %v", err)
					return
				}
			}
		}()
		// Run is held once it handled the second heartbeat; give it a moment
		// past the second period to get there.
		time.Sleep(3*testHeartbeatPeriod + 100*time.Millisecond)
		for range 20 {
			if got := sp.WaitingSince(); !got.IsZero() {
				t.Fatalf("WaitingSince = %v while Run is held sending an event, want zero: a slow index is not a lost source", got)
			}
			time.Sleep(5 * time.Millisecond)
		}
		select {
		case ev := <-out:
			if ev.EventType != EventCaughtUp {
				t.Fatalf("Run was held sending %v, want EventCaughtUp", ev.EventType)
			}
		case <-time.After(time.Second):
			t.Fatal("Run did not emit EventCaughtUp; the test did not hold it where it meant to")
		}
		cancel()
		<-done
	})
}
