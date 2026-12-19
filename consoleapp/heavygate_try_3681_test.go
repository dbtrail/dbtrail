package consoleapp

import (
	"context"
	"testing"
	"time"
)

// The rewrite job (#3681) takes the check lane only when it is free now: it is
// never worth a wait, and a job that cannot get the lane does not start (the
// table is then rewritten in the refresh, as before).
func TestHeavyGate_tryAcquireNeverWaits(t *testing.T) {
	cases := []struct {
		name  string
		setup func(g *heavyGate) func()
	}{
		{"a check table runs", func(g *heavyGate) func() { return mustAcquire(t, g, laneCheck) }},
		{"snapshot work runs", func(g *heavyGate) func() { return mustAcquire(t, g, laneSnapshot) }},
		{"snapshot work waits", func(g *heavyGate) func() {
			relA := mustAcquire(t, g, laneSnapshot)
			gotB, _ := acquireAsync(t, g, context.Background(), laneSnapshot, nil)
			deadline := time.Now().Add(2 * time.Second)
			for {
				g.mu.Lock()
				w := g.snapWaiting
				g.mu.Unlock()
				if w > 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the second snapshot job never queued")
				}
				time.Sleep(time.Millisecond)
			}
			return func() { relA(); within(t, gotB, "the waiting snapshot job")() }
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g := newHeavyGate()
			undo := c.setup(g)
			done := make(chan bool, 1)
			go func() {
				rel, ok := g.tryAcquire(laneCheck)
				if ok {
					rel()
				}
				done <- ok
			}()
			select {
			case ok := <-done:
				if ok {
					t.Error("tryAcquire took the check lane while it was busy")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("tryAcquire waited")
			}
			undo()
			// Nothing is held by the refusal: the lane is free afterwards.
			rel, ok := g.tryAcquire(laneCheck)
			if !ok {
				t.Fatal("the check lane is not free once the other work ended")
			}
			rel()
			rel() // safe twice, like acquire's
			mustAcquire(t, g, laneCheck)()
		})
	}
}

// While the rewrite job holds the check lane, a refresh's fold (snapshot work)
// starts at once, and a check table waits for the job.
func TestHeavyGate_tryAcquiredCheckLetsSnapshotIn(t *testing.T) {
	g := newHeavyGate()
	rel, ok := g.tryAcquire(laneCheck)
	if !ok {
		t.Fatal("tryAcquire refused a free lane")
	}
	mustAcquire(t, g, laneSnapshot)()
	got, _ := acquireAsync(t, g, context.Background(), laneCheck, nil)
	notYet(t, got, "a check table while the rewrite job runs")
	rel()
	within(t, got, "the check table after the job")()
}
