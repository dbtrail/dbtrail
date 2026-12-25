package consoleapp

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
)

// readAtStart is a slog handler that reads the schedule's state at the
// moment the loop logs a started job: after the start is recorded and before
// the caller that started it goes on.
type readAtStart struct {
	slog.Handler
	read func()
}

func (h readAtStart) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "snapshot schedule: started" {
		h.read()
	}
	return h.Handler.Handle(ctx, r)
}

// TestFallBack_theFullReadIsNeverSeenWithoutItsFallbackLine_3819: the full
// read that stands in for a failed update and its fallback line are recorded
// together. The line used to be written after the start returned, so a reader
// in between saw a full read with no fallback: with a read that fails fast
// that state was already terminal, and waitTerminalMethod returned it to
// TestWatchScheduled_earlyUpdateThatDisplacedASlotFallsBack_3750, which then
// failed now and then in CI.
func TestFallBack_theFullReadIsNeverSeenWithoutItsFallbackLine_3819(t *testing.T) {
	b, reg, _ := newScheduleFixture(t, true)
	e := addScheduled(t, reg, true)
	e.SourceDSN = "not a dsn" // the full read fails fast
	if err := reg.Update(e); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.seen[e.ID] = seenSlot{identity: e.BackupSchedule.Identity()}
	b.mu.Unlock()

	var mu sync.Mutex
	var seen []console.BackupScheduleState
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	slog.SetDefault(slog.New(readAtStart{Handler: slog.NewTextHandler(io.Discard, nil), read: func() {
		st := b.ScheduleState(e.ID)
		mu.Lock()
		seen = append(seen, st)
		mu.Unlock()
	}}))

	b.fallBack(e, console.BaselineStatus{State: "failed", LastError: "capture gap in the reconstruction window", Tables: 3, Refused: 1}, true)
	b.watchers.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 {
		t.Fatalf("the fallback started %d jobs, want 1: %+v", len(seen), seen)
	}
	st := seen[0]
	if st.LastMethod != console.BackupMethodFull {
		t.Fatalf("the started job is %q, want the full read: %+v", st.LastMethod, st)
	}
	if st.LastFallbackAt == "" || st.LastFallbackAt != st.LastStartedAt || st.LastFallbackReason == "" || st.LastFallbackTables != 3 || st.LastFallbackRefused != 1 {
		t.Fatalf("the full read was visible without its fallback line: %+v", st)
	}
}
