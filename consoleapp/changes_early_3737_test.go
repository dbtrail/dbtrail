package consoleapp

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

func TestEarlyUpdateDue_3737(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	pub := now.Add(-2 * time.Minute)
	for _, tc := range []struct {
		name string
		l    earlyUpdateLook
		want bool
	}{
		{"no update recorded by this daemon", earlyUpdateLook{base: 0, cur: 900_000, now: now}, false},
		{"one change short", earlyUpdateLook{base: 100, cur: 100 + earlyUpdateChanges - 1, published: pub, now: now}, false},
		{"exactly enough", earlyUpdateLook{base: 100, cur: 100 + earlyUpdateChanges, published: pub, now: now}, true},
		{"more than enough", earlyUpdateLook{base: 100, cur: 5_000_000, published: pub, now: now}, true},
		{"nothing indexed since", earlyUpdateLook{base: 100, cur: 100, published: pub, now: now}, false},
		{"counter below the base (index rebuilt)", earlyUpdateLook{base: 900_000, cur: 10, published: pub, now: now}, false},
		{"an early update already started over this snapshot", earlyUpdateLook{base: 100, cur: 5_000_000, published: pub, over: pub, now: now}, false},
		{"an early update started over an older snapshot", earlyUpdateLook{base: 100, cur: 5_000_000, published: pub, over: pub.Add(-time.Hour), now: now}, true},
		{"one second short of the gap", earlyUpdateLook{base: 100, cur: 5_000_000, published: now.Add(-earlyUpdateMinGap + time.Second), now: now}, false},
		{"exactly the gap", earlyUpdateLook{base: 100, cur: 5_000_000, published: now.Add(-earlyUpdateMinGap), now: now}, true},
		{"a snapshot dated after now", earlyUpdateLook{base: 100, cur: 5_000_000, published: now.Add(time.Hour), now: now}, false},
	} {
		if got := earlyUpdateDue(tc.l); got != tc.want {
			t.Errorf("%s: due=%v, want %v", tc.name, got, tc.want)
		}
	}
}

// swapIndexMark stands in for the index: every read answers events and is
// counted.
func swapIndexMark(t *testing.T, events uint64, err error) *int {
	t.Helper()
	reads := new(int)
	old := readIndexMark
	readIndexMark = func(context.Context, string) (indexMark, error) {
		*reads++
		return indexMark{events: events}, err
	}
	t.Cleanup(func() { readIndexMark = old })
	return reads
}

// A server that has no tails to keep small, or whose early update would cost
// an upload, is not looked at: neither the supervisor nor the index is read.
func TestChangesEarly_notLookedAt_3737(t *testing.T) {
	reads := swapIndexMark(t, 9_000_000, nil)
	b := &backupScheduler{} // no supervisor: reading it would panic
	now := time.Now().UTC()
	hourly := console.ParsedBackupSchedule{Every: time.Hour}
	for _, tc := range []struct {
		name string
		e    console.ServerEntry
		p    console.ParsedBackupSchedule
	}{
		{"PostgreSQL", console.ServerEntry{ID: "p", Flavor: console.FlavorPostgres}, hourly},
		{"saved as Fast", console.ServerEntry{ID: "f", SQLMode: "fast"}, hourly},
		{"a schedule with no updates", console.ServerEntry{ID: "n"}, console.ParsedBackupSchedule{}},
		{"every update goes to S3", console.ServerEntry{ID: "s", BaselineS3: "s3://bucket/x"}, hourly},
	} {
		if b.changesEarly(context.Background(), tc.e, tc.p, now) {
			t.Errorf("%s: an update started", tc.name)
		}
	}
	if (console.ServerEntry{SQLMode: "fast"}).SQLFreshOn() {
		t.Fatal(`SQLMode "fast" is not what the registry saves for Fast: the case above tests nothing`)
	}
	if *reads != 0 {
		t.Fatalf("the index was read %d times for servers that are not looked at", *reads)
	}
}

// earlyFixture is a scheduled server whose last update this daemon recorded
// two minutes ago, at event 100.
func earlyFixture(t *testing.T) (*backupScheduler, *baselineSupervisor, console.ServerEntry, time.Time) {
	t.Helper()
	b, reg, sup := newScheduleFixture(t, false)
	e := addScheduled(t, reg, true)
	old := fallbackPoll
	fallbackPoll = time.Millisecond
	t.Cleanup(func() { fallbackPoll = old })
	now := time.Now().UTC()
	sup.mu.Lock()
	sup.foldedMarks[e.ID] = foldMemo{mark: indexMark{events: 100}, publishedAt: now.Add(-2 * time.Minute), indexDSN: e.DSN}
	sup.mu.Unlock()
	// The first tick only observes the slot; the early look runs on it too.
	return b, sup, e, now
}

// Through tick, the way the daemon asks: enough changes start an update the
// slot did not call for, its why is kept, and a second look over the same
// snapshot starts nothing, whatever became of the first.
func TestChangesEarly_startsOncePerSnapshot_3737(t *testing.T) {
	b, _, e, now := earlyFixture(t)
	reads := swapIndexMark(t, 100+earlyUpdateChanges, nil)
	b.tick(context.Background(), now)
	st := b.ScheduleState(e.ID)
	if st.LastMethod != console.BackupMethodRefresh || !strings.Contains(st.LastUpdateWhy, "many changes were recorded") {
		t.Fatalf("no early update started: method %q, why %q", st.LastMethod, st.LastUpdateWhy)
	}
	if *reads != 1 {
		t.Fatalf("the index was read %d times, want 1", *reads)
	}
	first := waitTerminal(t, b, e.ID).LastStartedAt
	b.tick(context.Background(), now.Add(30*time.Second))
	b.watchers.Wait()
	if got := b.ScheduleState(e.ID).LastStartedAt; got != first {
		t.Fatalf("a second early update started over the same snapshot: %q after %q", got, first)
	}
	if *reads != 1 {
		t.Fatalf("the index was read again (%d) for a snapshot already updated early", *reads)
	}
}

func TestChangesEarly_notEnoughOrUnreadable_3737(t *testing.T) {
	for _, tc := range []struct {
		name   string
		events uint64
		err    error
	}{
		{"one change short", 100 + earlyUpdateChanges - 1, nil},
		{"the index does not answer", 9_000_000, errors.New("dial tcp: connection refused")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, _, e, now := earlyFixture(t)
			reads := swapIndexMark(t, tc.events, tc.err)
			b.tick(context.Background(), now)
			b.watchers.Wait()
			if st := b.ScheduleState(e.ID); st.LastStartedAt != "" {
				t.Fatalf("an update started: %+v", st)
			}
			if *reads != 1 {
				t.Fatalf("the index was read %d times, want 1", *reads)
			}
		})
	}
}

// A server with a job running, one whose last update another daemon made
// (no mark in memory), and one pointed at another index since are left to
// the slot, without a read of the index.
func TestChangesEarly_leftToTheSlot_3737(t *testing.T) {
	for _, tc := range []struct {
		name string
		prep func(*baselineSupervisor, console.ServerEntry)
	}{
		{"a job is running", func(s *baselineSupervisor, e console.ServerEntry) {
			s.refreshes[e.ID] = &console.BaselineStatus{State: "running"}
		}},
		{"no update recorded by this daemon", func(s *baselineSupervisor, e console.ServerEntry) { delete(s.foldedMarks, e.ID) }},
		{"another index since", func(s *baselineSupervisor, e console.ServerEntry) {
			m := s.foldedMarks[e.ID]
			m.indexDSN = "other:pw@tcp(127.0.0.1:3306)/other"
			s.foldedMarks[e.ID] = m
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, sup, e, now := earlyFixture(t)
			reads := swapIndexMark(t, 9_000_000, nil)
			sup.mu.Lock()
			tc.prep(sup, e)
			sup.mu.Unlock()
			b.tick(context.Background(), now)
			b.watchers.Wait()
			if st := b.ScheduleState(e.ID); st.LastStartedAt != "" {
				t.Fatalf("an update started: %+v", st)
			}
			if *reads != 0 {
				t.Fatalf("the index was read %d times", *reads)
			}
		})
	}
}
