package consoleapp

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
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
		{"no update recorded by this daemon", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 0, cur: 900_000, now: now}, false},
		{"one change short", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 100, cur: 100 + earlyUpdateChanges - 1, published: pub, now: now}, false},
		{"exactly enough", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 100, cur: 100 + earlyUpdateChanges, published: pub, now: now}, true},
		{"more than enough", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 100, cur: 5_000_000, published: pub, now: now}, true},
		{"nothing indexed since", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 100, cur: 100, published: pub, now: now}, false},
		{"counter below the base (index rebuilt)", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 900_000, cur: 10, published: pub, now: now}, false},
		{"an early update already started over this snapshot", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 100, cur: 5_000_000, published: pub, over: pub, now: now}, false},
		{"an early update started over an older snapshot", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 100, cur: 5_000_000, published: pub, over: pub.Add(-time.Hour), now: now}, true},
		{"one second short of the gap", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 100, cur: 5_000_000, published: now.Add(-earlyUpdateMinGap + time.Second), now: now}, false},
		{"exactly the gap", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 100, cur: 5_000_000, published: now.Add(-earlyUpdateMinGap), now: now}, true},
		{"turned off", earlyUpdateLook{base: 100, cur: 5_000_000, published: pub, now: now}, false},
		{"a snapshot dated after now", earlyUpdateLook{atLeast: earlyUpdateChanges, base: 100, cur: 5_000_000, published: now.Add(time.Hour), now: now}, false},
	} {
		if got := earlyUpdateDue(tc.l); got != tc.want {
			t.Errorf("%s: due=%v, want %v", tc.name, got, tc.want)
		}
	}
}

// swapIndexMark stands in for the index: every read answers events and is
// counted. An update that starts reads the index too, from its own
// goroutine, so the count says something only where none starts.
func swapIndexMark(t *testing.T, events uint64, err error) *atomic.Int64 {
	t.Helper()
	reads := new(atomic.Int64)
	old := readIndexMark
	readIndexMark = func(context.Context, string) (indexMark, error) {
		reads.Add(1)
		return indexMark{events: events}, err
	}
	t.Cleanup(func() { readIndexMark = old })
	return reads
}

// A server that has no tails to keep small, or whose early update would cost
// an upload, is not looked at: neither the supervisor nor the index is read.
func TestChangesEarly_notLookedAt_3737(t *testing.T) {
	reads := swapIndexMark(t, 9_000_000, nil)
	b := &backupScheduler{earlyChanges: earlyUpdateChanges} // no supervisor: reading it would panic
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
	if n := reads.Load(); n != 0 {
		t.Fatalf("the index was read %d times for servers that are not looked at", n)
	}
}

// earlyFixture is a scheduled server whose newest snapshot (the fixture's,
// at snapshotAnchor) this daemon's last update published, at event 100.
func earlyFixture(t *testing.T) (*backupScheduler, *baselineSupervisor, console.ServerEntry, time.Time) {
	t.Helper()
	b, reg, sup := newScheduleFixture(t, false)
	b.earlyChanges = earlyUpdateChanges
	e := addScheduled(t, reg, true)
	old := fallbackPoll
	fallbackPoll = time.Millisecond
	t.Cleanup(func() { fallbackPoll = old })
	now := time.Now().UTC()
	sup.mu.Lock()
	sup.foldedMarks[e.ID] = foldMemo{mark: indexMark{events: 100}, publishedAt: snapshotAnchor, indexDSN: e.DSN}
	sup.mu.Unlock()
	// The first tick only observes the slot; the early look runs on it too.
	return b, sup, e, now
}

// Through tick, the way the daemon asks: enough changes start an update the
// slot did not call for, its why is kept, and a second look over the same
// snapshot starts nothing, whatever became of the first.
func TestChangesEarly_startsOncePerSnapshot_3737(t *testing.T) {
	b, _, e, now := earlyFixture(t)
	swapIndexMark(t, 100+earlyUpdateChanges, nil)
	b.tick(context.Background(), now)
	st := b.ScheduleState(e.ID)
	if st.LastMethod != console.BackupMethodRefresh || !strings.Contains(st.LastUpdateWhy, "many changes were recorded") {
		t.Fatalf("no early update started: method %q, why %q", st.LastMethod, st.LastUpdateWhy)
	}
	first := waitTerminal(t, b, e.ID).LastStartedAt
	b.tick(context.Background(), now.Add(30*time.Second))
	b.watchers.Wait()
	if got := b.ScheduleState(e.ID).LastStartedAt; got != first {
		t.Fatalf("a second early update started over the same snapshot: %q after %q", got, first)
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
			if n := reads.Load(); n != 1 {
				t.Fatalf("the index was read %d times, want 1", n)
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
			if n := reads.Load(); n != 0 {
				t.Fatalf("the index was read %d times", n)
			}
		})
	}
}

// The daemon's scheduler has the look on; one with it off reads nothing.
func TestChangesEarly_onInTheDaemonOffAtZero_3737(t *testing.T) {
	b, _, e, now := earlyFixture(t)
	if got := newBackupScheduler(b.sup, b.reg, false, false).earlyChanges; got != earlyUpdateChanges {
		t.Fatalf("the daemon's scheduler starts an early update at %d changes, want %d", got, earlyUpdateChanges)
	}
	b.earlyChanges = 0
	reads := swapIndexMark(t, 9_000_000, nil)
	b.tick(context.Background(), now)
	b.watchers.Wait()
	if st := b.ScheduleState(e.ID); st.LastStartedAt != "" || reads.Load() != 0 {
		t.Fatalf("turned off, it still looked: %+v, reads %d", st, reads.Load())
	}
}

// So many changes that the slot would take a full read instead (#1721) are
// the slot's: no update starts, and the choice is not asked again over the
// same snapshot.
func TestChangesEarly_notWhereTheSlotWouldReadInFull_3737(t *testing.T) {
	b, _, e, now := earlyFixture(t)
	b.fullBackups = true // a daemon that may not read in full never chooses to
	swapIndexMark(t, 9_000_000, nil)
	asked := 0
	b.window = func(context.Context, console.ServerEntry, time.Time) console.BackupWindow {
		asked++
		// The cheapest update measured took longer than the last full read.
		return console.BackupWindow{Events: 9_000_000, FoldFixed: 10 * time.Minute, LastFull: time.Minute}
	}
	if method, why, err := console.ChooseBackupMethodAt(context.Background(), e, b.gates(), now); method != console.BackupMethodFull {
		t.Fatalf("the fixture does not make the slot choose a full read: %q %q %v", method, why, err)
	}
	asked = 0
	b.tick(context.Background(), now)
	b.tick(context.Background(), now.Add(time.Second))
	b.watchers.Wait()
	if st := b.ScheduleState(e.ID); st.LastStartedAt != "" {
		t.Fatalf("an update started where the slot would read in full: %+v", st)
	}
	if asked != 1 {
		t.Fatalf("the choice was asked %d times over one snapshot, want 1", asked)
	}
}

// A full read publishes a newer snapshot and leaves the last update's mark
// as it was: what the count holds is in that snapshot already, and no
// update starts for it.
func TestChangesEarly_notAfterAFullRead_3737(t *testing.T) {
	b, sup, e, now := earlyFixture(t)
	swapIndexMark(t, 9_000_000, nil)
	sup.mu.Lock()
	m := sup.foldedMarks[e.ID]
	m.publishedAt = snapshotAnchor.Add(-time.Hour) // the update before the snapshot on disk
	sup.foldedMarks[e.ID] = m
	sup.mu.Unlock()
	b.tick(context.Background(), now)
	b.watchers.Wait()
	if st := b.ScheduleState(e.ID); st.LastStartedAt != "" {
		t.Fatalf("an update started for changes a newer snapshot already holds: %+v", st)
	}
}

// An early update that fails starts no full read of the source in its
// place, on a daemon that may take one: the slot's update is next.
func TestChangesEarly_failedStartsNoFullRead_3737(t *testing.T) {
	b, _, e, now := earlyFixture(t)
	b.fullBackups = true
	swapIndexMark(t, 9_000_000, nil)
	b.tick(context.Background(), now)
	st := waitTerminal(t, b, e.ID)
	if st.Last == nil || st.Last.State != "failed" {
		t.Fatalf("the fixture's update did not fail (no index answers here): %+v", st.Last)
	}
	if !fullReadStandsIn(*st.Last) {
		t.Fatalf("this failure is not one a slot's update would answer with a full read; the test proves nothing: %+v", st.Last)
	}
	if got := b.ScheduleState(e.ID); got.LastMethod != console.BackupMethodRefresh || got.LastFallbackAt != "" {
		t.Fatalf("a full read was started for a failed early update: method %q, fallback at %q", got.LastMethod, got.LastFallbackAt)
	}
}
