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
	now := time.Date(2026, 12, 22, 10, 10, 0, 0, time.UTC)
	pub := now.Add(-20 * time.Minute)
	ended := now.Add(-19 * time.Minute)
	ok := earlyUpdateLook{base: 100, cur: 5_000_000, published: pub, ended: ended, now: now, atLeast: earlyUpdateChanges}
	with := func(f func(*earlyUpdateLook)) earlyUpdateLook { l := ok; f(&l); return l }
	for _, tc := range []struct {
		name string
		l    earlyUpdateLook
		want bool
	}{
		{"more than enough", ok, true},
		{"exactly enough", with(func(l *earlyUpdateLook) { l.cur = 100 + earlyUpdateChanges }), true},
		{"one change short", with(func(l *earlyUpdateLook) { l.cur = 100 + earlyUpdateChanges - 1 }), false},
		{"nothing indexed since", with(func(l *earlyUpdateLook) { l.cur = 100 }), false},
		{"counter below the base (index rebuilt)", with(func(l *earlyUpdateLook) { l.base, l.cur = 900_000, 10 }), false},
		{"no update recorded by this daemon", with(func(l *earlyUpdateLook) { l.published = time.Time{} }), false},
		{"an early update already started over this snapshot", with(func(l *earlyUpdateLook) { l.over = pub }), false},
		{"an early update started over an older snapshot", with(func(l *earlyUpdateLook) { l.over = pub.Add(-time.Hour) }), true},
		{"the end of the last update is unknown", with(func(l *earlyUpdateLook) { l.ended = time.Time{} }), false},
		{"one second short of the gap since the last update ended", with(func(l *earlyUpdateLook) { l.ended = now.Add(-earlyUpdateMinGap + time.Second) }), false},
		{"exactly the gap", with(func(l *earlyUpdateLook) { l.ended = now.Add(-earlyUpdateMinGap) }), true},
		// The snapshot's instant is when the update STARTED: a long update
		// leaves it far behind, and the gap is not counted from it.
		{"a long update that ended a minute ago", with(func(l *earlyUpdateLook) { l.published, l.ended = now.Add(-time.Hour), now.Add(-time.Minute) }), false},
		{"an update that ended after now", with(func(l *earlyUpdateLook) { l.ended = now.Add(time.Hour) }), false},
		{"turned off", with(func(l *earlyUpdateLook) { l.atLeast = 0 }), false},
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
		{"PostgreSQL, with its own number at zero", console.ServerEntry{ID: "p", Flavor: console.FlavorPostgres}, hourly},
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
// at snapshotAnchor) this daemon's last update published, at event 100, and
// ended an hour before now. now is fixed, away from the hourly schedule's
// slots: a tick a few seconds later must not cross one.
func earlyFixture(t *testing.T) (*backupScheduler, *baselineSupervisor, console.ServerEntry, time.Time) {
	t.Helper()
	b, reg, sup := newScheduleFixture(t, false)
	b.earlyChanges = earlyUpdateChanges
	e := addScheduled(t, reg, true)
	old := fallbackPoll
	fallbackPoll = time.Millisecond
	t.Cleanup(func() { fallbackPoll = old })
	now := time.Date(2026, 12, 22, 10, 10, 0, 0, time.UTC)
	sup.mu.Lock()
	sup.refreshes[e.ID] = &console.BaselineStatus{State: "succeeded", FinishedAt: now.Add(-time.Hour).Format(time.RFC3339)}
	sup.foldedMarks[e.ID] = foldMemo{mark: indexMark{events: 100}, publishedAt: snapshotAnchor, indexDSN: e.DSN}
	sup.mu.Unlock()
	// The first tick only observes the slot; the early look runs on it too.
	return b, sup, e, now
}

// Through tick, the way the daemon asks: enough changes start an update the
// slot did not call for, its why is kept, and a second look over the same
// snapshot starts nothing, whatever became of the first.
func TestChangesEarly_startsOncePerSnapshot_3737(t *testing.T) {
	b, sup, e, now := earlyFixture(t)
	reads := swapIndexMark(t, 100+earlyUpdateChanges, nil)
	b.tick(context.Background(), now)
	st := b.ScheduleState(e.ID)
	if st.LastMethod != console.BackupMethodRefresh || !strings.Contains(st.LastUpdateWhy, "many changes were recorded") {
		t.Fatalf("no early update started: method %q, why %q", st.LastMethod, st.LastUpdateWhy)
	}
	first := waitTerminal(t, b, e.ID).LastStartedAt
	n := reads.Load()
	// The failed update ended on the real clock, after the fixture's now:
	// put its end back, so the snapshot is all that stops a second one.
	sup.mu.Lock()
	sup.refreshes[e.ID].FinishedAt = now.Add(-time.Hour).Format(time.RFC3339)
	sup.mu.Unlock()
	b.tick(context.Background(), now.Add(30*time.Second))
	b.watchers.Wait()
	if got := b.ScheduleState(e.ID).LastStartedAt; got != first {
		t.Fatalf("a second early update started over the same snapshot: %q after %q", got, first)
	}
	if got := reads.Load(); got != n {
		t.Fatalf("the index was read again (%d after %d) for a snapshot already updated early", got, n)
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
		{"a job of another kind is running", func(s *baselineSupervisor, e console.ServerEntry) {
			s.jobs[e.ID] = &console.BaselineStatus{State: "running"}
		}},
		{"no update recorded by this daemon", func(s *baselineSupervisor, e console.ServerEntry) { delete(s.foldedMarks, e.ID) }},
		{"the last update ended a minute ago", func(s *baselineSupervisor, e console.ServerEntry) {
			s.refreshes[e.ID].FinishedAt = time.Date(2026, 12, 22, 10, 9, 0, 0, time.UTC).Format(time.RFC3339)
		}},
		{"the end of the last update is not on record", func(s *baselineSupervisor, e console.ServerEntry) { delete(s.refreshes, e.ID) }},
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
	d := newBackupScheduler(b.sup, b.reg, false, false)
	if d.earlyChanges != earlyUpdateChanges || d.earlyChangesPG != earlyUpdateChangesPG {
		t.Fatalf("the daemon's scheduler starts an early update at %d changes (PostgreSQL %d), want %d (%d)",
			d.earlyChanges, d.earlyChangesPG, earlyUpdateChanges, earlyUpdateChangesPG)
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
	reads := swapIndexMark(t, 9_000_000, nil)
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
	if n := reads.Load(); n != 0 {
		t.Fatalf("the index was read %d times for a count that is not taken", n)
	}
}

// An early update that fails starts no full read of the source in its
// place, on a daemon that may take one: the slot's update is next.
func TestChangesEarly_failedStartsNoFullRead_3737(t *testing.T) {
	b, _, e, now := earlyFixture(t)
	b.fullBackups = true
	if err := console.FullBackupPossible(e, b.gates()); err != nil {
		t.Fatalf("this daemon could not take a full read anyway; the test proves nothing: %v", err)
	}
	swapIndexMark(t, 9_000_000, nil)
	b.tick(context.Background(), now)
	st := waitTerminal(t, b, e.ID)
	if st.Last == nil || st.Last.State != "failed" {
		t.Fatalf("the fixture's update did not fail (no index answers here): %+v", st.Last)
	}
	if !fullReadStandsIn(*st.Last) || st.Last.ForeignSource {
		t.Fatalf("this failure is not one a slot's update would answer with a full read; the test proves nothing: %+v", st.Last)
	}
	if got := b.ScheduleState(e.ID); got.LastMethod != console.BackupMethodRefresh || got.LastFallbackAt != "" {
		t.Fatalf("a full read was started for a failed early update: method %q, fallback at %q", got.LastMethod, got.LastFallbackAt)
	}
}

// A server whose updates go to S3 on an upload interval is counted; one
// whose every update is sent is not.
func TestChangesEarly_s3OnlyWithAnUploadInterval_3737(t *testing.T) {
	b, _, e, now := earlyFixture(t)
	reads := swapIndexMark(t, 100+earlyUpdateChanges-1, nil) // one short: counted, nothing starts
	e.BaselineS3 = "s3://bucket/x"
	if b.changesEarly(context.Background(), e, console.ParsedBackupSchedule{Every: time.Hour}, now) || reads.Load() != 0 {
		t.Fatalf("a server that sends every update was counted (reads %d)", reads.Load())
	}
	if b.changesEarly(context.Background(), e, console.ParsedBackupSchedule{Every: time.Hour, UploadEvery: 6 * time.Hour}, now) || reads.Load() != 1 {
		t.Fatalf("a server with an upload interval was not counted (reads %d)", reads.Load())
	}
}

// The schedule's last job has ended and its watcher has not looked at it
// yet: nothing starts, so the watcher still finds its own job. A job the
// server no longer shows (its cycle was skipped because nothing was indexed
// at the slot, and the status before it was put back) is never looked at as
// ended: it must not keep the early update off until the next slot.
func TestChangesEarly_notBeforeTheWatcherLooked_3737(t *testing.T) {
	const slot = "2026-12-22T09:00:00Z"
	b, sup, e, now := earlyFixture(t)
	reads := swapIndexMark(t, 9_000_000, nil)
	b.mu.Lock()
	b.started[e.ID] = scheduledStart{method: console.BackupMethodRefresh, at: slot, since: slot}
	b.mu.Unlock()
	sup.mu.Lock()
	sup.refreshes[e.ID].Since = slot // the server shows that job, ended
	sup.mu.Unlock()
	b.tick(context.Background(), now)
	b.watchers.Wait()
	b.mu.Lock()
	got := b.started[e.ID].at
	b.mu.Unlock()
	if got != slot || reads.Load() != 0 {
		t.Fatalf("an update started over a job its watcher had not looked at: last start %q, reads %d", got, reads.Load())
	}

	sup.mu.Lock()
	sup.refreshes[e.ID].Since = "2026-12-22T08:00:00Z" // the skipped cycle put the status before it back
	sup.mu.Unlock()
	b.tick(context.Background(), now)
	if got := b.ScheduleState(e.ID).LastStartedAt; got != now.Format(time.RFC3339) {
		t.Fatalf("no early update after a slot whose cycle was skipped: last start %q", got)
	}
	waitTerminal(t, b, e.ID)
}

// A PostgreSQL server is counted against its own number: what starts an
// update of a MySQL server is far short of it, and its own number starts one.
func TestChangesEarly_postgresHasItsOwnNumber_3737(t *testing.T) {
	b, _, e, now := earlyFixture(t)
	b.earlyChangesPG = earlyUpdateChangesPG
	e.Flavor = console.FlavorPostgres
	p := console.ParsedBackupSchedule{Every: time.Hour}
	mark := indexMark{events: 100 + earlyUpdateChangesPG - 1}
	reads := new(atomic.Int64)
	old := readIndexMark
	readIndexMark = func(context.Context, string) (indexMark, error) {
		reads.Add(1)
		return mark, nil
	}
	t.Cleanup(func() { readIndexMark = old })
	if b.changesEarly(context.Background(), e, p, now) || reads.Load() != 1 {
		t.Fatalf("one change short of PostgreSQL's number: started, or not counted (reads %d)", reads.Load())
	}
	mark.events++
	if !b.changesEarly(context.Background(), e, p, now) {
		t.Fatal("no update started at PostgreSQL's number")
	}
	waitTerminal(t, b, e.ID)
}
