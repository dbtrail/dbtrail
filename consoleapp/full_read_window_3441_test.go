package consoleapp

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// #3441: the window for the full reads the schedule starts on its own, as
// the loop applies it. The slots below fire on 2026-08-28 (slotAt) and the
// window is 10:00-12:00 UTC: the 09:00 slot is outside, the 10:00 one inside.

const testWindow = "10:00-12:00"

// withWindow puts the window on e's schedule, as a save would.
func withWindow(t *testing.T, reg *console.Registry, e console.ServerEntry, window string) console.ServerEntry {
	t.Helper()
	cur, _ := reg.Get(e.ID)
	sched := *cur.BackupSchedule
	sched.FullReadsBetween = window
	cur.BackupSchedule = &sched
	if err := reg.Update(cur); err != nil {
		t.Fatal(err)
	}
	return cur
}

// pinFullReadClock judges the window of a full read started after an update
// at the slot's hour h on 2026-08-28, the day slotAt fires on.
func pinFullReadClock(t *testing.T, h *int) {
	t.Helper()
	prev := fullReadClock
	fullReadClock = func() time.Time { return time.Date(2026, 8, 28, *h, 0, 30, 0, time.UTC) }
	t.Cleanup(func() { fullReadClock = prev })
}

// dearUpdates is a window probe whose updates are measured as clearly
// dearer than a full read: the cut-over chooses a full read at every slot.
func dearUpdates(_ context.Context, _ console.ServerEntry, anchor time.Time) console.BackupWindow {
	return console.BackupWindow{Anchor: anchor, Events: 17_000_000, FoldRate: 4000, LastFull: 8 * time.Minute}
}

func updatesGoThrough(t *testing.T) {
	refuseWith(t, func() []reconstruct.TableFailure { return nil })
}

// The cut-over chosen outside the window does not read the source: the
// update runs instead, and says why; the first slot inside the window takes
// the full read.
func TestScheduleWindow_cutOverWaitsForTheWindow_3441(t *testing.T) {
	updatesGoThrough(t)
	b, reg, sup := newScheduleFixture(t, true)
	b.window = dearUpdates
	reads := stubFullReads(t, sup)
	e := withWindow(t, reg, addScheduled(t, reg, true), testWindow)
	b.tick(context.Background(), time.Date(2026, 8, 28, 8, 0, 5, 0, time.UTC))

	st := slotAt(t, b, e.ID, 9)
	if reads.count() != 0 {
		t.Fatalf("a full read started outside the window: %d", reads.count())
	}
	if st.LastMethod != console.BackupMethodRefresh || st.Last == nil || st.Last.State != "succeeded" {
		t.Fatalf("the slot did not update instead: %+v", st)
	}
	t.Logf("update why: %s", st.LastUpdateWhy)
	if !console.IsFullReadWaiting(st.LastUpdateWhy) || !strings.Contains(st.LastUpdateWhy, "waiting for 10:00 UTC") ||
		!strings.Contains(st.LastUpdateWhy, "between 10:00 and 12:00 UTC") {
		t.Fatalf("LastUpdateWhy = %q", st.LastUpdateWhy)
	}
	if !st.FullReadWaiting || !st.FullReadWait.Until.Equal(time.Date(2026, 8, 28, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("the wait is not on record for the page: %+v", st)
	}
	var recorded bool
	for _, r := range sup.history.List(e.ID) {
		recorded = recorded || (r.Kind == console.BaselineRunRefresh && r.UpdateWhy == st.LastUpdateWhy)
	}
	if !recorded {
		t.Fatal("the run history does not keep why the update ran instead of the full read")
	}

	st = slotAt(t, b, e.ID, 10)
	if reads.count() != 1 || st.LastMethod != console.BackupMethodFull || console.BackupWhyCode(st.LastWhy) != "window_measured" {
		t.Fatalf("the first slot inside the window did not take the full read: %d reads, %+v", reads.count(), st)
	}
	if st.FullReadWaiting {
		t.Fatalf("the wait outlived the full read: %+v", st.FullReadWait)
	}
}

// Without a window the same slot reads in full at 09:00: today's behaviour.
func TestScheduleWindow_emptyIsTodaysBehaviour_3441(t *testing.T) {
	updatesGoThrough(t)
	b, reg, sup := newScheduleFixture(t, true)
	b.window = dearUpdates
	reads := stubFullReads(t, sup)
	e := addScheduled(t, reg, true)
	b.tick(context.Background(), time.Date(2026, 8, 28, 8, 0, 5, 0, time.UTC))
	if st := slotAt(t, b, e.ID, 9); reads.count() != 1 || st.LastMethod != console.BackupMethodFull {
		t.Fatalf("without a window: %d reads, %+v", reads.count(), st)
	}
}

// A full read the schedule chose for a cause an update cannot settle (here,
// no previous snapshot) is not started outside the window: the slot is
// skipped with the reason, in the history too; inside, it starts.
func TestScheduleWindow_aFirstReadIsSkippedOutside_3441(t *testing.T) {
	b, reg, sup := newScheduleFixture(t, true)
	reads := stubFullReads(t, sup)
	// No previous snapshot in the server's folder; a source that parses.
	e := addScheduled(t, reg, false)
	e.SourceDSN = "src:pw@tcp(127.0.0.1:3306)/"
	if err := reg.Update(e); err != nil {
		t.Fatal(err)
	}
	e = withWindow(t, reg, e, testWindow)
	b.tick(context.Background(), time.Date(2026, 8, 28, 8, 0, 5, 0, time.UTC))
	b.tick(context.Background(), time.Date(2026, 8, 28, 9, 0, 5, 0, time.UTC))
	b.watchers.Wait()
	st := b.ScheduleState(e.ID)
	if reads.count() != 0 || st.LastStartedAt != "" {
		t.Fatalf("a full read started outside the window: %d, %+v", reads.count(), st)
	}
	t.Logf("skip: %s", st.LastSkipReason)
	if !strings.HasPrefix(st.LastSkipReason, "a full read is waiting for 10:00 UTC: DBTrail starts full reads on its own only between 10:00 and 12:00 UTC; the full read is needed because there is no previous snapshot to update") {
		t.Fatalf("skip reason = %q", st.LastSkipReason)
	}
	_, skip := sup.history.LastScheduled(e.ID)
	if skip == nil || skip.SkipReason != st.LastSkipReason {
		t.Fatalf("the skip is not in the run history: %+v", skip)
	}
	slotAt(t, b, e.ID, 10)
	if reads.count() != 1 {
		t.Fatalf("the first slot inside the window did not read: %d", reads.count())
	}
}

// The full read in place of a failed update waits for the window too, and
// neither uses up the daily cap nor counts as an emergency read while it
// waits; the first slot inside takes it.
func TestScheduleWindow_theFallbackWaitsForTheWindow_3441(t *testing.T) {
	refuseWith(t, func() []reconstruct.TableFailure { return []reconstruct.TableFailure{schemaChanged("orders")} })
	b, reg, sup := newScheduleFixture(t, true)
	reads := stubFullReads(t, sup)
	e := withWindow(t, reg, addScheduled(t, reg, true), testWindow)
	hour := 9
	pinFullReadClock(t, &hour)
	b.tick(context.Background(), time.Date(2026, 8, 28, 8, 0, 5, 0, time.UTC))

	st := slotAt(t, b, e.ID, 9)
	if reads.count() != 0 || st.LastFallbackAt != "" {
		t.Fatalf("a full read started in place of the update outside the window: %d, %+v", reads.count(), st)
	}
	if sup.history.EmergencyStarted(e.ID) != "" {
		t.Fatal("a held full read used up the daily cap")
	}
	t.Logf("skip: %s", st.LastSkipReason)
	if !strings.HasPrefix(st.LastSkipReason, console.BackupWhyFoldRefusedPrefix) ||
		!strings.HasSuffix(st.LastSkipReason, "; DBTrail starts full reads on its own only between 10:00 and 12:00 UTC; the next one is allowed after 2026-08-28 10:00 UTC") {
		t.Fatalf("skip reason = %q", st.LastSkipReason)
	}
	if !st.FullReadWaiting || st.FullReadWait.Cause != console.BackupWhyFoldRefusedPrefix {
		t.Fatalf("the wait is not on record: %+v", st)
	}

	hour = 10
	st = slotAt(t, b, e.ID, 10)
	if reads.count() != 1 || st.LastFallbackAt == "" || sup.history.EmergencyStarted(e.ID) == "" {
		t.Fatalf("the first slot inside the window did not take the full read in place of the update: %d, %+v", reads.count(), st)
	}
}

// The read of the refused tables alone (#2640) takes the same global lock
// as a full read (stageReread accepts only ftwrl or lock-all), so the window
// holds it too, before it marks the tables tried.
func TestScheduleWindow_theReadOfSomeTablesWaits_3441(t *testing.T) {
	r := newRereadSched(t, true)
	r.e = withWindow(t, r.reg, r.e, testWindow)
	hour := 9
	pinFullReadClock(t, &hour)
	r.setRefuse(curedByRead(truncated("orders")))
	r.slot(t, 9)
	if len(*r.dumps) != 0 || r.reads.count() != 0 {
		t.Fatalf("the source was read outside the window: %d table reads, %d full reads", len(*r.dumps), r.reads.count())
	}
	if tried := r.b.rereadsTried(r.e.ID); len(tried) != 0 {
		t.Fatalf("a held read marked its tables tried: %v", tried)
	}
	hour = 10
	r.slot(t, 10)
	if len(*r.dumps) != 1 || r.reads.count() != 0 {
		t.Fatalf("inside the window: %d table reads, %d full reads, want the table read alone", len(*r.dumps), r.reads.count())
	}
}

// A full read the operator asked for, the schedule's own full-read
// timetable, starts outside the window.
func TestScheduleWindow_theFullReadTimetableIsNotHeld_3441(t *testing.T) {
	updatesGoThrough(t)
	b, reg, sup := newScheduleFixture(t, true)
	reads := stubFullReads(t, sup)
	e := addScheduled(t, reg, true)
	cur, _ := reg.Get(e.ID)
	sched := *cur.BackupSchedule
	sched.FullEvery, sched.FullReadsBetween = "1d", testWindow
	cur.BackupSchedule = &sched
	if err := reg.Update(cur); err != nil {
		t.Fatal(err)
	}
	b.tick(context.Background(), time.Date(2026, 8, 27, 23, 0, 5, 0, time.UTC))
	b.tick(context.Background(), time.Date(2026, 8, 28, 0, 0, 5, 0, time.UTC))
	waitTerminalMethod(t, b, e.ID, console.BackupMethodFull)
	if reads.count() != 1 {
		t.Fatalf("the full read the timetable asks for did not start at 00:00: %d", reads.count())
	}
}

// The full read for tables created after the previous snapshot (#1993)
// waits for the window: when the update plans it, and when the update has
// ended and the read would start.
func TestScheduleWindow_newTablesWait_3441(t *testing.T) {
	b, reg, sup := newScheduleFixture(t, true)
	reads := stubFullReads(t, sup)
	e := withWindow(t, reg, addScheduled(t, reg, true), testWindow)
	b.tick(context.Background(), time.Date(2026, 8, 28, 8, 0, 5, 0, time.UTC))
	hour := 9
	pinFullReadClock(t, &hour)
	action, reason := b.newTablesPlanner(e)([]string{"demo.fresh"})
	t.Logf("planner: %s %s", action, reason)
	if action != console.NewTablesActionNotPossible || reason != "DBTrail starts full reads on its own only between 10:00 and 12:00 UTC; the next one is allowed after 2026-08-28 10:00 UTC" {
		t.Fatalf("planner outside = %q %q", action, reason)
	}
	hour = 10
	if action, reason := b.newTablesPlanner(e)([]string{"demo.fresh"}); action != console.NewTablesActionFullRead {
		t.Fatalf("planner inside = %q %q", action, reason)
	}
	// Planned inside, ended outside: the read waits, and the update's status
	// says when instead of promising a read that did not start.
	hour = 12
	sup.mu.Lock()
	sup.refreshes[e.ID] = &console.BaselineStatus{State: "succeeded", NewTablesAction: console.NewTablesActionFullRead}
	sup.mu.Unlock()
	b.includeNewTables(e, console.BaselineStatus{State: "succeeded", NewTables: []string{"demo.fresh"}, NewTablesAction: console.NewTablesActionFullRead})
	b.watchers.Wait()
	if reads.count() != 0 {
		t.Fatalf("the full read for new tables started outside the window: %d", reads.count())
	}
	sup.mu.Lock()
	got := *sup.refreshes[e.ID]
	sup.mu.Unlock()
	if got.NewTablesAction != console.NewTablesActionNotPossible || !strings.Contains(got.NewTablesActionReason, "the next one is allowed after 2026-08-29 10:00 UTC") {
		t.Fatalf("status = %q %q", got.NewTablesAction, got.NewTablesActionReason)
	}
	if len(sup.history.NewTablesStarts(e.ID)) != 0 {
		t.Fatal("a held read counted against the bound on reads for new tables")
	}
}

// Forget and a removed schedule drop the wait with the rest.
func TestScheduleWindow_forgetDropsTheWait_3441(t *testing.T) {
	b, reg, _ := newScheduleFixture(t, true)
	e := addScheduled(t, reg, true)
	b.mu.Lock()
	b.fullWait[e.ID] = console.FullReadWait{Until: time.Now(), Cause: "x"}
	b.mu.Unlock()
	b.Forget(e.ID)
	if st := b.ScheduleState(e.ID); st.FullReadWaiting {
		t.Fatal("Forget kept the wait")
	}
	b.mu.Lock()
	b.fullWait["gone"] = console.FullReadWait{Cause: "x"}
	b.mu.Unlock()
	b.tick(context.Background(), time.Date(2026, 8, 28, 8, 0, 5, 0, time.UTC))
	b.mu.Lock()
	_, kept := b.fullWait["gone"]
	b.mu.Unlock()
	if kept {
		t.Fatal("tick kept the wait of a server with no schedule")
	}
}
