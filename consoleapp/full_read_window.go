package consoleapp

import (
	"log/slog"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

// The window for the full reads the schedule starts on its own (#3441), as
// the loop applies it. The rule and its words are console's
// (HoldFullReadForWindow, FullReadAllowedAfter); this is where the loop asks
// it, at every place it may start a full read nobody asked for:
//
//   - fire: the slot's own choice (the cut-over, a first or unreadable
//     previous snapshot, an index that may be missing changes);
//   - fallBack: the full read in place of a failed update, which is also the
//     one tried again a day after a stop (fullReadCannotCure), and the read
//     of the refused tables alone (#2640), which takes the same global lock
//     (stageReread accepts only ftwrl or lock-all): asked before it, so a
//     held one neither marks those tables tried nor uses the daily cap;
//   - newTablesPlanner and includeNewTables: the full read for tables created
//     after the previous snapshot (#1993), asked when the update plans it and
//     again when the update has ended and the read would start.
//
// fireFullCopy is not here: that timetable is a full read the operator asked
// for. Neither are snapshot run and Read database now, which do not go
// through this loop at all (POST /api/servers/{id}/baseline).

// fullReadClock is the instant the window is judged at for a full read the
// loop starts after an update ends. A var so a test can pin it; the slot's
// own choice (fire) is judged on the slot.
var fullReadClock = func() time.Time { return time.Now().UTC() }

// fullReadWindowKey is the gateEdge key under which a held full read is
// logged: once when the hold starts, again when its cause changes, and once
// a day while it lasts, not at every slot of a five-minute schedule.
const fullReadWindowKey = "full-read-window:"

// fullReadHeld reports whether the window of e's schedule holds back a full
// read the loop would start at now for cause, and records the wait for the
// page when it does. The entry is the caller's fresh read of the registry.
func (b *backupScheduler) fullReadHeld(e console.ServerEntry, now time.Time, cause string) (console.FullReadWait, console.FullReadWindow, bool) {
	if e.BackupSchedule == nil {
		return console.FullReadWait{}, console.FullReadWindow{}, false
	}
	p, err := e.BackupSchedule.Parse()
	if err != nil || p.FullReads.Allows(now) {
		return console.FullReadWait{}, p.FullReads, false
	}
	wait := console.FullReadWait{Until: p.NextFullReadSlot(now), Cause: cause}
	b.noteFullReadWait(e, wait, cause)
	return wait, p.FullReads, true
}

// noteFullReadWait records a held full read for the page and says it in the
// log, rate-limited. detail is the full reason the read was chosen, numbers
// included: the page's copy keeps only the stable cause.
func (b *backupScheduler) noteFullReadWait(e console.ServerEntry, wait console.FullReadWait, detail string) {
	b.mu.Lock()
	b.fullWait[e.ID] = wait
	b.mu.Unlock()
	if b.sup.gateEdge == nil || !b.sup.gateEdge.Fire(fullReadWindowKey+e.ID, wait.Cause) {
		return
	}
	until := "no run of this schedule starts inside the window"
	if !wait.Until.IsZero() {
		until = wait.Until.UTC().Format(time.RFC3339)
	}
	slog.Info("snapshot schedule: a full read DBTrail would start on its own waits for the window set for them; this line repeats once a day while it lasts",
		"server", e.Name, "id", e.ID, "full_reads_between", e.BackupSchedule.FullReadsBetween, "waits_for", until, "reason", detail)
}

// fullReadWaitServed ends the wait: an update went through, or the
// schedule's next slot decides again without holding one.
func (b *backupScheduler) fullReadWaitServed(serverID string) {
	b.mu.Lock()
	delete(b.fullWait, serverID)
	b.mu.Unlock()
	if b.sup.gateEdge != nil {
		b.sup.gateEdge.Resolve(fullReadWindowKey + serverID)
	}
}

// deferNewTablesPromise turns a "full read started" decision on the live
// status of the update into the window's hold, when the read the planner
// promised would start outside the window (the update ended after it
// closed). Like withdrawNewTablesPromise, but the page then says when the
// read may start instead of that it cannot.
func (s *baselineSupervisor) deferNewTablesPromise(serverID, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.refreshes[serverID]; st != nil && st.NewTablesAction == console.NewTablesActionFullRead {
		st.NewTablesAction, st.NewTablesActionReason = console.NewTablesActionNotPossible, reason
	}
}
