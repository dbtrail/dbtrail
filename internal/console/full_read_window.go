package console

import (
	"fmt"
	"strings"
	"time"
)

// The window for the full reads DBTrail starts on its own (#3441).
//
// A full read takes the same global lock as the first snapshot (FLUSH TABLES
// WITH READ LOCK, or LOCK INSTANCE FOR BACKUP) and keeps consistent-snapshot
// transactions open for as long as it reads. The schedule starts one on its
// own for several reasons: the update measured as clearly dearer, an index
// that may be missing changes, a first or unreadable previous snapshot, a
// failed update, tables created since the previous snapshot, and tables an
// update refused that a read of their own fixes (that read takes the same
// global lock: stageReread accepts only ftwrl or lock-all). A server's
// BackupSchedule.FullReadsBetween keeps all of those to a stretch of the UTC
// day. Outside it, a slot that would take one updates from the recorded
// changes when an update can stand in, and is skipped with the reason
// otherwise; the full read waits for the first slot inside the window.
//
// A full read somebody asked for is not held: snapshot run, Read database
// now (both go through the API, not through the schedule loop), and the
// schedule's own full-read timetable (FullEvery).

// FullReadWindow is a validated window. The zero value is no window: every
// hour is allowed, which is what a schedule without one has always done.
type FullReadWindow struct {
	// Start and End are offsets from midnight UTC. End is exclusive and may
	// be 24h (the whole day); Start > End wraps midnight.
	Start, End time.Duration
	Set        bool
}

const fullReadWindowGrammar = "use HH:MM-HH:MM in UTC, e.g. 02:00-05:00"

// ParseFullReadWindow parses "HH:MM-HH:MM" (UTC). Empty, or only spaces, is
// no window. 24:00 is accepted as an end only, so the whole day is
// 00:00-24:00; a window that starts where it ends is refused, since it reads
// as either nothing or everything.
func ParseFullReadWindow(s string) (FullReadWindow, error) {
	raw := strings.TrimSpace(s)
	if raw == "" {
		return FullReadWindow{}, nil
	}
	if strings.ContainsAny(raw, "\r\n") {
		return FullReadWindow{}, fmt.Errorf("%q is not a window; %s", raw, fullReadWindowGrammar)
	}
	from, to, ok := strings.Cut(raw, "-")
	if !ok || strings.Contains(to, "-") || strings.TrimSpace(from) == "" || strings.TrimSpace(to) == "" {
		return FullReadWindow{}, fmt.Errorf("%q is not a window; %s", raw, fullReadWindowGrammar)
	}
	start, err := parseClockTime(from)
	if err != nil {
		return FullReadWindow{}, fmt.Errorf("%q is not a window: its start %w", raw, err)
	}
	var end time.Duration
	if strings.TrimSpace(to) == "24:00" {
		end = 24 * time.Hour
	} else if end, err = parseClockTime(to); err != nil {
		return FullReadWindow{}, fmt.Errorf("%q is not a window: its end %w", raw, err)
	}
	if start == end {
		return FullReadWindow{}, fmt.Errorf("%q starts and ends at the same time; for the whole day use 00:00-24:00, or clear the window", raw)
	}
	return FullReadWindow{Start: start, End: end, Set: true}, nil
}

// String is the window as stored: HH:MM-HH:MM, "" for none.
func (w FullReadWindow) String() string {
	if !w.Set {
		return ""
	}
	return formatClockTime(w.Start) + "-" + windowEnd(w.End)
}

func windowEnd(d time.Duration) string {
	if d == 24*time.Hour {
		return "24:00"
	}
	return formatClockTime(d)
}

// Words is the window in a sentence: "between 02:00 and 05:00 UTC".
func (w FullReadWindow) Words() string {
	return "between " + formatClockTime(w.Start) + " and " + windowEnd(w.End) + " UTC"
}

// Allows reports whether a full read may start at t. No window allows every
// instant.
func (w FullReadWindow) Allows(t time.Time) bool {
	if !w.Set {
		return true
	}
	t = t.UTC()
	clock := time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute +
		time.Duration(t.Second())*time.Second + time.Duration(t.Nanosecond())
	if w.Start < w.End {
		return clock >= w.Start && clock < w.End
	}
	// Wraps midnight: 22:00-03:00 is 22:00 to midnight and midnight to 03:00.
	return clock >= w.Start || clock < w.End
}

// NextFullReadSlot is the first slot of the schedule at or after now that
// falls inside its window: where a full read the window held back is taken.
// Zero when no slot of the schedule ever falls inside it. Without a window
// it is the slot at or after now.
//
// The slots of a schedule land on a fixed set of times of day: At plus
// multiples of gcd(Every, 24h), so 1440/gcd slots in a row cover all of them
// (an interval that does not divide a day, 36h, alternates 00:00 and 12:00).
func (p ParsedBackupSchedule) NextFullReadSlot(now time.Time) time.Time {
	if p.Every <= 0 {
		return time.Time{}
	}
	slot := p.SlotAtOrBefore(now)
	if slot.Before(now) {
		slot = slot.Add(p.Every)
	}
	steps := int(24*time.Hour/gcdDuration(p.Every, 24*time.Hour)) + 1
	for range steps {
		if p.FullReads.Allows(slot) {
			return slot
		}
		slot = slot.Add(p.Every)
	}
	return time.Time{}
}

func gcdDuration(a, b time.Duration) time.Duration {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// fullReadWindowNeverMet is the save refusal for a window no slot of the
// schedule falls in: the full reads it holds back would never start.
func fullReadWindowNeverMet(sched BackupSchedule, p ParsedBackupSchedule) error {
	if !p.FullReads.Set || !p.NextFullReadSlot(scheduleEpoch).IsZero() {
		return nil
	}
	return fmt.Errorf("full reads between: no run of this schedule (every %s at %s UTC) starts %s, so a full read DBTrail starts on its own could never start; widen the window, move the time of the runs, or clear the window",
		strings.TrimSpace(sched.Every), formatClockTime(p.At), p.FullReads.Words())
}

// FullReadWaitingPrefix starts the why of a slot whose full read the window
// held back (FullReadWaitingWhy), so BackupWhyCode can tell it apart.
const FullReadWaitingPrefix = "a full read is waiting for "

// BackupWhyCodeFullReadWaiting is BackupWhyCode's code for those whys.
const BackupWhyCodeFullReadWaiting = "full_read_waiting"

// FullReadWindowLead starts every sentence that says the window held a full
// read back. The page matches it (fullReadWindowText in app.js, pinned by a
// test fed these texts).
const FullReadWindowLead = "DBTrail starts full reads on its own only "

// FullReadWait is a full read the window held back: the slot it waits for
// (zero when no slot of the schedule falls inside the window) and why it is
// needed, as a stable phrase with no numbers in it, so a stretch of skipped
// slots keeps one record in the run history (AppendSkip).
type FullReadWait struct {
	Until time.Time
	Cause string
}

// whenWords is the slot a held full read waits for, as the reason lines say
// it: the time alone within a day, the date too beyond that.
func whenWords(until, now time.Time) string {
	if until.Sub(now) < 24*time.Hour {
		return until.UTC().Format("15:04") + " UTC"
	}
	return until.UTC().Format("2006-01-02 15:04") + " UTC"
}

// fullReadWaitClause is the head every held reason shares.
func fullReadWaitClause(win FullReadWindow, until, now time.Time) string {
	if until.IsZero() {
		return FullReadWaitingPrefix + "a run inside its window, and no run of this schedule starts there: " + FullReadWindowLead + win.Words()
	}
	return FullReadWaitingPrefix + whenWords(until, now) + ": " + FullReadWindowLead + win.Words()
}

// FullReadAllowedAfter is the reason a full read the loop would start after
// an update (in place of a failed one, or to include new tables) is held
// back: the window and when the next one may start. It carries the words the
// page already keys on for a full read held until a time ("the next one is
// allowed after"), which tell the operator the first update after that time
// takes it.
func FullReadAllowedAfter(win FullReadWindow, until time.Time) string {
	if until.IsZero() {
		return FullReadWindowLead + win.Words() + ", and no run of this schedule starts in that window, so none starts until the window or the schedule changes"
	}
	return FullReadWindowLead + win.Words() + "; the next one is allowed after " + until.UTC().Format("2006-01-02 15:04") + " UTC"
}

// IsFullReadWaiting reports whether why is a held full read's why.
func IsFullReadWaiting(why string) bool {
	return strings.HasPrefix(why, FullReadWaitingPrefix)
}

// stableFullCause is why a full read was chosen, without the numbers that
// move at every slot (events, estimates, ages): the run history keeps one
// record for a stretch of slots skipped for the same reason only when the
// reason is the same text.
func stableFullCause(why string) string {
	switch BackupWhyCode(why) {
	case "window_measured":
		return BackupWhyWindowPrefix
	case "window_age":
		return BackupWhyIndexDoubtPrefix
	case "previous_unreadable":
		return BackupWhyUnreadablePrefix
	case "first_backup":
		// Read after "because": the constant is a noun phrase.
		return "there is " + BackupWhyFirstBackup
	}
	return why
}

// HoldFullReadForWindow applies the schedule's window to the method a slot
// at `at` would use (ChooseBackupMethodAt's answer). Every full read that
// answer names is one DBTrail chose on its own: the full-read timetable and
// the reads a person asks for never come through here. Inside the window, or
// without one, the answer stands. Outside it:
//
//   - a full read chosen because the update was measured as clearly dearer
//     (window_measured) becomes that update: it is slower, and it is what
//     the schedule would run anyway if a full read could not start;
//   - any other full read becomes no run at all (BackupMethodSkip): its
//     cause is one an update cannot settle (there is nothing to update, the
//     previous snapshot cannot be read, the index may be missing changes, the
//     server cannot be updated at all).
//
// The returned wait is zero when nothing was held.
func HoldFullReadForWindow(p ParsedBackupSchedule, at time.Time, method, why string) (string, string, FullReadWait) {
	if method != BackupMethodFull || p.FullReads.Allows(at) {
		return method, why, FullReadWait{}
	}
	wait := FullReadWait{Until: p.NextFullReadSlot(at), Cause: stableFullCause(why)}
	head := fullReadWaitClause(p.FullReads, wait.Until, at) + "; the full read is needed because " + wait.Cause
	if BackupWhyCode(why) == "window_measured" {
		return BackupMethodRefresh, head + ", and until then the copy is updated from the recorded changes", wait
	}
	return BackupMethodSkip, head + ", and an update from the recorded changes cannot stand in for it, so no snapshot is made at this slot", wait
}
