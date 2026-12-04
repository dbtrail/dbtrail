package consoleapp

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// #3497: an update refused because capture moved to another server is cured
// by a full read, which starts the copy in the new server's numbering. The
// daily cap on full reads in place of failed updates and the stop after the
// same refusal right after a full read (#2006) are for causes a full read
// does not cure; applied to a move, they left the copy unpublished for up
// to a day. The rule: when capture recorded a change of server (a newer
// server change number) since the last full read this schedule took, the
// refused update gets its full read, whatever the cap and the stop say. A
// source whose server never changes records none, and keeps every rule as
// it was.

func serverMovedRefusal(table string) reconstruct.TableFailure {
	return reconstruct.TableFailure{Schema: "demo", Table: table,
		Err: fmt.Errorf("demo.%s: %w: capture left the server the snapshot was read with", table, reconstruct.ErrBinlogRenumbered)}
}

// stubServerChange makes the index report change as its newest server
// change, and counts the reads.
func stubServerChange(t *testing.T) (set func(uint64), reads func() int) {
	t.Helper()
	var mu sync.Mutex
	var change uint64
	n := 0
	prev := serverChangeOf
	t.Cleanup(func() { serverChangeOf = prev })
	serverChangeOf = func(string) (uint64, bool) {
		mu.Lock()
		defer mu.Unlock()
		n++
		return change, true
	}
	return func(c uint64) { mu.Lock(); change = c; mu.Unlock() },
		func() int { mu.Lock(); defer mu.Unlock(); return n }
}

func TestBackupScheduler_aNewServerChangeGetsItsFullReadDespiteTheCapAndTheStop_3497(t *testing.T) {
	refuseWith(t, func() []reconstruct.TableFailure { return []reconstruct.TableFailure{serverMovedRefusal("orders")} })
	b, reg, sup := newScheduleFixture(t, true)
	setChange, _ := stubServerChange(t)
	reads := stubFullReads(t, sup)
	e := addScheduled(t, reg, true)
	b.tick(context.Background(), time.Date(2026, 8, 28, 8, 0, 5, 0, time.UTC))

	setChange(1)
	slotAt(t, b, e.ID, 9)
	if reads.count() != 1 {
		t.Fatalf("first refusal: %d full reads, want 1", reads.count())
	}
	// The same refusal right after it, with no server change since: the
	// stop of #2006 holds, as before.
	st := slotAt(t, b, e.ID, 10)
	if reads.count() != 1 || st.LastFallbackStoppedAt == "" {
		t.Fatalf("no new server change: reads %d, state %+v; want the stop", reads.count(), st)
	}
	// Capture moved again (the writer went away and came back): a full read,
	// although the cap allows one a day and the stop is in force.
	setChange(3)
	st = slotAt(t, b, e.ID, 11)
	if reads.count() != 2 || st.LastFallbackStoppedAt != "" {
		t.Fatalf("a new server change: reads %d, state %+v; want a second full read", reads.count(), st)
	}
	// Nothing new after that read: no third one.
	slotAt(t, b, e.ID, 12)
	if reads.count() != 2 {
		t.Fatalf("no change since the last full read: %d full reads, want 2", reads.count())
	}
}

// Seen on a real cluster: the writer moved to a node that was down, and the
// full read taken for that move failed (the source did not answer through
// the proxy). The move is read in full only once a full read goes through:
// a failed one does not use it up, so the next refused update tries again
// whatever the cap says, instead of leaving the copy where it was for a day.
func TestBackupScheduler_aFailedFullReadDoesNotUseUpTheMove_3497(t *testing.T) {
	refuseWith(t, func() []reconstruct.TableFailure { return []reconstruct.TableFailure{serverMovedRefusal("orders")} })
	b, reg, sup := newScheduleFixture(t, true)
	setChange, _ := stubServerChange(t)
	reads := stubFullReads(t, sup)
	e := addScheduled(t, reg, true)
	b.tick(context.Background(), time.Date(2026, 8, 28, 8, 0, 5, 0, time.UTC))

	setChange(1)
	slotAt(t, b, e.ID, 9) // a first refusal, read in full
	setChange(2)
	reads.mu.Lock()
	reads.fail = true
	reads.mu.Unlock()
	slotAt(t, b, e.ID, 10) // a move; its full read fails
	if reads.count() != 2 {
		t.Fatalf("the move's full read was not tried: %d attempts, want 2", reads.count())
	}
	reads.mu.Lock()
	reads.fail = false
	reads.mu.Unlock()
	slotAt(t, b, e.ID, 11) // no new move: the failed read did not use it up
	if reads.count() != 3 {
		t.Fatalf("after a failed full read for a move: %d attempts, want 3 (the read is tried again)", reads.count())
	}
	slotAt(t, b, e.ID, 12) // that read went through: nothing more
	if reads.count() != 3 {
		t.Fatalf("after the move was read in full: %d attempts, want 3", reads.count())
	}
}

// A source whose server never changes (no change recorded, 0): the cap and
// the stop work exactly as before.
func TestBackupScheduler_noServerChangeKeepsTheCapAndTheStop_3497(t *testing.T) {
	refuseWith(t, func() []reconstruct.TableFailure { return []reconstruct.TableFailure{serverMovedRefusal("orders")} })
	b, reg, sup := newScheduleFixture(t, true)
	setChange, _ := stubServerChange(t)
	setChange(0)
	reads := stubFullReads(t, sup)
	e := addScheduled(t, reg, true)
	b.tick(context.Background(), time.Date(2026, 8, 28, 8, 0, 5, 0, time.UTC))
	for h := 9; h <= 12; h++ {
		slotAt(t, b, e.ID, h)
	}
	if reads.count() != 1 {
		t.Fatalf("no server change: %d full reads over four refused slots, want 1", reads.count())
	}
}

// After a restart nothing says which change the last full read saw: a
// refusal with any change on record gets one full read, then the number is
// known and the rules apply again.
func TestBackupScheduler_afterARestartOneFullReadThenTheRules_3497(t *testing.T) {
	refuseWith(t, func() []reconstruct.TableFailure { return []reconstruct.TableFailure{serverMovedRefusal("orders")} })
	b, reg, sup := newScheduleFixture(t, true)
	setChange, _ := stubServerChange(t)
	setChange(5)
	reads := stubFullReads(t, sup)
	e := addScheduled(t, reg, true)
	b.tick(context.Background(), time.Date(2026, 8, 28, 8, 0, 5, 0, time.UTC))
	for h := 9; h <= 11; h++ {
		slotAt(t, b, e.ID, h)
	}
	if reads.count() != 1 {
		t.Fatalf("%d full reads, want 1", reads.count())
	}
}
