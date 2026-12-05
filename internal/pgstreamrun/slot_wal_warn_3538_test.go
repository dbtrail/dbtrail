package pgstreamrun

import (
	"bytes"
	"database/sql"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/pgcapture"
)

// slotAt is a reading of an existing slot. safe < 0 means safe_wal_size is
// NULL (max_slot_wal_keep_size = -1, or a lost slot).
func slotAt(walStatus string, retained, safe int64) pgcapture.SlotHealth {
	h := pgcapture.SlotHealth{Exists: true, Active: true, WalStatus: walStatus, RetainedBytes: retained}
	if safe >= 0 {
		h.SafeWalSize = sql.NullInt64{Int64: safe, Valid: true}
	}
	return h
}

// walWarnLog collects what a slotWALWarner writes, one line per record.
type walWarnLog struct{ buf bytes.Buffer }

func (l *walWarnLog) logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&l.buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func (l *walWarnLog) lines() []string {
	s := strings.TrimSpace(l.buf.String())
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func (l *walWarnLog) count(level string) int {
	n := 0
	for _, line := range l.lines() {
		if strings.Contains(line, "level="+level+" ") {
			n++
		}
	}
	return n
}

const gib = int64(1) << 30

// Every case of #3538, one reading after another, each with what the log
// must have gained.
func TestSlotWALWarner_3538(t *testing.T) {
	t0 := time.Date(2026, 12, 5, 13, 40, 0, 0, time.UTC)
	type step struct {
		slot       pgcapture.SlotHealth
		after      time.Duration // since t0
		warn, info int           // lines this step adds
		has        []string      // text the step's lines must hold
		hasNot     []string
	}
	cases := []struct {
		name  string
		steps []step
	}{
		{"reserved says nothing", []step{
			{slot: slotAt("reserved", 1<<20, 40*gib)},
			{slot: slotAt("reserved", 1<<20, 40*gib), after: time.Hour},
		}},
		{"a slot that has not reserved WAL yet says nothing", []step{
			{slot: slotAt("", 0, -1)},
		}},
		{"extended warns once with what the slot holds and what is left", []step{
			{slot: slotAt("extended", 12*gib, 3*gib), warn: 1,
				has: []string{"wal_status=extended", `retained_wal="12.0 GiB"`, `left_before_limit="3.0 GiB"`, "max_slot_wal_keep_size", "lost", `slot=bintrail_a`}},
			{slot: slotAt("extended", 13*gib, 2*gib), after: 30 * time.Second},
			{slot: slotAt("extended", 14*gib, gib), after: slotWALWarnEvery - time.Second},
		}},
		{"extended warns again once the window has passed", []step{
			{slot: slotAt("extended", 12*gib, 3*gib), warn: 1},
			{slot: slotAt("extended", 14*gib, gib), after: slotWALWarnEvery, warn: 1, has: []string{`retained_wal="14.0 GiB"`}},
		}},
		{"unreserved warns at once, inside the window", []step{
			{slot: slotAt("extended", 12*gib, 3*gib), warn: 1},
			{slot: slotAt("unreserved", 16*gib, 0), after: 30 * time.Second, warn: 1,
				has: []string{"wal_status=unreserved", "next checkpoint", "lost"}, hasNot: []string{"left_before_limit"}},
			{slot: slotAt("unreserved", 17*gib, 0), after: time.Minute},
		}},
		{"from unreserved back to extended inside the window says nothing", []step{
			{slot: slotAt("unreserved", 16*gib, 0), warn: 1},
			{slot: slotAt("extended", 10*gib, gib), after: time.Minute},
		}},
		{"lost warns at once, inside the window", []step{
			{slot: slotAt("unreserved", 16*gib, 0), warn: 1},
			{slot: slotAt("lost", 0, -1), after: 30 * time.Second, warn: 1, has: []string{"wal_status=lost", "cannot resume"}},
		}},
		{"no limit: the slot is not lost, the source's disk fills", []step{
			{slot: slotAt("extended", 12*gib, -1), warn: 1,
				has: []string{"max_slot_wal_keep_size is -1", "disk"}, hasNot: []string{"left_before_limit", "slot is lost"}},
		}},
		{"an unknown wal_status warns", []step{
			{slot: slotAt("frozen", gib, -1), warn: 1, has: []string{"wal_status=frozen"}},
		}},
		{"back to reserved says so once", []step{
			{slot: slotAt("extended", 12*gib, 3*gib), warn: 1},
			{slot: slotAt("reserved", gib, 40*gib), after: time.Minute, info: 1, has: []string{"wal_status=reserved", `retained_wal="1.0 GiB"`}},
			{slot: slotAt("reserved", gib, 40*gib), after: 2 * time.Minute},
		}},
		{"flapping at the limit is held to the window", []step{
			{slot: slotAt("extended", 12*gib, 3*gib), warn: 1},
			{slot: slotAt("reserved", gib, 40*gib), after: time.Minute, info: 1},
			{slot: slotAt("extended", 12*gib, 3*gib), after: 2 * time.Minute},
			{slot: slotAt("reserved", gib, 40*gib), after: 3 * time.Minute},
			{slot: slotAt("extended", 12*gib, 3*gib), after: slotWALWarnEvery, warn: 1},
		}},
		{"a reading that did not find the slot changes nothing", []step{
			{slot: slotAt("extended", 12*gib, 3*gib), warn: 1},
			{slot: pgcapture.SlotHealth{}, after: time.Minute},
			{slot: slotAt("extended", 12*gib, 3*gib), after: 2 * time.Minute},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var w slotWALWarner
			var log walWarnLog
			logger := log.logger()
			for i, s := range tc.steps {
				before := len(log.lines())
				warnBefore, infoBefore := log.count("WARN"), log.count("INFO")
				w.observe(s.slot, "bintrail_a", t0.Add(s.after), logger)
				added := strings.Join(log.lines()[before:], "\n")
				if got := log.count("WARN") - warnBefore; got != s.warn {
					t.Errorf("step %d (%s): %d WARN lines, want %d:\n%s", i, s.slot.WalStatus, got, s.warn, added)
				}
				if got := log.count("INFO") - infoBefore; got != s.info {
					t.Errorf("step %d (%s): %d INFO lines, want %d:\n%s", i, s.slot.WalStatus, got, s.info, added)
				}
				for _, want := range s.has {
					if !strings.Contains(added, want) {
						t.Errorf("step %d (%s): %q missing from:\n%s", i, s.slot.WalStatus, want, added)
					}
				}
				for _, bad := range s.hasNot {
					if strings.Contains(added, bad) {
						t.Errorf("step %d (%s): %q should not be in:\n%s", i, s.slot.WalStatus, bad, added)
					}
				}
			}
		})
	}
}

// The lines as they are written, with realistic numbers: printed with -v,
// so the text is read from what the code writes.
func TestSlotWALWarner_3538_text(t *testing.T) {
	var w slotWALWarner
	var log walWarnLog
	logger := log.logger()
	t0 := time.Date(2026, 12, 5, 13, 40, 0, 0, time.UTC)
	w.observe(slotAt("extended", 9_663_676_416, 1_073_741_824), "bintrail_tpcc_a", t0, logger)
	w.observe(slotAt("unreserved", 10_871_635_968, -134_217_728), "bintrail_tpcc_a", t0.Add(50*time.Minute), logger)
	w.observe(slotAt("reserved", 268_435_456, 10_737_418_240), "bintrail_tpcc_a", t0.Add(70*time.Minute), logger)
	w2 := slotWALWarner{}
	w2.observe(slotAt("extended", 9_663_676_416, -1), "bintrail_tpcc_a", t0, logger)
	if n := len(log.lines()); n != 4 {
		t.Fatalf("%d lines, want 4:\n%s", n, log.buf.String())
	}
	t.Logf("\n%s", log.buf.String())
}

// One's loop names the slot in the warning: the state it starts from carries
// the configured slot's name, on a first run and on a resumed one.
func TestNewRunStateNamesTheSlot_3538(t *testing.T) {
	cfg := Config{SlotName: "bintrail_tpcc_a", ServerID: 7}
	for _, saved := range []*pgStreamState{nil, {eventsIndexed: 3}} {
		st := newRunState(cfg, 42, saved, nil, "owner")
		if st.slotName != "bintrail_tpcc_a" || st.serverID != 7 || st.lsn != 42 || st.resumed != (saved != nil) {
			t.Errorf("saved=%v: %+v", saved != nil, st)
		}
	}
}
