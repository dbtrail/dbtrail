package consoleapp

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

// #3441 in the terminal: `snapshot schedule --full-reads-between` and what
// `snapshot status` says about a full read that waits. The reasons are built
// by the daemon's own functions, as the daemon would send them.

const putSched = "PUT /api/servers/id1/backup-schedule"

func TestScheduleChangeFromFlags_3441(t *testing.T) {
	for _, c := range []struct {
		every     string
		off       bool
		fullReads string
		set, any  bool
		err       string
		want      string // the window sent, "<nil>" when not sent
	}{
		{every: "1h", want: "<nil>"},
		{fullReads: " 02:00-05:00 ", set: true, want: "02:00-05:00"},
		{every: "5m", fullReads: "22:00-03:00", set: true, want: "22:00-03:00"},
		{any: true, want: ""},
		{off: true, want: "<nil>"},
		{set: true, err: "--full-reads-between needs a window such as 02:00-05:00 (UTC); to remove the window, use --full-reads-any-time"},
		{fullReads: "   ", set: true, err: "to remove the window, use --full-reads-any-time"},
		{fullReads: "02:00-05:00", set: true, any: true, err: "give one of them"},
		{off: true, fullReads: "02:00-05:00", set: true, err: "--off stops the updates"},
		{off: true, every: "1h", err: "--off stops the updates"},
		{err: "--full-reads-between to set when DBTrail may read every table again on its own"},
	} {
		ch, err := scheduleChangeFromFlags(c.every, c.off, c.fullReads, c.set, c.any)
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("%+v: err = %v, want %q", c, err, c.err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%+v: %v", c, err)
			continue
		}
		got := "<nil>"
		if ch.FullReads != nil {
			got = *ch.FullReads
		}
		if got != c.want {
			t.Errorf("%+v: window sent = %q, want %q", c, got, c.want)
		}
	}
}

func TestSnapshotScheduleFullReads_3441(t *testing.T) {
	window := func(w string) *string { return &w }
	saved := map[string]any{"schedule": map[string]any{"every": "5m", "at": "00:15", "runnable": true}, "default_on_first": false}

	t.Run("the window alone keeps the interval and its time", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		twoServers(d)
		d.on(schedPath, 200, saved)
		d.on(putSched, 200, map[string]any{"schedule": map[string]any{"every": "5m", "full_reads_between": "02:00-05:00"}})
		var out bytes.Buffer
		if err := runSnapshotScheduleChange(context.Background(), c, "shop", scheduleChange{FullReads: window("02:00-05:00")}, &out); err != nil {
			t.Fatal(err)
		}
		body := d.bodies[putSched]
		if body["every"] != "5m" || body["at"] != "00:15" || body["full_reads_between"] != "02:00-05:00" {
			t.Fatalf("PUT body = %v", body)
		}
		t.Logf("\n%s", out.String())
		want := "DBTrail starts a full read on its own only between 02:00 and 05:00 UTC. Outside that, the copy is updated from the recorded changes, or the run is skipped, " +
			"and the full read waits for the first run inside it. A full read you ask for (snapshot run, Read database now) starts when you ask.\n"
		if out.String() != want {
			t.Fatalf("output = %q\nwant %q", out.String(), want)
		}
	})
	t.Run("with --every, no read of the schedule first", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		twoServers(d)
		d.on(putSched, 200, map[string]any{"schedule": map[string]any{"every": "1h", "full_reads_between": "22:00-03:00"}})
		var out bytes.Buffer
		if err := runSnapshotScheduleChange(context.Background(), c, "shop", scheduleChange{Every: "1h", FullReads: window("22:00-03:00")}, &out); err != nil {
			t.Fatal(err)
		}
		if body := d.bodies[putSched]; body["every"] != "1h" || body["full_reads_between"] != "22:00-03:00" {
			t.Fatalf("PUT body = %v", body)
		}
		mustHave(t, out.String(), "The copy of \"shop\" is updated every hour.\n", "only between 22:00 and 03:00 UTC")
	})
	t.Run("--full-reads-any-time removes it", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		twoServers(d)
		d.on(schedPath, 200, saved)
		d.on(putSched, 200, map[string]any{"schedule": map[string]any{"every": "5m"}})
		var out bytes.Buffer
		if err := runSnapshotScheduleChange(context.Background(), c, "shop", scheduleChange{FullReads: window("")}, &out); err != nil {
			t.Fatal(err)
		}
		if v, ok := d.bodies[putSched]["full_reads_between"]; !ok || v != "" {
			t.Fatalf("PUT body = %v, want the window sent empty", d.bodies[putSched])
		}
		if out.String() != "DBTrail may start a full read on its own at any hour.\n" {
			t.Fatalf("output = %q", out.String())
		}
	})
	t.Run("--every alone leaves the window out of the request", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		twoServers(d)
		d.on(putSched, 200, map[string]any{"schedule": map[string]any{"every": "1h", "full_reads_between": "02:00-05:00"}})
		var out bytes.Buffer
		if err := runSnapshotSchedule(context.Background(), c, "shop", "1h", &out); err != nil {
			t.Fatal(err)
		}
		if _, sent := d.bodies[putSched]["full_reads_between"]; sent {
			t.Fatalf("PUT body = %v: the window was sent and would replace the saved one", d.bodies[putSched])
		}
		mustLack(t, out.String(), "full read")
	})
	t.Run("an invalid window is the daemon's refusal", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		twoServers(d)
		d.on(schedPath, 200, saved)
		_, perr := console.BackupSchedule{Every: "5m", FullReadsBetween: "2am-5am"}.Parse()
		d.on(putSched, 400, map[string]any{"error": perr.Error()})
		err := runSnapshotScheduleChange(context.Background(), c, "shop", scheduleChange{FullReads: window("2am-5am")}, io.Discard)
		t.Logf("%v", err)
		if err == nil || !strings.Contains(err.Error(), `full reads between: "2am-5am" is not a window`) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("an older daemon drops the field: not saved", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		twoServers(d)
		d.on(schedPath, 200, saved)
		d.on(putSched, 200, map[string]any{"schedule": map[string]any{"every": "5m"}})
		err := runSnapshotScheduleChange(context.Background(), c, "shop", scheduleChange{FullReads: window("02:00-05:00")}, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "did not keep it") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("no schedule: says how to set both", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		twoServers(d)
		d.on(schedPath, 200, noSchedule(false))
		err := runSnapshotScheduleChange(context.Background(), c, "shop", scheduleChange{FullReads: window("02:00-05:00")}, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "snapshot schedule shop --every 5m --full-reads-between 02:00-05:00") {
			t.Fatalf("err = %v", err)
		}
		for _, k := range d.calls {
			if strings.HasPrefix(k, "PUT") {
				t.Fatalf("a schedule was saved: %v", d.calls)
			}
		}
	})
}

func TestSnapshotStatusFullReadWaiting_3441(t *testing.T) {
	p, _ := console.BackupSchedule{Every: "5m", FullReadsBetween: "02:00-05:00"}.Parse()
	slot := time.Date(2026, 12, 2, 15, 10, 0, 0, time.UTC)
	_, updateWhy, wait := console.HoldFullReadForWindow(p, slot, console.BackupMethodFull,
		console.BackupWhyWindowPrefix+": 17,000,000 events since the previous snapshot would take about 1h 11m to apply")
	_, skipWhy, _ := console.HoldFullReadForWindow(p, slot, console.BackupMethodFull, console.BackupWhyFirstBackup)
	until := wait.Until.Format(time.RFC3339)

	t.Run("the update runs while the full read waits", func(t *testing.T) {
		out, err := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"full_reads_between": "02:00-05:00",
			"next_run": "2026-12-02T15:10:00Z", "next_method": "refresh", "next_method_why": updateWhy, "next_method_why_code": "full_read_waiting",
			"full_read_waiting": true, "full_read_waiting_for": until, "full_read_waiting_why": wait.Cause}))
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("\n%s", out)
		want := "shop: the last read ended well at 2026-12-02T14:00:00Z: 4 tables.\n" +
			"Updates: every 5 minutes, from the recorded changes.\n" +
			"  Full reads DBTrail starts on its own: only between 02:00 and 05:00 UTC.\n" +
			"  No scheduled update has run yet.\n" +
			"  Next update: 2026-12-02T15:10:00Z (in 3 minutes), from the recorded changes.\n" +
			"  A full read is waiting for 02:00 UTC (in 10 hours). DBTrail starts full reads on its own only between 02:00 and 05:00 UTC. " +
			"It is needed because an update from the recorded changes would take longer than a full read.\n"
		if out != want {
			t.Errorf("output:\n%s\nwant:\n%s", out, want)
		}
	})
	t.Run("the slot is skipped while the full read waits", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"full_reads_between": "02:00-05:00",
			"next_run": "2026-12-02T15:10:00Z", "next_method": "skip", "next_method_why": skipWhy, "next_method_why_code": "full_read_waiting",
			"full_read_waiting": true, "full_read_waiting_for": until, "full_read_waiting_why": "there is " + console.BackupWhyFirstBackup,
			"last_skipped": map[string]any{"at": "2026-12-02T15:05:00Z", "reason": skipWhy}}))
		t.Logf("\n%s", out)
		mustHave(t, out,
			"  Skipped: 2026-12-02T15:05:00Z (2 minutes ago): a full read is waiting for 02:00 UTC: DBTrail starts full reads on its own only between 02:00 and 05:00 UTC; the full read is needed because there is no previous snapshot to update, and an update from the recorded changes cannot stand in for it, so no snapshot is made at this slot.\n",
			"  Next update: 2026-12-02T15:10:00Z (in 3 minutes), no new snapshot as things stand: the full read it needs waits for its window, and an update cannot stand in for it.\n",
			"  A full read is waiting for 02:00 UTC (in 10 hours). DBTrail starts full reads on its own only between 02:00 and 05:00 UTC. It is needed because there is no previous snapshot to update.\n")
	})
	t.Run("no run starts inside the window", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"full_reads_between": "02:00-05:00",
			"next_run": "2026-12-02T15:10:00Z", "next_method": "refresh",
			"full_read_waiting": true, "full_read_waiting_why": console.BackupWhyFoldRefusedPrefix}))
		t.Logf("\n%s", out)
		mustHave(t, out, "  A full read is waiting, and no run of this schedule starts inside its window, so it does not start until the window or the schedule changes. DBTrail starts full reads on its own only between 02:00 and 05:00 UTC. It is needed because the update from the recorded changes was refused.\n")
	})
	t.Run("a window and nothing waiting", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"full_reads_between": "22:00-03:00",
			"next_run": "2026-12-02T15:10:00Z", "next_method": "refresh"}))
		mustHave(t, out, "  Full reads DBTrail starts on its own: only between 22:00 and 03:00 UTC.\n")
		mustLack(t, out, "waiting")
	})
	t.Run("no window: nothing said", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"next_run": "2026-12-02T15:10:00Z", "next_method": "refresh"}))
		mustLack(t, out, "Full reads", "waiting")
	})
}
