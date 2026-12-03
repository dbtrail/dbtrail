package console

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// #3441: a window of the UTC day for the full reads DBTrail starts on its
// own. The edge cases are written first: empty, spaces, a single-digit hour,
// a window across midnight, the whole day, a window that starts where it
// ends, more than one line, a missing half, an hour out of range.

func TestParseFullReadWindow_3441(t *testing.T) {
	h := func(n int) time.Duration { return time.Duration(n) * time.Hour }
	for _, c := range []struct {
		in         string
		start, end time.Duration
		set        bool
		stored     string
		err        string
	}{
		{in: "", set: false},
		{in: "   ", set: false},
		{in: "02:00-05:00", start: h(2), end: h(5), set: true, stored: "02:00-05:00"},
		{in: " 2:00 - 5:30 ", start: h(2), end: h(5) + 30*time.Minute, set: true, stored: "02:00-05:30"},
		{in: "22:00-03:00", start: h(22), end: h(3), set: true, stored: "22:00-03:00"},
		{in: "00:00-24:00", start: 0, end: h(24), set: true, stored: "00:00-24:00"},
		{in: "23:00-24:00", start: h(23), end: h(24), set: true, stored: "23:00-24:00"},
		{in: "02:00-05:00\n", start: h(2), end: h(5), set: true, stored: "02:00-05:00"}, // trailing newline is space
		{in: "02:00-02:00", err: "starts and ends at the same time; for the whole day use 00:00-24:00"},
		{in: "00:00-00:00", err: "starts and ends at the same time"},
		{in: "02:00", err: "use HH:MM-HH:MM in UTC"},
		{in: "02:00-", err: "use HH:MM-HH:MM in UTC"},
		{in: "-05:00", err: "use HH:MM-HH:MM in UTC"},
		{in: "02:00-05:00-06:00", err: "use HH:MM-HH:MM in UTC"},
		{in: "02:00\n-05:00", err: "use HH:MM-HH:MM in UTC"},
		{in: "25:00-03:00", err: "its start \"25:00\" is not a time of day"},
		{in: "02:00-24:30", err: "its end \"24:30\" is not a time of day"},
		{in: "24:00-05:00", err: "its start \"24:00\" is not a time of day"},
		{in: "2am-5am", err: "is not a time of day"},
	} {
		w, err := ParseFullReadWindow(c.in)
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("%q: err = %v, want one containing %q", c.in, err, c.err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: %v", c.in, err)
			continue
		}
		if w.Set != c.set || w.Start != c.start || w.End != c.end || w.String() != c.stored {
			t.Errorf("%q = %+v (%q), want start %s end %s set %v stored %q", c.in, w, w.String(), c.start, c.end, c.set, c.stored)
		}
	}
}

func TestFullReadWindowAllows_3441(t *testing.T) {
	at := func(hh, mm, ss int) time.Time { return time.Date(2026, 12, 2, hh, mm, ss, 0, time.UTC) }
	must := func(s string) FullReadWindow {
		w, err := ParseFullReadWindow(s)
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	for _, c := range []struct {
		window string
		t      time.Time
		want   bool
	}{
		{"", at(13, 0, 0), true}, // no window: today's behaviour
		{"", at(0, 0, 0), true},
		{"02:00-05:00", at(1, 59, 59), false},
		{"02:00-05:00", at(2, 0, 0), true},
		{"02:00-05:00", at(4, 59, 59), true},
		{"02:00-05:00", at(5, 0, 0), false}, // the end is not inside
		{"22:00-03:00", at(21, 59, 0), false},
		{"22:00-03:00", at(22, 0, 0), true},
		{"22:00-03:00", at(0, 0, 0), true},
		{"22:00-03:00", at(2, 59, 0), true},
		{"22:00-03:00", at(3, 0, 0), false},
		{"22:00-03:00", at(12, 0, 0), false},
		{"00:00-24:00", at(0, 0, 0), true},
		{"00:00-24:00", at(12, 0, 0), true},
		{"00:00-24:00", at(23, 59, 59), true},
	} {
		if got := must(c.window).Allows(c.t); got != c.want {
			t.Errorf("window %q at %s = %v, want %v", c.window, c.t.Format("15:04:05"), got, c.want)
		}
	}
	// Judged in UTC whatever zone the instant carries.
	bogota := time.FixedZone("COT", -5*3600)
	if !must("02:00-05:00").Allows(time.Date(2026, 12, 1, 21, 30, 0, 0, bogota)) {
		t.Error("21:30 in UTC-5 is 02:30 UTC, inside 02:00-05:00")
	}
}

func TestNextFullReadSlot_3441(t *testing.T) {
	parse := func(s BackupSchedule) ParsedBackupSchedule {
		p, err := s.Parse()
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	day := func(d, hh, mm int) time.Time { return time.Date(2026, 12, d, hh, mm, 0, 0, time.UTC) }
	for _, c := range []struct {
		name  string
		sched BackupSchedule
		now   time.Time
		want  time.Time
	}{
		{"hourly, later today", BackupSchedule{Every: "1h", FullReadsBetween: "02:00-05:00"}, day(2, 10, 30), day(3, 2, 0)},
		{"hourly, inside: the next slot", BackupSchedule{Every: "1h", FullReadsBetween: "02:00-05:00"}, day(2, 2, 30), day(2, 3, 0)},
		{"a slot exactly now", BackupSchedule{Every: "1d", At: "03:00", FullReadsBetween: "02:00-05:00"}, day(2, 3, 0), day(2, 3, 0)},
		{"across midnight", BackupSchedule{Every: "5m", FullReadsBetween: "22:00-03:00"}, day(2, 21, 58), day(2, 22, 0)},
		{"whole day", BackupSchedule{Every: "1h", FullReadsBetween: "00:00-24:00"}, day(2, 10, 30), day(2, 11, 0)},
		{"no window", BackupSchedule{Every: "1h"}, day(2, 10, 30), day(2, 11, 0)},
		// 36h from the epoch: ..., 12-01 12:00, 12-03 00:00, 12-04 12:00.
		{"36h drifts onto 12:00", BackupSchedule{Every: "36h", FullReadsBetween: "11:00-13:00"}, day(2, 0, 30), day(4, 12, 0)},
		{"no slot inside", BackupSchedule{Every: "6h", FullReadsBetween: "02:00-05:00"}, day(2, 10, 30), time.Time{}},
		{"daily outside the window", BackupSchedule{Every: "1d", At: "06:00", FullReadsBetween: "02:00-05:00"}, day(2, 10, 30), time.Time{}},
	} {
		got := parse(c.sched).NextFullReadSlot(c.now)
		if !got.Equal(c.want) {
			t.Errorf("%s: NextFullReadSlot = %s, want %s", c.name, got, c.want)
		}
	}
	// The 36h case's fixture: 12-03 00:00 is a slot (outside 11:00-13:00),
	// so the answer skips a real slot rather than landing on the first one.
	if got := parse(BackupSchedule{Every: "36h"}).NextRun(day(2, 0, 30)); !got.Equal(day(3, 0, 0)) {
		t.Fatalf("fixture: the 36h grid's next slot after 12-02 00:30 is %s, want 12-03 00:00", got)
	}
}

func TestBackupScheduleNormalized_keepsTheWindow_3441(t *testing.T) {
	n, err := BackupSchedule{Every: "1h", FullReadsBetween: " 2:00 - 5:00 "}.Normalized()
	if err != nil {
		t.Fatal(err)
	}
	if n.FullReadsBetween != "02:00-05:00" {
		t.Fatalf("Normalized window = %q, want 02:00-05:00", n.FullReadsBetween)
	}
	// The window moves no slot: an edit of it is not a new schedule for the
	// loop (Identity), so it starts no slot silent.
	if a, b := (BackupSchedule{Every: "1h"}).Identity(), n.Identity(); a != b {
		t.Fatalf("Identity changed with the window: %q vs %q", a, b)
	}
	if _, err := (BackupSchedule{Every: "1h", FullReadsBetween: "late"}).Parse(); err == nil ||
		!strings.Contains(err.Error(), "full reads between: ") || !strings.Contains(err.Error(), "HH:MM-HH:MM") {
		t.Fatalf("Parse err = %v, want the field named and the grammar", err)
	}
}

func TestHoldFullReadForWindow_3441(t *testing.T) {
	p, err := BackupSchedule{Every: "1h", FullReadsBetween: "02:00-05:00"}.Parse()
	if err != nil {
		t.Fatal(err)
	}
	outside := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	inside := time.Date(2026, 12, 2, 3, 0, 0, 0, time.UTC)
	measured := func(events string) string {
		return BackupWhyWindowPrefix + ": " + events + " events since the previous snapshot would take about 2h to apply at the measured rate, more than twice and over 30s longer than the last full read, which took 8m"
	}
	doubt := BackupWhyIndexDoubtPrefix + ": " + BackupWhyNothingIndexedWords + " was taken 7h ago, but the source reports transactions the capture's checkpoint does not include"

	// Outside: the measured cut-over becomes the update, and says so.
	m, why, wait := HoldFullReadForWindow(p, outside, BackupMethodFull, measured("17,000,000"))
	t.Logf("update instead: %s", why)
	if m != BackupMethodRefresh || BackupWhyCode(why) != BackupWhyCodeFullReadWaiting || !IsFullReadWaiting(why) {
		t.Fatalf("held cut-over = %s %q", m, why)
	}
	if want := "a full read is waiting for 02:00 UTC: DBTrail starts full reads on its own only between 02:00 and 05:00 UTC; " +
		"the full read is needed because an update from the recorded changes would take longer than a full read, and until then the copy is updated from the recorded changes"; why != want {
		t.Fatalf("why = %q\nwant %q", why, want)
	}
	if !wait.Until.Equal(time.Date(2026, 12, 3, 2, 0, 0, 0, time.UTC)) || wait.Cause != BackupWhyWindowPrefix {
		t.Fatalf("wait = %+v", wait)
	}
	// The numbers move at every slot; the held reason must not, or the run
	// history keeps one record per slot (AppendSkip merges equal reasons).
	if _, why2, _ := HoldFullReadForWindow(p, outside, BackupMethodFull, measured("18,500,000")); why2 != why {
		t.Fatalf("the held reason carries the moving numbers:\n%q\n%q", why, why2)
	}

	// Outside: a cause an update cannot settle is a skip.
	for _, cause := range []string{doubt, BackupWhyFirstBackup, BackupWhyUnreadablePrefix + " from the snapshot destination (throttled), so a full read is taken instead", BackupWhyNoIndex} {
		m, why, wait := HoldFullReadForWindow(p, outside, BackupMethodFull, cause)
		t.Logf("skip: %s", why)
		if m != BackupMethodSkip || !strings.HasSuffix(why, "an update from the recorded changes cannot stand in for it, so no snapshot is made at this slot") || wait.Until.IsZero() {
			t.Fatalf("held %q = %s %q %+v", cause, m, why, wait)
		}
	}

	// Inside the window, without a window, or not a full read: unchanged.
	for _, c := range []struct {
		p      ParsedBackupSchedule
		at     time.Time
		method string
	}{
		{p, inside, BackupMethodFull},
		{ParsedBackupSchedule{Every: time.Hour}, outside, BackupMethodFull},
		{p, outside, BackupMethodRefresh},
		{p, outside, BackupMethodSkip},
	} {
		if m, why, wait := HoldFullReadForWindow(c.p, c.at, c.method, "w"); m != c.method || why != "w" || !wait.Until.IsZero() {
			t.Fatalf("%+v at %s, %s: = %s %q %+v, want it unchanged", c.p.FullReads, c.at, c.method, m, why, wait)
		}
	}

	// No slot ever inside (a file edited by hand): the reason says so.
	p6, _ := BackupSchedule{Every: "6h", FullReadsBetween: "02:00-05:00"}.Parse()
	if _, why, wait := HoldFullReadForWindow(p6, outside, BackupMethodFull, BackupWhyFirstBackup); !wait.Until.IsZero() ||
		!strings.Contains(why, "no run of this schedule starts there") {
		t.Fatalf("never met: %q %+v", why, wait)
	}
	// A wait beyond a day names the date.
	p7, _ := BackupSchedule{Every: "7d", At: "03:00", FullReadsBetween: "02:00-05:00"}.Parse()
	_, why7, w7 := HoldFullReadForWindow(p7, time.Date(2026, 12, 2, 3, 0, 0, 0, time.UTC).Add(-time.Hour*24*2), BackupMethodFull, BackupWhyFirstBackup)
	t.Logf("weekly: %s (%s)", why7, w7.Until)
}

func TestFullReadAllowedAfter_3441(t *testing.T) {
	w, _ := ParseFullReadWindow("22:00-03:00")
	got := FullReadAllowedAfter(w, time.Date(2026, 12, 2, 22, 0, 0, 0, time.UTC))
	if want := "DBTrail starts full reads on its own only between 22:00 and 03:00 UTC; the next one is allowed after 2026-12-02 22:00 UTC"; got != want {
		t.Fatalf("got %q\nwant %q", got, want)
	}
	if !strings.HasPrefix(got, FullReadWindowLead) {
		t.Fatal("the reason does not start with the words the page matches")
	}
}

// The API: saved through the existing PUT, normalized, kept when omitted,
// removed when empty, refused with a clear message when it does not parse or
// when no run of the schedule starts inside it.
func TestBackupScheduleAPI_fullReadsBetween_3441(t *testing.T) {
	srv, id := newScheduleServer(t, &stubScheduleReporter{full: true})
	path := "/api/servers/" + id + "/backup-schedule"
	put := func(body string) (int, *backupScheduleDTO, string) {
		t.Helper()
		rec, raw := doServersReq(t, srv, "PUT", path, body)
		if rec.Code != 200 {
			var e struct {
				Error string `json:"error"`
			}
			if err := json.Unmarshal(raw, &e); err != nil || e.Error == "" {
				t.Fatalf("refusal without an error message: %s", raw)
			}
			return rec.Code, nil, e.Error
		}
		return rec.Code, scheduleOf(t, raw), string(raw)
	}
	stored := func() string {
		e, _ := srv.cm.reg.Get(id)
		if e.BackupSchedule == nil {
			return "<none>"
		}
		return e.BackupSchedule.FullReadsBetween
	}

	if code, got, raw := put(`{"every":"1h","at":"00:00","full_reads_between":" 2:00 - 5:00 "}`); code != 200 || got.FullReadsBetween != "02:00-05:00" {
		t.Fatalf("PUT = %d %s", code, raw)
	}
	if stored() != "02:00-05:00" {
		t.Fatalf("stored %q", stored())
	}
	// Omitted: kept. This is the CLI's --every alone, and a page loaded
	// before an upgrade.
	if code, got, raw := put(`{"every":"30m","at":"00:00"}`); code != 200 || got.FullReadsBetween != "02:00-05:00" || stored() != "02:00-05:00" {
		t.Fatalf("PUT without the field = %d %s, stored %q", code, raw, stored())
	}
	// Across midnight, and the whole day.
	for _, w := range []string{"22:00-03:00", "00:00-24:00"} {
		if code, got, raw := put(`{"every":"30m","at":"00:00","full_reads_between":"` + w + `"}`); code != 200 || got.FullReadsBetween != w {
			t.Fatalf("PUT %s = %d %s", w, code, raw)
		}
	}
	// Empty: removed, which is today's behaviour.
	if code, got, raw := put(`{"every":"30m","at":"00:00","full_reads_between":""}`); code != 200 || got.FullReadsBetween != "" || stored() != "" {
		t.Fatalf("PUT empty = %d %s, stored %q", code, raw, stored())
	}
	// Refused, with what is wrong, and nothing saved.
	put(`{"every":"1h","at":"00:00","full_reads_between":"02:00-05:00"}`)
	for _, c := range []struct{ body, want string }{
		{`{"every":"1h","at":"00:00","full_reads_between":"2am-5am"}`, `full reads between: "2am-5am" is not a window: its start "2am" is not a time of day; use HH:MM in UTC`},
		{`{"every":"1h","at":"00:00","full_reads_between":"03:00-03:00"}`, `full reads between: "03:00-03:00" starts and ends at the same time; for the whole day use 00:00-24:00, or clear the window`},
		{`{"every":"6h","at":"00:00"}`, `full reads between: no run of this schedule (every 6h at 00:00 UTC) starts between 02:00 and 05:00 UTC, so a full read DBTrail starts on its own could never start; widen the window, move the time of the runs, or clear the window`},
	} {
		code, _, raw := put(c.body)
		t.Logf("refused: %s", raw)
		if code != 400 || !strings.Contains(raw, c.want) {
			t.Fatalf("PUT %s = %d %s, want 400 with %q", c.body, code, raw, c.want)
		}
		if stored() != "02:00-05:00" {
			t.Fatalf("a refused save changed the window to %q", stored())
		}
	}
}

// The inert-upload branch of the PUT rebuilds the schedule field by field:
// it must carry the window too, or a save of the time on a server that lost
// its S3 destination would drop it.
func TestBackupScheduleAPI_droppedUploadKeepsTheWindow_3441(t *testing.T) {
	srv, id := newScheduleServer(t, &stubScheduleReporter{full: true})
	e, _ := srv.cm.reg.Get(id)
	e.BackupSchedule = &BackupSchedule{Every: "1h", At: "00:00", UploadEvery: "1h", FullReadsBetween: "02:00-05:00"}
	if err := srv.cm.reg.Update(e); err != nil {
		t.Fatal(err)
	}
	// 1d makes the saved 1h upload interval too short: the branch drops it.
	rec, raw := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/backup-schedule", `{"every":"1d","at":"03:00"}`)
	if rec.Code != 200 {
		t.Fatalf("PUT = %d %s", rec.Code, raw)
	}
	e, _ = srv.cm.reg.Get(id)
	if e.BackupSchedule.UploadEvery != "" || e.BackupSchedule.FullReadsBetween != "02:00-05:00" {
		t.Fatalf("stored = %+v, want the upload interval dropped and the window kept", e.BackupSchedule)
	}
}

// What the page and `snapshot status` read: the next run's decision is held
// on the slot it starts at, and the wait is on the wire with its own fields.
func TestBackupScheduleAPI_waitingOnTheWire_3441(t *testing.T) {
	dear := func(_ context.Context, _ ServerEntry, anchor time.Time) BackupWindow {
		return BackupWindow{Anchor: anchor, Events: 17_000_000, FoldRate: 4000, LastFull: 8 * time.Minute}
	}
	for _, c := range []struct {
		name       string
		clock      time.Time
		withSnap   bool
		wantMethod string
		wantFor    string
	}{
		// 10:30: the next run (11:00) is outside 02:00-05:00.
		{"cut-over held: the update runs", time.Date(2026, 12, 2, 10, 30, 0, 0, time.UTC), true, BackupMethodRefresh, "2026-12-03T02:00:00Z"},
		{"first read held: no run", time.Date(2026, 12, 2, 10, 30, 0, 0, time.UTC), false, BackupMethodSkip, "2026-12-03T02:00:00Z"},
		// 01:59: judged on the 02:00 run, which is inside: nothing waits.
		{"the next run is inside", time.Date(2026, 12, 2, 1, 59, 0, 0, time.UTC), true, BackupMethodFull, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, id := newScheduleServer(t, &stubScheduleReporter{full: true, probe: dear})
			srv.scheduleNow = func() time.Time { return c.clock }
			if c.withSnap {
				e, _ := srv.cm.reg.Get(id)
				fakeSnapshot(t, e.BaselineDir)
			}
			rec, raw := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/backup-schedule", `{"every":"1h","at":"00:00","full_reads_between":"02:00-05:00"}`)
			if rec.Code != 200 {
				t.Fatalf("PUT = %d %s", rec.Code, raw)
			}
			rec, raw = doServersReq(t, srv, "GET", "/api/servers/"+id+"/backup-schedule", "")
			if rec.Code != 200 {
				t.Fatalf("GET = %d %s", rec.Code, raw)
			}
			got := scheduleOf(t, raw)
			t.Logf("%s", raw)
			if got.NextMethod != c.wantMethod || got.FullReadWaitingFor != c.wantFor || got.FullReadWaiting != (c.wantFor != "") {
				t.Fatalf("schedule = %+v, want %s waiting for %q", got, c.wantMethod, c.wantFor)
			}
			if c.wantFor != "" && (got.NextMethodWhyCode != BackupWhyCodeFullReadWaiting || got.FullReadWaitingWhy == "") {
				t.Fatalf("why code %q, cause %q", got.NextMethodWhyCode, got.FullReadWaitingWhy)
			}
		})
	}
}

// A full read the loop held back after an update (no next-run decision says
// it) reaches the wire from the loop's state, until its slot passes.
func TestBackupScheduleAPI_loopWaitOnTheWire_3441(t *testing.T) {
	rep := &stubScheduleReporter{full: true, state: map[string]BackupScheduleState{}}
	srv, id := newScheduleServer(t, rep)
	e, _ := srv.cm.reg.Get(id)
	fakeSnapshot(t, e.BaselineDir)
	clock := time.Date(2026, 12, 2, 10, 30, 0, 0, time.UTC)
	srv.scheduleNow = func() time.Time { return clock }
	if rec, raw := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/backup-schedule", `{"every":"1h","at":"00:00","full_reads_between":"02:00-05:00"}`); rec.Code != 200 {
		t.Fatalf("PUT = %d %s", rec.Code, raw)
	}
	until := time.Date(2026, 12, 3, 2, 0, 0, 0, time.UTC)
	rep.state[id] = BackupScheduleState{FullReadWaiting: true, FullReadWait: FullReadWait{Until: until, Cause: BackupWhyFoldRefusedPrefix}}
	get := func() *backupScheduleDTO {
		_, raw := doServersReq(t, srv, "GET", "/api/servers/"+id+"/backup-schedule", "")
		return scheduleOf(t, raw)
	}
	if got := get(); !got.FullReadWaiting || got.FullReadWaitingFor != "2026-12-03T02:00:00Z" || got.FullReadWaitingWhy != BackupWhyFoldRefusedPrefix || got.NextMethod != BackupMethodRefresh {
		t.Fatalf("schedule = %+v", got)
	}
	clock = until.Add(time.Minute)
	if got := get(); got.FullReadWaiting {
		t.Fatalf("a wait whose slot passed is still shown: %+v", got)
	}
	raw, _ := json.Marshal(backupScheduleDTO{FullReadsBetween: "x", FullReadWaiting: true, FullReadWaitingFor: "y", FullReadWaitingWhy: "z"})
	for _, k := range []string{`"full_reads_between"`, `"full_read_waiting"`, `"full_read_waiting_for"`, `"full_read_waiting_why"`} {
		if !strings.Contains(string(raw), k) {
			t.Fatalf("the DTO does not serialise %s: %s", k, raw)
		}
	}
}
