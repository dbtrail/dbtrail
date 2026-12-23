package console

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// #3441 on the Snapshots page: every sentence below is produced by the
// page's own functions from texts and payloads the Go code builds, and
// compared whole.
func TestFullReadWindowPage_words_3441(t *testing.T) {
	win, err := ParseFullReadWindow("02:00-05:00")
	if err != nil {
		t.Fatal(err)
	}
	until := time.Date(2026, 12, 3, 2, 0, 0, 0, time.UTC)
	p, _ := BackupSchedule{Every: "1h", FullReadsBetween: "02:00-05:00"}.Parse()
	_, slotSkip, firstWait := HoldFullReadForWindow(p, time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC), BackupMethodFull, BackupWhyFirstBackup)
	fallbackSkip := BackupWhyFoldRefusedPrefix + " (demo.orders: schema changed)" + "; " + FullReadAllowedAfter(win, until)

	waiting := func(dto backupScheduleDTO) json.RawMessage {
		raw, err := json.Marshal(dto)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	cases := map[string]json.RawMessage{
		"wait": waiting(backupScheduleDTO{FullReadsBetween: "02:00-05:00", FullReadWaiting: true,
			FullReadWaitingFor: until.Format(time.RFC3339), FullReadWaitingWhy: BackupWhyWindowPrefix}),
		"never": waiting(backupScheduleDTO{FullReadsBetween: "02:00-05:00", FullReadWaiting: true, FullReadWaitingWhy: firstWait.Cause}),
		"cross": waiting(backupScheduleDTO{FullReadsBetween: "22:00-03:00", FullReadWaiting: true,
			FullReadWaitingFor: "2026-12-02T22:00:00Z", FullReadWaitingWhy: BackupWhyFoldRefusedPrefix}),
	}
	arg, _ := json.Marshal(cases)
	skips, _ := json.Marshal(map[string]string{"slot": slotSkip, "fallback": fallbackSkip,
		"cap": "x; DBTrail reads this server in full in place of a failed update at most once a day"})
	js := readAsset(t, "app.js")
	script := functionBody(t, js, "function utcLabel(") + "\n" +
		"function backupFoldError(s) { return s; }\n" +
		functionBody(t, js, "function fullReadsWords(") + "\n" +
		functionBody(t, js, "function fullReadWindowText(") + "\n" +
		functionBody(t, js, "function fullReadWindowSkipLine(") + "\n" +
		functionBody(t, js, "function fullReadWaitingLine(") + "\n" +
		"const cases = " + string(arg) + ";\nconst skips = " + string(skips) + ";\nconst out = {};\n" +
		"for (const [k, v] of Object.entries(cases)) out['line_' + k] = fullReadWaitingLine(v);\n" +
		"for (const [k, v] of Object.entries(skips)) { out['is_' + k] = String(fullReadWindowText(v)); out['skip_' + k] = fullReadWindowSkipLine('2026-12-02 10:00:05 UTC', v); }\n" +
		"out.words_bad = fullReadsWords('late');\n" +
		"process.stdout.write(JSON.stringify(out));\n"
	var got map[string]string
	raw := runNodeNewTables(t, script)
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("parse: %v\n%s", err, raw)
	}
	want := map[string]string{
		"line_wait": "A full read is waiting for 2026-12-03 02:00:00 UTC. DBTrail starts full reads on its own only between 02:00 and 05:00 UTC. " +
			"It is needed because an update from the recorded changes would take longer than a full read.",
		"line_never": "A full read is waiting, and no run of this schedule starts inside its window, so it does not start until the window or the schedule changes. " +
			"DBTrail starts full reads on its own only between 02:00 and 05:00 UTC. It is needed because there is no previous snapshot to update.",
		"line_cross": "A full read is waiting for 2026-12-02 22:00:00 UTC. DBTrail starts full reads on its own only between 22:00 and 03:00 UTC. " +
			"It is needed because the update from the recorded changes was refused.",
		"is_slot":     "true",
		"is_fallback": "true",
		"is_cap":      "false",
		"skip_slot": "At 2026-12-02 10:00:05 UTC the full read waited for its window: a full read is waiting for 02:00 UTC: DBTrail starts full reads on its own only between 02:00 and 05:00 UTC; " +
			"the full read is needed because there is no previous snapshot to update, and an update from the recorded changes cannot stand in for it, so no snapshot is made at this slot.",
		"skip_fallback": "At 2026-12-02 10:00:05 UTC the full read waited for its window: the update from the recorded changes was refused (demo.orders: schema changed); " +
			"DBTrail starts full reads on its own only between 02:00 and 05:00 UTC; the next one is allowed after 2026-12-03 02:00 UTC.",
		"words_bad": "within late UTC",
	}
	for k, w := range want {
		t.Logf("%s: %s", k, got[k])
		if got[k] != w {
			t.Errorf("%s =\n  %q\nwant\n  %q", k, got[k], w)
		}
	}
}

// The card reads the new wire names and sends the window back with a save.
func TestFullReadWindowPage_wireNames_3441(t *testing.T) {
	js := readAsset(t, "app.js")
	body := jsFunctionBody(t, js, "backupScheduleCard")
	for _, k := range []string{"sch.full_reads_between", "sch.full_read_waiting", "full_reads_between: fullReads.value.trim()", "fullReadWaitingLine(sch)", "fullReadWindowText(skip.reason)", `sch.next_method_why_code === "full_read_waiting"`} {
		if !strings.Contains(body, k) {
			t.Errorf("backupScheduleCard lacks %s", k)
		}
	}
	line := functionBody(t, js, "function fullReadWaitingLine(")
	for _, k := range []string{"sch.full_read_waiting_for", "sch.full_read_waiting_why", "sch.full_reads_between"} {
		if !strings.Contains(line, k) {
			t.Errorf("fullReadWaitingLine never reads %s", k)
		}
	}
	if BackupWhyCodeFullReadWaiting != "full_read_waiting" {
		t.Fatal("the page keys on the code full_read_waiting")
	}
}

// A full read for new tables the window held back is said by the note the
// page already has for a read held until a time.
func TestNewTablesNote_heldByTheWindow_3441(t *testing.T) {
	win, _ := ParseFullReadWindow("02:00-05:00")
	st := BaselineStatus{State: "succeeded", Published: true, Tables: 1, NewTables: []string{"demo.devices", "demo.orders"},
		NewTablesSnapshot: "2026-10-01T09:05:00Z", NewTablesAction: NewTablesActionNotPossible,
		NewTablesActionReason: FullReadAllowedAfter(win, time.Date(2026, 10, 2, 2, 0, 0, 0, time.UTC))}
	snap := map[string]any{"time": time.Date(2026, 10, 1, 9, 5, 0, 0, time.UTC).Format(consoleTSFormat), "tables": []string{"demo.kept"}}
	arg, _ := json.Marshal(map[string]any{"run": st, "snap": snap})
	js := readAsset(t, "app.js")
	script := "const READ_DB_CONFIRM = 'confirm';\n" + functionBody(t, js, "function utcLabel(") + "\n" + functionBody(t, js, "function newTablesNote(") + "\n" +
		"const c = " + string(arg) + ";\nprocess.stdout.write(JSON.stringify(newTablesNote(c.run, c.snap)));\n"
	var got struct {
		Text string `json:"text"`
	}
	raw := runNodeNewTables(t, script)
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("parse: %v\n%s", err, raw)
	}
	t.Logf("%s", got.Text)
	want := "A full snapshot is held back for now: DBTrail starts full reads on its own only between 02:00 and 05:00 UTC; the next one is allowed after 2026-10-02 02:00 UTC. The first update after that time starts one"
	if !strings.Contains(got.Text, want) {
		t.Fatalf("note = %q\nwant it to contain %q", got.Text, want)
	}
}

// The new tables an early update found (#3750) are said as waiting for the
// next scheduled run, not as something to fix.
func TestNewTablesNote_earlyUpdate_3750(t *testing.T) {
	st := BaselineStatus{State: "succeeded", Published: true, Tables: 1, NewTables: []string{"demo.devices"},
		NewTablesSnapshot: "2026-10-01T09:05:00Z", NewTablesAction: NewTablesActionNotPossible,
		NewTablesActionReason: EarlyUpdateNewTablesReason}
	snap := map[string]any{"time": time.Date(2026, 10, 1, 9, 5, 0, 0, time.UTC).Format(consoleTSFormat), "tables": []string{"demo.kept"}}
	arg, _ := json.Marshal(map[string]any{"run": st, "snap": snap})
	js := readAsset(t, "app.js")
	script := "const READ_DB_CONFIRM = 'confirm';\n" + functionBody(t, js, "function utcLabel(") + "\n" + functionBody(t, js, "function newTablesNote(") + "\n" +
		"const c = " + string(arg) + ";\nprocess.stdout.write(JSON.stringify(newTablesNote(c.run, c.snap)));\n"
	var got struct {
		Text string `json:"text"`
	}
	raw := runNodeNewTables(t, script)
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("parse: %v\n%s", err, raw)
	}
	t.Logf("%s", got.Text)
	want := "This update was started between scheduled runs for a change of a table's columns, so it took no full snapshot. The next scheduled run takes one that includes it. To include it sooner, read the database now."
	if !strings.Contains(got.Text, want) || strings.Contains(got.Text, "Fix it") {
		t.Fatalf("note = %q\nwant it to contain %q", got.Text, want)
	}
}
