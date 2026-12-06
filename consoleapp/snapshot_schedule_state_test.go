package consoleapp

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

// The lines `snapshot run` and `snapshot status` print about the update
// schedule. The old last line of `snapshot run` advised
// `snapshot schedule <name> --every 1h` to every server, including those that
// already update every 5 minutes from their first snapshot: following it made
// the copy twelve times staler.

const schedPath = "GET /api/servers/id1/backup-schedule"

// fixedNow pins the clock the relative times ("2 minutes ago", "in 3 minutes") read.
func fixedNow(t *testing.T, at string) {
	t.Helper()
	now, err := time.Parse(time.RFC3339, at)
	if err != nil {
		t.Fatal(err)
	}
	old := ctlNow
	ctlNow = func() time.Time { return now }
	t.Cleanup(func() { ctlNow = old })
}

func fastSettle(t *testing.T, wait time.Duration) {
	t.Helper()
	old := scheduleSettleWait
	scheduleSettleWait = wait
	t.Cleanup(func() { scheduleSettleWait = old })
}

// oneServer lists a single server named shop of the given flavor, in fresh
// mode with nothing saved: what the daemon sends for a new server.
func oneServer(d *fakeDaemon, flavor string) {
	oneServerWith(d, map[string]any{"flavor": flavor})
}

// oneServerWith lists a single server named shop: a registry server with a
// source, fresh by default, with fields replacing any of that.
func oneServerWith(d *fakeDaemon, fields map[string]any) {
	s := map[string]any{"id": "id1", "name": "shop", "kind": "registry", "has_source": true, "sql_fresh": true, "sql_fresh_saved": false}
	for k, v := range fields {
		s[k] = v
	}
	d.on("GET /api/servers", 200, map[string]any{"servers": []map[string]any{s}})
}

func runEnding(t *testing.T, flavor string, answers ...map[string]any) (string, *fakeDaemon) {
	t.Helper()
	return runEndingAs(t, map[string]any{"flavor": flavor}, answers...)
}

// runEndingAs is runEnding for a server described by fields (oneServerWith).
func runEndingAs(t *testing.T, fields map[string]any, answers ...map[string]any) (string, *fakeDaemon) {
	t.Helper()
	fastPoll(t)
	d, c := newFakeDaemon(t)
	oneServerWith(d, fields)
	d.on("POST /api/servers/id1/baseline", 202, baselineAnswer(map[string]any{"state": "succeeded", "tables": 4}))
	if len(answers) > 0 {
		d.seq(schedPath, answers...)
	}
	var out bytes.Buffer
	if err := runSnapshotRun(context.Background(), c, "shop", true, &out); err != nil {
		t.Fatalf("a read that succeeded must not fail the command: %v\n%s", err, out.String())
	}
	return out.String(), d
}

func refreshSchedule(every string) map[string]any {
	return map[string]any{"schedule": map[string]any{"every": every, "runnable": true, "next_method": "refresh",
		"next_run": "2026-12-02T15:10:00Z"}, "default_on_first": false}
}

func noSchedule(pending bool) map[string]any {
	a := map[string]any{"schedule": nil, "default_on_first": pending}
	if pending {
		a["default_every"] = "5m"
	}
	return a
}

func mustHave(t *testing.T, out string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(out, w) {
			t.Errorf("output lacks %q:\n%s", w, out)
		}
	}
}

func mustLack(t *testing.T, out string, bad ...string) {
	t.Helper()
	for _, b := range bad {
		if strings.Contains(out, b) {
			t.Errorf("output has %q:\n%s", b, out)
		}
	}
}

func TestSnapshotDoneSaysTheRealSchedule(t *testing.T) {
	t.Run("the default 5m schedule is on", func(t *testing.T) {
		out, _ := runEnding(t, "mysql", refreshSchedule("5m"))
		t.Logf("\n%s", out)
		want := `The copy of "shop" is ready: 4 tables.` + "\n" +
			"Answers include the changes captured since then and say how old they are (SHOW WARNINGS).\n" +
			"The files are rewritten every 5 minutes, with no load on your MySQL.\n" +
			"The MySQL port:  bintrail-console port status"
		mustHave(t, out, want)
		mustLack(t, out, "--every", "snapshot schedule", "It is updated", "fast mode")
	})
	t.Run("an interval the operator chose is the one said", func(t *testing.T) {
		out, _ := runEnding(t, "mysql", refreshSchedule("1h"))
		mustHave(t, out, "rewritten every hour, with no load")
		mustLack(t, out, "every 5 minutes")
	})
	t.Run("the default starts a moment after the read: it waits for it", func(t *testing.T) {
		fastSettle(t, 5*time.Second)
		out, d := runEnding(t, "mysql", noSchedule(true), noSchedule(true), refreshSchedule("5m"))
		mustHave(t, out, "The files are rewritten every 5 minutes")
		mustLack(t, out, "--every")
		n := 0
		for _, call := range d.calls {
			if call == schedPath {
				n++
			}
		}
		if n != 3 {
			t.Errorf("asked %d times, want 3: until the mark is gone and not after", n)
		}
	})
	t.Run("the default was refused when the read ended", func(t *testing.T) {
		fastSettle(t, 5*time.Second)
		out, _ := runEnding(t, "mysql", noSchedule(true), noSchedule(false))
		t.Logf("\n%s", out)
		mustHave(t, out, "It is not updated by itself.", "bintrail-console snapshot schedule shop --every 5m")
		mustLack(t, out, "It is updated")
	})
	t.Run("the default has not started when the wait ends: no promise", func(t *testing.T) {
		fastSettle(t, 20*time.Millisecond)
		out, _ := runEnding(t, "mysql", noSchedule(true))
		t.Logf("\n%s", out)
		mustHave(t, out, "bintrail-console snapshot status shop")
		mustLack(t, out, "It is updated", "not updated by itself", "--every")
	})
	t.Run("no schedule and none coming", func(t *testing.T) {
		out, _ := runEnding(t, "mysql", noSchedule(false))
		t.Logf("\n%s", out)
		mustHave(t, out, "It is not updated by itself. To update it from the recorded changes, with no load on your MySQL:  bintrail-console snapshot schedule shop --every 5m")
	})
	t.Run("an older DBTrail has no such route: nothing is claimed", func(t *testing.T) {
		fastPoll(t)
		d, c := newFakeDaemon(t)
		oneServer(d, "mysql")
		d.on("POST /api/servers/id1/baseline", 202, baselineAnswer(map[string]any{"state": "succeeded", "tables": 4}))
		d.on(schedPath, 405, nil)
		var out bytes.Buffer
		if err := runSnapshotRun(context.Background(), c, "shop", true, &out); err != nil {
			t.Fatal(err)
		}
		t.Logf("\n%s", out.String())
		mustHave(t, out.String(), "is ready", "Snapshots page", "port status")
		mustLack(t, out.String(), "It is updated", "not updated by itself", "--every")
	})
	t.Run("an empty answer is not \"no schedule\"", func(t *testing.T) {
		out, _ := runEnding(t, "mysql", map[string]any{})
		t.Logf("\n%s", out)
		mustHave(t, out, "could not be read", "snapshot status shop")
		mustLack(t, out, "not updated by itself", "--every")
	})
	t.Run("a schedule this DBTrail does not run", func(t *testing.T) {
		out, _ := runEnding(t, "mysql", map[string]any{"schedule": map[string]any{"every": "5m", "runnable": false,
			"reason": "this console is read-only"}, "default_on_first": false})
		mustHave(t, out, "every 5 minutes", "this DBTrail does not run", "this console is read-only")
		mustLack(t, out, "It is updated", "no load")
	})
	t.Run("the next update is a full read", func(t *testing.T) {
		out, _ := runEnding(t, "mysql", map[string]any{"schedule": map[string]any{"every": "5m", "runnable": true,
			"next_method": "backup", "next_method_why": "the index connection is not open"}, "default_on_first": false})
		t.Logf("\n%s", out)
		mustHave(t, out, "Answers include the changes captured since then and say how old they are (SHOW WARNINGS).\nIt is updated every 5 minutes. The next update reads every table of your MySQL again",
			"the index connection is not open")
		mustLack(t, out, "no load")
	})
	t.Run("the next update cannot start", func(t *testing.T) {
		out, _ := runEnding(t, "mysql", map[string]any{"schedule": map[string]any{"every": "5m", "runnable": true,
			"next_method": "refresh", "next_method_error": "the snapshot folder cannot be read"}, "default_on_first": false})
		mustHave(t, out, "every 5 minutes", "the next update cannot start", "the snapshot folder cannot be read")
		mustLack(t, out, "no load")
	})
	t.Run("PostgreSQL: the word MySQL never appears", func(t *testing.T) {
		for _, a := range []map[string]any{refreshSchedule("5m"), noSchedule(false)} {
			out, _ := runEnding(t, "postgres", a)
			t.Logf("\n%s", out)
			mustHave(t, out, "your PostgreSQL", "The PostgreSQL port:")
			mustLack(t, out, "MySQL")
		}
	})
	t.Run("MariaDB is named as such", func(t *testing.T) {
		out, _ := runEnding(t, "mariadb", refreshSchedule("5m"))
		mustHave(t, out, "with no load on your MariaDB.")
	})
	t.Run("spaces around the interval", func(t *testing.T) {
		out, _ := runEnding(t, "mysql", refreshSchedule(" 5m "))
		mustHave(t, out, "every 5 minutes, with no load")
	})
}

// #3563: the schedule is how often the files are rewritten. In fresh mode it
// is not how old an answer is, and said alone it read as answers 5 minutes
// old; in fast mode it is their age, and the line says so.
func TestSnapshotDoneSaysHowOldAnswersAre(t *testing.T) {
	const portLine = "\nThe MySQL port:  bintrail-console port status"
	for _, c := range []struct {
		name   string
		fields map[string]any
		want   string
		lack   []string
	}{
		{"fresh, saved", map[string]any{"flavor": "mysql", "sql_fresh": true, "sql_fresh_saved": true},
			"Answers include the changes captured since then and say how old they are (SHOW WARNINGS).\n" +
				"The files are rewritten every 5 minutes, with no load on your MySQL." + portLine,
			[]string{"fast mode", "It is updated"}},
		{"fast, saved", map[string]any{"flavor": "mysql", "sql_fresh": false, "sql_fresh_saved": true},
			"Answers are as old as its last update: this server answers in fast mode.\n" +
				"It is updated from the recorded changes every 5 minutes, with no load on your MySQL." + portLine,
			[]string{"SHOW WARNINGS", "captured since then", "rewritten"}},
		{"MariaDB, fresh", map[string]any{"flavor": "mariadb"},
			"Answers include the changes captured since then and say how old they are (SHOW WARNINGS).\n" +
				"The files are rewritten every 5 minutes, with no load on your MariaDB." + portLine,
			[]string{"your MySQL", "fast mode"}},
		{"MariaDB, fast", map[string]any{"flavor": "mariadb", "sql_fresh": false, "sql_fresh_saved": true},
			"Answers are as old as its last update: this server answers in fast mode.\n" +
				"It is updated from the recorded changes every 5 minutes, with no load on your MariaDB." + portLine,
			[]string{"your MySQL", "SHOW WARNINGS"}},
		{"PostgreSQL, fresh", map[string]any{"flavor": "postgres"},
			"Answers include the changes captured since then. SHOW dbtrail.router_status says how old the last one was.\n" +
				"The files are rewritten every 5 minutes, with no load on your PostgreSQL.\n" +
				"The PostgreSQL port:  bintrail-console port status",
			[]string{"MySQL", "SHOW WARNINGS", "fast mode"}},
		{"PostgreSQL, fast", map[string]any{"flavor": "postgres", "sql_fresh": false, "sql_fresh_saved": true},
			"Answers are as old as its last update: this server answers in fast mode.\n" +
				"It is updated from the recorded changes every 5 minutes, with no load on your PostgreSQL.\n" +
				"The PostgreSQL port:  bintrail-console port status",
			[]string{"MySQL", "SHOW", "rewritten"}},
		// The one DBTrail was started with answers in fast mode, as `server
		// list` says, whatever the entry carries.
		{"the server DBTrail was started with", map[string]any{"flavor": "mysql", "kind": "ephemeral", "has_source": false, "sql_fresh": true},
			"Answers are as old as its last update: this server answers in fast mode.\n" +
				"It is updated from the recorded changes every 5 minutes, with no load on your MySQL." + portLine,
			[]string{"SHOW WARNINGS", "rewritten"}},
		// No source: the port does not answer it, so nothing about answers.
		{"no source", map[string]any{"flavor": "mysql", "has_source": false},
			`is ready: 4 tables.` + "\nIt is updated from the recorded changes every 5 minutes, with no load on your MySQL." + portLine,
			[]string{"Answers", "rewritten"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			out, _ := runEndingAs(t, c.fields, refreshSchedule("5m"))
			t.Logf("\n%s", out)
			mustHave(t, out, c.want)
			mustLack(t, out, c.lack...)
		})
	}
	t.Run("an hour, in both modes", func(t *testing.T) {
		out, _ := runEndingAs(t, map[string]any{"flavor": "mysql"}, refreshSchedule("1h"))
		mustHave(t, out, "The files are rewritten every hour, with no load on your MySQL.")
		out, _ = runEndingAs(t, map[string]any{"flavor": "mysql", "sql_fresh": false, "sql_fresh_saved": true}, refreshSchedule("1h"))
		mustHave(t, out, "It is updated from the recorded changes every hour, with no load on your MySQL.")
	})
	t.Run("the next update is a full read, fast mode", func(t *testing.T) {
		out, _ := runEndingAs(t, map[string]any{"flavor": "postgres", "sql_fresh": false, "sql_fresh_saved": true},
			map[string]any{"schedule": map[string]any{"every": "5m", "runnable": true, "next_method": "backup"}, "default_on_first": false})
		t.Logf("\n%s", out)
		mustHave(t, out, "Answers are as old as its last update: this server answers in fast mode.\nIt is updated every 5 minutes. The next update reads every table of your PostgreSQL again.")
		mustLack(t, out, "MySQL")
	})
	t.Run("no claim about answers where the schedule is not said", func(t *testing.T) {
		for _, a := range []map[string]any{noSchedule(false), {"schedule": map[string]any{"every": "5m", "runnable": false, "reason": "read-only"}, "default_on_first": false}} {
			out, _ := runEnding(t, "mysql", a)
			mustLack(t, out, "Answers", "rewritten")
		}
	})
}

func TestSnapshotDoneScheduleRefused(t *testing.T) {
	fastPoll(t)
	d, c := newFakeDaemon(t)
	oneServer(d, "mysql")
	d.on("POST /api/servers/id1/baseline", 202, baselineAnswer(map[string]any{"state": "succeeded", "tables": 4}))
	d.on(schedPath, 403, map[string]any{"error": "the snapshot schedule is unavailable while an access-control profile is active"})
	var out bytes.Buffer
	if err := runSnapshotRun(context.Background(), c, "shop", true, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("\n%s", out.String())
	mustHave(t, out.String(), "is ready", "Whether it is updated by itself is not shown here: the snapshot schedule is unavailable")
	mustLack(t, out.String(), "snapshot status shop", "It is updated", "--every")
}

func TestSnapshotDoneScheduleReadFails(t *testing.T) {
	fastPoll(t)
	d, c := newFakeDaemon(t)
	oneServer(d, "mysql")
	d.on("POST /api/servers/id1/baseline", 202, baselineAnswer(map[string]any{"state": "succeeded", "tables": 4}))
	d.on(schedPath, 500, map[string]any{"error": "registry locked"})
	var out bytes.Buffer
	if err := runSnapshotRun(context.Background(), c, "shop", true, &out); err != nil {
		t.Fatalf("the copy is ready; a failed read of the schedule must not fail the command: %v", err)
	}
	t.Logf("\n%s", out.String())
	mustHave(t, out.String(), "is ready", "registry locked", "bintrail-console snapshot status shop")
	mustLack(t, out.String(), "It is updated", "--every")
}

// statusWith runs `snapshot status` against a daemon whose last full read
// ended well and whose schedule route answers sched (nil: the route is not
// registered, which the fake daemon reports as an unexpected call).
func statusWith(t *testing.T, flavor string, status int, sched map[string]any) (string, error) {
	t.Helper()
	fixedNow(t, "2026-12-02T15:07:00Z")
	d, c := newFakeDaemon(t)
	oneServer(d, flavor)
	d.on("GET /api/servers/id1/baseline", 200, baselineAnswer(map[string]any{"state": "succeeded", "tables": 4, "finished_at": "2026-12-02T14:00:00Z"}))
	d.on(schedPath, status, sched)
	var out bytes.Buffer
	err := runSnapshotStatus(context.Background(), c, "shop", &out)
	return out.String(), err
}

func scheduleWith(fields map[string]any) map[string]any {
	s := map[string]any{"every": "5m", "runnable": true}
	for k, v := range fields {
		s[k] = v
	}
	return map[string]any{"schedule": s, "default_on_first": false}
}

func TestSnapshotStatusSaysTheSchedule(t *testing.T) {
	okRun := map[string]any{"method": "refresh", "started_at": "2026-12-02T15:05:00Z", "finished_at": "2026-12-02T15:05:02Z", "ok": true, "tables": 4}
	t.Run("updating well", func(t *testing.T) {
		out, err := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"last_run": okRun,
			"next_run": "2026-12-02T15:10:00Z", "next_method": "refresh"}))
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("\n%s", out)
		want := "shop: the last read ended well at 2026-12-02T14:00:00Z: 4 tables.\n" +
			"Updates: every 5 minutes, from the recorded changes.\n" +
			"  Last update: 2026-12-02T15:05:02Z (1 minute ago), from the recorded changes, ended well: 4 tables.\n" +
			"  Next update: 2026-12-02T15:10:00Z (in 3 minutes), from the recorded changes.\n"
		if out != want {
			t.Errorf("output:\n%s\nwant:\n%s", out, want)
		}
	})
	t.Run("the last update failed", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"last_run": map[string]any{"method": "refresh",
			"finished_at": "2026-12-02T15:05:02Z", "ok": false, "error": "the recorded changes have a gap"}}))
		t.Logf("\n%s", out)
		mustHave(t, out, "Last update: 2026-12-02T15:05:02Z (1 minute ago), from the recorded changes, failed: the recorded changes have a gap")
		mustLack(t, out, "ended well: 0")
	})
	t.Run("the last update wrote its snapshot and could not send it", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"last_run": map[string]any{"method": "refresh",
			"finished_at": "2026-12-02T15:05:02Z", "ok": false, "snapshot_time": "2026-12-02T15:05:00Z", "error": "AccessDenied"}}))
		mustHave(t, out, "wrote the snapshot on this machine and could not send it to its S3 location: AccessDenied")
		mustLack(t, out, "failed:")
	})
	t.Run("the last run was a full read", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"last_run": map[string]any{"method": "backup",
			"why": "no previous snapshot to update", "finished_at": "2026-12-02T15:05:02Z", "ok": true, "tables": 4}}))
		mustHave(t, out, "a full read of every table (no previous snapshot to update), ended well: 4 tables")
	})
	t.Run("a slot skipped after the last run is said", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"last_run": okRun,
			"last_skipped": map[string]any{"at": "2026-12-02T15:06:00Z", "reason": "a full read of this server was running"}}))
		t.Logf("\n%s", out)
		mustHave(t, out, "Skipped: 2026-12-02T15:06:00Z (1 minute ago): a full read of this server was running")
	})
	t.Run("a slot skipped before the last run is old news", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"last_run": okRun,
			"last_skipped": map[string]any{"at": "2026-12-02T15:00:00Z", "reason": "a full read of this server was running"}}))
		mustLack(t, out, "Skipped")
	})
	t.Run("a skip in the same second the run finished is the newer fact", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"last_run": okRun,
			"last_skipped": map[string]any{"at": "2026-12-02T15:05:02Z", "reason": "busy"}}))
		mustHave(t, out, "Skipped: 2026-12-02T15:05:02Z")
	})
	t.Run("a skip with no run before it", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{
			"last_skipped": map[string]any{"at": "2026-12-02T15:05:00Z", "reason": "busy"}}))
		mustHave(t, out, "Skipped: 2026-12-02T15:05:00Z")
		mustLack(t, out, "No scheduled update has run yet")
	})
	t.Run("running now, and nothing on record yet", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"running": true}))
		mustHave(t, out, "An update is running now.")
		mustLack(t, out, "No scheduled update has run yet")
	})
	t.Run("nothing on record", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(nil))
		mustHave(t, out, "No scheduled update has run yet.")
	})
	t.Run("the run history could not be opened: no guess", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"history_unavailable": true}))
		mustHave(t, out, "The run history could not be opened")
		mustLack(t, out, "No scheduled update has run yet")
	})
	t.Run("next: a full read, a skip, or cannot start", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, scheduleWith(map[string]any{"next_run": "2026-12-02T15:10:00Z",
			"next_method": "backup", "next_method_why": "the index connection is not open"}))
		mustHave(t, out, "Updates: every 5 minutes.\n", "Next update: 2026-12-02T15:10:00Z (in 3 minutes), a full read of every table (the index connection is not open).")
		// The header does not say "from the recorded changes" above a Next
		// line that says a full read.
		mustLack(t, out, "Updates: every 5 minutes, from the recorded changes.")
		out, _ = statusWith(t, "mysql", 200, scheduleWith(map[string]any{"next_run": "2026-12-02T15:10:00Z",
			"next_method": "skip", "next_method_why": "nothing new was recorded and the source cannot confirm capture"}))
		mustHave(t, out, "Next update: 2026-12-02T15:10:00Z (in 3 minutes), no new snapshot as things stand: nothing new was recorded")
		out, _ = statusWith(t, "mysql", 200, scheduleWith(map[string]any{"next_run": "2026-12-02T15:10:00Z",
			"next_method": "refresh", "next_method_error": "the snapshot folder cannot be read"}))
		mustHave(t, out, "Next update: 2026-12-02T15:10:00Z (in 3 minutes) cannot start as things stand: the snapshot folder cannot be read")
	})
	t.Run("a schedule this DBTrail does not run", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, map[string]any{"schedule": map[string]any{"every": "5m", "runnable": false,
			"reason": "this console is read-only", "next_run": "2026-12-02T15:10:00Z", "next_method": "refresh"}, "default_on_first": false})
		t.Logf("\n%s", out)
		mustHave(t, out, "Updates: every 5 minutes, and this DBTrail does not run them: this console is read-only")
		mustLack(t, out, "Next update")
	})
	t.Run("no schedule", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, noSchedule(false))
		t.Logf("\n%s", out)
		mustHave(t, out, "Updates: none. The copy is not updated by itself. Keep it current:  bintrail-console snapshot schedule shop --every 5m")
	})
	t.Run("the default starts with the first snapshot", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, noSchedule(true))
		mustHave(t, out, "Updates: every 5 minutes, starting when a read of every table ends well.")
		mustLack(t, out, "--every")
	})
	t.Run("missing fields leave no blanks", func(t *testing.T) {
		out, _ := statusWith(t, "mysql", 200, map[string]any{"schedule": map[string]any{"every": "5m", "runnable": true,
			"last_run": map[string]any{"method": "refresh", "ok": true}}})
		t.Logf("\n%s", out)
		mustHave(t, out, "Updates: every 5 minutes, from the recorded changes.", "Last update: from the recorded changes, ended well.")
		mustLack(t, out, "Next update", "()", ": ,", "  ,", "0 tables")
	})
	t.Run("an older DBTrail: the read line alone, no error", func(t *testing.T) {
		out, err := statusWith(t, "mysql", 405, nil)
		if err != nil {
			t.Fatal(err)
		}
		if out != "shop: the last read ended well at 2026-12-02T14:00:00Z: 4 tables.\n" {
			t.Errorf("output:\n%s", out)
		}
	})
	t.Run("reading the schedule fails: said, and the exit says so", func(t *testing.T) {
		out, err := statusWith(t, "mysql", 500, map[string]any{"error": "registry locked"})
		if err == nil || !strings.Contains(err.Error(), "registry locked") {
			t.Fatalf("err = %v", err)
		}
		mustHave(t, out, "ended well")
	})
	t.Run("refused under an access-control profile: said, and no error", func(t *testing.T) {
		out, err := statusWith(t, "mysql", 403, map[string]any{"error": "the snapshot schedule is unavailable while an access-control profile is active: its run errors and reasons aren't redacted"})
		if err != nil {
			t.Fatalf("a refusal is not a failure of the command: %v", err)
		}
		t.Logf("\n%s", out)
		mustHave(t, out, "ended well", "Updates: not shown here: the snapshot schedule is unavailable while an access-control profile is active")
		mustLack(t, out, "not updated by itself", "--every")
	})
	t.Run("an answer that does not say is not \"no schedule\"", func(t *testing.T) {
		out, err := statusWith(t, "mysql", 200, map[string]any{"default_on_first": false})
		if err == nil || !strings.Contains(err.Error(), "without saying") {
			t.Fatalf("err = %v", err)
		}
		mustLack(t, out, "not updated by itself", "--every")
	})
	t.Run("PostgreSQL: the word MySQL never appears", func(t *testing.T) {
		for _, a := range []map[string]any{noSchedule(false), noSchedule(true), scheduleWith(map[string]any{"last_run": okRun,
			"next_run": "2026-12-02T15:10:00Z", "next_method": "backup", "next_method_why": "the slot of the source is not there"})} {
			out, _ := statusWith(t, "postgres", 200, a)
			t.Logf("\n%s", out)
			mustLack(t, out, "MySQL")
		}
	})
}

func TestAgoText(t *testing.T) {
	now := time.Date(2026, 12, 2, 15, 7, 0, 0, time.UTC)
	for at, want := range map[string]string{
		"2026-12-02T15:06:45Z": " (less than a minute ago)",
		"2026-12-02T15:07:20Z": " (in less than a minute)",
		"2026-12-02T15:05:02Z": " (1 minute ago)",
		"2026-12-02T13:07:00Z": " (2 hours ago)",
		"2026-11-29T15:07:00Z": " (3 days ago)",
		"2026-12-02T15:10:00Z": " (in 3 minutes)",
		"not a time":           "",
		"":                     "",
	} {
		if got := agoText(now, at); got != want {
			t.Errorf("agoText(%q) = %q, want %q", at, got, want)
		}
	}
}
