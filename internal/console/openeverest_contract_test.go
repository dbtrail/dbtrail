package console

import (
	"encoding/json"
	"reflect"
	"testing"
)

// The OpenEverest plugin (integrations/openeverest/backend/dbtrail.go and
// copy.go) reads the state of a server's copy with the monitoring token from
// three answers of this package: GET /api/servers/{id}/baseline
// (BaselineStatus), GET /api/servers/{id}/first-run (FirstRunReport) and GET
// /api/servers/{id}/copy-jobs (copyJobDTO). It is a separate Go module, so
// renaming a field here breaks it with no compile error: the tab then says
// "Not known", or worse, "Not prepared" over a copy that exists. These tests
// pin the names it reads. A change here goes with the same change there.

// jsonKeys is the set of top-level keys v serializes to.
func jsonKeys(t *testing.T, v any) map[string]any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestOpenEverestPluginBaselineFields(t *testing.T) {
	st := BaselineStatus{
		State: "failed", Published: true, DiskRefused: true,
		Failure:              &SnapshotFailure{Kind: SnapshotFailureMissingPermission, Grant: "GRANT RELOAD ON *.* TO 'd'@'%';", MinVersion: "0.16.0"},
		Progress:             &ReadProgress{Line: "reading the tables"},
		LeftOutTables:        []RefusedTable{{Name: "shop.t", Verdict: "left-out"}},
		LeftOutTablesOmitted: 2,
	}
	m := jsonKeys(t, map[string]any{"baseline": st})["baseline"].(map[string]any)
	for key, want := range map[string]any{"state": "failed", "published": true, "disk_refused": true, "left_out_tables_omitted": 2.0} {
		if m[key] != want {
			t.Errorf("baseline.%s = %v, want %v", key, m[key], want)
		}
	}
	if l, _ := m["left_out_tables"].([]any); len(l) != 1 {
		t.Errorf("baseline.left_out_tables = %v", m["left_out_tables"])
	}
	if p, _ := m["progress"].(map[string]any); p["line"] != "reading the tables" {
		t.Errorf("baseline.progress.line = %v", m["progress"])
	}
	f, _ := m["failure"].(map[string]any)
	if f["kind"] != "missing_permission" || f["grant"] != "GRANT RELOAD ON *.* TO 'd'@'%';" || f["min_version"] != "0.16.0" {
		t.Errorf("baseline.failure = %v", f)
	}
	if SnapshotFailureMydumperTooOld != "mydumper_too_old" {
		t.Errorf("mydumper kind = %q", SnapshotFailureMydumperTooOld)
	}
	// The states the plugin tells apart. A read that never ran in this
	// process says idle; the plugin then reads the first-run list.
	if got := jsonKeys(t, BaselineStatus{State: "idle"}); !reflect.DeepEqual(got, map[string]any{"state": "idle"}) {
		t.Errorf("idle = %v", got)
	}
}

func TestOpenEverestPluginFirstRunFields(t *testing.T) {
	r := FirstRunReport{
		Complete:   false,
		CheckError: "index unreadable",
		Steps: []FirstRunStep{{
			Name: backupStepName, State: firstRunWaiting,
			Detail: withCheckError("", "s3 unreachable"), Note: "n",
			Failure: &SnapshotFailure{Kind: SnapshotFailureMissingPermission},
		}},
	}
	m := jsonKeys(t, r)
	if m["complete"] != false || m["check_error"] != "index unreadable" {
		t.Errorf("first-run = %v", m)
	}
	steps, _ := m["steps"].([]any)
	if len(steps) != 1 {
		t.Fatalf("steps = %v", m["steps"])
	}
	s := steps[0].(map[string]any)
	if s["name"] != "Take the first full DB snapshot" || s["state"] != "waiting" || s["note"] != "n" {
		t.Errorf("step = %v", s)
	}
	// The plugin reads "waiting" as no copy unless this text starts the
	// detail or the note (firstRunCouldNotCheck in copy.go).
	if d, _ := s["detail"].(string); d != "Could not check for an existing snapshot: s3 unreachable" {
		t.Errorf("detail = %q", d)
	}
	if f, _ := s["failure"].(map[string]any); f["kind"] != "missing_permission" {
		t.Errorf("step failure = %v", s["failure"])
	}
	// A FirstRunReport always carries complete, so the plugin can tell
	// DBTrail's answer from another server's.
	if _, ok := jsonKeys(t, FirstRunReport{})["complete"]; !ok {
		t.Error("complete is omitted when false")
	}
	// The step states the plugin reads (copyFromFirstRun in copy.go).
	if got := []string{firstRunWaiting, firstRunRunning, firstRunDone, firstRunFailed}; !reflect.DeepEqual(got, []string{"waiting", "running", "done", "failed"}) {
		t.Errorf("step states = %v", got)
	}
}

func TestOpenEverestPluginCopyJobFields(t *testing.T) {
	m := jsonKeys(t, copyJobFromRecord(BaselineRunRecord{Kind: BaselineRunRefresh, SnapshotTime: "2026-12-19T03:00:00Z"}, false))
	if m["published"] != true {
		t.Errorf("a run that left a snapshot: %v", m)
	}
	if _, ok := jsonKeys(t, copyJobFromRecord(BaselineRunRecord{Kind: BaselineRunDump, Error: "x"}, false))["published"]; ok {
		t.Error("a run that left nothing says published")
	}
}
