package console

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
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
	// The plugin reads "waiting" as no copy unless this text is somewhere in
	// the detail or the note (firstRunCouldNotCheck in copy.go): alone here,
	// after the blocked step's own sentences in TestOpenEverestPluginRoutes.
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

// The three routes themselves, with the monitoring token, as the plugin
// calls them: the wrapper keys it decodes, the 403 the baseline route
// answers when full reads from the web interface are off, "jobs" as a list
// even when empty, and the real snapshot step for waiting, done and an
// unreadable snapshot folder. The first-run route on this test server has
// no index database, so its steps come from backupStep directly.
func TestOpenEverestPluginRoutes(t *testing.T) {
	srv, id := newMonitoringServer(t)
	get := func(tail string) (int, map[string]json.RawMessage, string) {
		t.Helper()
		rec := monDo(t, srv, "GET", "/api/servers/"+id+"/"+tail, monTestToken, "")
		var m map[string]json.RawMessage
		if rec.Code == http.StatusOK {
			if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
				t.Fatalf("%s: %v: %s", tail, err, rec.Body)
			}
		}
		return rec.Code, m, rec.Body.String()
	}

	// Full reads off: no baseline controller.
	if code, _, body := get("baseline"); code != http.StatusForbidden {
		t.Errorf("baseline with full reads off = %d %s, want 403", code, body)
	}
	srv.baselineCtrl = &stubBaselineCtrl{status: BaselineStatus{State: "running", Progress: &ReadProgress{Line: "reading"}}}
	code, m, body := get("baseline")
	var b BaselineStatus
	if code != http.StatusOK || json.Unmarshal(m["baseline"], &b) != nil || b.State != "running" || b.Progress == nil || b.Progress.Line != "reading" {
		t.Errorf("baseline = %d %s", code, body)
	}

	code, m, body = get("first-run")
	if _, ok := m["complete"]; code != http.StatusOK || !ok {
		t.Errorf("first-run = %d %s", code, body)
	}

	hist, err := OpenBaselineHistory(filepath.Join(t.TempDir(), "console-baseline-history.json"))
	if err != nil {
		t.Fatal(err)
	}
	srv.baselineHistory = hist
	code, m, body = get("copy-jobs")
	if code != http.StatusOK || string(m["jobs"]) != "[]" {
		t.Errorf("empty copy-jobs = %d %s, want jobs as []", code, body)
	}
	if err := hist.Append(BaselineRunRecord{ServerID: id, Kind: BaselineRunRefresh, StartedAt: "2026-12-19T03:00:00Z", FinishedAt: "2026-12-19T03:04:00Z", SnapshotTime: "2026-12-19T03:00:00Z"}); err != nil {
		t.Fatal(err)
	}
	code, m, body = get("copy-jobs")
	var jobs []map[string]any
	if code != http.StatusOK || json.Unmarshal(m["jobs"], &jobs) != nil || len(jobs) != 1 || jobs[0]["published"] != true {
		t.Errorf("copy-jobs = %d %s", code, body)
	}

	// The real snapshot step.
	waiting, _ := backupStep(firstRunInput{Backup: &BaselineStatus{State: "idle"}})
	done, _ := backupStep(firstRunInput{Backup: &BaselineStatus{State: "idle"}, SnapshotExists: true})
	unread, _ := backupStep(firstRunInput{Backup: &BaselineStatus{State: "idle"}, SnapshotCheckError: "s3: AccessDenied"})
	off, _ := backupStep(firstRunInput{BackupOff: true, SnapshotCheckError: "s3: AccessDenied"})
	for _, c := range []struct {
		step  FirstRunStep
		state string
	}{{waiting, "waiting"}, {done, "done"}, {unread, "waiting"}, {off, "waiting"}} {
		if c.step.Name != "Take the first full DB snapshot" || c.step.State != c.state {
			t.Errorf("step = %+v, want %s", c.step, c.state)
		}
	}
	const couldNot = "Could not check for an existing snapshot: s3: AccessDenied"
	if unread.Detail != couldNot {
		t.Errorf("unreadable folder detail = %q", unread.Detail)
	}
	// Full reads off: the text comes after the blocked step's own sentences.
	if !strings.HasSuffix(off.Detail, " "+couldNot) || strings.HasPrefix(off.Detail, "Could not") {
		t.Errorf("full reads off, unreadable folder detail = %q", off.Detail)
	}
}

// The two routes the plugin calls with the registration token to leave
// reports working (integrations/openeverest/backend/reports.go), as it calls
// them: the 202 with a "baseline" object it requires of a started read, the
// 409 of a read that runs, the one body it sends to the route and the "id" it
// requires of the answer, the port refusal the list drops once the yes is
// saved, and the words of the 403 it reads as a DBTrail without the route.
func TestOpenEverestPluginReportsRoutes(t *testing.T) {
	srv, bctrl := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})

	refused := func() string {
		t.Helper()
		rec := monDo(t, srv, "GET", "/api/servers", monTestToken, "")
		var list struct {
			Servers []struct {
				ID            string `json:"id"`
				PGPortRefused string `json:"pg_port_refused"`
				SourceUser    string `json:"source_user"`
				RouteUser     string `json:"route_user"`
			} `json:"servers"`
		}
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &list) != nil {
			t.Fatalf("list = %d %s", rec.Code, rec.Body)
		}
		for _, s := range list.Servers {
			if s.ID == e.ID {
				// The plugin decides on these two as well (forwardStep).
				if s.SourceUser != "repl" || s.RouteUser != "" {
					t.Errorf("list says source_user %q, route_user %q", s.SourceUser, s.RouteUser)
				}
				return s.PGPortRefused
			}
		}
		t.Fatalf("the list has no server %s: %s", e.ID, rec.Body)
		return ""
	}
	if refused() == "" {
		t.Error("a PostgreSQL server with no answer about forwarding is listed as served by the port")
	}

	// The body is the plugin's struct as encoding/json writes it.
	body, err := json.Marshal(struct {
		CaptureAccount bool `json:"capture_account"`
	}{true})
	if err != nil {
		t.Fatal(err)
	}
	rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, string(body))
	var saved struct {
		ID         string `json:"id"`
		Forwarding string `json:"forwarding"`
	}
	// The plugin reads "off" as a yes that changed nothing.
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &saved) != nil || saved.ID != e.ID || saved.Forwarding != "capture_account" {
		t.Errorf("route = %d %s, want 200 with the server's id and forwarding capture_account", rec.Code, rec.Body)
	}
	if why := refused(); why != "" {
		t.Errorf("after the yes the list still says the port refuses the server: %s", why)
	}

	// The read: the plugin sends an empty JSON object.
	rec = regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", regTestToken, "{}")
	var started map[string]json.RawMessage
	if rec.Code != http.StatusAccepted || json.Unmarshal(rec.Body.Bytes(), &started) != nil || len(started["baseline"]) == 0 || string(started["baseline"]) == "null" {
		t.Errorf("read = %d %s, want 202 with a baseline object", rec.Code, rec.Body)
	}
	bctrl.err = ErrBaselineRunning
	// The codes the plugin decides by (codeReadRunning, codeReadBusy and
	// codeSnapshotExists in reports.go).
	var e409 map[string]string
	if rec = regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", regTestToken, "{}"); rec.Code != http.StatusConflict ||
		json.Unmarshal(rec.Body.Bytes(), &e409) != nil || e409["code"] != "baseline_running" {
		t.Errorf("a read that runs = %d %s, want 409 baseline_running", rec.Code, rec.Body)
	}
	if codeBaselineBusy != "baseline_busy" || reasonRegistrationSnapshotExists != "registration_snapshot_exists" || reasonRegistrationTokenRoute != "registration_token_route" {
		t.Error("a code the OpenEverest plugin decides by changed its spelling")
	}

	// A route outside the token's list: the plugin tells an older DBTrail by
	// these words in a 403 that carries this code or, before it had one, none.
	rec = regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline/restore", regTestToken, "{}")
	var e403 map[string]string
	if rec.Code != http.StatusForbidden || json.Unmarshal(rec.Body.Bytes(), &e403) != nil ||
		!strings.Contains(e403["error"], "the registration token only calls") || e403["code"] != reasonRegistrationTokenRoute {
		t.Errorf("a route outside the list = %d %s", rec.Code, rec.Body)
	}
}
