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

// The plugin's own-login section (integrations/openeverest/backend/forward.go)
// tells DBTrail, with the registration token, that the PostgreSQL port may
// forward with the capture account: PUT /api/servers/{id}/route with exactly
// {"capture_account": true}. It decides by "forwarding" and "code", never by
// the sentences, and reads what the port does from GET /api/servers with the
// monitoring token: source_user, forward_with_capture_account,
// capture_account_refused, has_route, route_unreadable and route_is_capture.
// It calls the route once per press, never on a status read: each call makes
// DBTrail log in to the source (#3831).
func TestOpenEverestPluginForwardRoute(t *testing.T) {
	srv, _ := newRegistrationRouteServer(t)
	listed := func(id string) map[string]any {
		t.Helper()
		rec := monDo(t, srv, "GET", "/api/servers", monTestToken, "")
		var out struct {
			Servers []map[string]any `json:"servers"`
		}
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &out) != nil {
			t.Fatalf("GET /api/servers = %d %s", rec.Code, rec.Body)
		}
		for _, s := range out.Servers {
			if s["id"] == id {
				return s
			}
		}
		t.Fatalf("server %s not listed: %s", id, rec.Body)
		return nil
	}
	put := func(id, bearer, body string) (int, map[string]any) {
		t.Helper()
		rec := regDo(t, srv, "PUT", "/api/servers/"+id+"/route", bearer, body)
		var m map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &m)
		return rec.Code, m
	}

	pg := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	s := listed(pg.ID)
	if s["source_user"] != "repl" || s["forward_with_capture_account"] != false {
		t.Errorf("before the answer: source_user %v, forward_with_capture_account %v", s["source_user"], s["forward_with_capture_account"])
	}
	code, m := put(pg.ID, regTestToken, `{"capture_account": true}`)
	if code != http.StatusOK || m["forwarding"] != "capture_account" {
		t.Errorf("the answer = %d %v, want 200 with forwarding capture_account", code, m)
	}
	if s := listed(pg.ID); s["forward_with_capture_account"] != true {
		t.Errorf("after the answer: forward_with_capture_account %v", s["forward_with_capture_account"])
	}
	own := addRouteServer(t, srv, ServerEntry{Name: "own", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p",
		RouteDSN: "postgres://fwdself:" + monTestRouteSecret + "@pg.shop.svc:5432/app?sslmode=require"})
	if code, m := put(own.ID, regTestToken, `{"capture_account": true}`); code != http.StatusOK || m["forwarding"] != "forwarding_user" {
		t.Errorf("own forwarding user = %d %v", code, m)
	}
	if s := listed(own.ID); s["has_route"] != true {
		t.Errorf("own forwarding user listed: has_route %v", s["has_route"])
	}
	bad := addRouteServer(t, srv, ServerEntry{Name: "bad", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p",
		RouteDSN: "postgres://pg.shop.svc:5432/app"})
	if s := listed(bad.ID); s["route_unreadable"] != true {
		t.Errorf("unreadable forwarding account listed: route_unreadable %v", s["route_unreadable"])
	}
	// A forwarding account that is the capture account itself.
	same := addRouteServer(t, srv, ServerEntry{Name: "same", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p",
		RouteDSN: "postgres://repl:" + monTestSourceSecret + "@pg.shop.svc:5432/app?sslmode=require"})
	if s := listed(same.ID); s["route_is_capture"] != true {
		t.Errorf("forwarding account = capture account listed: route_is_capture %v", s["route_is_capture"])
	}
	repl := addRouteServer(t, srv, ServerEntry{Name: "repl", SourceDSN: regPGInCluster + "&replication=database", Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	if code, m := put(repl.ID, regTestToken, `{"capture_account": true}`); code != http.StatusOK || m["forwarding"] != "off" || forwardNoteOf(m) == "" {
		t.Errorf("refused source URL = %d %v, want off with a note", code, m)
	}
	if s := listed(repl.ID); s["forward_with_capture_account"] != true || forwardNoteOf(map[string]any{"forwarding_note": s["capture_account_refused"]}) == "" {
		t.Errorf("refused source URL listed: %v %v", s["forward_with_capture_account"], s["capture_account_refused"])
	}
	// The refusals the plugin decides by, by code.
	for _, c := range []struct {
		id, bearer, body string
		status           int
		code             string
	}{
		{pg.ID, regTestToken, `{"capture_account": false}`, http.StatusBadRequest, "registration_fields"},
		{pg.ID, regTestToken, `{"capture_account": true}` + strings.Repeat(" ", 4096), http.StatusRequestEntityTooLarge, "body_too_large"},
		{"nope", regTestToken, `{"capture_account": true}`, http.StatusNotFound, "unknown_server"},
	} {
		if code, m := put(c.id, c.bearer, c.body); code != c.status || m["code"] != c.code {
			t.Errorf("%s %q = %d %v, want %d %s", c.id, c.body, code, m, c.status, c.code)
		}
	}
	// A route the token may not call: 403 with its code. A DBTrail before
	// the route answered this 403 with no code, which the plugin reads as
	// "this DBTrail cannot do this".
	rec := regDo(t, srv, "PUT", "/api/servers/"+pg.ID, regTestToken, `{}`)
	if _, code := errorOf(t, rec.Body); rec.Code != http.StatusForbidden || code != "registration_token_route" {
		t.Errorf("PUT /api/servers/{id} with the token = %d %s, want 403 registration_token_route", rec.Code, rec.Body)
	}
}

// forwardNoteOf is the forwarding_note of an answer, "" when it is absent or not a
// string: an absent key decodes to nil, which is not "".
func forwardNoteOf(m map[string]any) string {
	s, _ := m["forwarding_note"].(string)
	return s
}

// DBTrail's warning about the capture role reaches the plugin as
// capture_account_warning, in the answer to the route only.
func TestOpenEverestPluginForwardWarning(t *testing.T) {
	srv, _ := newRegistrationRouteServerWith(t, &warningMonitorCtrl{warning: "the role is a superuser"})
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, `{"capture_account": true}`)
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("= %d %s", rec.Code, rec.Body)
	}
	if w, _ := m["capture_account_warning"].(string); w == "" || m["forwarding"] != "capture_account" {
		t.Errorf("capture_account_warning %v, forwarding %v", m["capture_account_warning"], m["forwarding"])
	}
}
