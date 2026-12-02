package console

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/query"
)

// scheduleStateOf decodes GET /api/servers/{id}/backup-schedule. The
// schedule's key must be present, null or not: a client tells "no
// schedule" from "an older daemon" by the answer, not by a missing key.
func scheduleStateOf(t *testing.T, body []byte) (sched *backupScheduleDTO, pending bool, every string) {
	t.Helper()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	for _, k := range []string{"schedule", "default_on_first"} {
		if _, ok := raw[k]; !ok {
			t.Fatalf("the answer has no %q: %s", k, body)
		}
	}
	var got struct {
		Schedule       *backupScheduleDTO `json:"schedule"`
		DefaultOnFirst bool               `json:"default_on_first"`
		DefaultEvery   string             `json:"default_every"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	return got.Schedule, got.DefaultOnFirst, got.DefaultEvery
}

// The terminal reads one server's schedule without listing its snapshots,
// with the same rendering the Snapshots page gets from GET /api/baselines.
func TestBackupScheduleGet(t *testing.T) {
	t.Run("a saved schedule", func(t *testing.T) {
		srv, id := newScheduleServer(t, &stubScheduleReporter{full: true})
		path := "/api/servers/" + id + "/backup-schedule"
		if rec, body := doServersReq(t, srv, "PUT", path, `{"every":"5m"}`); rec.Code != 200 {
			t.Fatalf("PUT code=%d body=%s", rec.Code, body)
		}
		rec, body := doServersReq(t, srv, "GET", path, "")
		if rec.Code != 200 {
			t.Fatalf("GET code=%d body=%s", rec.Code, body)
		}
		sched, pending, _ := scheduleStateOf(t, body)
		if sched == nil || sched.Every != "5m" || !sched.Runnable || sched.NextRun == "" || pending {
			t.Fatalf("schedule %+v, pending %v", sched, pending)
		}
		// The same document the page reads.
		_, listing := doServersReqHeader(t, srv, "GET", "/api/baselines", "", id)
		if page := scheduleOf(t, listing); page == nil || page.Every != sched.Every || page.NextMethod != sched.NextMethod || page.Runnable != sched.Runnable {
			t.Fatalf("page %+v, route %+v", page, sched)
		}
	})
	t.Run("none yet, the default starts with the first snapshot", func(t *testing.T) {
		srv, id := newScheduleServer(t, &stubScheduleReporter{full: true})
		e, _ := srv.cm.reg.Get(id)
		e.DefaultScheduleOnFirst = true
		if err := srv.cm.reg.Update(e); err != nil {
			t.Fatal(err)
		}
		rec, body := doServersReq(t, srv, "GET", "/api/servers/"+id+"/backup-schedule", "")
		if rec.Code != 200 {
			t.Fatalf("GET code=%d body=%s", rec.Code, body)
		}
		sched, pending, every := scheduleStateOf(t, body)
		if sched != nil || !pending || every != DefaultBackupEvery {
			t.Fatalf("schedule %+v, pending %v, every %q", sched, pending, every)
		}
	})
	t.Run("none, and none coming", func(t *testing.T) {
		srv, id := newScheduleServer(t, &stubScheduleReporter{full: true})
		_, body := doServersReq(t, srv, "GET", "/api/servers/"+id+"/backup-schedule", "")
		sched, pending, every := scheduleStateOf(t, body)
		if sched != nil || pending || every != "" {
			t.Fatalf("schedule %+v, pending %v, every %q", sched, pending, every)
		}
	})
	t.Run("a console that runs no schedule loop still answers", func(t *testing.T) {
		// Reading is not writing: the PUT's 403 does not apply, and the
		// schedule says itself that it does not run here.
		srv, id := newScheduleServer(t, &stubScheduleReporter{full: true})
		if rec, body := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/backup-schedule", `{"every":"5m"}`); rec.Code != 200 {
			t.Fatalf("PUT code=%d body=%s", rec.Code, body)
		}
		srv.backupSchedules = nil
		rec, body := doServersReq(t, srv, "GET", "/api/servers/"+id+"/backup-schedule", "")
		if rec.Code != 200 {
			t.Fatalf("GET code=%d body=%s", rec.Code, body)
		}
		if sched, _, _ := scheduleStateOf(t, body); sched == nil || sched.Runnable || sched.Reason == "" {
			t.Fatalf("schedule %+v: a schedule this process cannot run must say why", sched)
		}
	})
	t.Run("an unknown server", func(t *testing.T) {
		srv, _ := newScheduleServer(t, &stubScheduleReporter{full: true})
		rec, body := doServersReq(t, srv, "GET", "/api/servers/nope/backup-schedule", "")
		if rec.Code != 404 || !strings.Contains(string(body), ErrUnknownServer.Error()) {
			t.Fatalf("code=%d body=%s", rec.Code, body)
		}
	})
}

// The rendering carries free text no profile redacts (run errors, skip
// reasons): a restricted session is refused it, whether the profile is the
// session's or the one the service was started with. GET /api/baselines
// refuses the first; the copy-job history withholds for both.
func TestBackupScheduleGet_refusedUnderAProfile(t *testing.T) {
	srv, id := newScheduleServer(t, &stubScheduleReporter{full: true})
	if rec, body := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/backup-schedule", `{"every":"5m"}`); rec.Code != 200 {
		t.Fatalf("PUT code=%d body=%s", rec.Code, body)
	}
	call := func(pol *ext.AccessPolicy) (int, string) {
		t.Helper()
		req := httptest.NewRequest("GET", "/api/servers/"+id+"/backup-schedule", nil)
		if pol != nil {
			req = req.WithContext(withPolicy(pol))
		}
		req.SetPathValue("id", id)
		rec := httptest.NewRecorder()
		srv.handleBackupScheduleGet(rec, req)
		return rec.Code, rec.Body.String()
	}
	if code, body := call(nil); code != 200 || !strings.Contains(body, `"every":"5m"`) {
		t.Fatalf("an unrestricted session: %d %s", code, body)
	}
	if code, body := call(&ext.AccessPolicy{Profile: "analyst", Permissions: ext.AllPermissions()}); code != 403 || strings.Contains(body, `"schedule"`) {
		t.Fatalf("a profiled session: %d %s", code, body)
	}
	srv.denyTables = []query.SchemaTable{{Schema: "shop", Table: "cards"}}
	if code, body := call(nil); code != 403 || strings.Contains(body, `"schedule"`) {
		t.Fatalf("a startup profile: %d %s", code, body)
	}
}

// A daemon older than the GET has only the PUT and DELETE at this path. Its
// router answers a method the path does not serve with 405, not 404: that is
// how the terminal tells an older DBTrail from a missing server. Pinned on
// the real router with a method this path still does not serve.
func TestBackupScheduleRoute_unservedMethodIs405(t *testing.T) {
	srv, id := newScheduleServer(t, &stubScheduleReporter{full: true})
	rec, body := doServersReq(t, srv, "PATCH", "/api/servers/"+id+"/backup-schedule", "")
	if rec.Code != 405 {
		t.Fatalf("code=%d body=%s, want 405", rec.Code, body)
	}
}
