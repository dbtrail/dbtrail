package console

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const monOffProblem = "the file BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE names: no such file or directory"

const monOffWarnText = "refused a Bearer token that matches no credential while the monitoring token is off"

// newMonitoringOffServer is a console whose monitoring token was set and is
// off for problem ("" = none was set).
func newMonitoringOffServer(t *testing.T, problem string) *Server {
	t.Helper()
	srv, err := New(Config{
		Listen:                 monTestHost,
		Token:                  monTestAccess,
		MonitoringTokenProblem: problem,
		AuthPath:               filepath.Join(t.TempDir(), "auth.yaml"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// TestMonitoringTokenOffWarnsOnUnmatchedBearer: with the monitoring token off
// because of a problem, a Bearer that matches nothing gets the usual 401 and
// one ERROR naming the problem, never the value sent. More within the minute
// stay quiet; one after it warns again.
func TestMonitoringTokenOffWarnsOnUnmatchedBearer(t *testing.T) {
	buf := captureSlog(t)
	srv := newMonitoringOffServer(t, monOffProblem)
	none := monDo(t, srv, "GET", "/api/servers", "", "")
	sent := "the-value-a-monitoring-program-sends"

	rec := monDo(t, srv, "GET", "/api/servers", sent, "")
	if rec.Code != http.StatusUnauthorized || rec.Body.String() != none.Body.String() {
		t.Fatalf("GET with an unmatched Bearer = %d %q, want the plain 401 %q", rec.Code, rec.Body, none.Body)
	}
	log := buf.String()
	if strings.Count(log, monOffWarnText) != 1 {
		t.Fatalf("want one warning, log:\n%s", log)
	}
	for _, want := range []string{"level=ERROR", monOffProblem, "browser tab whose session expired"} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q:\n%s", want, log)
		}
	}
	if strings.Contains(log, sent) {
		t.Errorf("the log carries the value sent:\n%s", log)
	}

	monDo(t, srv, "GET", "/api/servers", sent, "")
	monDo(t, srv, "GET", "/api/servers/x/monitor", sent+"2", "")
	if n := strings.Count(buf.String(), monOffWarnText); n != 1 {
		t.Fatalf("%d warnings after three requests within a minute, want 1", n)
	}

	// A minute later, as the gate sees it.
	srv.monitoringOffWarn.mu.Lock()
	srv.monitoringOffWarn.last = time.Now().Add(-monitoringOffWarnEvery - time.Second)
	srv.monitoringOffWarn.mu.Unlock()
	monDo(t, srv, "GET", "/api/servers", sent, "")
	if n := strings.Count(buf.String(), monOffWarnText); n != 2 {
		t.Fatalf("%d warnings after a request a minute later, want 2", n)
	}
}

// TestMonitoringTokenOffWarnOnlyForAnUnmatchedBearer: no warning when no
// monitoring token was set (a wrong Bearer is just a wrong Bearer), for a
// request with no credential, for a stale cookie (a browser, and the
// monitoring token is never a cookie), or for a credential that matches.
func TestMonitoringTokenOffWarnOnlyForAnUnmatchedBearer(t *testing.T) {
	buf := captureSlog(t)

	notSet := newMonitoringOffServer(t, "")
	if rec := monDo(t, notSet, "GET", "/api/servers", "wrong", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong Bearer, no monitoring token set = %d, want 401", rec.Code)
	}

	srv := newMonitoringOffServer(t, monOffProblem)
	if rec := monDo(t, srv, "GET", "/api/servers", "", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no credential = %d, want 401", rec.Code)
	}
	req := httptest.NewRequest("GET", "http://"+monTestHost+"/api/servers", nil)
	req.AddCookie(&http.Cookie{Name: sessionCookieNameFor(req), Value: "bcs_stale"})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("stale cookie = %d, want 401", rec.Code)
	}
	if rec := monDo(t, srv, "GET", "/api/capabilities", monTestAccess, ""); rec.Code != http.StatusOK {
		t.Fatalf("access token = %d %s, want 200", rec.Code, rec.Body)
	}
	if strings.Contains(buf.String(), monOffWarnText) {
		t.Fatalf("warned where it must not:\n%s", buf.String())
	}
}

func TestWarnGate(t *testing.T) {
	var g warnGate
	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		at   time.Duration
		want bool
	}{
		{0, true},
		{time.Second, false},
		{time.Minute - time.Nanosecond, false},
		{time.Minute, true},
		{time.Minute + 30*time.Second, false},
		{3 * time.Minute, true},
	} {
		if got := g.allow(t0.Add(c.at), time.Minute); got != c.want {
			t.Errorf("allow at +%v = %v, want %v", c.at, got, c.want)
		}
	}

	// Many at once: one goes through.
	var h warnGate
	var wg sync.WaitGroup
	var mu sync.Mutex
	passed := 0
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if h.allow(t0, time.Minute) {
				mu.Lock()
				passed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if passed != 1 {
		t.Fatalf("%d of 50 concurrent events went through, want 1", passed)
	}
}
