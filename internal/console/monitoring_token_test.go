package console

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/dbtrail/dbtrail/ext"
)

// The read-only monitoring token (monitoring_token.go). Edge cases, one test
// each: empty value (off), equal to the access token or the local token
// (refused at start), spaces or line breaks (refused at start), the two
// routes it exists for (200), a data route and a settings route (403 from the
// policy), every non-GET method including the permission-free auth verbs (403
// before routing), the session cookie (401), /mcp (401), the bind policy and
// first-run setup (untouched), capabilities (exactly two permissions) and the
// audit actor (its own name).

const (
	monTestToken    = "mon-0123456789abcdef"
	monTestAccess   = "access-tok"
	monTestHost     = "127.0.0.1:8090"
	monForbiddenMsg = "forbidden: the monitoring token holds only servers:read and status:read; this route needs "
	// monTestDSNSecret is the registry server's index password: no answer
	// to the monitoring token may carry it.
	monTestDSNSecret = "mon-dsn-secret-pw"
	// monTestSourceSecret and monTestRouteSecret are the passwords of the
	// server's capture account and forwarding account: no answer to the
	// monitoring token may carry them either.
	monTestSourceSecret = "mon-source-secret-pw"
	monTestRouteSecret  = "mon-route-secret-pw"
)

// countingVerifyCtrl records Explain calls, so a test can tell a refused
// request from one whose handler ran.
type countingVerifyCtrl struct {
	stubVerifyCtrl
	explains atomic.Int32
}

func (c *countingVerifyCtrl) Explain(serverID, schema, table string) (*VerifyExplanation, error) {
	c.explains.Add(1)
	return &VerifyExplanation{Schema: schema, Table: table}, nil
}

// newMonitoringServer is a watch-shaped console (a monitor controller, so
// GET /api/servers/{id}/monitor answers) with one registry server, an access
// token and the monitoring token. It returns the server and the entry's id.
func newMonitoringServer(t *testing.T) (*Server, string) {
	t.Helper()
	srv, id, _ := newMonitoringServerVerify(t)
	return srv, id
}

// newMonitoringServerVerify is newMonitoringServer with its verify controller.
func newMonitoringServerVerify(t *testing.T) (*Server, string, *countingVerifyCtrl) {
	t.Helper()
	clearStores(t)
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	e, err := reg.Add(ServerEntry{
		Name:      "prod",
		DSN:       "u:" + monTestDSNSecret + "@tcp(127.0.0.1:9)/bintrail_index",
		SourceDSN: "repl:" + monTestSourceSecret + "@tcp(127.0.0.1:9)/",
		RouteDSN:  "fwd:" + monTestRouteSecret + "@tcp(127.0.0.1:9)/app",
	})
	if err != nil {
		t.Fatal(err)
	}
	vc := &countingVerifyCtrl{stubVerifyCtrl: stubVerifyCtrl{status: VerifyStatus{State: "idle"}}}
	srv, err := New(Config{
		Listen:          monTestHost,
		Token:           monTestAccess,
		MonitoringToken: monTestToken,
		Registry:        reg,
		MonitorCtrl:     &stubMonitorCtrl{},
		VerifyCtrl:      vc,
		AuthPath:        filepath.Join(t.TempDir(), "auth.yaml"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv, e.ID, vc
}

// monDo sends one request with the given bearer (none when "").
func monDo(t *testing.T, srv *Server, method, path, bearer, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "http://"+monTestHost+path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func TestMonitoringTokenOffWhenEmpty(t *testing.T) {
	srv, err := New(Config{Listen: monTestHost, Token: monTestAccess, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if srv.monitoring != nil {
		t.Fatalf("monitoring = %+v with no value set, want nil (off)", srv.monitoring)
	}
	if srv.monitoring.matches("") || srv.monitoring.matches(monTestToken) {
		t.Fatal("an unset monitoring token matched a value")
	}
	if rec := monDo(t, srv, "GET", "/api/servers", monTestToken, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/servers with an unconfigured monitoring token = %d, want 401", rec.Code)
	}
}

func TestMonitoringTokenEqualToAccessTokenRefusesToStart(t *testing.T) {
	_, err := New(Config{Listen: monTestHost, Token: "same-value", MonitoringToken: "same-value", AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if !errors.Is(err, errMonitoringTokenIsAccessToken) {
		t.Fatalf("New with monitoring token == access token: err = %v, want errMonitoringTokenIsAccessToken", err)
	}
	for _, want := range []string{"BINTRAIL_CONSOLE_MONITORING_TOKEN", "BINTRAIL_CONSOLE_TOKEN", "full access"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not name %q", err, want)
		}
	}
}

func TestMonitoringTokenEqualToLocalTokenRefusesToStart(t *testing.T) {
	saved := makeLocalToken
	t.Cleanup(func() { makeLocalToken = saved })
	makeLocalToken = func() (string, error) { return monTestToken, nil }

	_, err := New(Config{
		Listen:          monTestHost,
		Token:           monTestAccess,
		MonitoringToken: monTestToken,
		LocalAccessPath: filepath.Join(t.TempDir(), LocalAccessFileName),
		AuthPath:        filepath.Join(t.TempDir(), "auth.yaml"),
	})
	if !errors.Is(err, errMonitoringTokenIsLocalToken) {
		t.Fatalf("New with monitoring token == local token: err = %v, want errMonitoringTokenIsLocalToken", err)
	}

	// A different local token starts fine: the check compares, it does not
	// refuse every run that writes a local access file.
	makeLocalToken = func() (string, error) { return "another-local-token", nil }
	if _, err := New(Config{
		Listen:          monTestHost,
		Token:           monTestAccess,
		MonitoringToken: monTestToken,
		LocalAccessPath: filepath.Join(t.TempDir(), LocalAccessFileName),
		AuthPath:        filepath.Join(t.TempDir(), "auth.yaml"),
	}); err != nil {
		t.Fatalf("New with a different local token: %v", err)
	}
}

func TestMonitoringTokenWithSpacesRefusesToStart(t *testing.T) {
	for _, v := range []string{" " + monTestToken, monTestToken + "\n", monTestToken + "\r\n", "mon tok", "mon\ttok", "two\nlines"} {
		_, err := New(Config{Listen: monTestHost, Token: monTestAccess, MonitoringToken: v, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
		if !errors.Is(err, errMonitoringTokenSpaces) {
			t.Errorf("New with monitoring token %q: err = %v, want errMonitoringTokenSpaces", v, err)
		}
	}
}

// TestMonitoringTokenReadsTheTwoRoutes: the server list and one server's
// capture state, the two reads a monitoring program needs.
func TestMonitoringTokenReadsTheTwoRoutes(t *testing.T) {
	srv, id := newMonitoringServer(t)

	rec := monDo(t, srv, "GET", "/api/servers", monTestToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/servers = %d body=%s, want 200", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), id) {
		t.Errorf("GET /api/servers body does not list server %s: %s", id, rec.Body)
	}
	if strings.Contains(rec.Body.String(), monTestDSNSecret) {
		t.Errorf("GET /api/servers leaked the stored DSN's credentials: %s", rec.Body)
	}

	rec = monDo(t, srv, "GET", "/api/servers/"+id+"/monitor", monTestToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/servers/%s/monitor = %d body=%s, want 200", id, rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), `"monitor"`) {
		t.Errorf("monitor body = %s, want a monitor object", rec.Body)
	}
}

// monitoringReviewedRoutes are the GET routes the monitoring token's grant
// reaches and that it is let through to. Each was looked at for what it
// serves: capture status, the registry (masked), snapshot and job state,
// verdicts and names, never row values or a credential. A route added to
// apiRoutePerms on servers:read or status:read fails
// TestMonitoringTokenRouteTableIsReviewed until it is put here or in
// monitoringRefusedRoutes.
var monitoringReviewedRoutes = []string{
	"/api/status",
	"/api/coverage",
	"/api/server-groups", // group names and their servers' ids and names (#3929)
	"/api/capture-status",
	"/api/capacity",
	"/api/series",
	"/api/uncaptured-tables",
	"/api/servers/{}/monitor",
	"/api/servers/{}/first-run",
	"/api/servers/{}/baseline",
	"/api/servers/{}/baseline/restore",
	"/api/servers/{}/copy-jobs",
	"/api/servers/{}/sql-export",
	"/api/servers/{}/schema-snapshot",
	"/api/servers/{}/verify",
	"/api/servers/{}/verify/history",
	"/api/servers/{}",
	"/api/servers",
	"/api/baselines",
	"/api/servers/{}/backup-schedule",
	"/api/baselines/files",
	"/api/servers/{}/hidden",
	"/api/capabilities",
}

// monitoringReviewedAnswer200 are the reviewed routes that answer 200 on the
// test server, which has no live database: the leak check below reads a real
// answer on these, not an error page. The others answer an error there (the
// index or the source cannot be reached), and their status is logged.
var monitoringReviewedAnswer200 = []string{
	"/api/servers",
	"/api/servers/{}",
	"/api/servers/{}/monitor",
	"/api/servers/{}/first-run",
	"/api/capabilities",
	"/api/capture-status",
	"/api/servers/{}/hidden",
	"/api/servers/{}/backup-schedule",
	"/api/servers/{}/verify",
}

// monitoringGrantReaches reports whether the token's policy lets a route
// with this permission through authzMiddleware.
func monitoringGrantReaches(p ext.Permission) bool {
	return p == permAny || slices.Contains(monitoringPermissions, p)
}

// TestMonitoringTokenRouteTableIsReviewed walks every row of apiRoutePerms
// and drives each through the real handler with the monitoring token:
//
//   - a non-GET row: the read-only 403, whatever its permission;
//   - a GET row outside the grant: authzMiddleware's 403 naming the
//     permission;
//   - a GET row inside the grant: listed in monitoringRefusedRoutes (its own
//     403) or in monitoringReviewedRoutes (let through: no refusal of either
//     kind, and the answer never carries the server's index password).
//
// A GET row inside the grant that is in neither list fails: a new route
// reachable by this token has to be decided on, not inherited.
func TestMonitoringTokenRouteTableIsReviewed(t *testing.T) {
	srv, id := newMonitoringServer(t)
	refused := map[string]monitoringRefusal{}
	for _, rr := range monitoringRefusedRoutes {
		refused[rr.pattern] = rr
	}
	reviewed := map[string]bool{}
	for _, p := range monitoringReviewedRoutes {
		if reviewed[p] {
			t.Errorf("%s is listed twice in monitoringReviewedRoutes", p)
		}
		if _, both := refused[p]; both {
			t.Errorf("%s is both reviewed and refused", p)
		}
		reviewed[p] = true
	}
	used := map[string]bool{}

	for _, rp := range apiRoutePerms {
		path := strings.ReplaceAll(rp.pattern, "{}", id)
		if rp.method != http.MethodGet {
			rec := monDo(t, srv, rp.method, path, monTestToken, `{}`)
			if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), monitoringReadOnlyMessage) {
				t.Errorf("%s %s = %d %s, want the read-only 403", rp.method, rp.pattern, rec.Code, rec.Body)
			}
			continue
		}
		rec := monDo(t, srv, "GET", path, monTestToken, "")
		body := rec.Body.String()
		if !monitoringGrantReaches(rp.perm) {
			if rec.Code != http.StatusForbidden || !strings.Contains(body, monForbiddenMsg+string(rp.perm)) {
				t.Errorf("GET %s (%s) = %d %s, want the authz 403 naming %s", rp.pattern, rp.perm, rec.Code, body, rp.perm)
			}
			continue
		}
		used[rp.pattern] = true
		if rr, ok := refused[rp.pattern]; ok {
			if rec.Code != http.StatusForbidden || !strings.Contains(body, rr.message) {
				t.Errorf("GET %s = %d %s, want its own refusal %q", rp.pattern, rec.Code, body, rr.message)
			}
			continue
		}
		if !reviewed[rp.pattern] {
			t.Errorf("new route reachable by the monitoring token: GET %s (%s). Decide: add it to monitoringReviewedRoutes or monitoringRefusedRoutes", rp.pattern, rp.perm)
			continue
		}
		if strings.Contains(body, monForbiddenMsg) || strings.Contains(body, monitoringReadOnlyMessage) {
			t.Errorf("GET %s was refused to the monitoring token: %d %s", rp.pattern, rec.Code, body)
		}
		for _, rr := range monitoringRefusedRoutes {
			if strings.Contains(body, rr.message) {
				t.Errorf("GET %s got another route's refusal: %s", rp.pattern, body)
			}
		}
		t.Logf("reviewed GET %s answered the monitoring token %d", rp.pattern, rec.Code)
		if slices.Contains(monitoringReviewedAnswer200, rp.pattern) && rec.Code != http.StatusOK {
			t.Errorf("GET %s = %d %s, want 200: the leak check needs a real answer", rp.pattern, rec.Code, body)
		}
		// The index, capture and forwarding passwords, the access token and
		// the monitoring token itself.
		for _, secret := range []string{monTestDSNSecret, monTestSourceSecret, monTestRouteSecret, monTestAccess, monTestToken} {
			if strings.Contains(body, secret) {
				t.Errorf("GET %s answered the monitoring token with the secret %q: %s", rp.pattern, secret, body)
			}
		}
	}
	for _, p := range monitoringReviewedRoutes {
		if !used[p] {
			t.Errorf("monitoringReviewedRoutes lists %s, which is not a GET route the grant reaches", p)
		}
	}
	for _, p := range monitoringReviewedAnswer200 {
		if !reviewed[p] {
			t.Errorf("monitoringReviewedAnswer200 lists %s, which is not a reviewed route", p)
		}
	}
	for _, rr := range monitoringRefusedRoutes {
		if !used[rr.pattern] {
			t.Errorf("monitoringRefusedRoutes lists %s, which is not a GET route the grant reaches", rr.pattern)
		}
	}

	// The prefix-matched extension subtrees are not rows of the table.
	for _, c := range []struct{ path, perm string }{
		{"/api/ext-settings/some-panel/", string(ext.PermSettingsRead)},
		{"/api/ext/some-view/", string(ext.PermExtViewRead)},
	} {
		rec := monDo(t, srv, "GET", c.path, monTestToken, "")
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), monForbiddenMsg+c.perm) {
			t.Errorf("GET %s = %d %s, want the authz 403 naming %s", c.path, rec.Code, rec.Body, c.perm)
		}
	}

	// Nothing the walk did changed what the token holds: the policy pointer
	// is shared by every request.
	got := slices.Clone(srv.monitoring.policy.Permissions)
	slices.Sort(got)
	want := slices.Clone(monitoringPermissions)
	slices.Sort(want)
	if !slices.Equal(got, want) || srv.monitoring.policy.Profile != "" || srv.monitoring.policy.Restrictions != nil {
		t.Errorf("monitoring policy after the walk = %+v, want exactly %v and no data scope", srv.monitoring.policy, want)
	}

	// The refused writes left no trace.
	if _, ok := srv.cm.reg.Get(id); !ok {
		t.Error("the registry server is gone after the refused writes")
	}
	if _, err := os.Stat(srv.authPath); !os.IsNotExist(err) {
		t.Errorf("a refused password request left a login file at %s (stat err = %v)", srv.authPath, err)
	}
	if rec := monDo(t, srv, "HEAD", "/api/servers", monTestToken, ""); rec.Code != http.StatusForbidden {
		t.Errorf("HEAD /api/servers = %d, want 403", rec.Code)
	}
}

// TestMonitoringTokenRefusedRoutes: each refused route answers with its own
// message and audit reason, under every spelling of its path, and its
// handler never runs. Its siblings and the access token are unaffected.
func TestMonitoringTokenRefusedRoutes(t *testing.T) {
	sink := installFakeSink(t)
	srv, id, vc := newMonitoringServerVerify(t)
	q := "?schema=app&table=orders"
	for _, c := range []struct{ path, reason string }{
		{"/api/servers/" + id + "/verify/explain" + q, "monitoring_token_row_data"},
		{"/api/servers/" + id + "/verify/explain/" + q, "monitoring_token_row_data"},
		{"/api/servers/" + id + "/verify%2Fexplain" + q, "monitoring_token_row_data"},
		{"/api/servers/" + id + "%2Fverify/explain" + q, "monitoring_token_row_data"},
		{"/api/servers/other-id/verify/explain" + q, "monitoring_token_row_data"},
		{"/api/servers/" + id + "/baseline/estimate", "monitoring_token_source_query"},
		{"/api/servers/" + id + "/baseline%2Festimate", "monitoring_token_source_query"},
		// An encoded slash INSIDE the id: http.ServeMux routes it as one
		// segment (id "a/b"), so the explain handler would run; the decoded
		// path alone counts six segments and would not match.
		{"/api/servers/a%2Fb/verify/explain" + q, "monitoring_token_row_data"},
		{"/api/servers/a%2Fb/baseline/estimate", "monitoring_token_source_query"},
	} {
		before := len(sink.all())
		rec := monDo(t, srv, "GET", c.path, monTestToken, "")
		var rr monitoringRefusal
		for _, x := range monitoringRefusedRoutes {
			if x.reason == c.reason {
				rr = x
			}
		}
		if rec.Code != http.StatusForbidden || rr.reason != c.reason || !strings.Contains(rec.Body.String(), rr.message) {
			t.Errorf("GET %s = %d %s, want 403 with the %s refusal", c.path, rec.Code, rec.Body, c.reason)
		}
		evs := sink.all()
		if len(evs) != before+1 || evs[len(evs)-1].Actor != monitoringTokenActor || evs[len(evs)-1].Detail["reason"] != c.reason {
			t.Errorf("GET %s audit events = %+v, want one %s by %s", c.path, evs[before:], c.reason, monitoringTokenActor)
		}
	}
	// Paths the mux cleans are redirected before any handler, the
	// refusal's included; following the redirect lands on the refusal.
	for _, p := range []string{"/api/servers/" + id + "/verify/explain/." + q, "/api/servers/" + id + "/./verify/explain" + q} {
		rec := monDo(t, srv, "GET", p, monTestToken, "")
		if rec.Code == http.StatusOK {
			t.Errorf("GET %s = 200 %s, want a redirect or a refusal", p, rec.Body)
		}
	}
	if n := vc.explains.Load(); n != 0 {
		t.Fatalf("the explain handler ran %d times for the monitoring token", n)
	}

	// Siblings stay on the grant.
	for _, path := range []string{"/api/servers/" + id + "/verify", "/api/servers/" + id + "/verify/history", "/api/servers/" + id + "/baseline"} {
		rec := monDo(t, srv, "GET", path, monTestToken, "")
		for _, rr := range monitoringRefusedRoutes {
			if strings.Contains(rec.Body.String(), rr.message) {
				t.Errorf("GET %s got a refusal meant for %s: %s", path, rr.pattern, rec.Body)
			}
		}
	}
	// The access token reaches the handler: the counter above can count.
	if rec := monDo(t, srv, "GET", "/api/servers/"+id+"/verify/explain"+q, monTestAccess, ""); rec.Code != http.StatusOK || vc.explains.Load() != 1 {
		t.Errorf("access token GET verify/explain = %d %s, explains = %d; want 200 and the handler run once", rec.Code, rec.Body, vc.explains.Load())
	}
}

// TestMonitoringTokenIsNotAPortPassword: with the MySQL port on, the
// monitoring token is none of the passwords the port accepts, for any
// username, with or without an access token.
func TestMonitoringTokenIsNotAPortPassword(t *testing.T) {
	for _, mode := range []string{"with access token", "password only"} {
		t.Run(mode, func(t *testing.T) {
			clearStores(t)
			reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			e, err := reg.Add(ServerEntry{Name: "prod", DSN: "u:p@tcp(127.0.0.1:9)/bintrail_index"})
			if err != nil {
				t.Fatal(err)
			}
			cfg := Config{
				Listen:          monTestHost,
				MonitoringToken: monTestToken,
				Registry:        reg,
				FlashbackPath:   filepath.Join(t.TempDir(), "state", FlashbackFileName),
				AuthPath:        filepath.Join(t.TempDir(), "auth.yaml"),
			}
			if mode == "with access token" {
				cfg.Token = monTestAccess
			}
			srv, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			srv.ManageFlashback(&fakeFlashbackControl{fail: map[string]error{}})
			bearer := monTestAccess
			if cfg.Token == "" {
				if bearer, _, err = srv.sessions.Issue(); err != nil {
					t.Fatal(err)
				}
			}
			if rec := monDo(t, srv, "PUT", "/api/flashback", bearer, `{"enabled":true}`); rec.Code != http.StatusOK {
				t.Fatalf("turning the port on = %d %s", rec.Code, rec.Body)
			}
			if len(srv.FlashbackPasswords()) == 0 {
				t.Fatal("the port is on and accepts no password: the check below would prove nothing")
			}
			if slices.Contains(srv.FlashbackPasswords(), monTestToken) {
				t.Error("FlashbackPasswords() holds the monitoring token")
			}
			for _, u := range []string{"", "root", "prod", e.ID, "default", monTestToken} {
				if pws, _ := srv.FlashbackPasswordsFor(u); slices.Contains(pws, monTestToken) {
					t.Errorf("FlashbackPasswordsFor(%q) holds the monitoring token", u)
				}
				if pw, ok, _ := srv.MonitorPasswordFor(u); ok && pw == monTestToken {
					t.Errorf("MonitorPasswordFor(%q) is the monitoring token", u)
				}
			}
			if slices.Contains(srv.AllFlashbackPasswords(), monTestToken) {
				t.Error("AllFlashbackPasswords() holds the monitoring token")
			}
		})
	}
}

// TestMonitoringTokenAuthenticatesAsItsOwnKind pins the second belt behind the
// GET-only one: the token authenticates as its own kind with a policy, and the
// first-password branch of the password handler refuses that kind. Even with
// the method check gone, it could not claim the console's first password.
func TestMonitoringTokenAuthenticatesAsItsOwnKind(t *testing.T) {
	srv, _ := newMonitoringServer(t)
	var seen *http.Request
	h := srv.tokenMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest("GET", "http://"+monTestHost+"/api/servers", nil)
	req.Header.Set("Authorization", "Bearer "+monTestToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || seen == nil {
		t.Fatalf("tokenMiddleware = %d, want the request let in", rec.Code)
	}
	if got := authKindFrom(seen.Context()); got != authKindMonitoring {
		t.Errorf("auth kind = %v, want authKindMonitoring", got)
	}
	pol := policyFrom(seen.Context())
	if pol == nil {
		t.Fatal("the monitoring token was let in with no policy (full access)")
	}
	if pol.DataRestricted() {
		t.Errorf("policy = %+v, want permissions only (no profile, no restrictions)", pol)
	}

	// The password handler, reached directly with the context the middleware
	// built: no password exists yet, so this is the first-password branch.
	pw := httptest.NewRequest("POST", "http://"+monTestHost+"/api/auth/password",
		strings.NewReader(`{"current_password":"","new_password":"a-long-enough-password-1"}`))
	pw.Header.Set("Content-Type", "application/json")
	pw = pw.WithContext(seen.Context())
	rec = httptest.NewRecorder()
	srv.handlePasswordChange(rec, pw)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("first password with the monitoring token's context = %d body=%s, want 403", rec.Code, rec.Body)
	}
	if _, err := os.Stat(srv.authPath); !os.IsNotExist(err) {
		t.Errorf("a login file exists at %s after the refusal (stat err = %v)", srv.authPath, err)
	}
}

func TestMonitoringTokenNotAcceptedAsCookie(t *testing.T) {
	srv, _ := newMonitoringServer(t)
	req := httptest.NewRequest("GET", "http://"+monTestHost+"/api/servers", nil)
	req.AddCookie(&http.Cookie{Name: sessionCookieNameFor(req), Value: monTestToken})
	req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: monTestToken})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/servers with the monitoring token as a cookie = %d, want 401", rec.Code)
	}
}

func TestMonitoringTokenNotAcceptedByMCP(t *testing.T) {
	srv, _ := newMonitoringServer(t)
	for _, path := range []string{"/mcp", "/mcp/prod"} {
		rec := monDo(t, srv, "POST", path, monTestToken, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("POST %s with the monitoring token = %d body=%s, want 401", path, rec.Code, rec.Body)
		}
	}
}

// TestMonitoringTokenWrongValueIsAPlain401: a near miss gets the same answer
// as no credential at all.
func TestMonitoringTokenWrongValueIsAPlain401(t *testing.T) {
	srv, _ := newMonitoringServer(t)
	none := monDo(t, srv, "GET", "/api/servers", "", "")
	for _, v := range []string{monTestToken + "x", monTestToken[:len(monTestToken)-1], strings.ToUpper(monTestToken)} {
		rec := monDo(t, srv, "GET", "/api/servers", v, "")
		if rec.Code != http.StatusUnauthorized || rec.Body.String() != none.Body.String() {
			t.Errorf("GET /api/servers with %q = %d %q, want the same 401 as no token (%q)", v, rec.Code, rec.Body, none.Body)
		}
	}
}

// TestMonitoringTokenIsNotABindCredential: it neither makes a non-loopback
// bind legal nor closes first-run setup on a loopback one.
func TestMonitoringTokenIsNotABindCredential(t *testing.T) {
	_, err := New(Config{Listen: "0.0.0.0:8090", MonitoringToken: monTestToken, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	var refusal bindRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("non-loopback bind with only a monitoring token: err = %v, want the bind refusal", err)
	}

	srv, err := New(Config{Listen: monTestHost, MonitoringToken: monTestToken, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if !srv.setupAllowed() {
		t.Fatal("a monitoring token closed first-run setup")
	}
}

func TestMonitoringTokenCapabilities(t *testing.T) {
	srv, _ := newMonitoringServer(t)
	rec := monDo(t, srv, "GET", "/api/capabilities", monTestToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/capabilities = %d body=%s", rec.Code, rec.Body)
	}
	var caps struct {
		Auth        authCapsInfo    `json:"auth"`
		Permissions map[string]bool `json:"permissions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &caps); err != nil {
		t.Fatal(err)
	}
	if caps.Auth.AuthKind != "monitoring" {
		t.Errorf("auth_kind = %q, want monitoring", caps.Auth.AuthKind)
	}
	var granted []string
	for p, ok := range caps.Permissions {
		if ok {
			granted = append(granted, p)
		}
	}
	sort.Strings(granted)
	want := []string{string(ext.PermServersRead), string(ext.PermStatusRead)}
	sort.Strings(want)
	if strings.Join(granted, ",") != strings.Join(want, ",") {
		t.Errorf("granted permissions = %v, want exactly %v", granted, want)
	}
}

// TestMonitoringTokenAuditActor: a request it makes is recorded under its own
// name, both for a policy denial and for the read-only refusal.
func TestMonitoringTokenAuditActor(t *testing.T) {
	sink := installFakeSink(t)
	srv, _ := newMonitoringServer(t)

	monDo(t, srv, "GET", "/api/events", monTestToken, "")
	monDo(t, srv, "POST", "/api/servers", monTestToken, `{}`)

	evs := sink.all()
	if len(evs) != 2 {
		t.Fatalf("audit events = %+v, want 2 (one denial, one read-only refusal)", evs)
	}
	for _, ev := range evs {
		if ev.Actor != monitoringTokenActor || ev.Action != "authz.denied" {
			t.Errorf("audit event = %+v, want actor %q action authz.denied", ev, monitoringTokenActor)
		}
	}
	if evs[1].Detail["reason"] != "monitoring_token_read_only" {
		t.Errorf("read-only refusal detail = %v, want reason monitoring_token_read_only", evs[1].Detail)
	}
	if monitoringTokenActor == tokenActor || monitoringTokenActor == localCLIActor || monitoringTokenActor == sessionUnidentifiedActor {
		t.Fatalf("monitoringTokenActor %q collides with another actor", monitoringTokenActor)
	}
}

// TestMonitoringTokenLeavesOtherCredentialsAlone: the access token keeps full
// access beside it.
func TestMonitoringTokenLeavesOtherCredentialsAlone(t *testing.T) {
	srv, _ := newMonitoringServer(t)
	rec := monDo(t, srv, "GET", "/api/capabilities", monTestAccess, "")
	var caps struct {
		Auth        authCapsInfo    `json:"auth"`
		Permissions map[string]bool `json:"permissions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &caps); err != nil {
		t.Fatalf("capabilities = %d %s: %v", rec.Code, rec.Body, err)
	}
	if caps.Auth.AuthKind != "token" {
		t.Errorf("access token auth_kind = %q, want token", caps.Auth.AuthKind)
	}
	for _, p := range ext.AllPermissions() {
		if !caps.Permissions[string(p)] {
			t.Errorf("access token lost %s beside a monitoring token", p)
		}
	}
}

// TestMonitoringTokenEqualToMCPTokenRefusesToStart: /mcp would accept the
// managed MCP token's value with its row-data tools, so a monitoring token
// equal to it is refused like one equal to the access token. A different
// managed token starts fine.
func TestMonitoringTokenEqualToMCPTokenRefusesToStart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "console-mcp-token.yaml")
	mcpTok, _, err := GenerateMCPToken(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = New(Config{Listen: monTestHost, Token: monTestAccess, MonitoringToken: mcpTok, MCPTokenPath: path, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if !errors.Is(err, errMonitoringTokenIsMCPToken) {
		t.Fatalf("New with monitoring token == managed MCP token: err = %v, want errMonitoringTokenIsMCPToken", err)
	}
	if _, err := New(Config{Listen: monTestHost, Token: monTestAccess, MonitoringToken: monTestToken, MCPTokenPath: path, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")}); err != nil {
		t.Fatalf("New with a monitoring token beside a different MCP token: %v", err)
	}
}

// TestMonitoringTokenStateInCapabilities: a full-access session reads whether
// the monitoring token is on, off or set-but-invalid; a scoped session, the
// monitoring token itself included, is not told.
func TestMonitoringTokenStateInCapabilities(t *testing.T) {
	state := func(t *testing.T, srv *Server, bearer string) (string, bool) {
		t.Helper()
		rec := monDo(t, srv, "GET", "/api/capabilities", bearer, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/capabilities = %d %s", rec.Code, rec.Body)
		}
		var caps struct {
			Auth map[string]any `json:"auth"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &caps); err != nil {
			t.Fatal(err)
		}
		v, ok := caps.Auth["monitoring_token"].(string)
		return v, ok
	}

	srv, _ := newMonitoringServer(t)
	if got, _ := state(t, srv, monTestAccess); got != "on" {
		t.Errorf("access token sees monitoring_token = %q, want on", got)
	}
	if got, present := state(t, srv, monTestToken); present {
		t.Errorf("the monitoring token sees monitoring_token = %q, want it omitted", got)
	}
	scoped, _, err := srv.sessions.IssueWithPolicy("viewer", &ext.AccessPolicy{Permissions: []ext.Permission{ext.PermStatusRead}})
	if err != nil {
		t.Fatal(err)
	}
	if got, present := state(t, srv, scoped); present {
		t.Errorf("a scoped session sees monitoring_token = %q, want it omitted", got)
	}

	off, err := New(Config{Listen: monTestHost, Token: monTestAccess, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := state(t, off, monTestAccess); got != "off" {
		t.Errorf("no monitoring token: monitoring_token = %q, want off", got)
	}

	bad, err := New(Config{Listen: monTestHost, Token: monTestAccess, MonitoringTokenProblem: "BINTRAIL_CONSOLE_MONITORING_TOKEN holds more than one line", AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := state(t, bad, monTestAccess); got != "invalid: BINTRAIL_CONSOLE_MONITORING_TOKEN holds more than one line" {
		t.Errorf("invalid monitoring token: monitoring_token = %q, want the reason", got)
	}
}

// TestMonitoringTokenRefusalsAreLogged: both refusals tokenMiddleware makes
// for this token leave a warning in the log, as authzMiddleware's do, so an
// operator reading the log sees a misbehaving monitoring program.
func TestMonitoringTokenRefusalsAreLogged(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	srv, id := newMonitoringServer(t)
	monDo(t, srv, "POST", "/api/servers", monTestToken, `{}`)
	monDo(t, srv, "GET", "/api/servers/"+id+"/baseline/estimate", monTestToken, "")
	log := buf.String()
	for _, want := range []string{
		"monitoring token refused a non-GET request",
		"monitoring token refused a route it is kept off",
		"reason=monitoring_token_source_query",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q:\n%s", want, log)
		}
	}
	// authzMiddleware's permission denial names who was denied.
	buf.Reset()
	monDo(t, srv, "GET", "/api/events", monTestToken, "")
	log = buf.String()
	for _, want := range []string{"request denied by session policy", "missing_permission=query:execute", "actor=" + monitoringTokenActor} {
		if !strings.Contains(log, want) {
			t.Errorf("permission-denial log lacks %q:\n%s", want, log)
		}
	}
}

// TestMonitoringTokenTypoRouteIs404: a GET to a path that is no /api route
// (a typo in the program's configuration) answers the monitoring token 404
// with what it can read, logs a WARN naming it, and keeps the audit row. The
// handler never runs (fail closed). Every other scoped session keeps the 403
// and the ERROR it had: for them an unclassified path is a route someone
// forgot to classify.
func TestMonitoringTokenTypoRouteIs404(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	sink := installFakeSink(t)

	srv, id := newMonitoringServer(t)
	for _, path := range []string{"/api/server", "/api/servers/" + id + "/monitors", "/api/servers/" + id + "/monitor/extra/depth"} {
		before := len(sink.all())
		rec := monDo(t, srv, "GET", path, monTestToken, "")
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), monitoringNoRouteMessage) {
			t.Errorf("monitoring token GET %s = %d %s, want 404 with the no-route message", path, rec.Code, rec.Body)
		}
		evs := sink.all()
		if len(evs) != before+1 || evs[len(evs)-1].Actor != monitoringTokenActor || evs[len(evs)-1].Detail["reason"] != "unclassified_route" {
			t.Errorf("GET %s audit = %+v, want one unclassified_route row by %s", path, evs[before:], monitoringTokenActor)
		}
	}
	log := buf.String()
	if !strings.Contains(log, "level=WARN") || !strings.Contains(log, "monitoring token asked for a path that is no /api route") || !strings.Contains(log, "actor="+monitoringTokenActor) {
		t.Errorf("log = %q, want a WARN naming the monitoring token", log)
	}
	if strings.Contains(log, "unclassified /api route refused for a scoped session") {
		t.Errorf("the monitoring token's typo was logged as the scoped-session ERROR: %s", log)
	}

	// Another scoped session: unchanged, 403 and the ERROR.
	buf.Reset()
	scoped, _, err := srv.sessions.IssueWithPolicy("viewer", &ext.AccessPolicy{Permissions: []ext.Permission{ext.PermServersRead}})
	if err != nil {
		t.Fatal(err)
	}
	rec := monDo(t, srv, "GET", "/api/server", scoped, "")
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "no authorization policy") {
		t.Errorf("scoped session GET /api/server = %d %s, want the 403 it always had", rec.Code, rec.Body)
	}
	if !strings.Contains(buf.String(), "level=ERROR") || !strings.Contains(buf.String(), "unclassified /api route refused for a scoped session") {
		t.Errorf("scoped session log = %q, want the ERROR it always had", buf.String())
	}
}

// TestMonitoringTokenStartRefusalsNameTheSource: every refusal to start names
// where the value came from, as the caller of New said it (the variable, the
// file, the dbtrail.cnf key), and BINTRAIL_CONSOLE_MONITORING_TOKEN when the
// caller said nothing.
func TestMonitoringTokenStartRefusalsNameTheSource(t *testing.T) {
	const src = "the file BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE names (console-monitoring-token-file in dbtrail.cnf)"
	mcpPath := filepath.Join(t.TempDir(), "console-mcp-token.yaml")
	mcpTok, _, err := GenerateMCPToken(mcpPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	saved := makeLocalToken
	t.Cleanup(func() { makeLocalToken = saved })
	makeLocalToken = func() (string, error) { return "local-equal-tok", nil }

	for _, c := range []struct {
		name string
		cfg  Config
		want error
	}{
		{"access token", Config{Token: "same-value", MonitoringToken: "same-value"}, errMonitoringTokenIsAccessToken},
		{"MCP token", Config{Token: monTestAccess, MonitoringToken: mcpTok, MCPTokenPath: mcpPath}, errMonitoringTokenIsMCPToken},
		{"local token", Config{Token: monTestAccess, MonitoringToken: "local-equal-tok", LocalAccessPath: filepath.Join(t.TempDir(), LocalAccessFileName)}, errMonitoringTokenIsLocalToken},
		{"spaces", Config{Token: monTestAccess, MonitoringToken: "a b"}, errMonitoringTokenSpaces},
	} {
		for _, source := range []string{src, ""} {
			cfg := c.cfg
			cfg.Listen = monTestHost
			cfg.AuthPath = filepath.Join(t.TempDir(), "auth.yaml")
			cfg.MonitoringTokenSource = source
			_, err := New(cfg)
			if !errors.Is(err, c.want) {
				t.Errorf("%s, source %q: err = %v, want %v", c.name, source, err, c.want)
				continue
			}
			wantSource := source
			if wantSource == "" {
				wantSource = "BINTRAIL_CONSOLE_MONITORING_TOKEN"
			}
			if !strings.HasPrefix(err.Error(), "the monitoring token from "+wantSource+": ") {
				t.Errorf("%s: refusal %q does not start with the source %q", c.name, err, wantSource)
			}
		}
	}
}
