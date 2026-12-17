package console

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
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
	monForbiddenMsg = "forbidden: your role lacks the "
)

// newMonitoringServer is a watch-shaped console (a monitor controller, so
// GET /api/servers/{id}/monitor answers) with one registry server, an access
// token and the monitoring token. It returns the server and the entry's id.
func newMonitoringServer(t *testing.T) (*Server, string) {
	t.Helper()
	clearStores(t)
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	e, err := reg.Add(ServerEntry{Name: "prod", DSN: "u:p@tcp(127.0.0.1:9)/bintrail_index"})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(Config{
		Listen:          monTestHost,
		Token:           monTestAccess,
		MonitoringToken: monTestToken,
		Registry:        reg,
		MonitorCtrl:     &stubMonitorCtrl{},
		AuthPath:        filepath.Join(t.TempDir(), "auth.yaml"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv, e.ID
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
	if strings.Contains(rec.Body.String(), "u:p@") {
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

// TestMonitoringTokenDeniedBeyondItsGrant: routes outside servers:read and
// status:read are refused by the policy, with the permission named. The
// message is asserted, not only the code: GET /api/servers/{id}/monitor on a
// console without a monitor controller is also a 403, from the handler.
func TestMonitoringTokenDeniedBeyondItsGrant(t *testing.T) {
	srv, id := newMonitoringServer(t)
	for _, c := range []struct{ path, perm string }{
		{"/api/events", string(ext.PermQueryExecute)},
		{"/api/schemas", string(ext.PermQueryExecute)},
		{"/api/schema-changes", string(ext.PermQueryExecute)},
		{"/api/baselines/download", string(ext.PermQueryExecute)},
		{"/api/servers/" + id + "/sql-export/download", string(ext.PermQueryExecute)},
		{"/api/reconstruct", string(ext.PermReconstructExecute)},
		{"/api/sql", string(ext.PermSQLExecute)},
		{"/api/mcp-token", string(ext.PermSettingsRead)},
		{"/api/flashback", string(ext.PermSettingsRead)},
		{"/api/storage", string(ext.PermSettingsRead)},
		{"/api/servers/draft", string(ext.PermServersWrite)},
		{"/api/ext-settings/some-panel/", string(ext.PermSettingsRead)},
		{"/api/ext/some-view/", string(ext.PermExtViewRead)},
	} {
		rec := monDo(t, srv, "GET", c.path, monTestToken, "")
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), monForbiddenMsg+c.perm) {
			t.Errorf("GET %s = %d body=%s, want 403 naming %s", c.path, rec.Code, rec.Body, c.perm)
		}
	}
}

// TestMonitoringTokenRefusedRowDataInsideItsGrant: verify/explain is
// servers:read but answers with row values, so this token is refused it with
// its own message. The message is what is asserted: this console has no
// verify controller, so the handler alone would also answer 403.
func TestMonitoringTokenRefusedRowDataInsideItsGrant(t *testing.T) {
	sink := installFakeSink(t)
	srv, id := newMonitoringServer(t)
	for _, path := range []string{
		"/api/servers/" + id + "/verify/explain?schema=app&table=orders",
		"/api/servers/" + id + "/verify/explain/",
		"/api/servers/other-id/verify/explain",
	} {
		rec := monDo(t, srv, "GET", path, monTestToken, "")
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), monitoringRowDataMessage) {
			t.Errorf("GET %s = %d body=%s, want 403 with the row-data refusal", path, rec.Code, rec.Body)
		}
	}
	evs := sink.all()
	if len(evs) != 3 || evs[0].Actor != monitoringTokenActor || evs[0].Detail["reason"] != "monitoring_token_row_data" {
		t.Errorf("audit events = %+v, want 3 row-data refusals by %s", evs, monitoringTokenActor)
	}
	// Its siblings stay on the grant: the refusal is this one route, not a
	// prefix.
	for _, path := range []string{"/api/servers/" + id + "/verify", "/api/servers/" + id + "/verify/history"} {
		rec := monDo(t, srv, "GET", path, monTestToken, "")
		if strings.Contains(rec.Body.String(), monitoringRowDataMessage) {
			t.Errorf("GET %s got the row-data refusal: %s", path, rec.Body)
		}
	}
	// The access token is not affected.
	if rec := monDo(t, srv, "GET", "/api/servers/"+id+"/verify/explain", monTestAccess, ""); strings.Contains(rec.Body.String(), monitoringRowDataMessage) {
		t.Errorf("the access token got the monitoring refusal: %s", rec.Body)
	}
}

// TestMonitoringTokenOnlyReads: every method but GET is refused before the
// route is looked up, including routes its policy would allow (POST
// /api/servers/test is servers:read and dials the address in its body) and the
// permission-free auth verbs.
func TestMonitoringTokenOnlyReads(t *testing.T) {
	srv, id := newMonitoringServer(t)
	authFile := srv.authPath
	for _, c := range []struct{ method, path, body string }{
		{"POST", "/api/servers", `{"name":"x","dsn":"u:p@tcp(h:3306)/db"}`},
		{"POST", "/api/servers/test", `{"dsn":"u:p@tcp(10.0.0.1:3306)/db"}`},
		{"POST", "/api/servers/" + id + "/test", `{}`},
		{"PUT", "/api/servers/" + id, `{"name":"y"}`},
		{"DELETE", "/api/servers/" + id, ""},
		{"POST", "/api/servers/" + id + "/monitor/start", `{}`},
		{"POST", "/api/mcp-token", `{}`},
		{"POST", "/api/auth/logout", `{}`},
		{"POST", "/api/auth/password", `{"current_password":"","new_password":"a-long-enough-password-1"}`},
		{"HEAD", "/api/servers", ""},
	} {
		rec := monDo(t, srv, c.method, c.path, monTestToken, c.body)
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s %s = %d body=%s, want 403", c.method, c.path, rec.Code, rec.Body)
			continue
		}
		if c.method != "HEAD" && !strings.Contains(rec.Body.String(), monitoringReadOnlyMessage) {
			t.Errorf("%s %s body=%s, want the read-only refusal", c.method, c.path, rec.Body)
		}
	}
	if _, ok := srv.cm.reg.Get(id); !ok {
		t.Error("the registry server is gone after a refused DELETE")
	}
	if _, err := os.Stat(authFile); !os.IsNotExist(err) {
		t.Errorf("a refused first-password request left a login file at %s (stat err = %v)", authFile, err)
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
