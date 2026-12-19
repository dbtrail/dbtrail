package console

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/audittest"
)

// The history token (history_token.go). Edge cases, one test each: empty
// value (off), equal to the access, MCP or local token (refused at start,
// naming the source), equal to the monitoring token or with spaces or line
// breaks (off, the process starts, the reason in capabilities and the log),
// every allowed route (let through, the handler runs), every other route of
// the table and every other method (403 before routing), recover-cascade and
// /api/sql (403), encoded-slash and trailing-slash spellings, the session
// cookie (401), a wrong value (the same 401 as none), /mcp (401), the bind
// policy and first-run setup (untouched), the monitoring token on a history
// route (still 403), capabilities state, and the audit actor on a denial and
// on the query.run and recover.generate emissions.

const (
	histTestToken = "hist-0123456789abcdef"
	histTestHost  = monTestHost
)

// newHistoryServer is newMonitoringServer with the history token set too, so
// the two tokens are checked side by side.
func newHistoryServer(t *testing.T) (*Server, string) {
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
	srv, err := New(Config{
		Listen:          histTestHost,
		Token:           monTestAccess,
		MonitoringToken: monTestToken,
		HistoryToken:    histTestToken,
		Registry:        reg,
		MonitorCtrl:     &stubMonitorCtrl{},
		VerifyCtrl:      &countingVerifyCtrl{stubVerifyCtrl: stubVerifyCtrl{status: VerifyStatus{State: "idle"}}},
		AuthPath:        filepath.Join(t.TempDir(), "auth.yaml"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv, e.ID
}

// histDo is monDo with the X-Bintrail-Server header when server is not "".
func histDo(t *testing.T, srv *Server, method, path, bearer, server, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "http://"+histTestHost+path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if server != "" {
		req.Header.Set(serverHeader, server)
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func isHistoryAllowed(method, pattern string) bool {
	return slices.Contains(historyAllowedRoutes, historyRoute{method, pattern})
}

func TestHistoryTokenOffWhenEmpty(t *testing.T) {
	srv, err := New(Config{Listen: histTestHost, Token: monTestAccess, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if srv.history != nil {
		t.Fatalf("history = %+v with no value set, want nil (off)", srv.history)
	}
	if srv.history.matches("") || srv.history.matches(histTestToken) {
		t.Fatal("an unset history token matched a value")
	}
	if rec := histDo(t, srv, "GET", "/api/events", histTestToken, "", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/events with an unconfigured history token = %d, want 401", rec.Code)
	}
}

// TestHistoryTokenEqualToAnotherCredentialRefusesToStart: equal to any of the
// three credentials that would over-grant (access, MCP, local), New refuses
// and names where the value came from.
// A different value of each starts fine.
func TestHistoryTokenEqualToAnotherCredentialRefusesToStart(t *testing.T) {
	saved := makeLocalToken
	t.Cleanup(func() { makeLocalToken = saved })
	makeLocalToken = func() (string, error) { return "local-equal-tok", nil }

	mcpPath := filepath.Join(t.TempDir(), "console-mcp-token.yaml")
	mcpTok, _, err := GenerateMCPToken(mcpPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	const source = "the file BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE names (console-history-token-file in dbtrail.cnf)"
	for _, c := range []struct {
		name string
		cfg  Config
		want error
	}{
		{"access token", Config{Token: "same-value", HistoryToken: "same-value"}, errHistoryTokenIsAccessToken},
		{"MCP token", Config{Token: monTestAccess, HistoryToken: mcpTok, MCPTokenPath: mcpPath}, errHistoryTokenIsMCPToken},
		{"local token", Config{Token: monTestAccess, HistoryToken: "local-equal-tok", LocalAccessPath: filepath.Join(t.TempDir(), LocalAccessFileName)}, errHistoryTokenIsLocalToken},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := c.cfg
			cfg.Listen = histTestHost
			cfg.AuthPath = filepath.Join(t.TempDir(), "auth.yaml")
			cfg.HistoryTokenSource = source
			_, err := New(cfg)
			if !errors.Is(err, c.want) {
				t.Fatalf("New: err = %v, want %v", err, c.want)
			}
			if !strings.Contains(err.Error(), "the history token from "+source) {
				t.Errorf("refusal %q does not name the source", err)
			}
			// The same configuration with a different history token starts.
			cfg.HistoryToken = "another-history-value"
			cfg.AuthPath = filepath.Join(t.TempDir(), "auth.yaml")
			if _, err := New(cfg); err != nil {
				t.Errorf("New with a different history token: %v", err)
			}
		})
	}
	// With no source given, the refusal names the variable.
	_, err = New(Config{Listen: histTestHost, Token: "same-value", HistoryToken: "same-value", AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err == nil || !strings.Contains(err.Error(), "the history token from BINTRAIL_CONSOLE_HISTORY_TOKEN:") {
		t.Errorf("refusal with no source = %v, want it to name BINTRAIL_CONSOLE_HISTORY_TOKEN", err)
	}
}

// TestHistoryTokenEqualToMonitoringOrWithSpacesIsOff: a history token equal
// to the monitoring token, or with spaces in it, turns the history token off
// and the web interface starts. The log has an error without the value,
// capabilities says why, and a request carrying the value is answered as the
// monitoring token (or 401), never with history.
func TestHistoryTokenEqualToMonitoringOrWithSpacesIsOff(t *testing.T) {
	const source = "BINTRAIL_CONSOLE_HISTORY_TOKEN (console-history-token in dbtrail.cnf)"
	cases := []struct {
		name, value, mon, reason string
		wantCode                 int
	}{
		{"equal to the monitoring token", "Qz7samevalue9", "Qz7samevalue9", "same as the monitoring token", http.StatusForbidden},
	}
	for _, v := range []string{" " + histTestToken, histTestToken + "\n", histTestToken + "\r\n", "hist tok", "hist\ttok", "two\nlines", " "} {
		cases = append(cases, struct {
			name, value, mon, reason string
			wantCode                 int
		}{"spaces " + strconv.Quote(v), v, monTestToken, errHistoryTokenSpaces.Error(), http.StatusUnauthorized})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			buf := captureLog(t)
			srv, err := New(Config{Listen: histTestHost, Token: monTestAccess, MonitoringToken: c.mon, HistoryToken: c.value, HistoryTokenSource: source, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
			if err != nil {
				t.Fatalf("New = %v, want it to start with the history token off", err)
			}
			if srv.history != nil {
				t.Fatal("the history token is on")
			}
			state := srv.historyTokenState()
			if !strings.HasPrefix(state, "invalid: the history token from "+source+": ") || !strings.Contains(state, c.reason) {
				t.Errorf("history_token = %q, want invalid naming the source and %q", state, c.reason)
			}
			log := buf.String()
			if !strings.Contains(log, "level=ERROR") || !strings.Contains(log, "history token cannot be used, so it is off") || !strings.Contains(log, c.reason) {
				t.Errorf("log = %q, want an ERROR with the reason", log)
			}
			if trimmed := strings.TrimSpace(c.value); trimmed != "" && strings.Contains(log, trimmed) {
				t.Errorf("the log holds the value %q", trimmed)
			}
			bearer := strings.TrimSpace(c.value)
			if bearer == "" || strings.ContainsAny(bearer, " \t\n") {
				bearer = histTestToken
			}
			rec := histDo(t, srv, "GET", "/api/events", bearer, "", "")
			if rec.Code != c.wantCode {
				t.Errorf("GET /api/events with the value = %d %s, want %d", rec.Code, rec.Body, c.wantCode)
			}
		})
	}
	// The access token still refuses to start: that value would get more.
	_, err := New(Config{Listen: histTestHost, Token: "same-value", MonitoringToken: monTestToken, HistoryToken: "same-value", AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if !errors.Is(err, errHistoryTokenIsAccessToken) {
		t.Fatalf("New with the history token equal to the access token = %v, want the refusal", err)
	}
}

// TestHistoryRouteAllowed: the route check alone, over the spellings a
// client can send. Both readings of the path must match one row.
func TestHistoryRouteAllowed(t *testing.T) {
	cases := []struct {
		method, rawPath string
		want            bool
	}{
		{"GET", "/api/servers", true},
		{"GET", "/api/events", true},
		{"GET", "/api/events/head", true},
		{"GET", "/api/schema-changes", true},
		{"GET", "/api/schemas", true},
		{"GET", "/api/coverage", true},
		{"POST", "/api/recover", true},
		// A trailing slash reads as the same route to both checks; the
		// router then answers it as it would for any credential.
		{"GET", "/api/events/", true},
		{"POST", "/api/recover/", true},
		// Refused routes, with and without a trailing slash.
		{"POST", "/api/recover-cascade", false},
		{"POST", "/api/recover-cascade/", false},
		{"POST", "/api/recover%2Dcascade", false},
		{"POST", "/api/sql", false},
		{"GET", "/api/sql", false},
		{"POST", "/api/sql/", false},
		{"GET", "/api/servers/abc", false},
		{"GET", "/api/servers/abc/verify/explain", false},
		{"GET", "/api/reconstruct", false},
		{"GET", "/api/capabilities", false},
		{"GET", "/api/baselines/download", false},
		{"GET", "/api/servers/abc/sql-export/download", false},
		{"GET", "/api/ext/view/", false},
		// An encoded slash: the decoded reading spells an allowed route, the
		// router's does not, so it is refused.
		{"GET", "/api/events%2Fhead", false},
		{"GET", "/api%2Fevents", false},
		{"GET", "/api/servers%2F", false},
		{"POST", "/api%2Frecover", false},
		// Case is part of the path.
		{"GET", "/API/EVENTS", false},
		{"GET", "/api/Events", false},
		// The method is part of the route.
		{"POST", "/api/events", false},
		{"GET", "/api/recover", false},
		{"HEAD", "/api/events", false},
		{"OPTIONS", "/api/events", false},
		{"PUT", "/api/servers", false},
		{"PATCH", "/api/servers", false},
		{"DELETE", "/api/servers", false},
		{"PUT", "/api/recover", false},
		{"DELETE", "/api/recover", false},
		{"POST", "/api/servers", false},
		// A query string is not part of the path.
		{"GET", "/api/events?schema=app&table=users", true},
		{"GET", "/api/events/head?x=1", true},
		// The same prefix as an allowed route is another route.
		{"GET", "/api/events-x", false},
		{"GET", "/api/events/head/x", false},
		{"GET", "/api/serversx", false},
		{"GET", "/api/schemas-x", false},
		// An encoded "?" is part of the path, not a query string.
		{"GET", "/api/events%3Fx", false},
		// A ".." segment is never cleaned here (the outer router redirects
		// it first): as sent, it matches no row.
		{"GET", "/api/sql/../events", false},
		{"GET", "/api/events/../sql", false},
		{"POST", "/api/events/%2e%2e/recover", false},
	}
	for _, c := range cases {
		u, err := url.Parse("http://" + histTestHost + c.rawPath)
		if err != nil {
			t.Fatal(err)
		}
		if got := historyRouteAllowed(c.method, u); got != c.want {
			t.Errorf("historyRouteAllowed(%s %s) = %v, want %v", c.method, c.rawPath, got, c.want)
		}
	}
}

// TestHistoryTokenRouteTable walks every row of apiRoutePerms with the
// history token through the real handler: an allowed row is let through (no
// 401, no 403, the handler answers), every other row gets the history 403
// whatever its method. Then the methods no row has, the extension subtrees
// and the special cases.
func TestHistoryTokenRouteTable(t *testing.T) {
	srv, id := newHistoryServer(t)
	seen := map[historyRoute]bool{}
	for _, rp := range apiRoutePerms {
		path := strings.ReplaceAll(rp.pattern, "{}", id)
		body := ""
		if rp.method != http.MethodGet {
			body = `{}`
		}
		rec := histDo(t, srv, rp.method, path, histTestToken, id, body)
		got := rec.Body.String()
		if isHistoryAllowed(rp.method, rp.pattern) {
			seen[historyRoute{rp.method, rp.pattern}] = true
			if rec.Code == http.StatusUnauthorized || rec.Code == http.StatusForbidden {
				t.Errorf("%s %s = %d %s, want the request let through", rp.method, rp.pattern, rec.Code, got)
			}
			for _, secret := range []string{monTestDSNSecret, monTestSourceSecret, monTestRouteSecret, monTestAccess, monTestToken, histTestToken} {
				if strings.Contains(got, secret) {
					t.Errorf("%s %s answered the history token with the secret %q", rp.method, rp.pattern, secret)
				}
			}
			t.Logf("allowed %s %s answered %d", rp.method, rp.pattern, rec.Code)
			continue
		}
		if rec.Code != http.StatusForbidden || !strings.Contains(got, historyRouteMessage) {
			t.Errorf("%s %s = %d %s, want the history token's 403", rp.method, rp.pattern, rec.Code, got)
		}
	}
	for _, hr := range historyAllowedRoutes {
		if !seen[hr] {
			t.Errorf("historyAllowedRoutes lists %s %s, which is no row of apiRoutePerms", hr.method, hr.pattern)
		}
		// Every allowed route sits on a tier the token's policy holds, so
		// authzMiddleware, the second check, lets it through too.
		perm, classified := permForRoute(hr.method, hr.pattern)
		if !classified || (perm != permAny && !slices.Contains(historyPermissions, perm)) {
			t.Errorf("%s %s needs %q, which the history token's policy does not hold", hr.method, hr.pattern, perm)
		}
	}
	for _, c := range []struct{ method, path string }{
		{"POST", "/api/recover-cascade"},
		{"POST", "/api/recover-cascade/"},
		{"POST", "/api/sql"},
		{"GET", "/api/sql"},
		{"POST", "/api/sql/"},
		{"PUT", "/api/events"},
		{"PATCH", "/api/events"},
		{"DELETE", "/api/events"},
		{"PUT", "/api/recover"},
		{"PATCH", "/api/recover"},
		{"DELETE", "/api/recover"},
		{"HEAD", "/api/events"},
		{"POST", "/api/events"},
		{"GET", "/api/recover"},
		{"GET", "/api/events%2Fhead"},
		{"GET", "/api/servers/" + id + "%2Fverify%2Fexplain"},
		{"GET", "/api/ext/some-view/"},
		{"GET", "/api/ext-settings/some-panel/"},
		{"GET", "/api/no-such-route"},
		{"POST", "/api/auth/logout"},
		{"POST", "/api/auth/password"},
	} {
		rec := histDo(t, srv, c.method, c.path, histTestToken, id, `{}`)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), historyRouteMessage) {
			t.Errorf("%s %s = %d %s, want the history token's 403", c.method, c.path, rec.Code, rec.Body)
		}
	}
	// A path the outer router cleans (a doubled slash) is redirected before
	// any credential is looked at: never served.
	for _, p := range []string{"//api//sql", "/api//recover-cascade", "/api/./sql"} {
		rec := histDo(t, srv, "POST", p, histTestToken, id, `{}`)
		if rec.Code == http.StatusOK {
			t.Errorf("POST %s = 200 %s, want it never served", p, rec.Body)
		}
	}
	// The walk did not change what the token holds.
	got := slices.Clone(srv.history.policy.Permissions)
	slices.Sort(got)
	want := slices.Clone(historyPermissions)
	slices.Sort(want)
	if !slices.Equal(got, want) || srv.history.policy.Profile != "" || srv.history.policy.Restrictions != nil {
		t.Errorf("history policy after the walk = %+v, want exactly %v and no data scope", srv.history.policy, want)
	}
	if _, ok := srv.cm.reg.Get(id); !ok {
		t.Error("the registry server is gone after the refused writes")
	}
}

// TestHistoryTokenReadsTheServerList: the one allowed route that answers 200
// on a server with no live index. Stored passwords stay masked.
func TestHistoryTokenReadsTheServerList(t *testing.T) {
	srv, id := newHistoryServer(t)
	rec := histDo(t, srv, "GET", "/api/servers", histTestToken, "", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), id) {
		t.Fatalf("GET /api/servers = %d %s, want 200 listing %s", rec.Code, rec.Body, id)
	}
}

// TestHistoryTokenAuthenticatesAsItsOwnKind: its own kind, a policy with no
// data scope (so no column is withheld from the history it reads), and the
// first-password branch refuses that context.
func TestHistoryTokenAuthenticatesAsItsOwnKind(t *testing.T) {
	srv, _ := newHistoryServer(t)
	var seen *http.Request
	h := srv.tokenMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest("GET", "http://"+histTestHost+"/api/events", nil)
	req.Header.Set("Authorization", "Bearer "+histTestToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || seen == nil {
		t.Fatalf("tokenMiddleware = %d, want the request let in", rec.Code)
	}
	if got := authKindFrom(seen.Context()); got != authKindHistory {
		t.Errorf("auth kind = %v, want authKindHistory", got)
	}
	pol := policyFrom(seen.Context())
	if pol == nil {
		t.Fatal("the history token was let in with no policy (full access)")
	}
	if pol.DataRestricted() || sessionRestricted(seen) || srv.rbacActiveFor(seen) {
		t.Errorf("policy = %+v reads as data-restricted: history columns would be withheld", pol)
	}

	pw := httptest.NewRequest("POST", "http://"+histTestHost+"/api/auth/password",
		strings.NewReader(`{"current_password":"","new_password":"a-long-enough-password-1"}`))
	pw.Header.Set("Content-Type", "application/json")
	pw = pw.WithContext(seen.Context())
	rec = httptest.NewRecorder()
	srv.handlePasswordChange(rec, pw)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("first password with the history token's context = %d body=%s, want 403", rec.Code, rec.Body)
	}
	if _, err := os.Stat(srv.authPath); !os.IsNotExist(err) {
		t.Errorf("a login file exists at %s after the refusal (stat err = %v)", srv.authPath, err)
	}
}

func TestHistoryTokenNotAcceptedAsCookie(t *testing.T) {
	srv, _ := newHistoryServer(t)
	for _, c := range []struct{ method, path string }{{"GET", "/api/events"}, {"GET", "/api/servers"}, {"POST", "/api/recover"}} {
		req := httptest.NewRequest(c.method, "http://"+histTestHost+c.path, strings.NewReader(`{}`))
		req.Header.Set("Content-Type", "application/json")
		req.AddCookie(&http.Cookie{Name: sessionCookieNameFor(req), Value: histTestToken})
		req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: histTestToken})
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s with the history token as a cookie = %d, want 401", c.method, c.path, rec.Code)
		}
	}
}

func TestHistoryTokenNotAcceptedByMCP(t *testing.T) {
	srv, _ := newHistoryServer(t)
	for _, path := range []string{"/mcp", "/mcp/prod"} {
		rec := histDo(t, srv, "POST", path, histTestToken, "", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("POST %s with the history token = %d body=%s, want 401", path, rec.Code, rec.Body)
		}
	}
}

// TestHistoryTokenWrongValueIsAPlain401: a near miss gets the same answer as
// no credential, on an allowed route and on a refused one.
func TestHistoryTokenWrongValueIsAPlain401(t *testing.T) {
	srv, _ := newHistoryServer(t)
	for _, p := range []string{"/api/events", "/api/sql"} {
		none := histDo(t, srv, "GET", p, "", "", "")
		for _, v := range []string{histTestToken + "x", histTestToken[:len(histTestToken)-1], strings.ToUpper(histTestToken), "Bearer " + histTestToken} {
			rec := histDo(t, srv, "GET", p, v, "", "")
			if rec.Code != http.StatusUnauthorized || rec.Body.String() != none.Body.String() {
				t.Errorf("GET %s with %q = %d %q, want the same 401 as no token (%q)", p, v, rec.Code, rec.Body, none.Body)
			}
		}
	}
}

func TestHistoryTokenIsNotABindCredential(t *testing.T) {
	_, err := New(Config{Listen: "0.0.0.0:8090", HistoryToken: histTestToken, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	var refusal bindRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("non-loopback bind with only a history token: err = %v, want the bind refusal", err)
	}
	srv, err := New(Config{Listen: histTestHost, HistoryToken: histTestToken, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if !srv.setupAllowed() {
		t.Fatal("a history token closed first-run setup")
	}
}

// TestMonitoringTokenStillRefusedOnHistoryRoutes: with a history token beside
// it, the monitoring token reads no more than before.
func TestMonitoringTokenStillRefusedOnHistoryRoutes(t *testing.T) {
	srv, id := newHistoryServer(t)
	for _, c := range []struct{ method, path, want string }{
		{"GET", "/api/events", monForbiddenMsg + string(ext.PermQueryExecute)},
		{"GET", "/api/events/head", monForbiddenMsg + string(ext.PermQueryExecute)},
		{"GET", "/api/schema-changes", monForbiddenMsg + string(ext.PermQueryExecute)},
		{"GET", "/api/schemas", monForbiddenMsg + string(ext.PermQueryExecute)},
		{"POST", "/api/recover", monitoringReadOnlyMessage},
	} {
		rec := histDo(t, srv, c.method, c.path, monTestToken, id, `{}`)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), c.want) {
			t.Errorf("%s %s with the monitoring token = %d %s, want 403 %q", c.method, c.path, rec.Code, rec.Body, c.want)
		}
	}
	// And the access token keeps full access beside both.
	rec := histDo(t, srv, "GET", "/api/capabilities", monTestAccess, "", "")
	var caps struct {
		Auth        authCapsInfo    `json:"auth"`
		Permissions map[string]bool `json:"permissions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &caps); err != nil {
		t.Fatalf("capabilities = %d %s: %v", rec.Code, rec.Body, err)
	}
	for _, p := range ext.AllPermissions() {
		if !caps.Permissions[string(p)] {
			t.Errorf("access token lost %s beside a history token", p)
		}
	}
}

// TestHistoryTokenStateInCapabilities: a full-access session reads whether
// the history token is on, off or set-but-invalid; the history token itself
// cannot call /api/capabilities, and the monitoring token is not told.
func TestHistoryTokenStateInCapabilities(t *testing.T) {
	state := func(t *testing.T, srv *Server, bearer string) (string, bool) {
		t.Helper()
		rec := histDo(t, srv, "GET", "/api/capabilities", bearer, "", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/capabilities = %d %s", rec.Code, rec.Body)
		}
		var caps struct {
			Auth map[string]any `json:"auth"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &caps); err != nil {
			t.Fatal(err)
		}
		v, ok := caps.Auth["history_token"].(string)
		return v, ok
	}
	srv, _ := newHistoryServer(t)
	if got, _ := state(t, srv, monTestAccess); got != "on" {
		t.Errorf("access token sees history_token = %q, want on", got)
	}
	if got, present := state(t, srv, monTestToken); present {
		t.Errorf("the monitoring token sees history_token = %q, want it omitted", got)
	}
	if rec := histDo(t, srv, "GET", "/api/capabilities", histTestToken, "", ""); rec.Code != http.StatusForbidden {
		t.Errorf("GET /api/capabilities with the history token = %d, want 403", rec.Code)
	}
	off, err := New(Config{Listen: histTestHost, Token: monTestAccess, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := state(t, off, monTestAccess); got != "off" {
		t.Errorf("no history token: history_token = %q, want off", got)
	}
	bad, err := New(Config{Listen: histTestHost, Token: monTestAccess, HistoryTokenProblem: "BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE names a file that holds no token", AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := state(t, bad, monTestAccess); got != "invalid: BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE names a file that holds no token" {
		t.Errorf("invalid history token: history_token = %q, want the reason", got)
	}
}

// TestHistoryTokenDenialIsAudited: a refused route is recorded under the
// token's own name with its reason, and logged.
func TestHistoryTokenDenialIsAudited(t *testing.T) {
	sink := installFakeSink(t)
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	srv, _ := newHistoryServer(t)
	histDo(t, srv, "POST", "/api/recover-cascade", histTestToken, "", `{}`)
	evs := sink.all()
	if len(evs) != 1 {
		t.Fatalf("audit events = %+v, want 1", evs)
	}
	if evs[0].Actor != historyTokenActor || evs[0].Action != "authz.denied" || evs[0].Detail["reason"] != "history_token_route" {
		t.Errorf("audit event = %+v, want actor %q, authz.denied, reason history_token_route", evs[0], historyTokenActor)
	}
	for _, other := range []string{tokenActor, localCLIActor, sessionUnidentifiedActor, monitoringTokenActor} {
		if historyTokenActor == other {
			t.Fatalf("historyTokenActor %q collides with another actor", other)
		}
	}
	if !strings.Contains(buf.String(), "history token refused a route") || !strings.Contains(buf.String(), "/api/recover-cascade") {
		t.Errorf("log = %q, want a warning naming the refused route", buf.String())
	}
	if strings.Contains(buf.String(), histTestToken) {
		t.Error("the log holds the token's value")
	}
}

// historyBootServer is newBootServer with the history token set.
func historyBootServer(t *testing.T, db *sql.DB) *Server {
	t.Helper()
	s := newBootServer(db)
	h, err := newHistoryToken(histTestToken, s.token)
	if err != nil {
		t.Fatal(err)
	}
	s.history = h
	return s
}

// TestHistoryTokenDataRoutesAreAudited drives GET /api/events and POST
// /api/recover through the whole handler chain with the history token: both
// answer 200 with the row's values (the fixed policy withholds nothing) and
// emit query.run and recover.generate under historyTokenActor.
func TestHistoryTokenDataRoutesAreAudited(t *testing.T) {
	rec := audittest.Install(t)
	for _, c := range []struct {
		method, path, body, action string
		check                      func(t *testing.T, body []byte)
	}{
		{"GET", "/api/events?schema=app&table=users", "", "query.run", func(t *testing.T, body []byte) {
			var er eventsResponse
			if err := json.Unmarshal(body, &er); err != nil || er.Count != 1 || !strings.Contains(string(body), `"email":"a@x"`) {
				t.Errorf("events body = %s (err %v), want the one row with its values", body, err)
			}
		}},
		{"POST", "/api/recover", `{"schema":"app","table":"users"}`, "recover.generate", func(t *testing.T, body []byte) {
			var rr recoverResponse
			if err := json.Unmarshal(body, &rr); err != nil || !strings.Contains(rr.SQL, "DELETE") || !strings.Contains(rr.SQL, "users") || rr.StatementCount != 1 {
				t.Errorf("recover body = %s (err %v), want one DELETE on users that undoes the INSERT", body, err)
			}
		}},
	} {
		db, mock, closeDB := newSQLMock(t)
		mock.ExpectQuery("FROM binlog_events").WillReturnRows(auditEventRow(t))
		s := historyBootServer(t, db)
		before := len(rec.Events())
		w := histDo(t, s, c.method, c.path, histTestToken, "", c.body)
		closeDB()
		if w.Code != http.StatusOK {
			t.Fatalf("%s %s = %d %s, want 200", c.method, c.path, w.Code, w.Body)
		}
		c.check(t, w.Body.Bytes())
		var got []ext.AuditEvent
		for _, ev := range rec.Events()[before:] {
			if ev.Action == c.action {
				got = append(got, ev)
			}
		}
		if len(got) != 1 || got[0].Actor != historyTokenActor || got[0].Surface != "console" {
			t.Errorf("%s %s audit = %+v, want one %s by %q", c.method, c.path, got, c.action, historyTokenActor)
		}
	}
}

// TestHistoryTokenReadsHeadAndSchemas: two more allowed routes answered 200
// through the whole chain with the history token, on a mocked index.
func TestHistoryTokenReadsHeadAndSchemas(t *testing.T) {
	db, mock, closeDB := newSQLMock(t)
	defer closeDB()
	mock.ExpectQuery(`SELECT COALESCE\(MAX\(event_id\), 0\) FROM binlog_events`).
		WillReturnRows(sqlmock.NewRows([]string{"n"}).AddRow(uint64(42)))
	s := historyBootServer(t, db)
	w := histDo(t, s, "GET", "/api/events/head", histTestToken, "", "")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "42") {
		t.Errorf("GET /api/events/head = %d %s, want 200 naming event 42", w.Code, w.Body)
	}

	db2, mock2, closeDB2 := newSQLMock(t)
	defer closeDB2()
	mock2.ExpectQuery("SELECT DISTINCT schema_name FROM binlog_events").
		WillReturnRows(sqlmock.NewRows([]string{"schema_name"}).AddRow("app"))
	s2 := historyBootServer(t, db2)
	w = histDo(t, s2, "GET", "/api/schemas", histTestToken, "", "")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"app"`) {
		t.Errorf("GET /api/schemas = %d %s, want 200 listing app", w.Code, w.Body)
	}
}

// TestHistoryTokenOffWarnsOnUnmatchedBearer: a history token that was set and
// turned off is said again when a Bearer matching nothing arrives, without
// the value sent.
func TestHistoryTokenOffWarnsOnUnmatchedBearer(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	srv, err := New(Config{Listen: histTestHost, Token: monTestAccess, HistoryTokenProblem: "the file holds two lines", AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if rec := histDo(t, srv, "GET", "/api/events", "some-unknown-value", "", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/events = %d, want 401", rec.Code)
	}
	log := buf.String()
	if !strings.Contains(log, "level=ERROR") || !strings.Contains(log, "history token is off") || !strings.Contains(log, "the file holds two lines") {
		t.Errorf("log = %q, want an ERROR naming the history token's problem", log)
	}
	if strings.Contains(log, "some-unknown-value") {
		t.Error("the log holds the value sent")
	}
}

// TestHistoryPermissionsAreTheFour is a guard on the policy itself: exactly
// the four tiers the allowed routes sit on, nothing administrative.
func TestHistoryPermissionsAreTheFour(t *testing.T) {
	got := make([]string, 0, len(historyPermissions))
	for _, p := range historyPermissions {
		got = append(got, string(p))
	}
	sort.Strings(got)
	want := []string{string(ext.PermQueryExecute), string(ext.PermRecoverExecute), string(ext.PermServersRead), string(ext.PermStatusRead)}
	sort.Strings(want)
	if !slices.Equal(got, want) {
		t.Errorf("historyPermissions = %v, want %v", got, want)
	}
}
