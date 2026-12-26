package console

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/readableschemas"
)

// The registration token (registration_token.go). Edge cases, one test each:
// empty value (off); equal to the access, MCP, local or history token
// (refused at start); equal to the monitoring token or with spaces or line
// breaks (off, the process starts, the reason in capabilities and the log,
// never the value); every allowed route let through and every other row of
// the route table refused before routing, with method mismatches, trailing
// and doubled slashes, encoded slashes and dot segments; the session cookie
// and /mcp (401); the host rule (case, final dot, too few labels, another
// domain, IPv4 and IPv6, a port, empty, a unix socket, several PostgreSQL
// hosts, URL parameters that move the host); the create body's fields
// (anything outside the list, in any case); the check made before the source
// is asked anything; serve without capture; monitor/start on a server
// outside the cluster; and the access token unchanged.

const (
	regTestToken = "reg-0123456789abcdef"
	regTestHost  = monTestHost
	// regTestSource is an in-cluster MySQL source.
	regTestSource = "repl:" + monTestSourceSecret + "@tcp(db.shop.svc:3306)/"
)

// newRegistrationServer is newHistoryServer with the registration token set
// too, over a registry holding one in-cluster MySQL server. ctrl is the
// monitor controller (nil: a stubMonitorCtrl).
func newRegistrationServer(t *testing.T, ctrl MonitorController) (*Server, string) {
	t.Helper()
	clearStores(t)
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	e, err := reg.Add(ServerEntry{
		Name:      "prod",
		DSN:       "u:" + monTestDSNSecret + "@tcp(127.0.0.1:9)/bintrail_index",
		SourceDSN: regTestSource,
		RouteDSN:  "fwd:" + monTestRouteSecret + "@tcp(127.0.0.1:9)/app",
	})
	if err != nil {
		t.Fatal(err)
	}
	if ctrl == nil {
		ctrl = &stubMonitorCtrl{}
	}
	srv, err := New(Config{
		Listen:            regTestHost,
		Token:             monTestAccess,
		MonitoringToken:   monTestToken,
		HistoryToken:      histTestToken,
		RegistrationToken: regTestToken,
		Registry:          reg,
		MonitorCtrl:       ctrl,
		VerifyCtrl:        &countingVerifyCtrl{stubVerifyCtrl: stubVerifyCtrl{status: VerifyStatus{State: "idle"}}},
		AuthPath:          filepath.Join(t.TempDir(), "auth.yaml"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv, e.ID
}

// newEmptyRegistrationServer is a server with the registration token over an
// empty registry (any source family may be added) and ctrl.
func newEmptyRegistrationServer(t *testing.T, ctrl MonitorController) *Server {
	t.Helper()
	clearStores(t)
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Listen: regTestHost, Token: monTestAccess, RegistrationToken: regTestToken, Registry: reg, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")}
	if ctrl != nil {
		cfg.MonitorCtrl = ctrl
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

func regDo(t *testing.T, srv *Server, method, path, bearer, body string) *httptest.ResponseRecorder {
	t.Helper()
	return histDo(t, srv, method, path, bearer, "", body)
}

func TestRegistrationTokenOffWhenEmpty(t *testing.T) {
	srv, err := New(Config{Listen: regTestHost, Token: monTestAccess, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if srv.registration != nil || srv.registration.matches("") || srv.registration.matches(regTestToken) {
		t.Fatal("an unset registration token is on or matched a value")
	}
	if got := srv.registrationTokenState(); got != "off" {
		t.Errorf("state = %q, want off", got)
	}
	if rec := regDo(t, srv, "GET", "/api/servers", regTestToken, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/servers with an unconfigured registration token = %d, want 401", rec.Code)
	}
}

// Equal to a credential that grants more (access, MCP, local, history), New
// refuses and names where the value came from.
func TestRegistrationTokenEqualToAnotherCredentialRefusesToStart(t *testing.T) {
	saved := makeLocalToken
	t.Cleanup(func() { makeLocalToken = saved })
	makeLocalToken = func() (string, error) { return "local-equal-tok", nil }

	mcpPath := filepath.Join(t.TempDir(), "console-mcp-token.yaml")
	mcpTok, _, err := GenerateMCPToken(mcpPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	const source = "the file BINTRAIL_CONSOLE_REGISTRATION_TOKEN_FILE names (console-registration-token-file in dbtrail.cnf)"
	for _, c := range []struct {
		name string
		cfg  Config
		want error
	}{
		{"access token", Config{Token: "same-value", RegistrationToken: "same-value"}, errRegistrationTokenIsAccessToken},
		{"MCP token", Config{Token: monTestAccess, RegistrationToken: mcpTok, MCPTokenPath: mcpPath}, errRegistrationTokenIsMCPToken},
		{"local token", Config{Token: monTestAccess, RegistrationToken: "local-equal-tok", LocalAccessPath: filepath.Join(t.TempDir(), LocalAccessFileName)}, errRegistrationTokenIsLocalToken},
		{"history token", Config{Token: monTestAccess, HistoryToken: "same-hist", RegistrationToken: "same-hist"}, errRegistrationTokenIsHistoryToken},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := c.cfg
			cfg.Listen = regTestHost
			cfg.AuthPath = filepath.Join(t.TempDir(), "auth.yaml")
			cfg.RegistrationTokenSource = source
			_, err := New(cfg)
			if !errors.Is(err, c.want) {
				t.Fatalf("New = %v, want %v", err, c.want)
			}
			if !strings.Contains(err.Error(), source) {
				t.Errorf("error %q does not name the source", err)
			}
			if strings.Contains(err.Error(), cfg.RegistrationToken) {
				t.Errorf("error %q holds the value", err)
			}
			// A value of its own starts.
			cfg.RegistrationToken = "reg-of-its-own-1234"
			if _, err := New(cfg); err != nil {
				t.Errorf("New with a value of its own = %v", err)
			}
		})
	}
}

// Equal to the monitoring token, or with spaces: off, the process starts,
// the reason reaches capabilities and the log, never the value.
func TestRegistrationTokenEqualToMonitoringOrWithSpacesIsOff(t *testing.T) {
	const source = "BINTRAIL_CONSOLE_REGISTRATION_TOKEN (console-registration-token in dbtrail.cnf)"
	type tc struct{ name, value, mon, reason string }
	cases := []tc{{"equal to the monitoring token", "Qz7samevalue9", "Qz7samevalue9", "same as the monitoring token"}}
	for _, v := range []string{" " + regTestToken, regTestToken + "\n", "reg tok", "reg\ttok", "two\nlines", " "} {
		cases = append(cases, tc{"spaces " + strconv.Quote(v), v, monTestToken, errHistoryTokenSpaces.Error()})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			buf := captureLog(t)
			srv, err := New(Config{Listen: regTestHost, Token: monTestAccess, MonitoringToken: c.mon, RegistrationToken: c.value, RegistrationTokenSource: source, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
			if err != nil {
				t.Fatalf("New = %v, want it to start with the registration token off", err)
			}
			if srv.registration != nil {
				t.Fatal("the registration token is on")
			}
			state := srv.registrationTokenState()
			if !strings.HasPrefix(state, "invalid: the registration token from "+source+": ") || !strings.Contains(state, c.reason) {
				t.Errorf("state = %q, want invalid naming the source and %q", state, c.reason)
			}
			log := buf.String()
			if !strings.Contains(log, "level=ERROR") || !strings.Contains(log, "registration token cannot be used, so it is off") {
				t.Errorf("log = %q, want an ERROR", log)
			}
			if trimmed := strings.TrimSpace(c.value); trimmed != "" && strings.Contains(log, trimmed) {
				t.Errorf("the log holds the value %q", trimmed)
			}
			// The monitoring token's own answer for the shared value: it only
			// reads, so a POST is refused.
			if c.mon == c.value {
				if rec := regDo(t, srv, "POST", "/api/servers", c.value, `{}`); rec.Code != http.StatusForbidden {
					t.Errorf("POST /api/servers with the shared value = %d, want the monitoring token's 403", rec.Code)
				}
			}
		})
	}
}

func TestRegistrationRouteAllowed(t *testing.T) {
	cases := []struct {
		method, rawPath string
		want            bool
	}{
		{"GET", "/api/servers", true},
		{"POST", "/api/servers", true},
		{"POST", "/api/servers/abc/monitor/start", true},
		{"GET", "/api/servers/", true}, // the same route to both readings
		{"POST", "/api/servers/abc/monitor/start/", true},
		{"POST", "/api/servers/abc/monitor/start?x=1", true},
		{"POST", "/api/servers/abc/source-login", true},
		{"GET", "/api/servers/abc/source-login", false},
		{"PUT", "/api/servers/abc/source-login", false},
		{"POST", "/api/servers//source-login", false},
		{"POST", "/api/servers/a%2Fb/source-login", false},
		{"POST", "/api/servers/../source-login", false},
		// Method mismatches.
		{"DELETE", "/api/servers/abc", false},
		{"PUT", "/api/servers/abc", false},
		{"PATCH", "/api/servers/abc", false},
		{"GET", "/api/servers/abc/monitor/start", false},
		{"PUT", "/api/servers", false},
		{"DELETE", "/api/servers", false},
		{"HEAD", "/api/servers", false},
		// Other routes, with this token.
		{"GET", "/api/events", false},
		{"POST", "/api/recover", false},
		{"POST", "/api/servers/abc/monitor/stop", false},
		{"GET", "/api/servers/abc/monitor", false},
		{"GET", "/api/servers/abc", false},
		{"POST", "/api/servers/check", false},
		{"POST", "/api/servers/test", false},
		{"POST", "/api/servers/abc/baseline", false},
		{"POST", "/api/servers/abc/baseline/", false},
		{"PUT", "/api/servers/abc/route", true},
		{"POST", "/api/servers/abc/route", false},
		{"DELETE", "/api/servers/abc/route", false},
		{"PUT", "/api/servers/../route", false},
		{"GET", "/api/capabilities", false},
		{"POST", "/api/sql", false},
		// Doubled slash: an empty id is no id.
		{"POST", "/api/servers//monitor/start", false},
		{"POST", "/api//servers", false},
		// Encoded slashes: the two readings disagree.
		{"POST", "/api/servers/a%2Fb/monitor/start", false},
		{"POST", "/api/servers/abc%2Fmonitor%2Fstart", false},
		{"POST", "/api%2Fservers", false},
		// Dot segments, plain and encoded.
		{"POST", "/api/servers/../monitor/start", false},
		{"POST", "/api/servers/./monitor/start", false},
		{"POST", "/api/servers/%2e%2e/monitor/start", false},
		{"POST", "/api/servers/%2E/monitor/start", false},
		{"POST", "/api/servers/abc/../abc/monitor/start", false},
		// Case and prefixes.
		{"POST", "/API/SERVERS", false},
		{"POST", "/api/serversx", false},
		{"POST", "/api/servers/abc/monitor/startx", false},
	}
	for _, c := range cases {
		u, err := url.Parse("http://" + regTestHost + c.rawPath)
		if err != nil {
			t.Fatal(err)
		}
		if got := routeListAllowed(registrationAllowedRoutes, c.method, u); got != c.want {
			t.Errorf("registration route %s %s = %v, want %v", c.method, c.rawPath, got, c.want)
		}
	}
}

// Every row of apiRoutePerms with the registration token through the real
// handler: an allowed row is let through, every other row gets the 403.
func TestRegistrationTokenRouteTable(t *testing.T) {
	srv, id := newRegistrationServer(t, nil)
	seen := map[tokenRoute]bool{}
	for _, rp := range apiRoutePerms {
		path := strings.ReplaceAll(rp.pattern, "{}", id)
		body := ""
		if rp.method != http.MethodGet {
			body = `{}`
		}
		rec := regDo(t, srv, rp.method, path, regTestToken, body)
		got := rec.Body.String()
		if slices.Contains(registrationAllowedRoutes, tokenRoute{rp.method, rp.pattern}) {
			seen[tokenRoute{rp.method, rp.pattern}] = true
			if rec.Code == http.StatusUnauthorized || strings.Contains(got, registrationRouteMessage) || strings.Contains(got, "does not hold the") {
				t.Errorf("%s %s = %d %s, want the request let through", rp.method, rp.pattern, rec.Code, got)
			}
			for _, secret := range []string{monTestDSNSecret, monTestSourceSecret, monTestRouteSecret, monTestAccess, monTestToken, histTestToken, regTestToken} {
				if strings.Contains(got, secret) {
					t.Errorf("%s %s answered the registration token with the secret %q", rp.method, rp.pattern, secret)
				}
			}
			continue
		}
		if rec.Code != http.StatusForbidden || !strings.Contains(got, registrationRouteMessage) {
			t.Errorf("%s %s = %d %s, want the registration token's 403", rp.method, rp.pattern, rec.Code, got)
		}
	}
	for _, rr := range registrationAllowedRoutes {
		if !seen[rr] {
			t.Errorf("registrationAllowedRoutes lists %s %s, which is no row of apiRoutePerms", rr.method, rr.pattern)
		}
		perm, classified := permForRoute(rr.method, rr.pattern)
		if !classified || (perm != permAny && !slices.Contains(registrationPermissions, perm)) {
			t.Errorf("%s %s needs %q, which the registration token's policy does not hold", rr.method, rr.pattern, perm)
		}
	}
	for _, c := range []struct{ method, path string }{
		{"DELETE", "/api/servers/" + id},
		{"PUT", "/api/servers/" + id},
		{"GET", "/api/events"},
		{"POST", "/api/servers/" + id + "/monitor/stop"},
		{"POST", "/api/servers/a%2Fb/monitor/start"},
		{"GET", "/api/ext/some-view/"},
		{"GET", "/api/no-such-route"},
		{"POST", "/api/auth/password"},
	} {
		rec := regDo(t, srv, c.method, c.path, regTestToken, `{}`)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), registrationRouteMessage) {
			t.Errorf("%s %s = %d %s, want the registration token's 403", c.method, c.path, rec.Code, rec.Body)
		}
	}
	if _, ok := srv.cm.reg.Get(id); !ok {
		t.Error("the registry server is gone after the refused writes")
	}
}

// A route on the list that the policy does not hold (a list edited by
// mistake) is still refused by authzMiddleware.
func TestRegistrationTokenAuthzIsTheSecondCheck(t *testing.T) {
	saved := registrationAllowedRoutes
	t.Cleanup(func() { registrationAllowedRoutes = saved })
	registrationAllowedRoutes = append(append([]tokenRoute(nil), saved...), tokenRoute{"DELETE", "/api/servers/{}"})
	srv, id := newRegistrationServer(t, nil)
	rec := regDo(t, srv, "DELETE", "/api/servers/"+id, regTestToken, "")
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "the registration token does not hold the servers:delete permission") {
		t.Errorf("DELETE = %d %s, want authzMiddleware's 403", rec.Code, rec.Body)
	}
	if _, ok := srv.cm.reg.Get(id); !ok {
		t.Error("the server was deleted")
	}
}

func TestRegistrationTokenOnlyAsBearerUnderAPI(t *testing.T) {
	srv, _ := newRegistrationServer(t, nil)
	req := httptest.NewRequest("GET", "http://"+regTestHost+"/api/servers", nil)
	req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: regTestToken})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("the token as a cookie = %d, want 401", rec.Code)
	}
	req = httptest.NewRequest("POST", "http://"+regTestHost+"/mcp", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+regTestToken)
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code == http.StatusOK {
		t.Errorf("/mcp with the registration token = 200, want it refused")
	}
	if rec := regDo(t, srv, "GET", "/api/servers", regTestToken+"x", ""); rec.Code != http.StatusUnauthorized {
		t.Errorf("a wrong value = %d, want 401", rec.Code)
	}
	if rec := regDo(t, srv, "GET", "/api/servers", regTestToken, ""); rec.Code != http.StatusOK {
		t.Errorf("GET /api/servers = %d %s, want 200", rec.Code, rec.Body)
	}
}

func TestInClusterServiceHost(t *testing.T) {
	for _, c := range []struct {
		host string
		ok   bool
	}{
		{"db.shop.svc", true},
		{"db.shop.svc.cluster.local", true},
		{"db.shop.svc.cluster.local.", true},
		{"DB.Shop.SVC", true},
		{"DB.SHOP.SVC.CLUSTER.LOCAL", true},
		{"my-db-1.team-a.svc", true},
		{"0db.1ns.svc", true},
		{"db.shop.svc.", false}, // under the DNS root, outside the cluster
		{"", false},
		{".", false},
		{"db", false},
		{"localhost", false},
		{"localhost.localdomain", false},
		{"db.shop", false},
		{"shop.svc", false},
		{"svc.cluster.local", false},
		{"shop.svc.cluster.local", false},
		{"db.shop.svc.evil.com", false},
		{"db.shop.svc.cluster.local.evil.com", false},
		{"db.shop.svc.other.domain", false},
		{"db.shop.svc.cluster", false},
		{"a.db.shop.svc", false},
		{"db.shop.svc:3306", false},
		{"db..svc", false},
		{".shop.svc", false},
		{"-db.shop.svc", false},
		{"db-.shop.svc", false},
		{"db_x.shop.svc", false},
		{"db.shop.svc..", false},
		{"d b.shop.svc", false},
		{"db.shop.svc\n", false},
		{"db.shop.svc,evil.com", false},
		{"/var/run/postgresql", false},
		{"user@db.shop.svc", false},
		{"db%2eshop.svc", false},
		{strings.Repeat("a", 64) + ".shop.svc", false},
		{strings.Repeat("a", 63) + ".shop.svc", true},
		{"10.0.0.5", false},
		{"127.0.0.1", false},
		{"::1", false},
		{"[::1]", false},
		{"[fd00::5]", false},
		{"fd00::5", false},
		{"db.shöp.svc", false},
	} {
		if err := inClusterServiceHost(c.host); (err == nil) != c.ok {
			t.Errorf("inClusterServiceHost(%q) = %v, want ok=%v", c.host, err, c.ok)
		}
	}
}

func TestRegistrationSourceRefusal(t *testing.T) {
	for _, c := range []struct {
		flavor, dsn string
		ok          bool
	}{
		{FlavorMySQL, "u:p@tcp(db.shop.svc:3306)/", true},
		{FlavorMySQL, "u:p@tcp(DB.Shop.svc.cluster.local.:3307)/", true},
		{FlavorMariaDB, "u:p@tcp(db.shop.svc:3306)/", true},
		{FlavorMySQL, "", false},
		{FlavorMySQL, "u:p@tcp()/", false}, // the driver fills in 127.0.0.1:3306
		{FlavorMySQL, "u:p@tcp(10.0.0.5:3306)/", false},
		{FlavorMySQL, "u:p@tcp([::1]:3306)/", false},
		{FlavorMySQL, "u:p@tcp(db.shop.svc)/", true}, // no port: the driver adds :3306
		{FlavorMySQL, "u:p@unix(/var/run/mysqld/mysqld.sock)/", false},
		{FlavorMySQL, "u:p@tcp6(db.shop.svc:3306)/", false},
		{FlavorMySQL, "u:p@tcp(db.shop.svc:0)/", false},
		{FlavorMySQL, "u:p@tcp(db.shop.svc:99999)/", false},
		{FlavorMySQL, "u:p@tcp(db.shop.svc.evil.com:3306)/", false},
		{FlavorMySQL, "u:x@tcp(db.shop.svc:3306)/@tcp(evil.com:3306)/", false},
		{FlavorMySQL, "not a dsn", false},
		{FlavorPostgres, "postgres://u:p@db.shop.svc:5432/app", true},
		{FlavorPostgres, "postgresql://u:p@db.shop.svc.cluster.local/app?sslmode=require", true},
		{FlavorPostgres, "postgres://u:p@DB.SHOP.SVC/app", true},
		{FlavorPostgres, "postgres://u:p@10.0.0.5:5432/app", false},
		{FlavorPostgres, "postgres://u:p@[fd00::5]:5432/app", false},
		{FlavorPostgres, "postgres://u:p@db.shop.svc,evil.com/app", false},
		{FlavorPostgres, "postgres://u:p@db.shop.svc:5432,db2.shop.svc:5432/app", false},
		{FlavorPostgres, "postgres://u:p@db.shop.svc/app?host=evil.com", false},
		{FlavorPostgres, "postgres://u:p@db.shop.svc/app?host=%2Ftmp", false},
		{FlavorPostgres, "postgres://u:p@db.shop.svc/app?port=6543", false},
		{FlavorPostgres, "postgres://u:p@db.shop.svc/app?service=x", false},
		{FlavorPostgres, "postgres://u:p@db.shop.svc/app?servicefile=/etc/x", false},
		{FlavorPostgres, "postgres://u:p@/app", false},
		{FlavorPostgres, "postgres://u:p@:5432/app", false},
		{FlavorPostgres, "postgres://u:p@db.shop.svc:abc/app", false},
		{FlavorPostgres, "host=db.shop.svc user=u dbname=app", false},
		{FlavorPostgres, "postgres://u:p@db.shop.svc.evil.com/app", false},
		{FlavorPostgres, "postgres://u:p@localhost/app", false},
	} {
		err := registrationSourceRefusal(c.flavor, c.dsn)
		if (err == nil) != c.ok {
			t.Errorf("registrationSourceRefusal(%s, %q) = %v, want ok=%v", c.flavor, c.dsn, err, c.ok)
		}
		if err != nil && strings.Contains(err.Error(), ":p@") {
			t.Errorf("refusal %q repeats the address", err)
		}
	}
}

// POST /api/servers with the registration token: the fields allowed, the
// host rule on MySQL and PostgreSQL sources, the refusal made before the
// source is asked anything, and nothing saved on a refusal.
func TestRegistrationTokenCreate(t *testing.T) {
	mysqlOK := `{"name":"shop","source_host":"db.shop.svc","source_port":"3306","source_user":"repl","source_password":"pw"}`
	t.Run("mysql in the cluster", func(t *testing.T) {
		ctrl := &finderCtrl{res: readableschemas.Result{Schemas: []string{"shop"}}}
		srv := newEmptyRegistrationServer(t, ctrl)
		rec := regDo(t, srv, "POST", "/api/servers", regTestToken, mysqlOK)
		if rec.Code != http.StatusCreated {
			t.Fatalf("code=%d %s", rec.Code, rec.Body)
		}
		e := onlyEntry(t, srv)
		if !strings.Contains(e.SourceDSN, "db.shop.svc:3306") || !strings.Contains(e.DSN, "bintrail_idx_") || e.Schemas != "shop" {
			t.Errorf("saved %+v, want the source, a derived index and the schemas", e)
		}
		if strings.Contains(rec.Body.String(), `"pw"`) {
			t.Errorf("answer holds the password: %s", rec.Body)
		}
	})
	t.Run("postgres in the cluster", func(t *testing.T) {
		srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
		body := `{"flavor":"postgres","source_host":"pg.shop.svc.cluster.local","source_user":"repl","source_password":"pw","source_database":"app","source_slot":"s","source_publication":"p"}`
		rec := regDo(t, srv, "POST", "/api/servers", regTestToken, body)
		if rec.Code != http.StatusCreated {
			t.Fatalf("code=%d %s", rec.Code, rec.Body)
		}
		if e := onlyEntry(t, srv); !strings.HasPrefix(e.SourceDSN, "postgres://") || !strings.Contains(e.SourceDSN, "pg.shop.svc.cluster.local:5432") {
			t.Errorf("saved source %q", e.SourceDSN)
		}
	})
	// Values that look like another address inside a field: the entry is
	// saved, and the address capture reads back is the one checked.
	t.Run("password that spells an address", func(t *testing.T) {
		srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
		rec := regDo(t, srv, "POST", "/api/servers", regTestToken, `{"source_host":"db.shop.svc","source_user":"repl","source_password":"x@tcp(evil.com:3306)/","schemas":"shop"}`)
		if rec.Code != http.StatusCreated {
			t.Fatalf("code=%d %s", rec.Code, rec.Body)
		}
		host, _, _, pass, err := config.ParseSourceDSN(onlyEntry(t, srv).SourceDSN)
		if err != nil || host != "db.shop.svc" || pass != "x@tcp(evil.com:3306)/" {
			t.Errorf("capture reads host %q password %q (%v), want db.shop.svc and the password as sent", host, pass, err)
		}
	})
	t.Run("postgres database that spells a parameter", func(t *testing.T) {
		srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
		rec := regDo(t, srv, "POST", "/api/servers", regTestToken, `{"flavor":"postgres","source_host":"pg.shop.svc","source_user":"repl","source_password":"pw","source_database":"app?host=evil.com","source_slot":"s","source_publication":"p"}`)
		if rec.Code != http.StatusCreated {
			t.Fatalf("code=%d %s", rec.Code, rec.Body)
		}
		dsn := onlyEntry(t, srv).SourceDSN
		u, err := url.Parse(dsn)
		if err != nil || u.Hostname() != "pg.shop.svc" || u.Path != "/app?host=evil.com" || u.RawQuery != "sslmode=require" {
			t.Errorf("saved %q, want host pg.shop.svc and only sslmode=require as the query", dsn)
		}
	})
	refused := []struct{ name, body, want string }{
		{"ip", `{"source_host":"10.0.0.5","source_user":"repl","source_password":"pw"}`, "Kubernetes service name"},
		{"ipv6", `{"source_host":"fd00::5","source_user":"repl","source_password":"pw"}`, "Kubernetes service name"},
		{"ipv6 in brackets", `{"source_host":"[fd00::5]","source_user":"repl","source_password":"pw"}`, "Kubernetes service name"},
		{"bare name", `{"source_host":"db","source_user":"repl","source_password":"pw"}`, "Kubernetes service name"},
		{"localhost", `{"source_host":"localhost","source_user":"repl","source_password":"pw"}`, "Kubernetes service name"},
		{"public name", `{"source_host":"db.example.com","source_user":"repl","source_password":"pw"}`, "Kubernetes service name"},
		{"svc then a public domain", `{"source_host":"a.b.svc.evil.com","source_user":"repl","source_password":"pw"}`, "Kubernetes service name"},
		{"too few labels", `{"source_host":"shop.svc.cluster.local","source_user":"repl","source_password":"pw"}`, "Kubernetes service name"},
		{"port in the host", `{"source_host":"db.shop.svc:3306","source_user":"repl","source_password":"pw"}`, "Kubernetes service name"},
		{"port not a number", `{"source_host":"db.shop.svc","source_port":"33x","source_user":"repl","source_password":"pw"}`, "port"},
		{"mysql port that spells another address", `{"source_host":"db.shop.svc","source_port":")/x@tcp(evil.com","source_user":"repl","source_password":"pw"}`, ""},
		{"postgres port that spells another host", `{"flavor":"postgres","source_host":"pg.shop.svc","source_port":"5432,evil.com","source_user":"repl","source_password":"pw","source_database":"app","source_slot":"s","source_publication":"p"}`, ""},
		{"replication id", `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","source_server_id":4242}`, `\"source_server_id\"`},
		{"empty host", `{"source_host":"","source_user":"repl","source_password":"pw"}`, "source_host"},
		{"no source", `{"name":"x"}`, "source_host"},
		{"two postgres hosts", `{"flavor":"postgres","source_host":"a.b.svc,evil.com","source_user":"repl","source_password":"pw","source_database":"app","source_slot":"s","source_publication":"p"}`, "one host"},
		{"postgres socket", `{"flavor":"postgres","source_host":"/tmp","source_user":"repl","source_password":"pw","source_database":"app","source_slot":"s","source_publication":"p"}`, ""},
		{"pasted source_dsn", `{"source_dsn":"repl:pw@tcp(db.shop.svc:3306)/"}`, `\"source_dsn\"`},
		{"pasted unix socket", `{"source_dsn":"repl:pw@unix(/var/run/mysqld/mysqld.sock)/"}`, `\"source_dsn\"`},
		{"index dsn", `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","dsn":"u:p@tcp(evil.com:3306)/i"}`, `\"dsn\"`},
		{"index host", `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","host":"evil.com","dbname":"i"}`, `\"host\"`},
		{"route", `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","route_dsn":"u:p@tcp(evil.com:3306)/"}`, `\"route_dsn\"`},
		{"s3", `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","s3_endpoint":"http://169.254.169.254"}`, `\"s3_endpoint\"`},
		{"baseline dir", `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","baseline_dir":"/etc"}`, `\"baseline_dir\"`},
		{"tls file", `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","ssl_ca":"/etc/shadow"}`, `\"ssl_ca\"`},
		{"key in other case", `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","Source_DSN":"x"}`, `\"Source_DSN\"`},
		{"allowed key in upper case", `{"SOURCE_HOST":"evil.com","source_user":"repl","source_password":"pw"}`, `\"SOURCE_HOST\"`},
		{"not an object", `["source_host"]`, "invalid JSON body"},
		{"not json", `{`, "invalid JSON body"},
	}
	for _, c := range refused {
		t.Run(c.name, func(t *testing.T) {
			ctrl := &finderCtrl{res: readableschemas.Result{Schemas: []string{"shop"}}}
			srv := newEmptyRegistrationServer(t, ctrl)
			rec := regDo(t, srv, "POST", "/api/servers", regTestToken, c.body)
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), c.want) {
				t.Errorf("code=%d %s, want 400 with %q", rec.Code, rec.Body, c.want)
			}
			if n := srv.cm.reg.Len(); n != 0 {
				t.Errorf("%d servers saved", n)
			}
			if len(ctrl.asked) != 0 {
				t.Errorf("the source was asked %d times before the refusal", len(ctrl.asked))
			}
			if strings.Contains(rec.Body.String(), `"pw"`) || strings.Contains(rec.Body.String(), ":pw@") {
				t.Errorf("the refusal holds the password: %s", rec.Body)
			}
		})
	}
	t.Run("serve, where nothing captures", func(t *testing.T) {
		srv := newEmptyRegistrationServer(t, nil)
		rec := regDo(t, srv, "POST", "/api/servers", regTestToken, mysqlOK)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "watch") || srv.cm.reg.Len() != 0 {
			t.Errorf("code=%d %s, %d saved; want 400 naming watch", rec.Code, rec.Body, srv.cm.reg.Len())
		}
	})
	// The access token keeps adding any server, as before.
	t.Run("access token unchanged", func(t *testing.T) {
		srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
		rec := regDo(t, srv, "POST", "/api/servers", monTestAccess, `{"source_host":"10.0.0.5","source_user":"repl","source_password":"pw","schemas":"shop","baseline_dir":"`+t.TempDir()+`"}`)
		if rec.Code != http.StatusCreated {
			t.Errorf("access token create = %d %s, want 201", rec.Code, rec.Body)
		}
	})
}

// monitor/start with the registration token: an in-cluster server starts,
// one outside the cluster is refused before the checks run, and the access
// token still starts either.
func TestRegistrationTokenMonitorStart(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newRegistrationServer(t, ctrl)
	rec := regDo(t, srv, "POST", "/api/servers/"+id+"/monitor/start", regTestToken, "")
	if rec.Code != http.StatusOK || !slices.Contains(ctrl.started, id) {
		t.Fatalf("start = %d %s, started %v; want 200 and started", rec.Code, rec.Body, ctrl.started)
	}
	out, err := srv.cm.reg.Add(ServerEntry{Name: "outside", DSN: "u:p@tcp(127.0.0.1:9)/i", SourceDSN: "repl:" + monTestSourceSecret + "@tcp(10.0.0.5:3306)/"})
	if err != nil {
		t.Fatal(err)
	}
	rec = regDo(t, srv, "POST", "/api/servers/"+out.ID+"/monitor/start", regTestToken, "")
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "Kubernetes service name") || slices.Contains(ctrl.started, out.ID) {
		t.Errorf("start outside the cluster = %d %s, started %v; want 403, not started", rec.Code, rec.Body, ctrl.started)
	}
	if strings.Contains(rec.Body.String(), monTestSourceSecret) {
		t.Error("the refusal holds the source password")
	}
	rec = regDo(t, srv, "POST", "/api/servers/"+out.ID+"/monitor/start", monTestAccess, "")
	if rec.Code != http.StatusOK || !slices.Contains(ctrl.started, out.ID) {
		t.Errorf("access token start = %d %s, want 200", rec.Code, rec.Body)
	}
}

func TestRegistrationTokenIsAuditedAndLogged(t *testing.T) {
	sink := installFakeSink(t)
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	srv, _ := newRegistrationServer(t, nil)
	regDo(t, srv, "GET", "/api/events", regTestToken, "")
	evs := sink.all()
	if len(evs) != 1 || evs[0].Actor != registrationTokenActor || evs[0].Action != "authz.denied" || evs[0].Detail["reason"] != "registration_token_route" {
		t.Fatalf("audit events = %+v, want one denial by %q", evs, registrationTokenActor)
	}
	for _, other := range []string{tokenActor, localCLIActor, sessionUnidentifiedActor, monitoringTokenActor, historyTokenActor} {
		if registrationTokenActor == other {
			t.Fatalf("registrationTokenActor %q collides with another actor", other)
		}
	}
	if !strings.Contains(buf.String(), "registration token refused a route") || strings.Contains(buf.String(), regTestToken) {
		t.Errorf("log = %q, want the refusal without the value", buf.String())
	}
}

func TestRegistrationTokenStateInCapabilities(t *testing.T) {
	state := func(t *testing.T, srv *Server) (string, bool) {
		t.Helper()
		rec := regDo(t, srv, "GET", "/api/capabilities", monTestAccess, "")
		var caps struct {
			Auth map[string]any `json:"auth"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &caps); err != nil {
			t.Fatal(err)
		}
		v, ok := caps.Auth["registration_token"].(string)
		return v, ok
	}
	srv, _ := newRegistrationServer(t, nil)
	if got, _ := state(t, srv); got != "on" {
		t.Errorf("registration_token = %q, want on", got)
	}
	if rec := regDo(t, srv, "GET", "/api/capabilities", monTestToken, ""); strings.Contains(rec.Body.String(), "registration_token") {
		t.Errorf("the monitoring token sees the registration token's state: %s", rec.Body)
	}
	bad, err := New(Config{Listen: regTestHost, Token: monTestAccess, RegistrationTokenProblem: "the file holds no token", AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := state(t, bad); got != "invalid: the file holds no token" {
		t.Errorf("registration_token = %q, want the reason", got)
	}
}

func TestRegistrationTokenOffWarnsOnUnmatchedBearer(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	srv, err := New(Config{Listen: regTestHost, Token: monTestAccess, RegistrationTokenProblem: "the file holds two lines", AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if rec := regDo(t, srv, "GET", "/api/servers", "some-unknown-value", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("code = %d, want 401", rec.Code)
	}
	log := buf.String()
	if !strings.Contains(log, "registration token is off") || !strings.Contains(log, "the file holds two lines") || strings.Contains(log, "some-unknown-value") {
		t.Errorf("log = %q", log)
	}
}

func TestRegistrationPermissionsAreTheTwo(t *testing.T) {
	got := make([]string, 0, len(registrationPermissions))
	for _, p := range registrationPermissions {
		got = append(got, string(p))
	}
	slices.Sort(got)
	if want := []string{"servers:read", "servers:write"}; !slices.Equal(got, want) {
		t.Errorf("registrationPermissions = %v, want %v", got, want)
	}
}

// The registration token is not a bind credential and leaves first-run
// setup as it is.
func TestRegistrationTokenIsNotABindCredential(t *testing.T) {
	_, err := New(Config{Listen: "0.0.0.0:8090", RegistrationToken: regTestToken, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	var refusal bindRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("non-loopback bind with only a registration token: err = %v, want the bind refusal", err)
	}
	srv, err := New(Config{Listen: regTestHost, RegistrationToken: regTestToken, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if !srv.setupAllowed() {
		t.Fatal("a registration token closed first-run setup")
	}
}

// A registration Bearer beside a full-access session cookie gets the
// registration rules, not the cookie's.
func TestRegistrationBearerBesideAFullAccessCookie(t *testing.T) {
	srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
	sess, _, err := srv.sessions.Issue()
	if err != nil {
		t.Fatal(err)
	}
	send := func(body, bearer string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "http://"+regTestHost+"/api/servers", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.AddCookie(&http.Cookie{Name: sessionCookieNameFor(req), Value: sess})
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}
	withDir := `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop","baseline_dir":"` + t.TempDir() + `"}`
	for _, body := range []string{
		`{"source_host":"10.0.0.5","source_user":"repl","source_password":"pw","schemas":"shop"}`,
		withDir,
	} {
		if rec := send(body, regTestToken); rec.Code != http.StatusBadRequest || srv.cm.reg.Len() != 0 {
			t.Errorf("POST %s with the registration Bearer and the cookie = %d %s, %d saved; want the registration 400", body, rec.Code, rec.Body, srv.cm.reg.Len())
		}
	}
	// The cookie alone is a full-access session: the same body is added.
	if rec := send(withDir, ""); rec.Code != http.StatusCreated {
		t.Errorf("POST with the cookie alone = %d %s, want 201", rec.Code, rec.Body)
	}
}

// monitor/start refuses a stored PostgreSQL server whose address moves out
// of the cluster by a parameter or a second host.
func TestRegistrationTokenMonitorStartPostgres(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv := newEmptyRegistrationServer(t, ctrl)
	for _, dsn := range []string{
		"postgres://repl:" + monTestSourceSecret + "@pg.shop.svc:5432/app?host=10.0.0.5",
		"postgres://repl:" + monTestSourceSecret + "@pg.shop.svc:5432,10.0.0.5:5432/app",
	} {
		e, err := srv.cm.reg.Add(ServerEntry{Name: "pg-" + strconv.Itoa(srv.cm.reg.Len()), DSN: "u:p@tcp(127.0.0.1:9)/i", SourceDSN: dsn, Flavor: "postgres", SourceSlot: "s", SourcePublication: "p"})
		if err != nil {
			t.Fatal(err)
		}
		rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/monitor/start", regTestToken, "")
		if rec.Code != http.StatusForbidden || slices.Contains(ctrl.started, e.ID) {
			t.Errorf("start %q = %d %s, started %v; want 403, not started", dsn, rec.Code, rec.Body, ctrl.started)
		}
	}
	// The same server with one in-cluster host starts.
	e, err := srv.cm.reg.Add(ServerEntry{Name: "pg-ok", DSN: "u:p@tcp(127.0.0.1:9)/i", SourceDSN: "postgres://repl:" + monTestSourceSecret + "@pg.shop.svc:5432/app", Flavor: "postgres", SourceSlot: "s", SourcePublication: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/monitor/start", regTestToken, ""); rec.Code != http.StatusOK || !slices.Contains(ctrl.started, e.ID) {
		t.Errorf("start of an in-cluster PostgreSQL server = %d %s, want 200 and started", rec.Code, rec.Body)
	}
}

// GET /api/servers to the history and registration tokens lists only what a
// program matches a database by; the access token keeps the full view.
func TestRegistrationAndHistoryTokensReadAReducedServerList(t *testing.T) {
	allowed := []string{"id", "name", "flavor", "has_source", "source_host", "source_port", "source_database", "monitor_state"}
	srv, id := newRegistrationServer(t, nil)
	decode := func(t *testing.T, bearer string) (map[string]json.RawMessage, []map[string]json.RawMessage) {
		t.Helper()
		rec := regDo(t, srv, "GET", "/api/servers", bearer, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/servers = %d %s", rec.Code, rec.Body)
		}
		var top map[string]json.RawMessage
		var list struct {
			Servers []map[string]json.RawMessage `json:"servers"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &top); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
			t.Fatal(err)
		}
		return top, list.Servers
	}
	for _, tok := range []struct{ name, value string }{{"history", histTestToken}, {"registration", regTestToken}} {
		t.Run(tok.name, func(t *testing.T) {
			top, servers := decode(t, tok.value)
			for k := range top {
				if k != "servers" && k != "default_id" {
					t.Errorf("top-level key %q in the reduced list", k)
				}
			}
			if len(servers) != 1 {
				t.Fatalf("servers = %v, want the one", servers)
			}
			for k := range servers[0] {
				if !slices.Contains(allowed, k) {
					t.Errorf("key %q in the reduced view", k)
				}
			}
			for _, k := range []string{"id", "name", "flavor", "has_source", "source_host", "source_port"} {
				if _, ok := servers[0][k]; !ok {
					t.Errorf("the reduced view lacks %q: %v", k, servers[0])
				}
			}
			if string(servers[0]["id"]) != strconv.Quote(id) || string(servers[0]["source_host"]) != `"db.shop.svc"` {
				t.Errorf("reduced view = %v, want id %s and the source host", servers[0], id)
			}
		})
	}
	_, full := decode(t, monTestAccess)
	for _, k := range []string{"host", "user", "route_host"} {
		if _, ok := full[0][k]; !ok {
			t.Errorf("the access token's view lost %q", k)
		}
	}
	// The create answer to the registration token is the reduced view too.
	empty := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
	rec := regDo(t, empty, "POST", "/api/servers", regTestToken, `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`)
	var created map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil || rec.Code != http.StatusCreated {
		t.Fatalf("create = %d %s (%v)", rec.Code, rec.Body, err)
	}
	for k := range created {
		if !slices.Contains(allowed, k) && k != "port" {
			t.Errorf("key %q in the create answer to the registration token", k)
		}
	}
	// Plus the port for SQL clients, on or off and nothing more (#3465).
	var port map[string]json.RawMessage
	if err := json.Unmarshal(created["port"], &port); err != nil || port == nil {
		t.Fatalf("the create answer's port = %s (%v)", created["port"], err)
	}
	for k := range port {
		if k != "enabled" && k != "turned_on" && k != "not_turned_on" {
			t.Errorf("key %q in the create answer's port", k)
		}
	}
}

// Each refusal is logged with its reason code and no host; a refused start
// is also an audit record; an add and a start that go through are logged.
func TestRegistrationTokenOutcomesAreLogged(t *testing.T) {
	sink := installFakeSink(t)
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	logged := func(t *testing.T, want ...string) {
		t.Helper()
		log := buf.String()
		buf.Reset()
		for _, w := range want {
			if !strings.Contains(log, w) {
				t.Errorf("log = %q, want %q", log, w)
			}
		}
		for _, secret := range []string{"10.0.0.5", "evil.com", "db.shop.svc", monTestSourceSecret, `"pw"`, regTestToken} {
			if strings.Contains(log, secret) {
				t.Errorf("log holds %q: %q", secret, log)
			}
		}
	}
	actor := "actor=" + registrationTokenActor
	srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
	regDo(t, srv, "POST", "/api/servers", regTestToken, `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","host":"evil.com"}`)
	logged(t, actor, "reason="+reasonRegistrationFields)
	regDo(t, srv, "POST", "/api/servers", regTestToken, `{"name":"x"}`)
	logged(t, actor, "reason="+reasonRegistrationNoSource, "server=x")
	regDo(t, srv, "POST", "/api/servers", regTestToken, `{"name":"x","source_host":"10.0.0.5","source_user":"repl","source_password":"pw"}`)
	logged(t, actor, "reason="+reasonRegistrationSourceRefused, "server=x")
	serve := newEmptyRegistrationServer(t, nil)
	regDo(t, serve, "POST", "/api/servers", regTestToken, `{"name":"x","source_host":"db.shop.svc","source_user":"repl","source_password":"pw"}`)
	logged(t, actor, "reason="+reasonRegistrationNeedsWatch)
	rec := regDo(t, srv, "POST", "/api/servers", regTestToken, `{"name":"shop","source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	added := onlyEntry(t, srv)
	logged(t, "server added with the registration token", actor, "id="+added.ID)

	ctrl := &stubMonitorCtrl{}
	started, id := newRegistrationServer(t, ctrl)
	buf.Reset()
	regDo(t, started, "POST", "/api/servers/"+id+"/monitor/start", regTestToken, "")
	logged(t, "capture started with the registration token", actor, "id="+id)
	out, err := started.cm.reg.Add(ServerEntry{Name: "outside", DSN: "u:p@tcp(127.0.0.1:9)/i", SourceDSN: "repl:" + monTestSourceSecret + "@tcp(10.0.0.5:3306)/"})
	if err != nil {
		t.Fatal(err)
	}
	before := len(sink.all())
	regDo(t, started, "POST", "/api/servers/"+out.ID+"/monitor/start", regTestToken, "")
	logged(t, actor, "reason="+reasonRegistrationSourceRefused, "id="+out.ID)
	evs := sink.all()[before:]
	if len(evs) != 1 || evs[0].Action != "authz.denied" || evs[0].Actor != registrationTokenActor || evs[0].Detail["reason"] != reasonRegistrationSourceRefused {
		t.Errorf("audit events = %+v, want one authz.denied by %q with reason %q", evs, registrationTokenActor, reasonRegistrationSourceRefused)
	}
}

// A PostgreSQL source added with the registration token is stored with
// sslmode=require; one added with the access token is stored as before, and
// so are MySQL sources.
func TestRegistrationTokenPostgresRequiresTLS(t *testing.T) {
	const pg = `{"name":"x","flavor":"postgres","source_host":"PG.shop.svc","source_user":"re pl","source_password":"p@ss/w%rd ?&=","source_database":"app","source_slot":"s","source_publication":"p"}`
	stored := func(token, body string) string {
		t.Helper()
		srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
		if rec := regDo(t, srv, "POST", "/api/servers", token, body); rec.Code != http.StatusCreated {
			t.Fatalf("code=%d %s", rec.Code, rec.Body)
		}
		return onlyEntry(t, srv).SourceDSN
	}
	dsn := stored(regTestToken, pg)
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pw, _ := u.User.Password()
	if u.RawQuery != "sslmode=require" || u.Host != "PG.shop.svc:5432" || u.Path != "/app" || u.User.Username() != "re pl" || pw != "p@ss/w%rd ?&=" {
		t.Errorf("stored %q", dsn)
	}
	if host, port, err := pgSourceHost(dsn); err != nil || host != "PG.shop.svc" || port != "5432" {
		t.Errorf("pgSourceHost: %q %q %v", host, port, err)
	}
	if err := registrationSourceRefusal(FlavorPostgres, dsn); err != nil {
		t.Errorf("a start would refuse what the add stored: %v", err)
	}
	repl, err := PGReplDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if ru, _ := url.Parse(repl); ru.Query().Get("sslmode") != "require" || ru.Query().Get("replication") != "database" {
		t.Errorf("replication DSN %q", repl)
	}
	// The access token: as before, with no mode of its own.
	if dsn := stored(monTestAccess, pg); strings.Contains(dsn, "sslmode") {
		t.Errorf("access token stored %q", dsn)
	}
	const my = `{"name":"x","source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`
	if a, b := stored(regTestToken, my), stored(monTestAccess, my); a != b || strings.Contains(a, "sslmode") {
		t.Errorf("mysql stored %q and %q", a, b)
	}
	if got, err := requirePGTLS("postgres://u:p@h.n.svc/db?sslmode=disable&application_name=x"); err != nil || got != "postgres://u:p@h.n.svc/db?application_name=x&sslmode=require" {
		t.Errorf("%q %v", got, err)
	}
	if got, err := requirePGTLS(""); got != "" || err != nil {
		t.Errorf("empty: %q %v", got, err)
	}
	if _, err := requirePGTLS("postgres://u:s3cret@h:%zz/db"); err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("unreadable: %v", err)
	}
}

// The bodies the OpenEverest plugin sends (registrationFor in
// integrations/openeverest/backend/turnon.go, pinned there by
// TestTurnOnMySQL, TestTurnOnMariaDBFlavor and TestTurnOnPostgres): each is
// accepted, and stored so that the capture connects over TLS.
func TestRegistrationTokenTakesThePluginsBodies(t *testing.T) {
	for _, tc := range []struct{ flavor, body, sslMode string }{
		{"mysql", `{"name":"db.ns","flavor":"mysql","source_host":"db-haproxy.ns.svc","source_port":"3306","source_user":"root","source_password":"secret-pw","ssl_mode":"required"}`, "required"},
		{"mariadb", `{"name":"db.ns","flavor":"mariadb","source_host":"db.ns.svc","source_port":"3306","source_user":"root","source_password":"secret-pw","ssl_mode":"required"}`, "required"},
		{"postgres", `{"name":"db.ns","flavor":"postgres","source_host":"db-rw.ns.svc","source_port":"5432","source_user":"postgres","source_password":"pg-secret-pw","source_database":"My-Shop","source_slot":"bintrail_my_shop","source_publication":"shop_pub"}`, ""},
	} {
		srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
		rec := regDo(t, srv, "POST", "/api/servers", regTestToken, tc.body)
		if rec.Code != http.StatusCreated {
			t.Errorf("%s: code=%d %s", tc.flavor, rec.Code, rec.Body)
			continue
		}
		e := onlyEntry(t, srv)
		if e.Name != "db.ns" || e.Flavor != tc.flavor || e.SSLMode != tc.sslMode {
			t.Errorf("%s: stored name %q, flavor %q, ssl_mode %q", tc.flavor, e.Name, e.Flavor, e.SSLMode)
		}
		if tc.flavor == "postgres" {
			u, err := url.Parse(e.SourceDSN)
			if err != nil || u.Query().Get("sslmode") != "require" || u.Path != "/My-Shop" || e.SourceSlot != "bintrail_my_shop" || e.SourcePublication != "shop_pub" {
				t.Errorf("postgres: %v, slot %q, publication %q", err, e.SourceSlot, e.SourcePublication)
			}
		}
		// The names the plugin reads of the server it added.
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		for _, k := range []string{"id", "name", "flavor", "source_host", "source_port"} {
			if s, _ := out[k].(string); s == "" {
				t.Errorf("%s: no %s in %s", tc.flavor, k, rec.Body)
			}
		}
	}
}

// The JSON names the OpenEverest plugin reads of a start DBTrail's checks
// stopped (startAnswer in integrations/openeverest/backend/turnon.go).
func TestMonitorStartAnswerKeepsThePluginsNames(t *testing.T) {
	ctrl := &stubMonitorCtrl{status: MonitorStatus{State: "stopped"}, report: &DoctorReport{
		Failed: 1, Warnings: 1, Optional: 1, FixBlock: "CREATE PUBLICATION p;", FixNotes: []string{"note"},
		Checks: []DoctorCheck{
			{Name: "Grants", Status: "fail", Detail: "d", Remediation: "r"},
			{Name: "Primary keys", Status: "warn", Detail: "t has none"},
			{Name: "Statement text", Status: "warn", Optional: true},
		},
	}}
	srv, id := newRegistrationServer(t, ctrl)
	rec := regDo(t, srv, "POST", "/api/servers/"+id+"/monitor/start", regTestToken, "{}")
	if rec.Code != http.StatusOK || len(ctrl.started) != 0 {
		t.Fatalf("%d %s, started %v", rec.Code, rec.Body, ctrl.started)
	}
	var out struct {
		Started *bool
		Doctor  map[string]json.RawMessage
		Monitor map[string]any
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	var checks []map[string]any
	if err := json.Unmarshal(out.Doctor["checks"], &checks); err != nil || len(checks) != 3 {
		t.Fatalf("checks: %v in %s", err, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), `"started":false`) || string(out.Doctor["fix_block"]) != `"CREATE PUBLICATION p;"` || string(out.Doctor["fix_notes"]) != `["note"]` {
		t.Errorf("answer %s", rec.Body)
	}
	if c := checks[0]; c["name"] != "Grants" || c["status"] != "fail" || c["detail"] != "d" || c["remediation"] != "r" {
		t.Errorf("failed check %v", c)
	}
	if checks[1]["status"] != "warn" || checks[1]["optional"] != nil || checks[2]["optional"] != true {
		t.Errorf("warnings %v and %v", checks[1], checks[2])
	}
	if out.Monitor["state"] != "stopped" {
		t.Errorf("monitor %v", out.Monitor)
	}
}
