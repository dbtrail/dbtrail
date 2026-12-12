package consoleapp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.yaml.in/yaml/v2"

	"github.com/dbtrail/dbtrail/internal/console"
)

// clearStatusTokens empties every token variable both routers and the web
// interface read, so a test sets only what it means.
func clearStatusTokens(t *testing.T) {
	t.Helper()
	for _, k := range []string{routerStatusTokenEnv, routerStatusTokenFileEnv, pgStatusTokenEnv, pgStatusTokenFileEnv,
		consoleRouterTokenEnv, consoleRouterTokenFileEnv, "BINTRAIL_CONSOLE_PG_ROUTER_TOKEN", "BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE"} {
		t.Setenv(k, "")
	}
}

// #3637: what /status, /metrics and /readyz answer under each guard of the
// MySQL router.
func TestGuardRouterStatus(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	handlers := map[string]http.Handler{"GET " + routerStatusPath: ok, "GET " + readyzPath: ok, "/metrics": ok}
	status := "GET " + routerStatusPath
	ask := func(h map[string]http.Handler, pattern, auth string) (int, string) {
		rec := httptest.NewRecorder()
		path := pattern
		if _, p, found := strings.Cut(pattern, " "); found {
			path = p
		}
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		h[pattern].ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}
	open := func(t *testing.T, h map[string]http.Handler) {
		t.Helper()
		for _, p := range []string{"GET " + readyzPath, "/metrics"} {
			if c, _ := ask(h, p, ""); c != 200 {
				t.Errorf("%s asks for something: %d", p, c)
			}
		}
	}

	t.Run("this machine, no token: open as before, nothing said", func(t *testing.T) {
		for _, addr := range []string{"127.0.0.1:9091", "127.9.9.9:9091", "[::1]:9091", "localhost:9091", "LocalHost:9091"} {
			clearStatusTokens(t)
			var out bytes.Buffer
			h := guardRouterStatus(addr, handlers, &out)
			if c, _ := ask(h, status, ""); c != 200 || out.Len() != 0 {
				t.Errorf("%s: code %d, said %q", addr, c, out.String())
			}
		}
	})
	t.Run("beyond this machine, no token: 403, said at start, metrics and readyz open", func(t *testing.T) {
		for _, addr := range []string{":9091", "0.0.0.0:9091", "[::]:9091", "router:9091", "10.0.0.5:9091", "localhost.example.com:9091"} {
			clearStatusTokens(t)
			var out bytes.Buffer
			h := guardRouterStatus(addr, handlers, &out)
			c, body := ask(h, status, "")
			if c != http.StatusForbidden || !strings.Contains(body, routerStatusTokenEnv) || !strings.Contains(body, consoleRouterTokenEnv) {
				t.Errorf("%s: %d %q", addr, c, body)
			}
			for _, want := range []string{"WARNING", "403", addr, routerStatusTokenEnv, consoleRouterTokenEnv, "/metrics and /readyz are served as usual"} {
				if !strings.Contains(out.String(), want) {
					t.Errorf("%s: no %q in %q", addr, want, out.String())
				}
			}
			open(t, h)
		}
	})
	t.Run("a token, any address", func(t *testing.T) {
		clearStatusTokens(t)
		t.Setenv(routerStatusTokenEnv, "the-token")
		for _, addr := range []string{":9091", "127.0.0.1:9091"} {
			var out bytes.Buffer
			h := guardRouterStatus(addr, handlers, &out)
			if out.Len() != 0 {
				t.Errorf("%s: a token set, and it warns: %q", addr, out.String())
			}
			for auth, want := range map[string]int{
				"": 401, "Bearer wrong": 401, "Bearer the-token": 200, "bearer the-token": 200, "BEARER the-token": 200, "Bearer  the-token ": 200,
				"Basic the-token": 401, "Bearer the-token2": 401, "Bearer the-toke": 401, "Bearer": 401, "Bearer ": 401, "the-token": 401,
			} {
				c, body := ask(h, status, auth)
				if c != want {
					t.Errorf("%s, Authorization %q: %d, want %d", addr, auth, c, want)
				}
				if c != 200 && strings.Contains(body, "the-token") {
					t.Errorf("%s: a refusal repeats the token: %q", addr, body)
				}
			}
			open(t, h)
		}
	})
	t.Run("a token from a file, one line with spaces around", func(t *testing.T) {
		clearStatusTokens(t)
		p := filepath.Join(t.TempDir(), "tok")
		if err := os.WriteFile(p, []byte("  file-token \r\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(routerStatusTokenFileEnv, p)
		h := guardRouterStatus(":9091", handlers, io.Discard)
		if c, _ := ask(h, status, "Bearer file-token"); c != 200 {
			t.Errorf("the file's token: %d", c)
		}
		if c, _ := ask(h, status, ""); c != 401 {
			t.Errorf("no token: %d", c)
		}
	})
	// A token asked for and not found must not turn into none: every one of
	// these refuses /status, on this machine too, and never repeats the value.
	dir := t.TempDir()
	file := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, c := range []struct{ name, val, file, says string }{
		{name: "missing file", file: filepath.Join(dir, "secret-path-nope"), says: "cannot be read"},
		{name: "empty file", file: file("empty", " \n\n"), says: "holds no token"},
		{name: "file of two lines", file: file("two", "first-secret\nsecond-secret\n"), says: "more than one line"},
		{name: "value of two lines", val: "first-secret\nsecond-secret", says: "more than one line"},
		{name: "only spaces", val: "   ", says: "only spaces"},
		{name: "both set", val: "a-secret", file: file("both", "b-secret"), says: "set one"},
	} {
		t.Run("fail closed: "+c.name, func(t *testing.T) {
			clearStatusTokens(t)
			t.Setenv(routerStatusTokenEnv, c.val)
			t.Setenv(routerStatusTokenFileEnv, c.file)
			var out bytes.Buffer
			h := guardRouterStatus("127.0.0.1:9091", handlers, &out)
			for _, auth := range []string{"", "Bearer a-secret", "Bearer first-secret"} {
				code, body := ask(h, status, auth)
				if code != http.StatusForbidden || strings.Contains(body, "secret") || !strings.Contains(body, "its log says why") {
					t.Errorf("Authorization %q: %d %q", auth, code, body)
				}
			}
			if !strings.Contains(out.String(), c.says) || strings.Contains(out.String(), "-secret") {
				t.Errorf("said %q: want %q, never the value", out.String(), c.says)
			}
			open(t, h)
		})
	}
	// Each router reads its own token: the pg-router's does not open the
	// MySQL router's /status, nor the other way round.
	t.Run("the pg-router's token is not this router's", func(t *testing.T) {
		clearStatusTokens(t)
		t.Setenv(pgStatusTokenEnv, "pg-only")
		h := guardRouterStatus(":9091", handlers, io.Discard)
		if c, _ := ask(h, status, "Bearer pg-only"); c != http.StatusForbidden {
			t.Errorf("the pg-router's token reached the MySQL router: %d", c)
		}
		clearStatusTokens(t)
		t.Setenv(routerStatusTokenEnv, "mysql-only")
		g := guardPGRouterStatus(":9092", map[string]http.Handler{status: ok}, io.Discard)
		if c, _ := ask(g, status, "Bearer mysql-only"); c != http.StatusForbidden {
			t.Errorf("the MySQL router's token reached the pg-router: %d", c)
		}
	})
	// The map given is not changed: its /status still answers with no token.
	if c, _ := ask(handlers, status, ""); c != 200 {
		t.Errorf("the handlers given were changed: %d", c)
	}
}

// The startup lines say what the status address asks for, as it is.
func TestRouterStartupLines_statusToken(t *testing.T) {
	clearStatusTokens(t)
	on := routerStartup{Listen: "127.0.0.1:3309", StatementTable: true}
	for addr, want := range map[string]string{"127.0.0.1:9091": "asks for no password", ":9091": "answers /status with 403"} {
		on.MetricsAddr = addr
		if s := routerStartupLines(on); !strings.Contains(s, want) {
			t.Errorf("%s: no %q in\n%s", addr, want, s)
		}
	}
	t.Setenv(routerStatusTokenEnv, "words-token")
	on.MetricsAddr = ":9091"
	s := routerStartupLines(on)
	if !strings.Contains(s, "asks for the token in "+routerStatusTokenEnv) || strings.Contains(s, "words-token") {
		t.Errorf("a token set:\n%s", s)
	}
}

// The router opens its metrics address in one place, and that place guards
// /status: the guard is wired where the address is opened, not only defined.
func TestRouterOpensMetricsGuarded(t *testing.T) {
	src, err := os.ReadFile("router.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(src), "StartMetricsServerWith(") || strings.Count(string(src), "startRouterMetrics(st.MetricsAddr") != 1 {
		t.Fatal("router.go must open its metrics address through startRouterMetrics, which guards /status")
	}
	clearStatusTokens(t)
	t.Setenv(routerStatusTokenEnv, "wired-token")
	addr := freeAddr(t)
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	stop, err := startRouterMetrics(addr, map[string]http.Handler{"GET " + routerStatusPath: ok, "GET " + readyzPath: ok}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	get := func(path, auth string) int {
		req, _ := http.NewRequest(http.MethodGet, "http://"+addr+path, nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		for range 50 {
			resp, err := http.DefaultClient.Do(req)
			if err == nil {
				resp.Body.Close()
				return resp.StatusCode
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("the metrics server did not answer on %s", addr)
		return 0
	}
	if c := get(routerStatusPath, ""); c != http.StatusUnauthorized {
		t.Errorf("/status with no token: %d", c)
	}
	if c := get(routerStatusPath, "Bearer wired-token"); c != http.StatusOK {
		t.Errorf("/status with the token: %d", c)
	}
	if c := get(readyzPath, ""); c != http.StatusOK {
		t.Errorf("/readyz asks for the token: %d", c)
	}
	if c := get("/metrics", ""); c != http.StatusOK {
		t.Errorf("/metrics asks for the token: %d", c)
	}
}

// docker-compose.yml serves the router's status on the compose network, so it
// must ask for a token (#3637): the file index-init makes, which the router
// and the web interface both read; the router never mounts the index
// password's volume (TestCompose_onlyIndexUsersMountThePassword).
func TestCompose_routerStatusToken(t *testing.T) {
	data, err := os.ReadFile("../docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Services map[string]struct {
			Command     []string       `yaml:"command"`
			Environment map[string]any `yaml:"environment"`
			Volumes     []string       `yaml:"volumes"`
			DependsOn   map[string]struct {
				Condition string `yaml:"condition"`
			} `yaml:"depends_on"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	const path = "${ROUTER_STATUS_TOKEN_FILE-/run/router-token/router_status_token}"
	router, capture := doc.Services["router"], doc.Services["bintrail"]
	addr := fmt.Sprint(router.Environment["BINTRAIL_ROUTER_METRICS_ADDR"])
	if statusAddrLocal(strings.TrimSuffix(strings.TrimPrefix(addr, "${ROUTER_METRICS_ADDR-"), "}")) {
		t.Fatalf("the compose metrics address is local (%s): this test no longer guards anything", addr)
	}
	if router.Environment[routerStatusTokenFileEnv] != path || capture.Environment[consoleRouterTokenFileEnv] != path {
		t.Errorf("router %v, bintrail %v: both must read %s", router.Environment[routerStatusTokenFileEnv], capture.Environment[consoleRouterTokenFileEnv], path)
	}
	for name, vols := range map[string][]string{"router": router.Volumes, "bintrail": capture.Volumes} {
		if !slices.Contains(vols, "bintrail-router-token:/run/router-token:ro") {
			t.Errorf("%s does not mount the token volume read-only: %v", name, vols)
		}
	}
	// The default path is the file index-init writes, seen from the mount.
	script := strings.Join(doc.Services["index-init"].Command, "\n")
	if !strings.Contains(script, "t=/router-token/router_status_token") || !slices.Contains(doc.Services["index-init"].Volumes, "bintrail-router-token:/router-token") {
		t.Errorf("index-init no longer writes router_status_token in bintrail-router-token:\n%s", script)
	}
	if router.DependsOn["index-init"].Condition != "service_completed_successfully" {
		t.Errorf("the router starts before index-init made the token: %+v", router.DependsOn)
	}
	for _, v := range router.Volumes {
		if strings.HasPrefix(v, "bintrail-index-secret:") {
			t.Errorf("the router mounts the index password's volume: %s", v)
		}
	}
}

// #3637, end to end: the token goes from BINTRAIL_CONSOLE_ROUTER_TOKEN,
// through watch's resolution, the console options and the console's
// configuration, to the Authorization header of the request the web
// interface makes, on both ways of reading routers (one address, a list),
// and a router guarded by the real guard answers it.
func TestRouterTokenWiredEndToEnd(t *testing.T) {
	clearStatusTokens(t)
	t.Setenv(routerStatusTokenEnv, "router-tok")
	// A real router's numbers, as the router serves them.
	t.Setenv("HOME", t.TempDir())
	router, err := console.New(console.Config{Token: "router-token", SQLMaxInFlight: 3})
	if err != nil {
		t.Fatal(err)
	}
	if r := router.SQLSandbox(); r != nil {
		t.Cleanup(r.Close)
	}
	router.RecordRouteDecision("srv-a", "copy", "expensive_plan")
	guarded := guardRouterStatus(":9091", map[string]http.Handler{
		"GET " + routerStatusPath: routerStatusHandler(routerStatusSettings(), router.RouterNumbers, &routerCopySnapshots{}),
	}, io.Discard)["GET "+routerStatusPath]
	var mu sync.Mutex
	var seen []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == readyzPath {
			w.Write([]byte(`{"ready":true}`))
			return
		}
		mu.Lock()
		seen = append(seen, r.Header.Get("Authorization"))
		mu.Unlock()
		guarded.ServeHTTP(w, r)
	}))
	defer ts.Close()
	down := httptest.NewServer(http.NotFoundHandler())
	downURL := down.URL
	down.Close()

	oldURL, oldErr, oldTok, oldConsoleTok := upRouterURL, upRouterURLError, upRouterToken, upConsoleToken
	t.Cleanup(func() {
		upRouterURL, upRouterURLError, upRouterToken, upConsoleToken = oldURL, oldErr, oldTok, oldConsoleTok
	})
	type view struct {
		Error   string          `json:"error"`
		Status  json.RawMessage `json:"status"`
		Routers []struct {
			State string `json:"state"`
			Error string `json:"error"`
		} `json:"routers"`
	}
	read := func(t *testing.T, urls, token string) (view, string) {
		t.Helper()
		mu.Lock()
		seen = nil
		mu.Unlock()
		t.Setenv("BINTRAIL_CONSOLE_ROUTER_URL", urls)
		t.Setenv(consoleRouterTokenEnv, token)
		t.Setenv(consoleRouterTokenFileEnv, "")
		upConsoleToken = "console-tok"
		var warn bytes.Buffer
		resolveRouterURL(watchCmd, &warn)
		if warn.Len() != 0 {
			t.Fatalf("watch warned: %s", warn.String())
		}
		home := t.TempDir()
		t.Setenv("HOME", home)
		opts := upConsoleOpts()
		opts.ServersFile, opts.AuthFile, opts.MCPTokenFile = home+"/servers.yaml", home+"/auth.yaml", home+"/mcp-token.yaml"
		opts.CopyMirror = nil
		opts.Listen = "127.0.0.1:8090"
		cfg, err := upConsoleConfigFor(nil, "user:pass@tcp(127.0.0.1:3306)/binlog_index", opts, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		srv, err := console.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if r := srv.SQLSandbox(); r != nil {
			t.Cleanup(r.Close)
		}
		req := httptest.NewRequest(http.MethodGet, "/api/router", nil)
		req.Host = "127.0.0.1:8090"
		req.Header.Set("Authorization", "Bearer console-tok")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/router: %d %s", rec.Code, rec.Body.String())
		}
		var v view
		if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		return v, strings.Join(seen, ",")
	}

	t.Run("one address", func(t *testing.T) {
		v, got := read(t, ts.URL, "router-tok")
		if got != "Bearer router-tok" {
			t.Errorf("the router was asked with Authorization %q: the token did not travel from %s to the request", got, consoleRouterTokenEnv)
		}
		if v.Error != "" || len(v.Status) == 0 || string(v.Status) == "null" {
			t.Errorf("no numbers: error %q", v.Error)
		}
	})
	t.Run("a list", func(t *testing.T) {
		v, got := read(t, ts.URL+","+downURL, "router-tok")
		if got != "Bearer router-tok" {
			t.Errorf("the router was asked with Authorization %q: the token did not travel from %s to the request", got, consoleRouterTokenEnv)
		}
		if len(v.Routers) != 2 || v.Routers[0].State != "ready" || v.Routers[1].State != "no_answer" {
			t.Errorf("routers: %+v", v.Routers)
		}
	})
	t.Run("no token here: none sent, and the page says what to set", func(t *testing.T) {
		v, got := read(t, ts.URL, "")
		if got != "" {
			t.Errorf("a token was sent with none set: %q", got)
		}
		for _, want := range []string{"HTTP 401", consoleRouterTokenEnv, routerStatusTokenEnv} {
			if !strings.Contains(v.Error, want) {
				t.Errorf("no %q in %q", want, v.Error)
			}
		}
	})
	t.Run("another token: refused, and never repeated", func(t *testing.T) {
		v, _ := read(t, ts.URL+","+downURL, "not-the-router-tok")
		if len(v.Routers) != 2 || v.Routers[0].State != "no_answer" || !strings.Contains(v.Routers[0].Error, "HTTP 401") {
			t.Fatalf("routers: %+v", v.Routers)
		}
		if strings.Contains(v.Routers[0].Error, "not-the-router-tok") || strings.Contains(v.Routers[0].Error, "router-tok") {
			t.Errorf("the refusal repeats a token: %q", v.Routers[0].Error)
		}
	})
}

// A console token that cannot be read is said at start, and none is sent.
func TestResolveRouterURL_unreadableToken(t *testing.T) {
	clearStatusTokens(t)
	oldURL, oldErr, oldTok := upRouterURL, upRouterURLError, upRouterToken
	t.Cleanup(func() { upRouterURL, upRouterURLError, upRouterToken = oldURL, oldErr, oldTok })
	upRouterToken = "left-over"
	t.Setenv("BINTRAIL_CONSOLE_ROUTER_URL", "http://127.0.0.1:9091")
	t.Setenv(consoleRouterTokenFileEnv, filepath.Join(t.TempDir(), "nope"))
	var warn bytes.Buffer
	resolveRouterURL(watchCmd, &warn)
	if upRouterToken != "" || !strings.Contains(warn.String(), consoleRouterTokenFileEnv) || !strings.Contains(warn.String(), "sends the MySQL router no token") {
		t.Errorf("token %q, warned %q", upRouterToken, warn.String())
	}
}
