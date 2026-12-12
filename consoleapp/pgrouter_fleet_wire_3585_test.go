package consoleapp

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgshim"
)

// #3585: the token for the PostgreSQL routers' /status goes from
// BINTRAIL_CONSOLE_PG_ROUTER_TOKEN, through watch's resolution, the console
// options and the console's configuration, to the Authorization header of
// the request the web interface makes. And the routers list counts what a
// real pg-router document says the way the MySQL port does: a refused
// statement is one refused, not also a statement with an error.
func TestPGRouterFleetTokenWiredAndRefusedCountedOnce(t *testing.T) {
	// A real pg-router document: one statement on the copy, one on the
	// source, one refused (pgRouteStats keeps it in answers["refused"] too).
	routes := newPGRouteStats(time.Now(), false)
	routes.note("p", pgshim.RouteNote{Side: pgshim.RouteCopy, Reason: "expensive_plan"})
	routes.note("p", pgshim.RouteNote{Side: pgshim.RouteSource, Reason: "cheap_plan"})
	routes.note("p", pgshim.RouteNote{Side: pgshim.RouteRefused, Reason: "read_only", Failed: true})
	status := pgRouterStatusHandler(routes, ":5433")
	var mu sync.Mutex
	var seen []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			w.Write([]byte(`{"ready":true}`))
			return
		}
		mu.Lock()
		seen = append(seen, r.Header.Get("Authorization"))
		mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer router-tok" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		status.ServeHTTP(w, r)
	}))
	defer ts.Close()
	down := httptest.NewServer(http.NotFoundHandler())
	downURL := down.URL
	down.Close()

	oldURL, oldErr, oldTok, oldConsoleTok := upPGRouterURL, upPGRouterURLError, upPGRouterToken, upConsoleToken
	t.Cleanup(func() {
		upPGRouterURL, upPGRouterURLError, upPGRouterToken, upConsoleToken = oldURL, oldErr, oldTok, oldConsoleTok
	})
	t.Setenv("BINTRAIL_CONSOLE_PG_ROUTER_URL", ts.URL+","+downURL)
	t.Setenv("BINTRAIL_CONSOLE_PG_ROUTER_TOKEN", "router-tok")
	t.Setenv("BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE", "")
	upConsoleToken = "console-tok"
	resolvePGRouterURL(watchCmd, &bytes.Buffer{})

	// Every file the console would read or write, in a folder of the test's.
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
	req := httptest.NewRequest(http.MethodGet, "/api/pg-router", nil)
	req.Host = "127.0.0.1:8090"
	req.Header.Set("Authorization", "Bearer console-tok")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/pg-router: %d %s", rec.Code, rec.Body.String())
	}
	var v struct {
		Routers []struct {
			State      string `json:"state"`
			Error      string `json:"error"`
			Statements uint64 `json:"statements"`
			Errors     uint64 `json:"errors"`
			Refused    uint64 `json:"refused"`
		} `json:"routers"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	got := strings.Join(seen, ",")
	mu.Unlock()
	if got != "Bearer router-tok" {
		t.Errorf("the router was asked with Authorization %q: the token did not travel from BINTRAIL_CONSOLE_PG_ROUTER_TOKEN to the request", got)
	}
	if len(v.Routers) != 2 {
		t.Fatalf("routers: %s", rec.Body.String())
	}
	if r := v.Routers[0]; r.State != "ready" || r.Statements != 2 || r.Errors != 0 || r.Refused != 1 {
		t.Errorf("the router's row: %+v; want ready, 2 statements, 0 errors, 1 refused (as the MySQL port counts)", r)
	}
	if v.Routers[1].State != "no_answer" {
		t.Errorf("the router that is down: %+v", v.Routers[1])
	}
}

// Both routers name their process in their status (#3585), so the web
// interface can count each once at any number of addresses.
func TestRouterStatusCarriesTheInstance(t *testing.T) {
	if console.ProcessInstance() == "" {
		t.Fatal("no process instance")
	}
	if got := newPGRouteStats(time.Now(), false).counts(":5433").Instance; got != console.ProcessInstance() {
		t.Errorf("the pg-router's status names instance %q, want %q", got, console.ProcessInstance())
	}
	t.Setenv("HOME", t.TempDir())
	srv, err := console.New(console.Config{Listen: "127.0.0.1:8090", Token: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if r := srv.SQLSandbox(); r != nil {
		t.Cleanup(r.Close)
	}
	if got := srv.RouterNumbers().Instance; got != console.ProcessInstance() {
		t.Errorf("the MySQL router's numbers name instance %q, want %q", got, console.ProcessInstance())
	}
}
