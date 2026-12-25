package console

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// A router that answered 401 or 403 is up and refused its status (a token
// missing or not its own, #3637): the routers list says "Refused", never "No
// answer", for the MySQL router and the PostgreSQL router alike, and a
// router that is really down is still "No answer". Views made by this
// package's own code asking test routers, drawn by the real app.js.
func TestRouterFleetPanelSaysRefused(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		if os.Getenv(requireNodeEnv) != "" {
			t.Fatalf("%s is set and node is not on PATH", requireNodeEnv)
		}
		t.Skip("node is not installed")
	}
	appJS, err := filepath.Abs("assets/app.js")
	if err != nil {
		t.Fatal(err)
	}
	// What the routers' guards answer (consoleapp/router_status_token.go and
	// pgrouter_status_token.go): 401 to a missing or wrong token, 403 when
	// no token is set beyond the router's own machine.
	refusing := func(code int, body string) string {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/readyz" {
				w.Write([]byte(`{"ready":true}`))
				return
			}
			http.Error(w, body, code)
		}))
		t.Cleanup(ts.Close)
		return ts.URL
	}
	servers := map[string]RouterServerNumbers{"s1": {Copy: 4, Reasons: map[string]uint64{}, Answers: map[string]RouteAnswers{"copy": {Count: 4}}, SQLMode: "fresh", SQLModeFrom: "default"}}
	ready := &fakeRouter{readyCode: 200, readyBody: `{"ready":true}`, doc: routerDocID(t, "proc-a", "2026-12-10T10:00:00Z", servers)}
	pgOK := &fakeRouter{readyCode: 200, readyBody: `{"ready":true}`, doc: `{"version":1,"listen":":5433","counting_since":"2026-12-10T10:00:00Z","servers":{"p":{"copy":2,"answers":{"copy":{"count":2}}}},"per_server_mode":true}`}
	// Every server that answers, of both lists, is started before the one
	// that does not (downRouterURL).
	answering := ready.server(t).URL + "," + refusing(401, "a token is asked for") + "," + refusing(403, "beyond its own machine only with a token")
	pgAnswering := pgOK.server(t).URL + "," + refusing(403, "no token")
	downURL := downRouterURL(t)
	list, err := ParseRouterURLs(answering + "," + downURL)
	if err != nil {
		t.Fatal(err)
	}
	mysqlView := (&Server{routerURL: list}).routerView(context.Background())
	plist, err := ParseRouterURLs(pgAnswering + "," + downURL)
	if err != nil {
		t.Fatal(err)
	}
	pgView := (&Server{pgRouterURL: plist}).pgRouterView(context.Background())
	views, err := json.Marshal(map[string]any{"mysql": mysqlView, "pg": pgView})
	if err != nil {
		t.Fatal(err)
	}
	script := renderHarnessJS + `
const model = vm.runInContext("routerFleetModel", ctx);
const mode = vm.runInContext("sqlModeModel", ctx);
const views = ` + string(views) + `;
const say = (m) => [m.summary, ...m.rows.map((r) => r.word + " · " + r.where + " · " + r.detail), m.total].join("\n");
console.log(JSON.stringify({ mysql: say(model(views.mysql)), pg: say(model(views.pg)),
  pgMode: mode({ id: "p", name: "pgshop", flavor: "postgres", sql_fresh: true }, views.pg, true).state }));
`
	path := filepath.Join(t.TempDir(), "refused.js")
	if err := os.WriteFile(path, []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	raw, err := exec.Command(node, path, appJS).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, raw)
	}
	var got struct{ MySQL, PG, PGMode string }
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("%v\n%s", err, raw)
	}
	t.Logf("mysql:\n%s", got.MySQL)
	t.Logf("pg:\n%s", got.PG)
	t.Logf("pg mode card: %s", got.PGMode)
	for _, want := range []string{
		"4 routers: 1 ready, 2 refused its status, 1 not answering.",
		"Refused · 127.0.0.1:",
		"it refused to show its status: it answered HTTP 401: the router asks for a token",
		"it refused to show its status: it answered HTTP 403: the router refuses its status",
		"No answer · 127.0.0.1:" + strings.TrimPrefix(downURL, "http://127.0.0.1:") + " · it could not be reached",
	} {
		if !strings.Contains(got.MySQL, want) {
			t.Errorf("the MySQL list lacks %q:\n%s", want, got.MySQL)
		}
	}
	if strings.Count(got.MySQL, "No answer · ") != 1 {
		t.Errorf("a router that refused is drawn as not answering:\n%s", got.MySQL)
	}
	for _, want := range []string{
		"3 routers: 1 ready, 1 refused its status, 1 not answering.",
		"it refused to show its status: it answered HTTP 403: the PostgreSQL router refuses its status",
	} {
		if !strings.Contains(got.PG, want) {
			t.Errorf("the PostgreSQL list lacks %q:\n%s", want, got.PG)
		}
	}
	if !strings.Contains(got.PGMode, "PostgreSQL routers: 1 ready, 1 refused its status, 1 not answering.") {
		t.Errorf("the mode card: %s", got.PGMode)
	}
}
