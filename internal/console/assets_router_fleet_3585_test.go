package console

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// #3585: the routers list, drawn by the real app.js from views this
// package's own code made by asking real (test) routers: one ready, one
// stopping, one down. The page must name each router's state, add up those
// that answered, and never draw the one that is down as a router with zero
// statements.
func TestRouterFleetPanelSaysEachRouter(t *testing.T) {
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
	ready := &fakeRouter{readyCode: 200, readyBody: `{"ready":true}`, doc: routerDoc(t, "2026-12-10T10:00:00Z", map[string]RouterServerNumbers{
		"s1": {Copy: 3, MySQL: 5, Refused: 1, Reasons: map[string]uint64{"expensive_plan": 3, "cheap_plan": 5, "read_only": 1},
			Answers: map[string]RouteAnswers{"copy": {Count: 3, Errors: 1}, "mysql": {Count: 5}}, SQLMode: "fresh", SQLModeFrom: "default"}})}
	stopping := &fakeRouter{readyCode: 503, readyBody: `{"ready":false,"reasons":["the router is stopping: it takes no new connections"]}`,
		doc: routerDoc(t, "2026-12-10T09:00:00Z", map[string]RouterServerNumbers{
			"s1": {Copy: 2, MySQL: 1, Reasons: map[string]uint64{"expensive_plan": 2, "cheap_plan": 1},
				Answers: map[string]RouteAnswers{"copy": {Count: 2}, "mysql": {Count: 1, Errors: 1}}, SQLMode: "fast", SQLModeFrom: "saved"}})}
	// Every server that answers is started before the one that does not
	// (downRouterURL).
	readyURL, stoppingURL, singleURL := ready.server(t).URL, stopping.server(t).URL, ready.server(t).URL
	downURL := downRouterURL(t)
	list, err := ParseRouterURLs(readyURL + "," + stoppingURL + "," + downURL)
	if err != nil {
		t.Fatal(err)
	}
	fleet := (&Server{routerURL: list}).routerView(context.Background())
	all := (&Server{routerURL: mustRouterURLs(t, downURL)}).routerView(context.Background())
	one, _ := ParseRouterURLs(singleURL)
	single := (&Server{routerURL: one, routerClient: newRouterClient(routerStatusTimeout)}).routerView(context.Background())
	views, err := json.Marshal(map[string]any{"fleet": fleet, "none": all, "single": single})
	if err != nil {
		t.Fatal(err)
	}
	script := renderHarnessJS + `
const flat = (n, out = []) => { if (n == null) return out; if (typeof n === "string") { out.push(n); return out; }
  if (n.nodeType === 3) { out.push(n.textContent); return out; } if (n._text) out.push(n._text); for (const c of n.children || []) flat(c, out); return out; };
const numbers = vm.runInContext("routerNumbers", ctx);
const mode = vm.runInContext("sqlModeModel", ctx);
const views = ` + string(views) + `;
const srv = { id: "s1", name: "shop", sql_fresh: true };
const out = {};
for (const k of Object.keys(views)) { const p = numbers(views[k], srv, () => {}); out[k] = p === null ? "<no panel>" : flat(p).join(" ").replace(/\s+/g, " "); }
out.mode = mode(srv, views.fleet, true);
out.modeSingle = mode(srv, views.single, true);
console.log(JSON.stringify(out));
`
	path := filepath.Join(t.TempDir(), "fleet.js")
	if err := os.WriteFile(path, []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	raw, err := exec.Command(node, path, appJS).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, raw)
	}
	var got struct {
		Fleet, None, Single string
		Mode, ModeSingle    struct{ State, Tone string }
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("%v\n%s", err, raw)
	}
	t.Logf("fleet: %s", got.Fleet)
	t.Logf("none: %s", got.None)
	t.Logf("mode: %s", got.Mode.State)
	for _, want := range []string{
		"Routers. 3 routers: 1 ready, 1 not ready, 1 not answering.",
		"Ready · 127.0.0.1:",
		"8 statements, 1 error, 1 refused",
		"Not ready · 127.0.0.1:",
		"3 statements, 1 error. Not ready: the router is stopping: it takes no new connections",
		"No answer · 127.0.0.1:",
		"it could not be reached",
		"Together, since each one started: 11 statements, 2 errors, 1 refused.",
		"The routers do not all say the same mode for server s1.",
	} {
		if !strings.Contains(got.Fleet, want) {
			t.Errorf("the panel lacks %q:\n%s", want, got.Fleet)
		}
	}
	if strings.Contains(got.Fleet, "No answer · 127.0.0.1:"+strings.TrimPrefix(downURL, "http://127.0.0.1:")+" · 0 statements") {
		t.Errorf("a router that is down is drawn with zero statements:\n%s", got.Fleet)
	}
	if !strings.Contains(got.None, "1 router: 1 not answering.") || !strings.Contains(got.None, "the only router found gave no numbers") {
		t.Errorf("none answering:\n%s", got.None)
	}
	if strings.Contains(got.Single, "Routers.") || strings.Contains(got.ModeSingle.State, "Routers:") {
		t.Errorf("one router draws a routers list:\n%s\n%s", got.Single, got.ModeSingle.State)
	}
	if !strings.Contains(got.Mode.State, "Routers: 1 ready, 1 not ready, 1 not answering.") || !strings.Contains(got.Mode.State, "do not all say the same mode for this server") || got.Mode.Tone != "warn" {
		t.Errorf("mode card: %+v", got.Mode)
	}
}

func mustRouterURLs(t *testing.T, raw string) string {
	t.Helper()
	// Two spellings of one address: the list path, one router.
	list, err := ParseRouterURLs(raw + "," + raw + "/status")
	if err != nil || list != raw+"/status" {
		t.Fatalf("%q %v", list, err)
	}
	// A dns+ form so the list path is taken with one router.
	return "dns+" + list
}

// #3585 QA: what the list says of a router reached at two addresses, of one
// whose readiness is not known for a reason other than its age, and of a
// PostgreSQL router whose counts could not be read, drawn by the real app.js
// from views made by asking test routers.
func TestRouterFleetPanelSaysWhyAndCountsOnce(t *testing.T) {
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
	servers := map[string]RouterServerNumbers{"s1": {Copy: 4, Reasons: map[string]uint64{}, Answers: map[string]RouteAnswers{"copy": {Count: 4}}}}
	twice := &fakeRouter{readyCode: 200, doc: routerDocID(t, "proc-a", "2026-12-10T10:00:00Z", servers)}
	ts := twice.server(t)
	port := ts.URL[strings.LastIndex(ts.URL, ":")+1:]
	broken := &fakeRouter{readyCode: 500, doc: routerDocID(t, "proc-b", "2026-12-10T10:00:00Z", servers)}
	list, _ := ParseRouterURLs("http://127.0.0.1:" + port + ",http://localhost:" + port + "," + broken.server(t).URL)
	mysqlView := (&Server{routerURL: list}).routerView(context.Background())
	odd := &fakeRouter{readyCode: 200, doc: `{"version":1,"listen":":5433","counting_since":"2026-12-10T10:00:00Z","servers":{"p":{"copy":5,"answers":[]}},"per_server_mode":true}`}
	plist, _ := ParseRouterURLs(odd.server(t).URL + ",http://127.0.0.1:1")
	pgView := (&Server{pgRouterURL: plist}).pgRouterView(context.Background())
	views, err := json.Marshal(map[string]any{"mysql": mysqlView, "pg": pgView})
	if err != nil {
		t.Fatal(err)
	}
	script := renderHarnessJS + `
const model = vm.runInContext("routerFleetModel", ctx);
const views = ` + string(views) + `;
const say = (m) => [m.summary, ...m.rows.map((r) => r.word + " · " + r.where + " · " + r.detail), m.total].join("\n");
console.log(JSON.stringify({ mysql: say(model(views.mysql)), pg: say(model(views.pg)) }));
`
	path := filepath.Join(t.TempDir(), "fleet2.js")
	if err := os.WriteFile(path, []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	raw, err := exec.Command(node, path, appJS).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, raw)
	}
	var got struct{ MySQL, PG string }
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("%v\n%s", err, raw)
	}
	t.Logf("mysql:\n%s", got.MySQL)
	t.Logf("pg:\n%s", got.PG)
	for _, want := range []string{
		"2 routers: 1 ready, 1 answering, readiness not known.",
		"4 statements, 0 errors. The same router answers at localhost:" + port + ", counted once",
		"Whether it is ready is not known: its /readyz answered HTTP 500",
		"Together, since each one started: 8 statements, 0 errors.",
	} {
		if !strings.Contains(got.MySQL, want) {
			t.Errorf("the list lacks %q:\n%s", want, got.MySQL)
		}
	}
	if !strings.Contains(got.PG, "Ready · 127.0.0.1:") || !strings.Contains(got.PG, "what it finished could not be read") || strings.Contains(got.PG, "0 statements") {
		t.Errorf("unreadable counts:\n%s", got.PG)
	}
}
