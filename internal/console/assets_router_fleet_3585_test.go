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
	down := httptest.NewServer(http.NotFoundHandler())
	downURL := down.URL
	down.Close()
	list, err := ParseRouterURLs(ready.server(t).URL + "," + stopping.server(t).URL + "," + downURL)
	if err != nil {
		t.Fatal(err)
	}
	fleet := (&Server{routerURL: list}).routerView(context.Background())
	all := (&Server{routerURL: mustRouterURLs(t, downURL)}).routerView(context.Background())
	one, _ := ParseRouterURLs(ready.server(t).URL)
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
