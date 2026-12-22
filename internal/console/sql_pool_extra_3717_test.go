package console

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// #3717: how many statements more than Workers may start when there is
// memory for them.
func TestSQLPoolFor_extra_3717(t *testing.T) {
	const gib = uint64(1) << 30
	base := SQLPoolInput{Cores: 8, CoresYield: true, CoresPriority: "cpu.weight 25", MemoryBytes: 15664 << 20, MemoryLimit: "2048MiB"}
	for _, tc := range []struct {
		name           string
		change         func(*SQLPoolInput)
		workers, extra int
	}{
		{"16 GiB and 8 cores: as many again", func(*SQLPoolInput) {}, 2, 2},
		{"8 GiB: one, and one more", func(in *SQLPoolInput) { in.MemoryBytes = 8 * gib }, 1, 1},
		{"less memory than one takes: one, and one more only with the room", func(in *SQLPoolInput) { in.MemoryBytes = 2 * gib }, 1, 1},
		{"the cores bound them", func(in *SQLPoolInput) { in.Cores = 6 }, 2, 1},
		{"the cores allow no more", func(in *SQLPoolInput) { in.Cores = 4 }, 2, 0},
		{"half of the cores are capture's", func(in *SQLPoolInput) { in.CoresYield = false }, 2, 0},
		{"one core", func(in *SQLPoolInput) { in.Cores = 1 }, 1, 0},
		{"a memory ceiling of its own is given whole already", func(in *SQLPoolInput) { in.MemoryOwn, in.MemoryBytes = true, 6*gib }, 2, 0},
		{"Kubernetes", func(in *SQLPoolInput) { in.InKubernetes, in.CoresOwn = true, true }, 2, 0},
		{"memory not known", func(in *SQLPoolInput) { in.MemoryBytes = 0 }, 4, 0},
		{"a memory that does not parse", func(in *SQLPoolInput) { in.MemoryLimit = "lots" }, 4, 0},
		{"the operator's number is kept", func(in *SQLPoolInput) { in.Asked = 2 }, 2, 0},
		{"the cap on all of them", func(in *SQLPoolInput) { in.Cores, in.MemoryBytes = 256, 256*gib }, 51, 13},
	} {
		in := base
		tc.change(&in)
		got := SQLPoolFor(in)
		if got.Workers != tc.workers || got.Extra != tc.extra {
			t.Errorf("%s: %d and %d more, want %d and %d (%s)", tc.name, got.Workers, got.Extra, tc.workers, tc.extra, got.Why)
		}
	}
}

// The port's status says how many need memory, and nothing when none does.
func TestRouterStatus_extraSlots_3717(t *testing.T) {
	for _, extra := range []int{0, 2} {
		srv, err := New(Config{Listen: "127.0.0.1:8090", Token: "t", SQLMaxInFlight: 2, SQLExtraSlots: extra, SQLExtraFits: func(int) (bool, error) { return true, nil }})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(srv.SQLSandbox().Close)
		got := map[string]string{}
		for _, p := range srv.RouterStatus(context.Background(), "srv-a", nil) {
			got[p[0]] = p[1]
		}
		want := map[string]string{"pool_workers": "2", "pool_workers_if_memory": "", "pool_if_memory_started": "", "pool_if_memory_no_room": "", "pool_if_memory_unreadable": ""}
		if extra > 0 {
			want = map[string]string{"pool_workers": "2", "pool_workers_if_memory": "2", "pool_if_memory_started": "0", "pool_if_memory_no_room": "0", "pool_if_memory_unreadable": "0"}
		}
		for k, w := range want {
			if got[k] != w {
				t.Errorf("%d extra: %s = %q, want %q", extra, k, got[k], w)
			}
		}
		if p := srv.RouterNumbers().Pool; p.IfMemory != extra || p.Workers != 2 {
			t.Errorf("%d extra: the document says %d of %d", extra, p.IfMemory, p.Workers)
		}
	}
}

// Two routers' numbers are added, these included.
func TestAddPool_extraSlots_3717(t *testing.T) {
	a := &RouterPoolNumbers{Workers: 4, IfMemory: 2, IfMemoryStarted: 3, IfMemoryNoRoom: 5, IfMemoryUnreadable: 7}
	got := addPool(a, &RouterPoolNumbers{Workers: 2, IfMemory: 1, IfMemoryStarted: 10, IfMemoryNoRoom: 20, IfMemoryUnreadable: 30}, func(string, bool) {})
	want := RouterPoolNumbers{Workers: 6, IfMemory: 3, IfMemoryStarted: 13, IfMemoryNoRoom: 25, IfMemoryUnreadable: 37}
	if *got != want {
		t.Errorf("%+v, want %+v", *got, want)
	}
}

// On Kubernetes the node's memory is not the pod's: no extra ones.
func TestSQLPoolFor_kubernetesEnv_3717(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	m := ThisMachineForSQLPoolWithTails("2048MiB", false)
	if !m.InKubernetes {
		t.Fatal("KUBERNETES_SERVICE_HOST set and not seen")
	}
	if got := SQLPoolFor(m); got.Extra != 0 {
		t.Errorf("%d extra ones on Kubernetes (%s)", got.Extra, got.Why)
	}
}

// The router card says the extra ones and the looks that could not read the
// memory, in the singular and the plural, and nothing of them without.
func TestRouterLines_extraSlots_3717(t *testing.T) {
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
	view := func(p RouterPoolNumbers) routerViewDTO {
		p.ThreadsEach, p.MemoryEach, p.StatementsPerWorker = 4, "2048MiB", 500
		return routerViewDTO{Configured: true, URL: "http://router:9091/status", ReadAt: "2026-12-21T14:31:00Z",
			Status: &RouterStatusDoc{Version: 1, Listen: "0.0.0.0:3309", ReadOnly: true, CopySnapshotsReadAt: "2026-12-21T14:30:50Z",
				RouterNumbers: RouterNumbers{CountingSince: "2026-12-21T09:00:00Z", Servers: map[string]RouterServerNumbers{}, Pool: &p}}}
	}
	payload, err := json.Marshal(map[string]routerViewDTO{
		"none": view(RouterPoolNumbers{Workers: 2}),
		"one":  view(RouterPoolNumbers{Workers: 2, Running: 3, IfMemory: 1, IfMemoryUnreadable: 1}),
		"two":  view(RouterPoolNumbers{Workers: 2, Running: 2, Waiting: 1, IfMemory: 2, IfMemoryUnreadable: 1200}),
	})
	if err != nil {
		t.Fatal(err)
	}
	script := renderHarnessJS + `
const lines = vm.runInContext("routerLines", ctx);
const views = ` + string(payload) + `;
const out = {};
for (const k of Object.keys(views)) out[k] = (lines(views[k], { id: "s1", name: "shop" }) || []).map((l) => l.text).filter((l) => l.startsWith("Workers for the copy"));
console.log(JSON.stringify(out));
`
	path := filepath.Join(t.TempDir(), "lines.js")
	if err := os.WriteFile(path, []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	raw, err := exec.Command(node, path, appJS).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, raw)
	}
	var got map[string][]string
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(raw[strings.LastIndex(strings.TrimSpace(string(raw)), "\n")+1:]))), &got); err != nil {
		t.Fatalf("output %q: %v", raw, err)
	}
	base := "Workers for the copy, shared by every server: %s busy, %s waiting. Each statement gets 4 threads and 2048MiB. With every worker busy a statement waits its turn."
	want := map[string]string{
		"none": fmt.Sprintf(base, "0 of 2", "0 statements"),
		"one": fmt.Sprintf(base, "3 of 2", "0 statements") + " Up to 1 more starts while the router's machine has memory free for one more statement, with fewer threads each; without it, statements wait their turn." +
			" On 1 of its looks (four a second while statements wait) the router could not read how much memory is free, and started no more then: its log says why.",
		"two": fmt.Sprintf(base, "2 of 2", "1 statement") + " Up to 2 more start while the router's machine has memory free for one more statement, with fewer threads each; without it, statements wait their turn." +
			" On 1200 of its looks (four a second while statements wait) the router could not read how much memory is free, and started no more then: its log says why.",
	}
	for k, w := range want {
		if len(got[k]) != 1 || got[k][0] != w {
			t.Errorf("%s:\n%q\nwant\n%q", k, got[k], w)
		}
	}
}
