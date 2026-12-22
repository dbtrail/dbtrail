package console

import (
	"context"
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
			want = map[string]string{"pool_workers": "4", "pool_workers_if_memory": "2", "pool_if_memory_started": "0", "pool_if_memory_no_room": "0", "pool_if_memory_unreadable": "0"}
		}
		for k, w := range want {
			if got[k] != w {
				t.Errorf("%d extra: %s = %q, want %q", extra, k, got[k], w)
			}
		}
		if p := srv.RouterNumbers().Pool; p.IfMemory != extra || p.Workers != 2+extra {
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
