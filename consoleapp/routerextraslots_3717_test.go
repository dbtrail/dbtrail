package consoleapp

import (
	"errors"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

func TestRouterExtraFits_3717(t *testing.T) {
	const mib = uint64(1) << 20
	for _, tc := range []struct {
		name    string
		now     pgMemoryNow
		running int
		want    bool
	}{
		// Measured on a 16 GiB machine (15,664 MiB).
		{"quiet machine, light statements, a third", pgMemoryNow{Available: 10700 * mib, Workers: []uint64{40 * mib, 40 * mib}}, 2, true},
		{"quiet machine, light statements, a fourth", pgMemoryNow{Available: 10700 * mib, Workers: []uint64{40 * mib, 40 * mib, 40 * mib}}, 3, true},
		{"two heavy ones under writes, a third", pgMemoryNow{Available: 6530 * mib, Workers: []uint64{2016 * mib, 2016 * mib}}, 2, true},
		{"three heavy ones and 3 GiB left: no fourth", pgMemoryNow{Available: 3100 * mib, Workers: []uint64{2016 * mib, 2016 * mib, 2016 * mib}}, 3, false},
		{"two just started, not grown yet: their room is theirs", pgMemoryNow{Available: 7000 * mib, Workers: []uint64{40 * mib, 40 * mib}}, 2, false},
		// 3 x 2,304 + 1,024 = 7,936, to the byte.
		{"exactly the room", pgMemoryNow{Available: 7936 * mib}, 2, true},
		{"one byte less", pgMemoryNow{Available: 7936*mib - 1}, 2, false},
		{"nothing left", pgMemoryNow{}, 2, false},
	} {
		for _, memory := range []string{"2048MiB", ""} {
			fits := routerExtraFits(memory, func() (pgMemoryNow, error) { return tc.now, nil })
			if got, err := fits(tc.running); got != tc.want || err != nil {
				t.Errorf("%s (memory %q): %v, %v, want %v", tc.name, memory, got, err, tc.want)
			}
		}
	}
	if d := sqlsandbox.DefaultLimits().MemoryLimit; d != "2048MiB" {
		t.Errorf("the default memory is %s: the numbers above are for 2048MiB", d)
	}
	for _, bad := range []string{"lots", "0", "-1GB"} {
		if routerExtraFits(bad, routerReadMemory) != nil {
			t.Errorf("memory %q: extra statements with no size to count them at", bad)
		}
	}
}

// A memory that cannot be read lets no more in, and is said once.
func TestRouterExtraFits_unreadable_3717(t *testing.T) {
	buf := captureSlogFor(t)
	fits := routerExtraFits("2048MiB", func() (pgMemoryNow, error) { return pgMemoryNow{}, errors.New("no meminfo here") })
	for range 3 {
		if ok, err := fits(0); ok || err == nil {
			t.Fatalf("a memory nobody read: %v, %v", ok, err)
		}
	}
	if n := strings.Count(buf.String(), "no meminfo here"); n != 1 {
		t.Errorf("said %d times, want once:\n%s", n, buf.String())
	}
}

func TestRouterExtraLine_3717(t *testing.T) {
	if got := routerExtraLine(console.SQLPool{Workers: 2}, nil); got != "" {
		t.Errorf("no extra statements: %q", got)
	}
	want := "Router: up to 2 more at once while this machine has the memory for them (each counted at its full memory, and 1.0 GiB left over); without it they wait their turn. With them running, each that starts gets fewer threads. --concurrency sets one fixed number instead.\n"
	if got := routerStartupLines(routerStartup{Listen: "127.0.0.1:3309", Pool: console.SQLPool{Workers: 2, Threads: 4, Extra: 2, Why: "w"}, MemoryLimit: "2048MiB"}); !strings.Contains(got, want) {
		t.Errorf("startup lines:\n%s\nwant the line\n%s", got, want)
	}
}

// The router the command builds has them, with the memory left unset as most
// installs do, and its status says so.
func TestNewRouterConsole_extraSlots_3717(t *testing.T) {
	for _, memory := range []string{"", "1GB"} {
		st := newRouterFiles(t).settings("")
		st.SQLMemory = memory
		_, runner, err := newRouterConsole(st, console.SQLPool{Workers: 2, Threads: 2, Extra: 2})
		if err != nil {
			t.Fatal(err)
		}
		most, _ := runner.ExtraState()
		if most != 2 || runner.MaxInFlight() != 2 {
			t.Errorf("memory %q: %d extra and %d at once, want 2 and 2", memory, most, runner.MaxInFlight())
		}
		runner.Close()
	}
}

// A memory that cannot be read at startup is said at startup, in place of
// the promise.
func TestRouterExtraLine_unreadable_3717(t *testing.T) {
	got := routerExtraLine(console.SQLPool{Workers: 2, Extra: 2}, func() (pgMemoryNow, error) { return pgMemoryNow{}, errors.New("no meminfo here") })
	want := "Router: WARNING: this machine's available memory cannot be read (no meminfo here), so the up to 2 more statements that start while it has memory free do not, until it can.\n"
	if got != want {
		t.Errorf("%q\nwant %q", got, want)
	}
	if got := routerExtraLine(console.SQLPool{Workers: 2, Extra: 2}, func() (pgMemoryNow, error) { return pgMemoryNow{}, nil }); !strings.Contains(got, "up to 2 more at once") {
		t.Errorf("readable: %q", got)
	}
}

// The extra ones stay at most the fresh count, in both modes; a fresh plan
// from the start keeps its own, and a number set has none.
func TestRouterPoolFrom_extraCapped_3717(t *testing.T) {
	plan := func(fast, fresh console.SQLPool) func(bool) console.SQLPool {
		return func(withTails bool) console.SQLPool {
			if withTails {
				return fresh
			}
			return fast
		}
	}
	got := routerPoolFrom(false, plan(console.SQLPool{Workers: 2, Extra: 2}, console.SQLPool{Workers: 1, Extra: 1}))
	if got.Workers != 2 || got.FreshWorkers != 1 || got.Extra != 1 {
		t.Errorf("fast first: %+v, want 2 workers, 1 fresh and 1 extra", got)
	}
	got = routerPoolFrom(true, plan(console.SQLPool{Workers: 2, Extra: 2}, console.SQLPool{Workers: 1, Extra: 1}))
	if got.Workers != 1 || got.Extra != 1 || got.FreshWorkers != 0 {
		t.Errorf("tails on: %+v, want the fresh plan as it is", got)
	}
	got = routerPoolFrom(false, plan(console.SQLPool{Workers: 4}, console.SQLPool{Workers: 4}))
	if got.Extra != 0 {
		t.Errorf("a number set: %+v, want no extra ones", got)
	}
}
