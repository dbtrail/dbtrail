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
	if got := routerExtraLine(console.SQLPool{Workers: 2}); got != "" {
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
		if most != 2 || runner.MaxInFlight() != 4 {
			t.Errorf("memory %q: %d extra of %d at once, want 2 of 4", memory, most, runner.MaxInFlight())
		}
		runner.Close()
	}
}
