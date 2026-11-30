package consoleapp

import (
	"runtime"
	"strings"
	"testing"
)

// #3321: with --threads auto, the vCPUs shared among the --workers, rounded
// up. The worker kept for short statements is not counted: it gets as many
// threads as the others.
func TestPGAutoThreads(t *testing.T) {
	for _, c := range []struct{ vcpus, workers, want int }{
		{8, 4, 2},   // the defaults on the recommended machine: 2, as before
		{8, 2, 4},   // --workers 2 on 8 vCPUs, the boards' shape: 4, not 3
		{16, 4, 4},  // 16 vCPUs, default workers
		{16, 2, 8},  // 16 vCPUs, --workers 2
		{5, 4, 2},   // a division that is not even rounds up
		{4, 4, 1},   // as many workers as vCPUs: one thread each
		{8, 1, 8},   // one worker gets every vCPU
		{4, 1, 4},   // one worker on 4 vCPUs
		{1, 1, 1},   // one vCPU, one worker
		{1, 4, 1},   // one vCPU
		{2, 4, 1},   // a CPU limit of 1.5, which GOMAXPROCS rounds up to 2
		{2, 16, 1},  // more workers than vCPUs: one thread each
		{3, 16, 1},  // more workers than vCPUs, an odd count
		{32, 2, 16}, // exactly the ceiling
		{64, 1, 16}, // never past --threads' own ceiling
		{64, 4, 16}, // 64 vCPUs, default workers
		{0, 0, 1},   // nothing known: one thread, never zero
	} {
		got := pgAutoThreads(c.vcpus, c.workers)
		if got != c.want {
			t.Errorf("pgAutoThreads(%d vCPUs, %d workers) = %d, want %d", c.vcpus, c.workers, got, c.want)
		}
		// The rule itself: below the ceiling, the workers' threads cover
		// every vCPU, and they never pass the vCPUs by a whole worker's worth.
		if c.vcpus > 0 && c.workers > 0 && got < maxPGRouterThreads && got*c.workers < c.vcpus {
			t.Errorf("%d vCPUs, %d workers: %d threads each leave vCPUs idle", c.vcpus, c.workers, got)
		}
		if c.vcpus > 0 && c.workers > 0 && got > 1 && (got-1)*c.workers >= c.vcpus {
			t.Errorf("%d vCPUs, %d workers: %d threads each, one fewer would still fill them", c.vcpus, c.workers, got)
		}
	}
}

func setVCPUs(t *testing.T, n int) {
	orig := pgRouterVCPUs
	t.Cleanup(func() { pgRouterVCPUs = orig })
	pgRouterVCPUs = func() int { return n }
}

// A number the operator set means exactly what it meant before: only unset,
// empty or auto is worked out.
func TestPGRouterThreadsFrom(t *testing.T) {
	setVCPUs(t, 8)
	for _, c := range []struct {
		flag    string
		changed bool
		env     string
		workers int
		want    int
		auto    bool
		err     string
	}{
		{"auto", false, "", 4, 2, true, ""},
		{"auto", false, "   ", 4, 2, true, ""},
		{"auto", false, "auto", 2, 4, true, ""},
		{"auto", false, " AUTO ", 2, 4, true, ""},
		{"auto", false, "auto", 1, 8, true, ""},  // one worker takes every vCPU
		{"auto", false, "auto", 16, 1, true, ""}, // more workers than vCPUs
		{"auto", false, "4", 1, 4, false, ""},
		{"auto", false, " 4 ", 2, 4, false, ""},
		{"auto", false, "1", 16, 1, false, ""},
		{"3", true, "5", 2, 3, false, ""},
		{"auto", true, "5", 2, 4, true, ""},
		{"16", true, "", 4, 16, false, ""},
		{"16", true, "", 1, 16, false, ""}, // a set number is not cut to the vCPUs
		{"auto", false, "12", 2, 12, false, ""}, // nor raised or lowered from what auto would give
		{"010", true, "", 4, 8, false, ""}, // the flag reads as Go's integer flags always did
		{"0x4", true, "", 4, 4, false, ""},
		{"auto", false, "010", 4, 10, false, ""}, // the variable, in base 10 as before
		{"", true, "", 4, 2, true, ""},
		{" ", true, "", 2, 4, true, ""},
		{"auto", false, "0", 4, 0, false, "BINTRAIL_PG_ROUTER_THREADS must be between 1 and 16, or auto"},
		{"auto", false, "17", 4, 0, false, "BINTRAIL_PG_ROUTER_THREADS must be between 1 and 16, or auto"},
		{"auto", false, "many", 4, 0, false, `BINTRAIL_PG_ROUTER_THREADS="many" is not a whole number or auto`},
		{"auto", false, "2.5", 4, 0, false, "is not a whole number or auto"},
		{"-1", true, "", 4, 0, false, "--threads must be between 1 and 16"},
		{"lots", true, "", 4, 0, false, `--threads "lots" is not a whole number or auto`},
	} {
		t.Setenv("BINTRAIL_PG_ROUTER_THREADS", c.env)
		got, vcpus, auto, err := pgRouterThreadsFrom(c.flag, c.changed, "BINTRAIL_PG_ROUTER_THREADS", c.workers)
		if auto != (vcpus > 0) {
			t.Errorf("%+v: auto %v with %d vCPUs counted", c, auto, vcpus)
		}
		if auto && vcpus != 8 {
			t.Errorf("%+v: auto from %d vCPUs, want the 8 counted", c, vcpus)
		}
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("%+v: err %v, want %q", c, err, c.err)
			}
			continue
		}
		if err != nil || got != c.want || auto != c.auto {
			t.Errorf("%+v: got %d auto %v err %v", c, got, auto, err)
		}
	}
}

// Through the real flags: the default is auto, from the process's own vCPUs.
func TestPGRouterSettings_threadsAutoByDefault(t *testing.T) {
	clearPGRouterEnv(t)
	st, err := pgRouterSettingsFrom(pgRouterTestCmd(t))
	if err != nil {
		t.Fatal(err)
	}
	// Only the wiring: the process's own GOMAXPROCS reaches the rule, which
	// the tests above pin with numbers written out.
	want := pgAutoThreads(runtime.GOMAXPROCS(0), st.Workers)
	if !st.ThreadsAuto || st.Threads != want || st.ThreadsVCPUs != runtime.GOMAXPROCS(0) {
		t.Fatalf("default threads: %+v, want auto %d", st, want)
	}
	t.Logf("GOMAXPROCS %d, %d workers: %s", runtime.GOMAXPROCS(0), st.Workers, pgRouterThreadsWords(st))
	// The divisor is --workers, not --workers + 1: on 8 vCPUs with 2 workers
	// the two give 4 and 3.
	setVCPUs(t, 8)
	st, err = pgRouterSettingsFrom(pgRouterTestCmd(t, "--workers", "2"))
	if err != nil || !st.ThreadsAuto || st.Threads != 4 {
		t.Fatalf("8 vCPUs, --workers 2: %+v, %v, want 4 threads", st, err)
	}
	st, err = pgRouterSettingsFrom(pgRouterTestCmd(t, "--threads", "4", "--workers", "1"))
	if err != nil || st.ThreadsAuto || st.Threads != 4 || st.Workers != 1 {
		t.Fatalf("--threads 4 --workers 1: %+v, %v", st, err)
	}
}

// A GOMAXPROCS the operator gave the process is the vCPU count auto divides,
// read through the runtime as in production (not the test's stub), and the
// start-up words name it.
func TestPGRouterSettings_threadsFromOperatorGOMAXPROCS(t *testing.T) {
	clearPGRouterEnv(t)
	prev := runtime.GOMAXPROCS(6)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	t.Setenv("GOMAXPROCS", "6")
	st, err := pgRouterSettingsFrom(pgRouterTestCmd(t, "--workers", "2"))
	if err != nil {
		t.Fatal(err)
	}
	if !st.ThreadsAuto || st.ThreadsVCPUs != 6 || st.Threads != 3 {
		t.Fatalf("GOMAXPROCS=6, --workers 2: %+v, want 3 threads from 6", st)
	}
	if w := pgRouterThreadsWords(st); w != "3 threads (auto at start: GOMAXPROCS=6 over 2 workers; the one kept for short statements uses as many)" {
		t.Errorf("words: %q", w)
	}
	// A number set beside it is still used as it is.
	st, err = pgRouterSettingsFrom(pgRouterTestCmd(t, "--workers", "2", "--threads", "5"))
	if err != nil || st.ThreadsAuto || st.Threads != 5 {
		t.Fatalf("GOMAXPROCS=6, --threads 5: %+v, %v", st, err)
	}
}

// The start-up lines say whether the threads were worked out and from what.
func TestPGRouterThreadsWords(t *testing.T) {
	t.Setenv("GOMAXPROCS", "")
	auto := pgRouterThreadsWords(pgRouterSettings{Workers: 2, Threads: 4, ThreadsAuto: true, ThreadsVCPUs: 8})
	if auto != "4 threads (auto at start: 8 vCPUs over 2 workers; the one kept for short statements uses as many)" {
		t.Errorf("auto: %q", auto)
	}
	if capped := pgRouterThreadsWords(pgRouterSettings{Workers: 1, Threads: 16, ThreadsAuto: true, ThreadsVCPUs: 64}); capped != "16 threads (auto at start: 64 vCPUs over 1 worker, at most 16; the one kept for short statements uses as many)" {
		t.Errorf("capped: %q", capped)
	}
	if exact := pgRouterThreadsWords(pgRouterSettings{Workers: 2, Threads: 16, ThreadsAuto: true, ThreadsVCPUs: 32}); strings.Contains(exact, "at most") {
		t.Errorf("32 vCPUs over 2 is 16 exactly, not cut: %q", exact)
	}
	if over := pgRouterThreadsWords(pgRouterSettings{Workers: 2, Threads: 16, ThreadsAuto: true, ThreadsVCPUs: 33}); !strings.Contains(over, "at most 16") {
		t.Errorf("33 vCPUs over 2 is 17, cut: %q", over)
	}
	t.Setenv("GOMAXPROCS", "6")
	if g := pgRouterThreadsWords(pgRouterSettings{Workers: 2, Threads: 3, ThreadsAuto: true, ThreadsVCPUs: 6}); !strings.Contains(g, "GOMAXPROCS=6 over 2 workers") {
		t.Errorf("GOMAXPROCS from the environment: %q", g)
	}
	t.Setenv("GOMAXPROCS", "abc")
	if g := pgRouterThreadsWords(pgRouterSettings{Workers: 2, Threads: 4, ThreadsAuto: true, ThreadsVCPUs: 8}); strings.Contains(g, "GOMAXPROCS") {
		t.Errorf("a GOMAXPROCS Go ignored is named: %q", g)
	}
	t.Setenv("GOMAXPROCS", "")
	if one := pgRouterThreadsWords(pgRouterSettings{Workers: 4, Threads: 1, ThreadsAuto: true, ThreadsVCPUs: 1}); one != "1 thread (auto at start: 1 vCPU over 4 workers; the one kept for short statements uses as many)" {
		t.Errorf("one vCPU: %q", one)
	}
	if set := pgRouterThreadsWords(pgRouterSettings{Workers: 2, Threads: 4}); set != "4 threads" {
		t.Errorf("set: %q", set)
	}
	out := pgRouterStartupLines(pgRouterSettings{Listen: "127.0.0.1:5433", Workers: 2, Threads: 4, ThreadsAuto: true, ThreadsVCPUs: 8, MaxConns: 16}, "2GB", "the default", nil, 1, true)
	if !strings.Contains(out, "4 threads (auto at start: 8 vCPUs over 2 workers;") || !strings.Contains(out, "while --threads is auto") {
		t.Errorf("the start-up lines do not say how the threads were set:\n%s", out)
	}
}
