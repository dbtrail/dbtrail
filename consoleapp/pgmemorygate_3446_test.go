package consoleapp

import (
	"context"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgshim"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

const testMiB = uint64(1) << 20

func TestPGMemoryWaitFrom_3446(t *testing.T) {
	for raw, want := range map[string]time.Duration{
		"": 5 * time.Second, "  ": 5 * time.Second, "off": 0, "OFF": 0, " Off ": 0, "no": 0, "false": 0, "0": 0, "0s": 0,
		"5s": 5 * time.Second, "250ms": 250 * time.Millisecond, "1m": time.Minute, " 2S ": 2 * time.Second,
	} {
		if got, err := pgMemoryWaitFrom(raw); err != nil || got != want {
			t.Errorf("%q: %v, %v; want %v", raw, got, err, want)
		}
	}
	for _, raw := range []string{"5", "-1s", "61s", "soon", "5 s", "5s\n6s", "NaN", "1e9s"} {
		if got, err := pgMemoryWaitFrom(raw); err == nil || !strings.Contains(err.Error(), pgMemoryWaitEnv) {
			t.Errorf("%q: %v, %v; want an error that names the setting", raw, got, err)
		}
	}
}

// The setting is the PostgreSQL router's alone: the MySQL router does not
// read it, and nothing of the gate is in a file of the MySQL router's or of
// the packages the two share. The one exception is how the memory is read
// (pgReadMemory), which the MySQL router's extra statements use too (#3717).
func TestPGMemoryGate_mysqlIsUntouched_3446(t *testing.T) {
	clearPGRouterEnv(t)
	t.Setenv(pgMemoryWaitEnv, "soon")
	if _, err := pgRouterSettingsFrom(pgRouterTestCmd(t)); err == nil {
		t.Error("the PostgreSQL router took a value it cannot read")
	}
	t.Setenv(pgMemoryWaitEnv, "")
	if st, err := pgRouterSettingsFrom(pgRouterTestCmd(t)); err != nil || st.MemoryWait != pgMemoryWaitDefault {
		t.Errorf("unset: %v, %v; want %v", st.MemoryWait, err, pgMemoryWaitDefault)
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"../internal/shim", "../internal/readrouter", "../internal/sqlsandbox", "../internal/console"} {
		more, err := filepath.Glob(dir + "/*.go")
		if err != nil || len(more) == 0 {
			t.Fatalf("%s: %d files, %v", dir, len(more), err)
		}
		files = append(files, more...)
	}
	uses := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		ast, err := parser.ParseFile(token.NewFileSet(), f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range ast.Unresolved {
			if id.Name != "pgMemoryGate" && id.Name != "newPGMemoryGate" && id.Name != "pgReadMemory" {
				continue
			}
			uses++
			if id.Name == "pgReadMemory" && filepath.Base(f) == "routerextraslots_3717.go" {
				continue
			}
			if base := filepath.Base(f); base != "pgmemorygate_3446.go" && !strings.HasPrefix(base, "pgrouter") {
				t.Errorf("%s uses %s", f, id.Name)
			}
		}
	}
	if uses == 0 {
		t.Error("no use was found at all: the check reads nothing")
	}
}

func TestPGMemoryFits_3446(t *testing.T) {
	const per, res = 2304 * testMiB, 512 * testMiB
	for _, tc := range []struct {
		name               string
		available, workers uint64
		running            int
		want               bool
	}{
		{"the tight moment measured, one running", 283 * testMiB, 3572 * testMiB, 1, false},
		{"the same with more available", 2900 * testMiB, 3572 * testMiB, 1, true},
		{"and not a third", 2900 * testMiB, 3572 * testMiB, 2, false},
		{"exactly room for two", 5120 * testMiB, 0, 1, true},
		{"a byte short of two", 5120*testMiB - 1, 0, 1, false},
		{"a running one that holds nothing yet keeps its room", 3000 * testMiB, 0, 1, false},
		{"a running one that holds all of it", 2816 * testMiB, 2304 * testMiB, 1, true},
		{"nothing available", 0, 0, 1, false},
		{"less than the reserve", 100 * testMiB, 0, 0, false},
		{"plenty", 1 << 40, 0, 15, true},
		{"numbers that wrap", ^uint64(0), 1, 3, true},
	} {
		if got := pgMemoryFits(pgMemoryNow{tc.available, []uint64{tc.workers}}, tc.running, per, res); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
	// Past its charge, what a worker holds is nobody else's room.
	if pgMemoryFits(pgMemoryNow{2716 * testMiB, []uint64{4000 * testMiB}}, 1, per, res) {
		t.Error("a worker over its charge gave another report room")
	}
	// A worker kept warm, with no statement, gives nothing back.
	if pgMemoryFits(pgMemoryNow{2716 * testMiB, []uint64{2304 * testMiB, 200 * testMiB}}, 1, per, res) {
		t.Error("a warm worker's memory was counted as a running statement's")
	}
	if pgMemoryFits(pgMemoryNow{Available: 1 << 40}, -1, per, res) {
		t.Error("a negative count fits")
	}
}

// layOut writes files under a directory and returns it.
func layOut(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, body := range files {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestPGReadMemory_3446(t *testing.T) {
	const meminfo = "MemTotal:       16000000 kB\nMemFree:          100 kB\nMemAvailable:    8388608 kB\n"
	cg := func(more map[string]string) map[string]string {
		m := map[string]string{"proc/meminfo": meminfo}
		for k, v := range more {
			m[k] = v
		}
		return m
	}
	for _, tc := range []struct {
		name  string
		files map[string]string
		want  pgMemoryNow
		bad   bool
	}{
		{"no cgroup", cg(nil), pgMemoryNow{Available: 8 << 30}, false},
		{"no /proc", nil, pgMemoryNow{}, true},
		{"nothing available", map[string]string{"proc/meminfo": "MemAvailable: 0 kB\n"}, pgMemoryNow{}, false},
		{"an empty meminfo", map[string]string{"proc/meminfo": ""}, pgMemoryNow{}, true},
		{"no MemAvailable (an old kernel)", map[string]string{"proc/meminfo": "MemTotal: 5 kB\nMemFree: 5 kB\n"}, pgMemoryNow{}, true},
		{"garbage", map[string]string{"proc/meminfo": "MemAvailable: lots kB\n"}, pgMemoryNow{}, true},
		{"no value", map[string]string{"proc/meminfo": "MemAvailable:\n"}, pgMemoryNow{}, true},
		{"negative", map[string]string{"proc/meminfo": "MemAvailable: -5 kB\n"}, pgMemoryNow{}, true},
		{"a name that starts the same", map[string]string{"proc/meminfo": "MemAvailableX: 9 kB\nMemAvailable: 1 kB\n"}, pgMemoryNow{Available: 1024}, false},
		{"children: two workers, one gone, one a zombie, others' processes", cg(map[string]string{
			"proc/10/status": "Name:\texe\nPPid:\t42\nRssAnon:\t  1000 kB\nRssFile:\t 5 kB\n",
			"proc/11/status": "Name:\texe\nPPid:\t42\nRssAnon:\t  24 kB\n",
			"proc/12/status": "Name:\texe\nState:\tZ (zombie)\nPPid:\t42\n",
			"proc/13/status": "Name:\tmysqld\nPPid:\t1\nRssAnon:\t 900000 kB\n",
			"proc/14/status": "Name:\tgrandchild\nPPid:\t422\nRssAnon:\t 900000 kB\n",
			"proc/15/cwd":    "gone",
			"proc/self/x":    "",
		}), pgMemoryNow{Available: 8 << 30, Workers: []uint64{1000 << 10, 24 << 10, 0}}, false},
		{"cgroup v2 without a ceiling", cg(map[string]string{"proc/self/cgroup": "0::/a.service/daemon\n", "sys/fs/cgroup/a.service/memory.max": "max\n"}), pgMemoryNow{Available: 8 << 30}, false},
		{"a ceiling on a parent, its page cache not counted as use", cg(map[string]string{"proc/self/cgroup": "0::/a.service/daemon\n",
			"sys/fs/cgroup/a.service/memory.max": "4294967296\n", "sys/fs/cgroup/a.service/memory.current": "3221225472\n",
			"sys/fs/cgroup/a.service/memory.stat": "anon 5\ninactive_file 1073741824\nactive_file 0\n"}), pgMemoryNow{Available: 2 << 30}, false},
		{"a container's, at its root", cg(map[string]string{"proc/self/cgroup": "0::/\n",
			"sys/fs/cgroup/memory.max": "1073741824\n", "sys/fs/cgroup/memory.current": "2147483648\n", "sys/fs/cgroup/memory.stat": "anon 1\n"}), pgMemoryNow{Available: 0}, false},
		{"a ceiling larger than what the machine has", cg(map[string]string{"proc/self/cgroup": "0::/\n",
			"sys/fs/cgroup/memory.max": "64424509440\n", "sys/fs/cgroup/memory.current": "0\n", "sys/fs/cgroup/memory.stat": "anon 1\n"}), pgMemoryNow{Available: 8 << 30}, false},
		{"a ceiling whose use cannot be read", cg(map[string]string{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "1073741824\n"}), pgMemoryNow{}, true},
		{"a ceiling without its stat", cg(map[string]string{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "1073741824\n", "sys/fs/cgroup/memory.current": "1\n"}), pgMemoryNow{}, true},
		{"cgroup v1", cg(map[string]string{"proc/self/cgroup": "5:cpu,memory:/x\n4:pids:/x\n",
			"sys/fs/cgroup/memory/x/memory.limit_in_bytes": "2147483648\n", "sys/fs/cgroup/memory/x/memory.usage_in_bytes": "1073741824\n",
			"sys/fs/cgroup/memory/x/memory.stat": "inactive_file 7\ntotal_inactive_file 536870912\n"}), pgMemoryNow{Available: 1536 << 20}, false},
		{"active page cache is not use either", cg(map[string]string{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "4294967296\n",
			"sys/fs/cgroup/memory.current": "3221225472\n", "sys/fs/cgroup/memory.stat": "active_file 1073741824\n"}), pgMemoryNow{Available: 2 << 30}, false},
		{"cgroup v1 without a limit", cg(map[string]string{"proc/self/cgroup": "5:memory:/x\n",
			"sys/fs/cgroup/memory/x/memory.limit_in_bytes": "9223372036854771712\n"}), pgMemoryNow{Available: 8 << 30}, false},
		{"a ceiling that is not a number", cg(map[string]string{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "lots\n"}), pgMemoryNow{}, true},
		{"an empty ceiling", cg(map[string]string{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": ""}), pgMemoryNow{}, true},
		{"a ceiling that cannot be read", cg(map[string]string{"proc/self/cgroup": "0::/a\n", "sys/fs/cgroup/a/memory.max/x": ""}), pgMemoryNow{}, true},
		{"page cache not written yet is use", cg(map[string]string{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "4294967296\n",
			"sys/fs/cgroup/memory.current": "3221225472\n", "sys/fs/cgroup/memory.stat": "inactive_file 2147483648\nfile_dirty 536870912\nfile_writeback 536870912\n"}), pgMemoryNow{Available: 2 << 30}, false},
		{"all of it not written", cg(map[string]string{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "4294967296\n",
			"sys/fs/cgroup/memory.current": "3221225472\n", "sys/fs/cgroup/memory.stat": "inactive_file 5\nfile_dirty 536870912\n"}), pgMemoryNow{Available: 1 << 30}, false},
		{"not written yet, cgroup v1", cg(map[string]string{"proc/self/cgroup": "5:memory:/x\n", "sys/fs/cgroup/memory/x/memory.limit_in_bytes": "4294967296\n",
			"sys/fs/cgroup/memory/x/memory.usage_in_bytes": "3221225472\n", "sys/fs/cgroup/memory/x/memory.stat": "total_active_file 2147483648\ntotal_dirty 536870912\ntotal_writeback 536870912\n"}), pgMemoryNow{Available: 2 << 30}, false},
		{"an unreadable cgroup line", cg(map[string]string{"proc/self/cgroup": "what\n\n"}), pgMemoryNow{Available: 8 << 30}, false},
	} {
		got, err := pgReadMemory(layOut(t, tc.files), 42)
		if (err != nil) != tc.bad || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: %+v, %v; want %+v, an error %v", tc.name, got, err, tc.want, tc.bad)
		}
	}
}

// testGate is a gate over a machine the test sets.
type testGate struct {
	*pgMemoryGate
	mem     atomic.Pointer[pgMemoryNow]
	bad     atomic.Bool
	reads   atomic.Int32
	running atomic.Int32
}

func newTestGate(wait time.Duration, available uint64) *testGate {
	g := &testGate{}
	g.mem.Store(&pgMemoryNow{Available: available})
	g.pgMemoryGate = newPGMemoryGate(wait, "2048MiB", func() int { return int(g.running.Load()) }, func() int { return 9 })
	g.recheck = 5 * time.Millisecond
	g.read = func() (pgMemoryNow, error) {
		g.reads.Add(1)
		if g.bad.Load() {
			return pgMemoryNow{}, errors.New("no /proc here")
		}
		return *g.mem.Load(), nil
	}
	return g
}

// enter is what pgCopyLanes.place does with a gate.
func (g *testGate) enter(ctx context.Context, opts pgshim.RunOptions) (func(), error) {
	r, w := g.pgMemoryGate.enter(opts)
	if w == nil {
		return r, nil
	}
	return g.await(ctx, opts, w)
}

// lined puts one in line, as enter does.
func (g *testGate) lined() *pgMemoryWaiter {
	w := &pgMemoryWaiter{}
	g.mu.Lock()
	g.line = append(g.line, w)
	g.mu.Unlock()
	return w
}

var reportRun = pgshim.RunOptions{MemoryWait: true, MemoryToSource: true}

func gateAsync(ctx context.Context, g *testGate, opts pgshim.RunOptions) chan laneEntered {
	ch := make(chan laneEntered, 1)
	go func() {
		r, err := g.enter(ctx, opts)
		ch <- laneEntered{r, err}
	}()
	return ch
}

func gateEnter(t *testing.T, g *testGate, opts pgshim.RunOptions) func() {
	t.Helper()
	return laneGotIn(t, "a report", gateAsync(context.Background(), g, opts))
}

func TestPGMemoryGate_numbersAndOff_3446(t *testing.T) {
	g := newPGMemoryGate(5*time.Second, "2048MiB", func() int { return 0 }, func() int { return 9 })
	if d := g.doc(); d.StatementBytes != 2304*testMiB || d.ReserveBytes != 512*testMiB || d.WaitMS != 5000 {
		t.Errorf("%+v", d)
	}
	for name, off := range map[string]*pgMemoryGate{"off": newPGMemoryGate(0, "2048MiB", nil, nil), "no memory": newPGMemoryGate(time.Second, "", nil, nil),
		"not a size": newPGMemoryGate(time.Second, "lots", nil, nil)} {
		if off != nil || off.doc() != nil {
			t.Errorf("%s: a gate", name)
		}
		r, w := off.enter(reportRun)
		if w != nil {
			t.Errorf("%s: held", name)
		}
		r()
	}
	for name, line := range map[string]string{"on": pgMemoryGateLine(g), "off": pgMemoryGateLine(nil)} {
		t.Logf("%s: %s", name, line)
		if !strings.HasSuffix(line, ".\n") || !strings.Contains(line, pgMemoryWaitEnv) {
			t.Errorf("%s: %q", name, line)
		}
	}
	if line := pgMemoryGateLine(g); !strings.Contains(line, "2.2 GiB each, and 512 MiB left over") || !strings.Contains(line, "up to 5s") {
		t.Errorf("%q", line)
	}
}

// The first report gets in whatever the machine has, its memory not even
// read; the second waits its time and goes to its source.
func TestPGMemoryGate_firstAlwaysSecondToSource_3446(t *testing.T) {
	g := newTestGate(60*time.Millisecond, 0)
	first := gateEnter(t, g, reportRun)
	if g.reads.Load() != 0 {
		t.Error("the first report read the machine's memory")
	}
	start := time.Now()
	_, err := g.enter(context.Background(), reportRun)
	var none *pgshim.NoMemoryError
	if !errors.As(err, &none) || errors.Is(err, sqlsandbox.ErrBusy) {
		t.Fatalf("the second: %v, want NoMemoryError and not a busy copy", err)
	}
	if took := time.Since(start); took < g.wait {
		t.Errorf("sent to its source after %v, before its wait", took)
	}
	d := g.doc()
	if d.Admitted != 1 || d.Waited != 1 || d.NoMemory != 1 || d.RanWithoutSource != 0 || d.RunningNow != 1 || d.WaitingNow != 0 {
		t.Errorf("%+v", d)
	}
	first()
	first()
	gateEnter(t, g, reportRun)()
	if d := g.doc(); d.Admitted != 2 || d.RunningNow != 0 {
		t.Errorf("once the first ended: %+v", d)
	}
}

func TestPGMemoryGate_admittedWhileThereIsRoom_3446(t *testing.T) {
	g := newTestGate(time.Minute, 5120*testMiB)
	a, b := gateEnter(t, g, reportRun), gateEnter(t, g, reportRun)
	if d := g.doc(); d.Admitted != 2 || d.Waited != 0 || d.RunningNow != 2 {
		t.Errorf("room for two: %+v", d)
	}
	third := gateAsync(context.Background(), g, reportRun)
	laneNotYet(t, "a third", third)
	// What it had room for with memory given back by someone else.
	g.mem.Store(&pgMemoryNow{Available: 7424 * testMiB})
	laneGotIn(t, "the third, memory come free", third)()
	a()
	b()
	if d := g.doc(); d.Waited != 1 || d.RunningNow != 0 || d.NoMemory != 0 {
		t.Errorf("%+v", d)
	}
}

// One let in keeps the room it may still take: two that arrive together at
// a machine with room for two get one place more, never both on top of one.
func TestPGMemoryGate_arrivingTogether_3446(t *testing.T) {
	g := newTestGate(time.Minute, 5120*testMiB)
	first := gateEnter(t, g, reportRun)
	var chans []chan laneEntered
	for range 8 {
		chans = append(chans, gateAsync(context.Background(), g, reportRun))
	}
	laneWaitFor(t, "seven to be left waiting", func() bool { d := g.doc(); return d.RunningNow == 2 && d.WaitingNow == 7 })
	time.Sleep(30 * time.Millisecond)
	if d := g.doc(); d.RunningNow != 2 {
		t.Fatalf("%+v: more than fit", d)
	}
	first()
	var wg sync.WaitGroup
	for _, ch := range chans {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e := <-ch
			if e.err != nil {
				t.Error(e.err)
				return
			}
			if d := g.doc(); d.RunningNow > 2 {
				t.Errorf("%d at once, room for 2", d.RunningNow)
			}
			e.release()
		}()
	}
	wg.Wait()
	if d := g.doc(); d.RunningNow != 0 || d.WaitingNow != 0 || d.Admitted != 9 {
		t.Errorf("%+v", d)
	}
}

// A short statement running takes memory too, and is counted.
func TestPGMemoryGate_shortStatementsCount_3446(t *testing.T) {
	g := newTestGate(30*time.Millisecond, 5120*testMiB)
	defer gateEnter(t, g, reportRun)()
	g.running.Store(2)
	if _, err := g.enter(context.Background(), reportRun); err == nil {
		t.Error("a report got in beside two statements, with room for two")
	}
	g.running.Store(1)
	gateEnter(t, g, reportRun)()
	// One that passed here and has no worker of the runner yet.
	short := gateEnter(t, g, pgshim.RunOptions{FastLane: true})
	if _, err := g.enter(context.Background(), reportRun); err == nil {
		t.Error("a report got in beside a report and a short statement, with room for two")
	}
	// Never more than the copy runs at once, however many short ones queue.
	g.most = func() int { return 2 }
	gateEnter(t, g, reportRun)()
	short()
}

func TestPGMemoryGate_notHeld_3446(t *testing.T) {
	g := newTestGate(time.Minute, 0)
	defer gateEnter(t, g, reportRun)()
	for name, opts := range map[string]pgshim.RunOptions{
		"not a report": {}, "a probe": {Probe: true, MemoryWait: true, MemoryToSource: true}, "a short one": {FastLane: true, MemoryWait: true, MemoryToSource: true},
	} {
		laneGotIn(t, name, gateAsync(context.Background(), g, opts))()
	}
	if d := g.doc(); d.Admitted != 1 {
		t.Errorf("counted as reports: %+v", d)
	}
}

// With no source to go to it runs once its wait is over.
func TestPGMemoryGate_noSourceRuns_3446(t *testing.T) {
	g := newTestGate(50*time.Millisecond, 0)
	defer gateEnter(t, g, reportRun)()
	start := time.Now()
	r := gateEnter(t, g, pgshim.RunOptions{MemoryWait: true})
	if time.Since(start) < g.wait {
		t.Error("it did not wait")
	}
	if d := g.doc(); d.RanWithoutSource != 1 || d.Admitted != 2 || d.NoMemory != 0 || d.RunningNow != 2 {
		t.Errorf("%+v", d)
	}
	r()
	if d := g.doc(); d.RunningNow != 1 {
		t.Errorf("%+v", d)
	}
}

func TestPGMemoryGate_unreadableAdmits_3446(t *testing.T) {
	g := newTestGate(time.Minute, 0)
	g.bad.Store(true)
	a, b, c := gateEnter(t, g, reportRun), gateEnter(t, g, reportRun), gateEnter(t, g, reportRun)
	if d := g.doc(); d.MemoryUnreadable != 2 || d.Admitted != 3 || d.Waited != 0 {
		t.Errorf("%+v", d)
	}
	a()
	b()
	c()
}

// A client that leaves takes nothing with it: not a place, not its turn in
// line, not a lock, and the one behind it gets in.
func TestPGMemoryGate_cancelled_3446(t *testing.T) {
	g := newTestGate(time.Minute, 0)
	first := gateEnter(t, g, reportRun)
	ctx, cancel := context.WithCancel(context.Background())
	leaves := gateAsync(ctx, g, reportRun)
	laneWaitFor(t, "it to wait", func() bool { return g.doc().WaitingNow == 1 })
	behind := gateAsync(context.Background(), g, reportRun)
	laneWaitFor(t, "the one behind", func() bool { return g.doc().WaitingNow == 2 })
	cancel()
	if e := <-leaves; !errors.Is(e.err, context.Canceled) || e.release != nil {
		t.Errorf("%+v", e)
	}
	if d := g.doc(); d.WaitingNow != 1 || d.RunningNow != 1 || d.NoMemory != 0 || d.Waited != 2 {
		t.Errorf("%+v", d)
	}
	first()
	laneGotIn(t, "the one behind", behind)()
	done, end := context.WithCancel(context.Background())
	end()
	if _, err := g.await(done, reportRun, g.lined()); !errors.Is(err, context.Canceled) {
		t.Errorf("a client already gone: %v", err)
	}
	if d := g.doc(); d.RunningNow != 0 || d.WaitingNow != 0 {
		t.Errorf("%+v", d)
	}
}

// Cancels, ends and arrivals crossing: nothing is left held.
func TestPGMemoryGate_crossing_3446(t *testing.T) {
	g := newTestGate(20*time.Millisecond, 5120*testMiB)
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(i%7+1)*3*time.Millisecond)
			defer cancel()
			r, err := g.enter(ctx, pgshim.RunOptions{MemoryWait: true, MemoryToSource: i%2 == 0})
			if err != nil {
				return
			}
			time.Sleep(time.Duration(i%3) * time.Millisecond)
			r()
		}()
	}
	wg.Wait()
	if d := g.doc(); d.RunningNow != 0 || d.WaitingNow != 0 {
		t.Errorf("%+v", d)
	}
}

// The wait is the client's time: one that can go to its source leaves it half,
// one that cannot waits until its time is over.
func TestPGMemoryGate_clientsTime_3446(t *testing.T) {
	g := newTestGate(time.Minute, 0)
	defer gateEnter(t, g, reportRun)()
	ctx, stop := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer stop()
	at, _ := ctx.Deadline()
	client := sqlsandbox.WithClientDeadline(ctx, at)
	_, err := g.enter(client, reportRun)
	var none *pgshim.NoMemoryError
	if !errors.As(err, &none) || time.Until(at) < 150*time.Millisecond {
		t.Errorf("%v with %v left, want NoMemoryError with half of its time left", err, time.Until(at))
	}
	if _, err := g.enter(client, pgshim.RunOptions{MemoryWait: true}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("no source to keep time for: %v", err)
	}
	if _, err := g.enter(sqlsandbox.WithClientDeadline(context.Background(), time.Now().Add(-time.Second)), reportRun); !errors.As(err, &none) {
		t.Errorf("its time over: %v", err)
	}
	if d := g.doc(); d.Waited != 3 || d.NoMemory != 2 || d.RunningNow != 1 || d.WaitingNow != 0 {
		t.Errorf("%+v", d)
	}
}

// Through the lanes: the place is taken first and given back with a
// refusal, f is not run, and a report that waits holds no place of the
// short ones. The status document carries the numbers.
func TestPGCopyLanes_memory_3446(t *testing.T) {
	l := newTestLanes(4, sqlsandbox.NoMaxWait, 16)
	g := newTestGate(60*time.Millisecond, 0)
	l.memory = g.pgMemoryGate
	ran := func(context.Context) (sqlsandbox.Result, error) { return sqlsandbox.Result{}, nil }
	hold, held := make(chan struct{}), make(chan struct{})
	go l.run(context.Background(), reportRun, func(context.Context) (sqlsandbox.Result, error) {
		close(held)
		<-hold
		return sqlsandbox.Result{}, nil
	})
	<-held
	short := make(chan struct{})
	refused := make(chan error, 1)
	go func() {
		_, err := l.run(context.Background(), reportRun, func(context.Context) (sqlsandbox.Result, error) {
			t.Error("run with no memory")
			return sqlsandbox.Result{}, nil
		})
		refused <- err
	}()
	go func() {
		_, _ = l.run(context.Background(), pgshim.RunOptions{FastLane: true, MemoryWait: true}, ran)
		close(short)
	}()
	select {
	case <-short:
	case <-time.After(5 * time.Second):
		t.Fatal("a short statement waited behind a report's memory")
	}
	var none *pgshim.NoMemoryError
	if err := <-refused; !errors.As(err, &none) {
		t.Fatalf("%v", err)
	}
	if n := l.numbers(); n.LongAdmitted != 1 {
		t.Errorf("the refused report kept its place: %+v", n)
	}
	routes := newPGRouteStats(time.Now(), false)
	routes.lanes = l.pgCopyLanes
	rec := httptest.NewRecorder()
	pgRouterStatusHandler(routes, "x").ServeHTTP(rec, httptest.NewRequest("GET", routerStatusPath, nil))
	var doc struct {
		CopyMemory map[string]float64 `json:"copy_memory"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	for k, v := range map[string]float64{"admitted": 1, "waited": 1, "no_memory": 1, "ran_without_source": 0, "memory_unreadable": 0, "running_now": 1, "waiting_now": 0, "wait_ms": 60} {
		if got, ok := doc.CopyMemory[k]; !ok || got != v {
			t.Errorf("copy_memory.%s = %v (%v), want %v: %s", k, got, ok, v, rec.Body.String())
		}
	}
	close(hold)
	laneWaitFor(t, "the first to end", func() bool { return g.doc().RunningNow == 0 && l.numbers().LongAdmitted == 0 })
	l.memory = nil
	if d := routes.doc(""); d.CopyMemory != nil {
		t.Errorf("no gate: %+v", d.CopyMemory)
	}
}

// Room goes to the one that has waited longest, whoever looks first.
func TestPGMemoryGate_inOrder_3446(t *testing.T) {
	g := newTestGate(time.Minute, 0)
	defer gateEnter(t, g, reportRun)()
	first, second := &pgMemoryWaiter{}, &pgMemoryWaiter{}
	g.line = []*pgMemoryWaiter{first, second}
	g.mem.Store(&pgMemoryNow{Available: 5120 * testMiB})
	if g.try(second) {
		t.Error("the second in line got in ahead of the first")
	}
	if !g.try(first) {
		t.Error("the first in line did not get in, with room for it")
	}
	if g.try(second) {
		t.Error("the second got in with no room left")
	}
	g.leave(second)
	g.releaser(&g.held)()
}

// A connection whose copy was refused as unavailable does not wait for a
// turn; its report still waits for memory.
func TestPGConnLane_unavailableWaitsForMemory_3446(t *testing.T) {
	l := newTestLanes(2, sqlsandbox.NoMaxWait, 16)
	g := newTestGate(40*time.Millisecond, 0)
	l.memory = g.pgMemoryGate
	defer gateEnter(t, g, reportRun)()
	c := &pgConnLane{lanes: l.pgCopyLanes}
	c.unavailable.Store(true)
	var none *pgshim.NoMemoryError
	if _, err := c.run(context.Background(), reportRun, func(context.Context) (sqlsandbox.Result, error) {
		t.Error("run with no memory")
		return sqlsandbox.Result{}, nil
	}); !errors.As(err, &none) {
		t.Errorf("%v", err)
	}
	// One with its place takes no other.
	placed := reportRun
	placed.Placed = true
	ran := false
	if _, err := c.run(context.Background(), placed, func(context.Context) (sqlsandbox.Result, error) { ran = true; return sqlsandbox.Result{}, nil }); err != nil || !ran || g.doc().Admitted != 1 {
		t.Errorf("placed: ran %v, %v, %+v", ran, err, g.doc())
	}
	if c.unavailable.Load() {
		t.Error("an answer did not clear it")
	}
}

// Only a report's end, or a move of the line, wakes those that wait: the
// clock here never does.
func TestPGMemoryGate_woken_3446(t *testing.T) {
	g := newTestGate(time.Hour, 0)
	g.recheck = time.Hour
	first := gateEnter(t, g, reportRun)
	ctx, cancel := context.WithCancel(context.Background())
	a := gateAsync(ctx, g, reportRun)
	laneWaitFor(t, "a", func() bool { return g.doc().WaitingNow == 1 })
	b := gateAsync(context.Background(), g, reportRun)
	laneWaitFor(t, "b", func() bool { return g.doc().WaitingNow == 2 })
	time.Sleep(20 * time.Millisecond)
	// Room comes, and the head leaves: the next one looks because the line
	// moved, not because anything ended.
	g.mem.Store(&pgMemoryNow{Available: 1 << 40})
	cancel()
	if e := <-a; !errors.Is(e.err, context.Canceled) {
		t.Errorf("%v", e.err)
	}
	laneGotIn(t, "the next in line, the first one gone", b)()
	g.mem.Store(&pgMemoryNow{})
	c := gateAsync(context.Background(), g, reportRun)
	laneWaitFor(t, "c", func() bool { return g.doc().WaitingNow == 1 })
	time.Sleep(20 * time.Millisecond)
	first()
	laneGotIn(t, "the one that waited, the last report ended", c)()
}

// A newcomer does not pass those that wait, nor with no report in.
func TestPGMemoryGate_noOvertaking_3446(t *testing.T) {
	g := newTestGate(time.Hour, 1<<40)
	g.line = []*pgMemoryWaiter{{}}
	if _, w := g.pgMemoryGate.enter(reportRun); w == nil {
		t.Error("a newcomer got in ahead of one in line")
	}
	if d := g.doc(); d.WaitingNow != 2 || d.Admitted != 0 {
		t.Errorf("%+v", d)
	}
}

// goneCtx is a client that left, and whose end nothing announced yet.
type goneCtx struct {
	context.Context
	gone atomic.Bool
}

func (c *goneCtx) Err() error {
	if c.gone.Load() {
		return context.Canceled
	}
	return nil
}

func TestPGMemoryGate_leftMeanwhile_3446(t *testing.T) {
	// Let in as it left.
	g := newTestGate(time.Hour, 1<<40)
	first := gateEnter(t, g, reportRun)
	c := &goneCtx{Context: context.Background()}
	g.read = func() (pgMemoryNow, error) { c.gone.Store(true); return pgMemoryNow{Available: 1 << 40}, nil }
	if _, err := g.await(c, reportRun, g.lined()); !errors.Is(err, context.Canceled) {
		t.Errorf("let in as it left: %v", err)
	}
	if d := g.doc(); d.RunningNow != 1 {
		t.Errorf("it keeps its place: %+v", d)
	}
	// Its wait over as it left: not sent to its source, not run.
	g.wait, g.recheck = 20*time.Millisecond, 5*time.Millisecond
	c = &goneCtx{Context: context.Background()}
	reads := 0
	g.read = func() (pgMemoryNow, error) {
		if reads++; reads == 2 {
			c.gone.Store(true)
		}
		return pgMemoryNow{}, nil
	}
	if _, err := g.await(c, reportRun, g.lined()); !errors.Is(err, context.Canceled) {
		t.Errorf("its wait over as it left: %v", err)
	}
	if d := g.doc(); d.RunningNow != 1 || d.WaitingNow != 0 || d.NoMemory != 0 {
		t.Errorf("%+v", d)
	}
	first()
}

// Many that find no memory wait together, not one after another, hold no
// turn, and make the copy busy for nobody (a max-wait shorter than the
// memory's, a line shorter than them).
func TestPGCopyLanes_memoryWaitsTogether_3446(t *testing.T) {
	const wait = 400 * time.Millisecond
	l := newTestLanes(5, 100*time.Millisecond, 2)
	g := newTestGate(wait, 0)
	l.memory = g.pgMemoryGate
	first, err := l.place(context.Background(), reportRun)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	errs := make(chan error, 30)
	for range 30 {
		go func() {
			_, err := l.place(context.Background(), reportRun)
			errs <- err
		}()
		time.Sleep(time.Millisecond)
	}
	laneWaitFor(t, "thirty to wait", func() bool { return g.doc().WaitingNow == 30 })
	if n := l.numbers(); n.LongAdmitted != 1 || n.LongWaiting != 0 {
		t.Errorf("those that wait for memory hold turns: %+v", n)
	}
	// A long statement that does not wait for memory takes a turn at once.
	other, err := l.place(context.Background(), longRun)
	if err != nil {
		t.Errorf("another long statement: %v", err)
	} else {
		other()
	}
	for range 30 {
		var none *pgshim.NoMemoryError
		if err := <-errs; !errors.As(err, &none) {
			t.Errorf("%v, want NoMemoryError", err)
		}
	}
	if took := time.Since(start); took > 2*wait {
		t.Errorf("the last one waited %v, the wait is %v", took, wait)
	}
	first()
	if d, n := g.doc(), l.numbers(); d.NoMemory != 30 || d.Waited != 30 || d.RunningNow != 0 || n.LongAdmitted != 0 || n.RefusedQueueFull+n.RefusedWaitTimeout != 0 {
		t.Errorf("%+v %+v", d, n)
	}
}

// The wait ends for one whose every turn is taken too: it never waits
// without a bound.
func TestPGCopyLanes_boundedWithEveryTurnTaken_3446(t *testing.T) {
	l := newTestLanes(3, sqlsandbox.NoMaxWait, 9)
	g := newTestGate(300*time.Millisecond, 0)
	l.memory = g.pgMemoryGate
	first, err := l.place(context.Background(), reportRun)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	ch := make(chan error, 1)
	go func() { _, err := l.place(context.Background(), reportRun); ch <- err }()
	laneWaitFor(t, "it to wait", func() bool { return g.doc().WaitingNow == 1 && l.numbers().LongAdmitted == 1 })
	defer laneEnter(t, l.pgCopyLanes, longRun)()
	var none *pgshim.NoMemoryError
	select {
	case err := <-ch:
		if !errors.As(err, &none) || none.Waited < 250*time.Millisecond || none.Waited > time.Since(start)+10*time.Millisecond {
			t.Errorf("%v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("it waits without a bound")
	}
	first()
}

// Short statements that end wake nobody; the line keeps its order when a
// report turns to waiting.
func TestPGMemoryGate_shortOnesWakeNobody_3446(t *testing.T) {
	g := newTestGate(time.Minute, 0)
	g.recheck = time.Hour
	defer gateEnter(t, g, reportRun)()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := gateAsync(ctx, g, reportRun)
	laneWaitFor(t, "it to wait", func() bool { return g.doc().Waited == 1 && g.reads.Load() >= 2 })
	time.Sleep(20 * time.Millisecond)
	before := g.reads.Load()
	for range 500 {
		gateEnter(t, g, pgshim.RunOptions{FastLane: true})()
	}
	time.Sleep(20 * time.Millisecond)
	if n := g.reads.Load() - before; n != 0 {
		t.Errorf("%d reads for 500 short statements", n)
	}
	if d := g.doc(); d.Waited != 1 || d.WaitingNow != 1 {
		t.Errorf("%+v", d)
	}
	// Its place in line is the one it got on arriving.
	r, w := g.pgMemoryGate.enter(reportRun)
	if w == nil {
		r()
		t.Fatal("let in")
	}
	if g.line[0] == w || g.line[1] != w || len(g.line) != 2 {
		t.Error("not behind the first")
	}
	g.leave(w)
	cancel()
	<-ch
}

// The log says the memory cannot be read once a minute.
func TestPGMemoryGate_unreadableIsSaidOnceAMinute_3446(t *testing.T) {
	var buf lockedBuffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(old)
	g := newTestGate(time.Minute, 0)
	g.bad.Store(true)
	for range 4 {
		defer gateEnter(t, g, reportRun)()
	}
	if n := strings.Count(buf.String(), "could not be read"); n != 1 {
		t.Errorf("said %d times: %s", n, buf.String())
	}
	g.mu.Lock()
	g.unreadSaid = time.Now().Add(-2 * time.Minute)
	g.mu.Unlock()
	defer gateEnter(t, g, reportRun)()
	if n := strings.Count(buf.String(), "could not be read"); n != 2 {
		t.Errorf("a minute later, said %d times", n)
	}
}

// The router as it starts in production: the gate is on, with the settings'
// wait and the SQL memory's charge, and off when it is turned off.
func TestPGRouter_startsWithTheMemoryGate_3446(t *testing.T) {
	for wait, want := range map[string]string{"7s": `"copy_memory":{"wait_ms":7000,"statement_bytes":1342177280,`, "off": ""} {
		t.Run(wait, func(t *testing.T) {
			clearPGRouterEnv(t)
			dir := t.TempDir()
			t.Setenv("HOME", dir)
			t.Setenv("BINTRAIL_STATUS_LOG_INTERVAL", "off")
			t.Setenv(pgMemoryWaitEnv, wait)
			status := freeAddr(t)
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			cmd := pgRouterTestCmd(t, "--listen", freeAddr(t), "--status-addr", status, "--servers-file", filepath.Join(dir, "servers.yaml"), "--sql-memory", "1GB")
			cmd.SetContext(ctx)
			ended := make(chan error, 1)
			go func() { ended <- runPGRouter(cmd, nil) }()
			var body string
			laneWaitFor(t, "the router's status", func() bool {
				res, err := http.Get("http://" + status + routerStatusPath)
				if err != nil {
					return false
				}
				defer res.Body.Close()
				b, _ := io.ReadAll(res.Body)
				body = string(b)
				return strings.Contains(body, `"copy_lanes"`)
			})
			compact := strings.Join(strings.Fields(body), "")
			if want == "" && strings.Contains(compact, "copy_memory") || !strings.Contains(compact, want) {
				t.Errorf("%s", body)
			}
			stop()
			if err := <-ended; err != nil {
				t.Errorf("%v", err)
			}
		})
	}
}

// The wait ends when it is over, not at the next look after it.
func TestPGMemoryGate_endsOnTime_3446(t *testing.T) {
	g := newTestGate(50*time.Millisecond, 0)
	g.recheck = time.Hour
	defer gateEnter(t, g, reportRun)()
	select {
	case e := <-gateAsync(context.Background(), g, reportRun):
		if e.err == nil {
			t.Error("let in")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still waiting for its next look")
	}
}

// A report that waited for memory takes a turn again before it runs, and
// gives its memory back when it leaves while it waits for that turn.
func TestPGCopyLanes_memoryThenATurn_3446(t *testing.T) {
	l := newTestLanes(3, sqlsandbox.NoMaxWait, 9)
	g := newTestGate(time.Minute, 0)
	l.memory = g.pgMemoryGate
	first, err := l.place(context.Background(), reportRun)
	if err != nil {
		t.Fatal(err)
	}
	for _, leaves := range []bool{true, false} {
		g.mem.Store(&pgMemoryNow{})
		ctx, cancel := context.WithCancel(context.Background())
		ch := make(chan laneEntered, 1)
		go func() {
			r, err := l.place(ctx, reportRun)
			ch <- laneEntered{r, err}
		}()
		laneWaitFor(t, "it to wait for memory", func() bool { return g.doc().WaitingNow == 1 && l.numbers().LongAdmitted == 1 })
		other, err := l.place(context.Background(), longRun)
		if err != nil {
			t.Fatal(err)
		}
		g.mem.Store(&pgMemoryNow{Available: 1 << 40})
		laneWaitFor(t, "it to wait for a turn", func() bool { return g.doc().RunningNow == 2 && l.numbers().LongWaiting == 1 })
		laneNotYet(t, "a report with no turn free", ch)
		if leaves {
			cancel()
			if e := <-ch; !errors.Is(e.err, context.Canceled) {
				t.Errorf("%v", e.err)
			}
			other()
		} else {
			other()
			r := laneGotIn(t, "it, the turn free", ch)
			if n := l.numbers(); n.LongAdmitted != 2 {
				t.Errorf("it runs without a turn: %+v", n)
			}
			r()
		}
		cancel()
		if d, n := g.doc(), l.numbers(); d.RunningNow != 1 || n.LongAdmitted != 1 || n.LongWaiting != 0 {
			t.Errorf("leaves %v: %+v %+v", leaves, d, n)
		}
	}
	first()
}

// What the port binds to a connection is the lanes: a report of it waits for
// its turn and for memory, under the port's cap.
func TestPGPortLogin_placeIsTheLanes_3446(t *testing.T) {
	f := newRouterFiles(t)
	if _, err := addServedPG(t, f.owner, console.ServerEntry{Name: "prod", DSN: "u:p@tcp(127.0.0.1:1)/idx_prod"}); err != nil {
		t.Fatal(err)
	}
	f.savePortFile(t, true, "port-pw")
	srv, runner, err := newRouterConsole(f.settings(""), console.SQLPool{Workers: 3, Threads: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	srv.RefreshFollowedFiles()
	lanes := newPGCopyLanes(runner)
	g := newTestGate(30*time.Millisecond, 0)
	lanes.memory = g.pgMemoryGate
	login := pgPortLogin(srv, time.Minute, nil, slog.Default(), newPGSourceSlots(1), nil, nil, lanes, nil)
	got := make(chan *pgshim.Binding, 1)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = pgshim.Serve(ctx, ln, pgshim.Config{Logger: slog.Default(), Login: func(ctx context.Context, user, db string, pw *pgshim.Password, drop func()) (*pgshim.Binding, *pgshim.Error) {
			b, perr := login(ctx, user, db, pw, drop)
			if b != nil {
				select {
				case got <- b:
				default:
				}
			}
			return b, perr
		}})
		close(done)
	}()
	defer func() {
		cancel()
		_ = ln.Close()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Error("the port did not stop")
		}
	}()
	if code := pgLoginCode(t, ln.Addr().String(), "anyone", "port-pw", "prod"); code != "" {
		t.Fatal(code)
	}
	b := <-got
	run, leave, err := b.Place(context.Background(), reportRun)
	if err != nil {
		t.Fatal(err)
	}
	if at, ok := run.Deadline(); !ok || time.Until(at) > time.Minute {
		t.Error("the run has no cap of the port's")
	}
	if n := lanes.numbers(); n.LongAdmitted != 1 || g.doc().RunningNow != 1 {
		t.Errorf("placed: %+v %+v", n, g.doc())
	}
	var none *pgshim.NoMemoryError
	if _, _, err := b.Place(context.Background(), reportRun); !errors.As(err, &none) {
		t.Errorf("no memory: %v", err)
	}
	leave()
	if n := lanes.numbers(); n.LongAdmitted != 0 || g.doc().RunningNow != 0 || run.Err() == nil {
		t.Errorf("given back: %+v %+v", n, g.doc())
	}
}
