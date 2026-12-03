package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/pgshim"
	"github.com/dbtrail/dbtrail/internal/stmtclock"
)

// Reports on the PostgreSQL port wait for memory (#3446).
//
// The statements on the copy share the machine with the history store,
// capture's snapshot update and this process's own recent changes, and how
// many run at once (--workers) is a number that knows nothing of what the
// others hold at the moment: under a full write load a 16 GB machine was left
// with 283 MB available, three statements holding 3.6 GB while the update
// and the recent changes held 7.8 GB. So a report that would be one more
// beside another first looks at what the machine has now, waits a few
// seconds (pgMemoryWaitDefault) for room, and past them goes to its source
// under its own reason (pgshim.ReasonCopyNoMemory).
//
// The rule is pgMemoryFits: each statement is charged all it may take from
// the moment it gets in, so one that grows later has its room kept, and
// what the workers already hold counts as theirs, so it is not charged twice.
//
// Not held here: the first report (with none running, one gets in whatever
// the machine has, so a small machine goes on answering from the copy), the
// short statements the copy keeps a worker for, the port's own probes and
// Describes, and a machine whose memory cannot be read (not Linux), which
// admits as before and is counted. A statement that cannot go to a source
// waits as any other, and then runs.
//
// What it cannot see: memory taken after a report got in by something else
// (an update that starts then). Another router on the machine is seen by
// what it holds; two that admit at the same instant can be one report over.
//
// Only the PostgreSQL router has one: the MySQL router does not come here.

const (
	// pgMemoryWaitDefault and pgMemoryWaitMost bound how long a report waits
	// for memory (BINTRAIL_PG_ROUTER_MEMORY_WAIT); 0 or off: none waits, and
	// none goes to the source for want of memory.
	pgMemoryWaitDefault = 5 * time.Second
	pgMemoryWaitMost    = time.Minute
	pgMemoryWaitEnv     = "BINTRAIL_PG_ROUTER_MEMORY_WAIT"
	// pgMemoryReserve is left available beside the statements.
	pgMemoryReserve = 512 << 20
	// pgMemoryOutside is what one statement is charged beyond its SQL
	// memory. Measured over 4,775 samples of workers with DuckDB over
	// 256 MB: median 21 MB outside its accounting, 95th percentile 488. Less
	// than its ceiling's headroom on purpose: the ceiling is what one may
	// reach, not what it holds.
	pgMemoryOutside = 256 << 20
	// pgMemoryRecheck is how often a waiting report looks again: memory is
	// given back by other processes too, which nothing here announces.
	pgMemoryRecheck = 250 * time.Millisecond
)

// pgMemoryWaitFrom reads BINTRAIL_PG_ROUTER_MEMORY_WAIT: empty is the
// default, off, no, false and zero are no wait, else a time with a unit up
// to pgMemoryWaitMost.
func pgMemoryWaitFrom(raw string) (time.Duration, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "":
		return pgMemoryWaitDefault, nil
	case "off", "no", "false", "0":
		return 0, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 || d > pgMemoryWaitMost {
		return 0, fmt.Errorf("%s=%q is not a time up to %s, written with a unit like 5s, or off", pgMemoryWaitEnv, raw, pgMemoryWaitMost)
	}
	return d, nil
}

// pgMemoryNow is what the machine has at one moment.
type pgMemoryNow struct {
	// Available is what can be taken: the machine's MemAvailable, or what
	// is left under a ceiling on this process's cgroups when that is less.
	Available uint64
	// Workers is the memory of their own the copy's worker processes hold.
	Workers uint64
}

// pgMemoryFits reports whether one statement more, beside running ones,
// fits: what is available and what the workers hold, less the reserve, is
// at least every statement's full charge.
func pgMemoryFits(now pgMemoryNow, running int, per, reserve uint64) bool {
	have := now.Available + now.Workers
	if have < now.Available {
		// Wrapped: more than any machine has.
		return true
	}
	if have < reserve || running < 0 {
		return false
	}
	// (running+1)*per <= have-reserve, written so it cannot wrap.
	return per == 0 || uint64(running)+1 <= (have-reserve)/per
}

// pgMemoryGate is where reports wait. mu is its only lock; it is never held
// while the memory is read, the runner is asked or a report waits, and no
// other lock is taken under it.
type pgMemoryGate struct {
	wait         time.Duration
	per, reserve uint64
	// read is the memory now; running how many statements the copy runs,
	// short ones included.
	read    func() (pgMemoryNow, error)
	running func() int
	recheck time.Duration

	mu sync.Mutex
	// held is how many reports are in; line are those that wait, the
	// longest waiting first: only the first may get in.
	held int
	line []*pgMemoryWaiter
	// changed is closed and replaced when a report ends or the line moves.
	changed chan struct{}
	// unreadSaid: the log has said the memory cannot be read.
	unreadSaid                                            bool
	admitted, waited, noMemory, ranWithoutSource, unread uint64
}

// pgMemoryWaiter is one report in line. waited, under the gate's lock: it has
// been counted as one that waited.
type pgMemoryWaiter struct{ waited bool }

// newPGMemoryGate is the gate for statements given memory each; nil (no
// gate) with wait 0 or a memory that does not parse.
func newPGMemoryGate(wait time.Duration, memory string, running func() int) *pgMemoryGate {
	mem, err := cliutil.ParseByteSize(memory)
	if wait <= 0 || err != nil || mem <= 0 {
		return nil
	}
	pid := os.Getpid()
	return &pgMemoryGate{wait: wait, per: uint64(mem) + pgMemoryOutside, reserve: pgMemoryReserve, running: running,
		read: func() (pgMemoryNow, error) { return pgReadMemory("/", pid) }, recheck: pgMemoryRecheck, changed: make(chan struct{})}
}

// enter lets a report in, waiting for memory when there is none. The
// release may be called more than once. The error is a
// *pgshim.NoMemoryError when the wait ran out and the statement can go to
// its source, or ctx's when the client left; nothing is held with one.
func (g *pgMemoryGate) enter(ctx context.Context, opts pgshim.RunOptions) (release func(), err error) {
	if g == nil || !opts.MemoryWait || opts.FastLane || opts.Probe {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w := &pgMemoryWaiter{}
	g.mu.Lock()
	if g.held == 0 && len(g.line) == 0 {
		g.takeLocked()
		g.mu.Unlock()
		return g.releaser(), nil
	}
	g.line = append(g.line, w)
	g.mu.Unlock()

	if g.try(w) {
		return g.releaser(), nil
	}
	// The wait is not the statement running, as in the runner's line.
	defer stmtclock.Hold(ctx)()
	timeUp := time.NewTimer(g.wait)
	defer timeUp.Stop()
	tick := time.NewTicker(g.recheck)
	defer tick.Stop()
	for {
		g.mu.Lock()
		changed := g.changed
		g.mu.Unlock()
		// Looked at once more after changed was taken, so a report that
		// ended in between is not missed.
		if g.try(w) {
			if ctx.Err() != nil {
				// Let in as it left: given back, for the next.
				g.releaser()()
				return nil, ctx.Err()
			}
			return g.releaser(), nil
		}
		select {
		case <-ctx.Done():
			g.leave(w)
			return nil, ctx.Err()
		case <-timeUp.C:
			if ctx.Err() != nil {
				g.leave(w)
				return nil, ctx.Err()
			}
			if g.giveUp(w, opts.MemoryToSource) {
				return g.releaser(), nil
			}
			return nil, &pgshim.NoMemoryError{Waited: g.wait}
		case <-changed:
		case <-tick.C:
		}
	}
}

// try lets w in when it is first in line and there is room.
func (g *pgMemoryGate) try(w *pgMemoryWaiter) bool {
	g.mu.Lock()
	if g.line[0] != w {
		g.mu.Unlock()
		return false
	}
	if g.held == 0 {
		g.dropLocked(w)
		g.takeLocked()
		g.mu.Unlock()
		return true
	}
	g.mu.Unlock()
	running := g.running()
	now, err := g.read()
	say := false
	g.mu.Lock()
	// Still first: only w takes itself out of the line.
	fits := g.held == 0 || err != nil || pgMemoryFits(now, max(running, g.held), g.per, g.reserve)
	if err != nil {
		g.unread++
		say, g.unreadSaid = !g.unreadSaid, true
	}
	if fits {
		g.dropLocked(w)
		g.takeLocked()
	} else {
		g.noteWaitedLocked(w)
	}
	g.mu.Unlock()
	if say {
		slog.Warn("PostgreSQL router: this machine's available memory could not be read, so reports on the copy do not wait for it", "error", err)
	}
	return fits
}

// leave takes w out of the line: its client left.
func (g *pgMemoryGate) leave(w *pgMemoryWaiter) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.dropLocked(w)
}

// giveUp takes w out of the line, its wait over: to its source, or in all the
// same when it has none to go to. in says which.
func (g *pgMemoryGate) giveUp(w *pgMemoryWaiter, toSource bool) (in bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.noteWaitedLocked(w)
	g.dropLocked(w)
	if toSource {
		g.noMemory++
		return false
	}
	g.ranWithoutSource++
	g.takeLocked()
	return true
}

// noteWaitedLocked counts w once as a report that waited.
func (g *pgMemoryGate) noteWaitedLocked(w *pgMemoryWaiter) {
	if !w.waited {
		w.waited = true
		g.waited++
	}
}

// dropLocked takes w out of the line and says the line moved.
func (g *pgMemoryGate) dropLocked(w *pgMemoryWaiter) {
	g.line = slices.DeleteFunc(g.line, func(o *pgMemoryWaiter) bool { return o == w })
	g.moveLocked()
}

func (g *pgMemoryGate) takeLocked() {
	g.held++
	g.admitted++
}

func (g *pgMemoryGate) moveLocked() {
	close(g.changed)
	g.changed = make(chan struct{})
}

func (g *pgMemoryGate) releaser() func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			g.held--
			g.moveLocked()
			g.mu.Unlock()
		})
	}
}

// pgMemoryGateDoc is copy_memory in the router's status document.
type pgMemoryGateDoc struct {
	// WaitMS is how long a report waits for memory at most;
	// StatementBytes what each is charged, ReserveBytes what is left
	// available beside them.
	WaitMS         int64  `json:"wait_ms"`
	StatementBytes uint64 `json:"statement_bytes"`
	ReserveBytes   uint64 `json:"reserve_bytes"`
	// RunningNow are the reports let in and not ended, WaitingNow those
	// that wait.
	RunningNow int `json:"running_now"`
	WaitingNow int `json:"waiting_now"`
	// Since the router started: Admitted were let in (Waited and
	// RanWithoutSource among them); Waited found no room when they arrived,
	// whatever they ended as; NoMemory waited and were handed to their
	// source (copy_no_memory); RanWithoutSource waited, had no source to go
	// to, and ran; MemoryUnreadable is how many times the memory could not
	// be read, and a report was let in without it.
	Admitted         uint64 `json:"admitted"`
	Waited           uint64 `json:"waited"`
	NoMemory         uint64 `json:"no_memory"`
	RanWithoutSource uint64 `json:"ran_without_source"`
	MemoryUnreadable uint64 `json:"memory_unreadable"`
}

// doc is the gate's numbers now, nil without a gate.
func (g *pgMemoryGate) doc() *pgMemoryGateDoc {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return &pgMemoryGateDoc{WaitMS: g.wait.Milliseconds(), StatementBytes: g.per, ReserveBytes: g.reserve,
		RunningNow: g.held, WaitingNow: len(g.line), Admitted: g.admitted, Waited: g.waited, NoMemory: g.noMemory,
		RanWithoutSource: g.ranWithoutSource, MemoryUnreadable: g.unread}
}

// pgMemoryGateLine says at start-up what a report without room does.
func pgMemoryGateLine(g *pgMemoryGate) string {
	if g == nil {
		return "PostgreSQL router: a report starts whatever memory this machine has available (" + pgMemoryWaitEnv + " is off).\n"
	}
	return fmt.Sprintf("PostgreSQL router: a report starts beside another only when this machine has the memory available for both (%s each, and %s left over); without it, it waits up to %s and then goes to its source (copy_no_memory). %s changes the wait, and off turns it off.\n",
		pgGiB(g.per), pgGiB(g.reserve), g.wait, pgMemoryWaitEnv)
}

// pgReadMemory reads pgMemoryNow under root ("/", or a test's) for the
// process pid, whose children are the workers. An error is a memory that
// cannot be told: no /proc, no MemAvailable, or a ceiling whose use cannot
// be read.
func pgReadMemory(root string, pid int) (pgMemoryNow, error) {
	var now pgMemoryNow
	b, err := os.ReadFile(filepath.Join(root, "proc/meminfo"))
	if err != nil {
		return now, err
	}
	avail, ok := pgProcKB(b, "MemAvailable")
	if !ok {
		return now, errors.New("/proc/meminfo has no readable MemAvailable")
	}
	now.Available = avail
	rooms, err := pgCgroupRooms(root)
	if err != nil {
		return pgMemoryNow{}, err
	}
	for _, r := range rooms {
		now.Available = min(now.Available, r)
	}
	if now.Workers, err = pgChildrenAnon(root, pid); err != nil {
		return pgMemoryNow{}, err
	}
	return now, nil
}

// pgProcKB is the value of "name: N kB" in a /proc text, in bytes.
func pgProcKB(text []byte, name string) (uint64, bool) {
	for line := range strings.SplitSeq(string(text), "\n") {
		k, v, ok := strings.Cut(line, ":")
		if !ok || k != name {
			continue
		}
		f := strings.Fields(v)
		if len(f) == 0 {
			return 0, false
		}
		n, err := strconv.ParseUint(f[0], 10, 64)
		if err != nil || n >= 1<<52 {
			return 0, false
		}
		return n << 10, true
	}
	return 0, false
}

// pgChildrenAnon is the anonymous memory of pid's child processes together.
// One that ended while it was read is skipped.
func pgChildrenAnon(root string, pid int) (uint64, error) {
	procs, err := os.ReadDir(filepath.Join(root, "proc"))
	if err != nil {
		return 0, err
	}
	parent := strconv.Itoa(pid)
	var total uint64
	for _, p := range procs {
		if n := p.Name(); n[0] < '0' || n[0] > '9' {
			continue
		}
		b, err := os.ReadFile(filepath.Join(root, "proc", p.Name(), "status"))
		if err != nil {
			continue
		}
		child := false
		for line := range strings.SplitSeq(string(b), "\n") {
			if v, ok := strings.CutPrefix(line, "PPid:"); ok {
				child = strings.TrimSpace(v) == parent
				break
			}
		}
		if child {
			anon, _ := pgProcKB(b, "RssAnon")
			total += anon
		}
	}
	return total, nil
}

// pgCgroupRooms is what is left under each memory ceiling on this process's
// cgroup chain: the ceiling less what is in use, page cache the kernel can
// take back not counted as use. None when there is no ceiling.
func pgCgroupRooms(root string) ([]uint64, error) {
	b, err := os.ReadFile(filepath.Join(root, "proc/self/cgroup"))
	if err != nil {
		// No cgroups here: no ceiling.
		return nil, nil
	}
	var rooms []uint64
	for line := range strings.SplitSeq(strings.TrimSpace(string(b)), "\n") {
		f := strings.SplitN(line, ":", 3)
		if len(f) != 3 {
			continue
		}
		var base, limit, usage, files string
		switch {
		case f[0] == "0" && f[1] == "":
			base, limit, usage, files = "sys/fs/cgroup", "memory.max", "memory.current", ""
		case strings.Contains(","+f[1]+",", ",memory,"):
			base, limit, usage, files = "sys/fs/cgroup/memory", "memory.limit_in_bytes", "memory.usage_in_bytes", "total_"
		default:
			continue
		}
		for dir := filepath.Clean("/" + f[2]); ; dir = filepath.Dir(dir) {
			at := filepath.Join(root, base, dir)
			if ceiling, ok := pgCgroupNumber(filepath.Join(at, limit)); ok && ceiling > 0 && ceiling < 1<<62 {
				used, ok := pgCgroupNumber(filepath.Join(at, usage))
				if !ok {
					return nil, fmt.Errorf("a memory ceiling whose use cannot be read: %s", filepath.Join(base, dir))
				}
				stat, err := os.ReadFile(filepath.Join(at, "memory.stat"))
				if err != nil {
					return nil, fmt.Errorf("a memory ceiling whose use cannot be read: %w", err)
				}
				used -= min(used, pgCgroupStat(stat, files+"inactive_file")+pgCgroupStat(stat, files+"active_file"))
				rooms = append(rooms, ceiling-min(ceiling, used))
			}
			if dir == "/" {
				break
			}
		}
	}
	return rooms, nil
}

// pgCgroupNumber reads a control file of one number; not ok for a missing
// file, "max" or anything else.
func pgCgroupNumber(path string) (uint64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	return n, err == nil
}

func pgCgroupStat(text []byte, key string) uint64 {
	for line := range strings.SplitSeq(string(text), "\n") {
		if v, ok := strings.CutPrefix(line, key+" "); ok {
			n, _ := strconv.ParseUint(strings.TrimSpace(v), 10, 64)
			return n
		}
	}
	return 0
}
