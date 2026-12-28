package consoleapp

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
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
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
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
// A report that waits holds nothing, not even its turn among the long
// statements: it gives it back, so those behind it wait beside it and not
// after it, and a copy with free workers is not called busy because of it.
// Once it has memory it takes a turn again, in front of the statements that
// have not had one.
//
// The line here is for a machine short of memory, never for a copy whose
// turns are all taken (#3804): a report is charged memory with a turn in its
// hand, and the first in line, when as many reports are in as there are
// turns, leaves the line to wait for a turn and asks again with it. Before
// that, a report that only waited for a turn behind 250 others was charged
// all that time, the gate found a machine with 113 GiB available full, and
// the reports behind went to their source.
//
// A report let in from the line with a turn to take holds the line still
// until it has that turn, or its place among those that wait for one
// (placed, #3893): the one behind it was woken by its leaving, saw as many
// reports in as there are turns, took the free turn before it and memory
// beside it, and the first waited for a turn charged memory, one report
// more charged than there are turns. And whether every turn is taken is
// asked again at the moment a report is let in (try): one that looked while
// a turn was free, and was let in after another took it, was charged memory
// through its wait for a turn the same way.
//
// What it cannot see: memory taken after a report got in by something else
// (an update that starts then). Another router on the machine is seen by
// what it holds; two that admit at the same instant can be one report over.
//
// Only the PostgreSQL router has one. The MySQL router reads the memory the
// same way for its extra statements (routerextraslots_3717.go), which wait in
// the pool's own line.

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
	// Workers is the memory of its own each of the copy's worker processes
	// holds, the largest first.
	Workers []uint64
}

// pgMemoryFits reports whether one statement more, beside running ones,
// fits: what is available and what the workers of those running hold, less the
// reserve, is at least every statement's full charge. As many workers as run
// are counted, the largest: one kept warm with no statement holds memory no
// statement here is charged for.
func pgMemoryFits(now pgMemoryNow, running int, per, reserve uint64) bool {
	if running < 0 {
		return false
	}
	have := now.Available
	for _, w := range now.Workers[:min(running, len(now.Workers))] {
		// Not past its charge: what one holds over it is nobody else's room.
		w = min(w, per)
		if have+w < have {
			// Wrapped: more than any machine has.
			return true
		}
		have += w
	}
	if have < reserve {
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
	// most is how many the copy runs at once: a report beside others never
	// finds more of them than that less itself.
	most    func() int
	recheck time.Duration

	mu sync.Mutex
	// held is how many reports are in; line are those that wait, the
	// longest waiting first: only the first may get in.
	held int
	line []*pgMemoryWaiter
	// placing are the reports let in from the line that have not taken their
	// place among the turns yet (placed): while there is one, none behind it
	// gets in or leaves the line for a turn.
	placing int
	// changed is closed and replaced when a report ends or the line moves.
	changed chan struct{}
	// others are the statements that run without waiting here (short ones).
	others int
	// unreadSaid is when the log last said the memory cannot be read.
	unreadSaid                                           time.Time
	admitted, waited, noMemory, ranWithoutSource, unread uint64
}

// pgMemoryWaiter is one report in line. turns is set, under the gate's lock,
// for one that takes one of that many turns once it has memory (awaitTurns);
// 0 for one that takes none, and once it is placed.
type pgMemoryWaiter struct{ turns int }

// newPGMemoryGate is the gate for statements given memory each; nil (no
// gate) with wait 0 or a memory that does not parse.
func newPGMemoryGate(wait time.Duration, memory string, running, most func() int) *pgMemoryGate {
	mem, err := cliutil.ParseByteSize(memory)
	if wait <= 0 || err != nil || mem <= 0 {
		return nil
	}
	pid := os.Getpid()
	return &pgMemoryGate{wait: wait, per: uint64(mem) + pgMemoryOutside, reserve: pgMemoryReserve, running: running, most: most,
		read: func() (pgMemoryNow, error) { return pgReadMemory("/", pid) }, recheck: pgMemoryRecheck, changed: make(chan struct{})}
}

// enter lets in a report that has its turn, when there is room now. A waiter
// instead of a release is a report that has to wait (await), in line already;
// await must be called with it. Every other statement goes in and is counted
// while it runs.
func (g *pgMemoryGate) enter(opts pgshim.RunOptions) (release func(), w *pgMemoryWaiter) {
	if g == nil {
		return func() {}, nil
	}
	g.mu.Lock()
	if !opts.MemoryWait || opts.FastLane || opts.Probe {
		g.others++
		g.mu.Unlock()
		return g.releaser(&g.others), nil
	}
	if g.held == 0 && len(g.line) == 0 {
		g.takeLocked()
		g.mu.Unlock()
		return g.releaser(&g.held), nil
	}
	// One on its way to its turn counts as a line: it is in front.
	lined := len(g.line) > 0 || g.placing > 0
	g.mu.Unlock()
	// With nobody in line it asks for room as it is, beside any other that
	// arrives at the same moment: one put in line while another looked would
	// wait behind it, and give its turn back, on a machine with room for
	// both (#3804).
	if !lined && g.try(nil) {
		return g.releaser(&g.held), nil
	}
	w = &pgMemoryWaiter{}
	g.mu.Lock()
	g.line = append(g.line, w)
	g.mu.Unlock()
	return nil, w
}

// errPGMemoryNoTurn is awaitTurns for a report that left the line because no
// turn was free, not for want of memory: nothing is held with it.
var errPGMemoryNoTurn = errors.New("no turn is free for the first report that waits for memory")

// await waits for room, without a turn. The error is a
// *pgshim.NoMemoryError when the wait ran out and the statement can go to its
// source, or ctx's when the client left; nothing is held with one.
func (g *pgMemoryGate) await(ctx context.Context, opts pgshim.RunOptions, w *pgMemoryWaiter) (release func(), err error) {
	return g.awaitTurns(ctx, opts, w, 0, nil)
}

// awaitTurns is await for a report that takes one of turns turns once it has
// memory (pgCopyLanes.place); 0 for one that takes none. When w is first in
// line and as many reports are in as there are turns, it is not memory it
// waits for: it leaves the line with errPGMemoryNoTurn, to wait for a turn
// and ask again with it. So no report is charged memory while it only waits
// for a turn behind others, and the line empties once the machine has room
// (#3804).
//
// With turns over 0 and a release, the caller takes its turn and calls
// placed once it has it or its place in the turns' line: until then nobody
// behind it in this line moves (#3893).
//
// spent, when not nil, is what the report already waited in this line, added
// to on return: the wait is bounded over all of its times in line.
func (g *pgMemoryGate) awaitTurns(ctx context.Context, opts pgshim.RunOptions, w *pgMemoryWaiter, turns int, spent *time.Duration) (release func(), err error) {
	from := time.Now()
	var before time.Duration
	if spent != nil {
		before = *spent
		defer func() { *spent = before + time.Since(from) }()
	}
	g.mu.Lock()
	if before == 0 {
		g.waited++
	}
	w.turns = max(turns, 0)
	g.mu.Unlock()
	// The wait counts in the client's statement_timeout and in the port's cap
	// on a statement. One that can go to its source keeps half of its time
	// for it.
	wait := g.wait
	if at, ok := sqlsandbox.ClientDeadlineOf(ctx); ok && opts.MemoryToSource {
		wait = max(min(wait, time.Until(at)/2), 0)
	}
	timeUp := time.NewTimer(max(wait-before, 0))
	defer timeUp.Stop()
	tick := time.NewTicker(g.recheck)
	defer tick.Stop()
	for {
		g.mu.Lock()
		changed := g.changed
		// Not while one in front is on its way to its turn: it would be
		// passed there.
		noTurn := g.placing == 0 && g.line[0] == w && g.noTurnLocked(w)
		if noTurn {
			g.dropLocked(w)
		}
		g.mu.Unlock()
		if noTurn {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, errPGMemoryNoTurn
		}
		// Looked at after changed was taken, so a report that ended in
		// between is not missed.
		if g.try(w) {
			if ctx.Err() != nil {
				// Let in as it left: given back, for the next.
				g.releaser(&g.held)()
				g.placed(w)
				return nil, ctx.Err()
			}
			return g.releaser(&g.held), nil
		}
		over := false
		select {
		case <-ctx.Done():
		case <-timeUp.C:
			over = true
		case <-changed:
		case <-tick.C:
		}
		if err := ctx.Err(); err != nil {
			g.leave(w)
			return nil, err
		}
		if over {
			if g.giveUp(w, opts.MemoryToSource) {
				return g.releaser(&g.held), nil
			}
			return nil, &pgshim.NoMemoryError{Waited: (before + time.Since(from)).Round(10 * time.Millisecond)}
		}
	}
}

// try lets w in when it is first in line and there is room. A nil w is a
// report that is not in line (enter): it gets in only while nobody is.
func (g *pgMemoryGate) try(w *pgMemoryWaiter) bool {
	g.mu.Lock()
	if !g.firstLocked(w) {
		g.mu.Unlock()
		return false
	}
	if g.held == 0 {
		g.inLocked(w)
		g.mu.Unlock()
		return true
	}
	g.mu.Unlock()
	running, others := g.running(), g.most()-1
	now, err := g.read()
	say := false
	g.mu.Lock()
	// Still first: only w takes itself out of the line, and one not in line
	// gets in only if nobody took a place in it meanwhile.
	// And not with every turn taken since awaitTurns looked: it would hold
	// memory while it waits for one. It leaves for a turn on its next look.
	fits := g.firstLocked(w) && !g.noTurnLocked(w) && (g.held == 0 || err != nil || pgMemoryFits(now, max(g.held, min(max(running, g.held+g.others), others)), g.per, g.reserve))
	if err != nil {
		g.unread++
		if say = time.Since(g.unreadSaid) >= time.Minute; say {
			g.unreadSaid = time.Now()
		}
	}
	if fits {
		g.inLocked(w)
	}
	g.mu.Unlock()
	if say {
		slog.Warn("PostgreSQL router: this machine's available memory could not be read, so reports on the copy do not wait for it (said once a minute)", "error", err)
	}
	return fits
}

// firstLocked reports whether w is the one that may get in now: the first in
// line, or, for a nil w, anyone while the line is empty. Nobody, while one
// let in before is on its way to its turn.
func (g *pgMemoryGate) firstLocked(w *pgMemoryWaiter) bool {
	if g.placing > 0 {
		return false
	}
	if w == nil {
		return len(g.line) == 0
	}
	return len(g.line) > 0 && g.line[0] == w
}

// noTurnLocked reports whether w takes a turn and as many reports are in as
// there are turns: memory now would be held through its wait for one.
func (g *pgMemoryGate) noTurnLocked(w *pgMemoryWaiter) bool {
	return w != nil && w.turns > 0 && g.held >= w.turns
}

// inLocked lets w in, out of the line when it was in it.
func (g *pgMemoryGate) inLocked(w *pgMemoryWaiter) {
	if w != nil {
		g.placingLocked(w)
		g.dropLocked(w)
	}
	g.takeLocked()
}

// placingLocked counts w, let in, as on its way to its turn when it takes
// one.
func (g *pgMemoryGate) placingLocked(w *pgMemoryWaiter) {
	if w.turns > 0 {
		g.placing++
	}
}

// placed is called for a report awaitTurns let in with a turn to take, once
// it has that turn or its place in the turns' line, or gave up on it: the
// line moves again. Once per release awaitTurns gave; nothing for a report
// that takes no turn.
func (g *pgMemoryGate) placed(w *pgMemoryWaiter) {
	if g == nil || w == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if w.turns == 0 {
		return
	}
	w.turns = 0
	g.placing--
	g.moveLocked()
}

// leave takes w out of the line.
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
	g.dropLocked(w)
	if toSource {
		g.noMemory++
		return false
	}
	g.ranWithoutSource++
	g.placingLocked(w)
	g.takeLocked()
	return true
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

// releaser gives back one of n (held or others), once.
func (g *pgMemoryGate) releaser(n *int) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			*n--
			if n == &g.held {
				// Not for a short statement: many end a second, and those that
				// wait look again on their own.
				g.moveLocked()
			}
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
	// RanWithoutSource among them); Waited did not get in at once,
	// whatever they ended as, a cancel included; NoMemory waited and were handed to their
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

// pgChildrenAnon is the anonymous memory of each of pid's child processes, the
// largest first.
// One that ended while it was read is skipped.
func pgChildrenAnon(root string, pid int) ([]uint64, error) {
	procs, err := os.ReadDir(filepath.Join(root, "proc"))
	if err != nil {
		return nil, err
	}
	parent := strconv.Itoa(pid)
	var held []uint64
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
			held = append(held, anon)
		}
	}
	slices.SortFunc(held, func(a, b uint64) int { return cmp.Compare(b, a) })
	return held, nil
}

// pgCgroupRooms is what is left under each memory ceiling on this process's
// cgroup chain: the ceiling less what is in use, page cache the kernel can
// take back now not counted as use. None when there is no ceiling.
func pgCgroupRooms(root string) ([]uint64, error) {
	b, err := os.ReadFile(filepath.Join(root, "proc/self/cgroup"))
	if errors.Is(err, fs.ErrNotExist) {
		// No cgroups here: no ceiling.
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var rooms []uint64
	for line := range strings.SplitSeq(strings.TrimSpace(string(b)), "\n") {
		f := strings.SplitN(line, ":", 3)
		if len(f) != 3 {
			continue
		}
		var base, limit, usage, files, dirty, writing string
		switch {
		case f[0] == "0" && f[1] == "":
			base, limit, usage, files = "sys/fs/cgroup", "memory.max", "memory.current", ""
			dirty, writing = "file_dirty", "file_writeback"
		case strings.Contains(","+f[1]+",", ",memory,"):
			base, limit, usage, files = "sys/fs/cgroup/memory", "memory.limit_in_bytes", "memory.usage_in_bytes", "total_"
			dirty, writing = "total_dirty", "total_writeback"
		default:
			continue
		}
		for dir := filepath.Clean("/" + f[2]); ; dir = filepath.Dir(dir) {
			at := filepath.Join(root, base, dir)
			ceiling, capped, err := pgCgroupLimit(filepath.Join(at, limit))
			if err != nil {
				return nil, err
			}
			if capped {
				used, err := pgCgroupNumber(filepath.Join(at, usage))
				if err != nil {
					return nil, fmt.Errorf("a memory ceiling whose use cannot be read: %w", err)
				}
				stat, err := os.ReadFile(filepath.Join(at, "memory.stat"))
				if err != nil {
					return nil, fmt.Errorf("a memory ceiling whose use cannot be read: %w", err)
				}
				cache := pgCgroupStat(stat, files+"inactive_file") + pgCgroupStat(stat, files+"active_file")
				// Not written to disk yet: the kernel cannot take it back now.
				cache -= min(cache, pgCgroupStat(stat, dirty)+pgCgroupStat(stat, writing))
				used -= min(used, cache)
				rooms = append(rooms, ceiling-min(ceiling, used))
			}
			if dir == "/" {
				break
			}
		}
	}
	return rooms, nil
}

// pgCgroupLimit reads a ceiling's file. capped is false when there is none: no
// such file (the hierarchy's root), "max", or the number cgroup v1 writes for
// it. Anything else that is not a size is an error, never "no ceiling".
func pgCgroupLimit(path string) (ceiling uint64, capped bool, err error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	v := strings.TrimSpace(string(b))
	if v == "max" {
		return 0, false, nil
	}
	if ceiling, err = strconv.ParseUint(v, 10, 64); err != nil {
		return 0, false, fmt.Errorf("%s holds %q", path, v)
	}
	return ceiling, ceiling < 1<<62, nil
}

// pgCgroupNumber reads a control file of one number.
func pgCgroupNumber(path string) (uint64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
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
