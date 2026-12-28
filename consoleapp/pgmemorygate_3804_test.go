package consoleapp

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/pgshim"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// Reports past the port's ceiling wait for a turn, not for memory (#3804).
//
// With 256 clients sending reports to 4 workers, a report that reached the
// memory gate while another was looking at the machine's memory was put in
// line behind it, gave its turn back, and took it again at the end of the
// line of 250, charged memory for all of that wait. Enough of them and the
// gate found the machine full of reports that were not running: the rest
// waited their five seconds and went to the source.

// Two reports that arrive at once on a machine with room for both get in,
// and neither waits.
func TestPGMemoryGate_twoAtOnceBothIn_3804(t *testing.T) {
	g := newTestGate(time.Minute, 1<<40)
	defer gateEnter(t, g, reportRun)()
	read := g.read
	looking, look := make(chan struct{}, 2), make(chan struct{})
	g.read = func() (pgMemoryNow, error) {
		looking <- struct{}{}
		<-look
		return read()
	}
	type got struct {
		release func()
		waiter  *pgMemoryWaiter
	}
	ch := make(chan got, 2)
	for range 2 {
		go func() {
			r, w := g.pgMemoryGate.enter(reportRun)
			ch <- got{r, w}
		}()
	}
	// Both look at the memory before either is let in. One put in line
	// behind the other never looks, and is found below.
	for range 2 {
		select {
		case <-looking:
		case <-time.After(300 * time.Millisecond):
		}
	}
	close(look)
	for range 2 {
		e := <-ch
		if e.waiter != nil {
			t.Fatal("a report was put in line on a machine with room for it")
		}
		defer e.release()
	}
	if d := g.doc(); d.RunningNow != 3 || d.WaitingNow != 0 || d.Waited != 0 {
		t.Errorf("%+v", d)
	}
}

// One that arrives while another waits for memory still waits behind it.
func TestPGMemoryGate_behindTheLine_3804(t *testing.T) {
	g := newTestGate(time.Minute, 0)
	defer gateEnter(t, g, reportRun)()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := gateAsync(ctx, g, reportRun)
	laneWaitFor(t, "the first to wait", func() bool { return g.doc().WaitingNow == 1 })
	second := gateAsync(ctx, g, reportRun)
	laneWaitFor(t, "the second to wait", func() bool { return g.doc().WaitingNow == 2 })
	// Room for one more only: the first in line gets it.
	g.mem.Store(&pgMemoryNow{Available: 2*g.per + g.reserve})
	laneGotIn(t, "the first in line", first)
	laneNotYet(t, "the second, with no room", second)
}

// A report the memory's line holds while every turn is taken leaves the
// line and waits for a turn: it is not charged memory for that wait, and it
// takes its turn before a statement that has not had one.
func TestPGCopyLanes_noMemoryChargedWithoutATurn_3804(t *testing.T) {
	l := newTestLanes(3, sqlsandbox.NoMaxWait, 9) // two turns
	g := newTestGate(time.Minute, 0)
	l.memory = g.pgMemoryGate
	a, err := l.place(context.Background(), reportRun)
	if err != nil {
		t.Fatal(err)
	}
	placed := func() chan laneEntered {
		ch := make(chan laneEntered, 1)
		go func() {
			r, err := l.place(context.Background(), reportRun)
			ch <- laneEntered{r, err}
		}()
		return ch
	}
	c := placed()
	laneWaitFor(t, "one to wait for memory", func() bool { return g.doc().WaitingNow == 1 })
	d := placed()
	laneWaitFor(t, "two to wait for memory", func() bool { return g.doc().WaitingNow == 2 && l.numbers().LongAdmitted == 1 })

	// Room for any number: the first in line runs beside a, and the second
	// has no turn to run on.
	g.mem.Store(&pgMemoryNow{Available: 1 << 40})
	cDone := laneGotIn(t, "the first that waited", c)
	laneWaitFor(t, "the second to wait for a turn", func() bool { return l.numbers().LongWaiting == 1 })
	if d, n := g.doc(), l.numbers(); d.RunningNow != 2 || d.WaitingNow != 0 || n.LongAdmitted != 2 {
		t.Fatalf("a report that waits for a turn is charged memory, or waits in the memory's line: %+v %+v", d, n)
	}
	// A long statement that arrives now waits behind it.
	late := make(chan laneEntered, 1)
	go func() {
		r, err := l.place(context.Background(), longRun)
		late <- laneEntered{r, err}
	}()
	laneWaitFor(t, "a later statement to wait", func() bool { return l.numbers().LongWaiting == 2 })
	laneNotYet(t, "the report, every turn taken", d)
	a()
	dDone := laneGotIn(t, "the report, a turn free", d)
	laneNotYet(t, "the later statement, before the report", late)
	if d, n := g.doc(), l.numbers(); d.RunningNow != 2 || n.LongAdmitted != 2 || n.LongWaiting != 1 {
		t.Errorf("%+v %+v", d, n)
	}
	cDone()
	laneGotIn(t, "the later statement", late)()
	dDone()
	if d, n := g.doc(), l.numbers(); d.RunningNow != 0 || d.WaitingNow != 0 || d.NoMemory != 0 || n.LongAdmitted != 0 || n.LongWaiting != 0 {
		t.Errorf("at the end: %+v %+v", d, n)
	}
}

// The time in the memory's line is one wait however many times a report
// comes back to it.
func TestPGMemoryGate_waitAddsUp_3804(t *testing.T) {
	g := newTestGate(200*time.Millisecond, 0)
	defer gateEnter(t, g, reportRun)()
	spent := 150 * time.Millisecond
	start := time.Now()
	_, err := g.awaitTurns(context.Background(), reportRun, g.lined(), 4, &spent)
	var none *pgshim.NoMemoryError
	if !errors.As(err, &none) {
		t.Fatalf("%v, want NoMemoryError", err)
	}
	if took := time.Since(start); took > 150*time.Millisecond {
		t.Errorf("waited %v more with 50ms of its wait left", took)
	}
	if none.Waited < 190*time.Millisecond || spent < 190*time.Millisecond {
		t.Errorf("waited %v, spent %v: the earlier wait is not counted", none.Waited, spent)
	}
}

// Many clients, few workers, a machine with room: every report waits its
// turn and runs on the copy, none waits for memory, none goes to its
// source, and no more are charged memory than there are turns.
func TestPGCopyLanes_pastTheCeilingNoneWaitsForMemory_3804(t *testing.T) {
	const turns, clients, each = 4, 64, 20
	l := newTestLanes(turns+1, sqlsandbox.NoMaxWait, 4096)
	g := newTestGate(50*time.Millisecond, 1<<40)
	l.memory = g.pgMemoryGate
	read := g.read
	g.read = func() (pgMemoryNow, error) {
		// Reading the machine's memory takes a moment (every /proc/<pid>).
		time.Sleep(200 * time.Microsecond)
		return read()
	}
	var most atomic.Int32
	var wg sync.WaitGroup
	errs := make(chan error, clients*each)
	for range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				release, err := l.place(context.Background(), reportRun)
				if err != nil {
					errs <- err
					continue
				}
				if h := int32(g.doc().RunningNow); h > most.Load() {
					most.Store(h)
				}
				time.Sleep(500 * time.Microsecond)
				release()
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("a report was not placed: %v", err)
	}
	d := g.doc()
	if d.Waited != 0 || d.NoMemory != 0 || d.Admitted != clients*each {
		t.Errorf("reports waited for memory on a machine with room: %+v", d)
	}
	if most.Load() > turns {
		t.Errorf("%d reports charged memory at once, with %d turns", most.Load(), turns)
	}
}

// pausedCtx is a context whose Err waits in pause first: a report stopped
// where it asks whether its client left.
type pausedCtx struct {
	context.Context
	pause func()
}

func (c pausedCtx) Err() error {
	c.pause()
	return c.Context.Err()
}

// A report that got memory and is on its way to its turn is not passed by
// the one behind it in the memory's line (#3893): that one took the free
// turn and memory beside it, and the first waited for a turn charged memory,
// one report more charged than there are turns.
func TestPGCopyLanes_onItsWayToATurnNotPassed_3893(t *testing.T) {
	l := newTestLanes(3, sqlsandbox.NoMaxWait, 9) // two turns
	g := newTestGate(time.Minute, 0)
	l.memory = g.pgMemoryGate
	a, err := l.place(context.Background(), reportRun)
	if err != nil {
		t.Fatal(err)
	}
	// c stops once it has memory, before it asks for its turn again.
	stopped, goOn := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cCtx := pausedCtx{context.Background(), func() {
		if g.doc().RunningNow < 2 {
			return
		}
		once.Do(func() { close(stopped) })
		<-goOn
	}}
	placed := func(ctx context.Context) chan laneEntered {
		ch := make(chan laneEntered, 1)
		go func() {
			r, err := l.place(ctx, reportRun)
			ch <- laneEntered{r, err}
		}()
		return ch
	}
	c := placed(cCtx)
	laneWaitFor(t, "one to wait for memory", func() bool { return g.doc().WaitingNow == 1 })
	d := placed(context.Background())
	laneWaitFor(t, "two to wait for memory", func() bool { return g.doc().WaitingNow == 2 && l.numbers().LongAdmitted == 1 })

	g.mem.Store(&pgMemoryNow{Available: 1 << 40})
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the first that waited was not given memory")
	}
	laneNotYet(t, "the second, the first on its way to the free turn", d)
	if d, n := g.doc(), l.numbers(); d.RunningNow != 2 || n.LongAdmitted != 1 {
		t.Fatalf("the second passed the first: %+v %+v", d, n)
	}
	close(goOn)
	cDone := laneGotIn(t, "the first that waited", c)
	laneWaitFor(t, "the second to wait for a turn", func() bool { return l.numbers().LongWaiting == 1 })
	if d, n := g.doc(), l.numbers(); d.RunningNow != 2 || d.WaitingNow != 0 || n.LongAdmitted != 2 {
		t.Fatalf("%+v %+v", d, n)
	}
	a()
	dDone := laneGotIn(t, "the second, a turn free", d)
	cDone()
	dDone()
	if d, n := g.doc(), l.numbers(); d.RunningNow != 0 || d.WaitingNow != 0 || d.NoMemory != 0 || n.LongAdmitted != 0 || n.LongWaiting != 0 {
		t.Errorf("at the end: %+v %+v", d, n)
	}
}

// A report that found a turn free, and is let in after another took it, is
// not given memory (#3893): it leaves the memory's line for a turn as one
// that found every turn taken does.
func TestPGCopyLanes_turnTakenWhileItLooked_3893(t *testing.T) {
	l := newTestLanes(3, sqlsandbox.NoMaxWait, 9) // two turns
	g := newTestGate(time.Minute, 0)
	l.memory = g.pgMemoryGate
	a, err := l.place(context.Background(), reportRun)
	if err != nil {
		t.Fatal(err)
	}
	// The next look at the machine's memory, once armed, stops until goOn.
	var armed atomic.Bool
	looking, goOn := make(chan struct{}), make(chan struct{})
	read := g.read
	g.read = func() (pgMemoryNow, error) {
		if armed.CompareAndSwap(true, false) {
			close(looking)
			<-goOn
		}
		return read()
	}
	d := make(chan laneEntered, 1)
	go func() {
		r, err := l.place(context.Background(), reportRun)
		d <- laneEntered{r, err}
	}()
	laneWaitFor(t, "one to wait for memory", func() bool { return g.doc().WaitingNow == 1 && l.numbers().LongAdmitted == 1 })
	armed.Store(true)
	select {
	case <-looking:
	case <-time.After(5 * time.Second):
		t.Fatal("the report that waits did not look at the memory")
	}
	// While it looks, with one turn free, another report gets in on that
	// turn: one whose wait ran out, with no source to go to.
	other, err := l.enter(context.Background(), reportRun)
	if err != nil {
		t.Fatal(err)
	}
	if !g.giveUp(g.lined(), false) {
		t.Fatal("a report with no source was not let in")
	}
	g.mem.Store(&pgMemoryNow{Available: 1 << 40})
	close(goOn)
	laneWaitFor(t, "the report to wait for a turn", func() bool { return l.numbers().LongWaiting == 1 })
	if d, n := g.doc(), l.numbers(); d.RunningNow != 2 || d.WaitingNow != 0 || n.LongAdmitted != 2 {
		t.Fatalf("a report that waits for a turn is charged memory: %+v %+v", d, n)
	}
	a()
	dDone := laneGotIn(t, "the report, a turn free", d)
	if d := g.doc(); d.RunningNow != 2 {
		t.Errorf("%+v", d)
	}
	dDone()
	other()
	g.releaser(&g.held)()
	if d, n := g.doc(), l.numbers(); d.RunningNow != 0 || d.WaitingNow != 0 || d.NoMemory != 0 || n.LongAdmitted != 0 || n.LongWaiting != 0 {
		t.Errorf("at the end: %+v %+v", d, n)
	}
}
