package sqlsandbox

import (
	"slices"
	"time"
)

// Extra slots (#3717). MaxInFlight is worked out from the worst case: every
// statement at the most memory it may take. Most take a fraction of it, so a
// Runner may be given a few slots more, handed out one at a time and only
// while Config.ExtraFits finds room for one more. The first MaxInFlight slots
// never ask, so with no room, or none that can be told, the Runner serves
// what it serves without them.
//
// A statement that waits for room waits in the Runner's one line, under its
// one MaxWait and its one length: it holds nothing meanwhile, keeps its
// place, and takes a freed slot of the first MaxInFlight without asking. A
// Runner that refuses at once (a negative MaxWait) has no line, so it hands
// out no extra slot.

// A statement that starts with extra slots in use gets fewer threads
// (threadsNow), so those running together have about the threads that
// MaxInFlight of them have. Measured on 8 cores with statements that spill:
// four at once of 4 threads each finished 6 to 9 % more than two did, and
// four of 2 threads 40 % more.

// extraMinThreads is the least a statement is left with that way.
const extraMinThreads = 2

// extraRecheck is how often the room is looked at again while a statement
// waits: other processes give memory back too, which nothing here announces.
const extraRecheck = 250 * time.Millisecond

type extraSlots struct {
	most  int
	fits  func(running int) (bool, error)
	every time.Duration
	// look (one place) asks the watcher to look now: a slot was given back
	// or the line changed.
	look chan struct{}
	// Under the Runner's mu: watching is whether watchRoom runs.
	watching bool
	counts   ExtraCounts
}

// ExtraCounts is what the extra slots did since the Runner was built:
// Started statements ran in one, NoRoom looks found no room for one more, and
// Unreadable looks could not tell.
type ExtraCounts struct{ Started, NoRoom, Unreadable uint64 }

// mostLocked is how many statements may run at once with room for all.
func (r *Runner) mostLocked() int { return r.maxInFlight + r.extra.most }

// ExtraState is Config.Extra in effect, and what it did.
func (r *Runner) ExtraState() (most int, counts ExtraCounts) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.extra.most, r.extra.counts
}

// threadsNow is how many threads a statement given n starts with: n, or its
// share of the threads MaxInFlight statements have when more than that run.
// It keeps them until it ends, whoever comes or goes.
func (r *Runner) threadsNow(n int) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.extra.most == 0 || r.inFlight <= r.maxInFlight || n <= extraMinThreads {
		return n
	}
	return max(n*r.maxInFlight/r.inFlight, extraMinThreads)
}

// lookLocked has the room looked at for the statements in line, when there
// are extra slots and any waits.
func (r *Runner) lookLocked() {
	if r.extra.most == 0 || len(r.waiters) == 0 {
		return
	}
	if !r.extra.watching {
		r.extra.watching = true
		go r.watchRoom()
		return
	}
	select {
	case r.extra.look <- struct{}{}:
	default:
	}
}

// watchRoom hands out the extra slots while statements wait, and ends when
// none does. There is one at a time, so each look counts the statements the
// one before let in.
func (r *Runner) watchRoom() {
	tick := time.NewTicker(r.extra.every)
	defer tick.Stop()
	for {
		r.mu.Lock()
		if len(r.waiters) == 0 {
			r.extra.watching = false
			r.mu.Unlock()
			return
		}
		running := r.inFlight
		// A waiter whose own slot is busy has no use for one.
		useful := running < r.mostLocked() && slices.ContainsFunc(r.waiters, func(w *waiter) bool { return w.user == "" || !r.busy[w.user] })
		r.mu.Unlock()
		if useful {
			// Read with no lock held: it takes about a millisecond.
			fits, err := r.extra.fits(running)
			if fits && err == nil {
				r.grantExtra(running)
				continue
			}
			r.mu.Lock()
			if err != nil {
				r.extra.counts.Unreadable++
			} else {
				r.extra.counts.NoRoom++
			}
			r.mu.Unlock()
		}
		select {
		case <-r.extra.look:
		case <-tick.C:
		}
	}
}

// grantExtra hands one slot to the longest waiting statement that can take
// it, the room for it found with running statements beside it. With more of
// them by now it hands out none, and the room is looked at again.
func (r *Runner) grantExtra(running int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.inFlight > running || r.inFlight >= r.mostLocked() {
		return
	}
	for i, w := range r.waiters {
		if !r.takeLocked(w.user) {
			continue
		}
		r.waiters = slices.Delete(r.waiters, i, i+1)
		w.got = true
		close(w.granted)
		r.extra.counts.Started++
		return
	}
}
