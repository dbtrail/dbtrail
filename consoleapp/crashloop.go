package consoleapp

import (
	"sync"
	"time"
)

// crashLoopPolicy is the restart policy shared by the supervised registry
// sources (monitorSupervisor.run) and the daemon's main source
// (runMainStreamWithWriteDeadlineRetry): exponential backoff plus a circuit
// breaker, in ONE implementation so the two cannot drift apart. It holds no
// clock of its own — callers pass how long the run STREAMED and the current time
// — so the arithmetic is testable at real constants without sleeping through
// them.
type crashLoopPolicy struct {
	attempt int
	// since is the first FAILURE of the current loop; zero means not looping.
	since time.Time
}

// failed records one failed run and returns how long to wait before restarting,
// how long the current loop has been going, and whether to stop retrying.
//
// streamedFor is the longest a pass of the run captured without a break
// (streamClock.streamedFor): from its first checkpoint or batch written, which
// streamrun reports only from the stream loop, after the resume cleanup and
// StartSync, to the end of that pass. Zero means no pass got there.
func (p *crashLoopPolicy) failed(streamedFor time.Duration, now time.Time) (delay, looping time.Duration, giveUp bool) {
	// A run that streamed for longer than monitorHealthyReset was not part of a
	// crash loop, so it clears both the backoff and the breaker clock.
	//
	// Measured from when it started STREAMING, never from when it was launched.
	// A start can spend up to --cleanup-wait-timeout (an hour by default)
	// waiting for an earlier run's statements before it captures anything;
	// counting that wait as healthy uptime reset the breaker on every attempt,
	// so a start that could never stream retried forever and the breaker never
	// tripped. A run that never streamed never resets.
	//
	// A source that flaps SLOWLY therefore restarts indefinitely. That is
	// deliberate, not an oversight, and TestMonitorRun_healthyRunResetsBreaker
	// pins it: across such a cycle capture is up for all but the backoff, and
	// stopping capture outright would be worse than the flap. The breaker exists
	// for a FAST crash loop, where restarting achieves nothing.
	if streamedFor > monitorHealthyReset {
		p.attempt = 0
		p.since = time.Time{}
	}
	if p.since.IsZero() {
		// The FAILURE time, never the run's start.
		//
		// Charging a healthy run's uptime to the breaker made it trip on failure
		// number ONE of any daemon that had been up longer than
		// monitorGiveUpAfter, which is the normal state of a capture daemon: a
		// process up 35 hours reported "gave up after 35h of crash-looping" on its
		// first stall, having restarted nothing. The restart policy therefore did
		// not engage at all in the incident it exists to handle (#1482), and a
		// registry source hit the same wall as a permanent `failed` (#1031).
		p.since = now
	}
	looping = now.Sub(p.since)
	// >= so that a zero threshold still means "trip on the first failure", which
	// is how the breaker's own tests express "immediately".
	if looping >= monitorGiveUpAfter {
		return 0, looping, true
	}
	// Advance the backoff only while it is still growing. Past the cap another
	// shift changes nothing, and left unbounded it overflows int64 (at attempt 30
	// for a 15s base) where min() would pick the NEGATIVE value and the backoff
	// would silently become no delay at all.
	shifted := monitorBackoffBase << p.attempt
	if shifted <= 0 || shifted >= monitorBackoffCap {
		return monitorBackoffCap, looping, false
	}
	p.attempt++
	return shifted, looping, false
}

// streamClock measures how long one run of a stream captured, for
// crashLoopPolicy.failed. A run is one call of streamrun.One, which can hold
// several passes: One restarts itself after a transaction cut by a disconnect
// (Hooks.OnRunStart fires on every pass). Each pass is measured from its own
// first checkpoint or batch to its end, and the run counts its LONGEST pass:
//
//   - a pass that streamed for hours and was then cut keeps the run healthy,
//     even when the pass after it fails within minutes (a slow flapper with
//     real streaming restarts forever, on purpose);
//   - a pass that never streamed counts zero, so a pass that waits in the
//     resume cleanup for an hour and fails does not borrow the minute of
//     streaming of the pass before it.
//
// The hooks that feed it fire on the stream's goroutine and the restart loop
// reads it after the run returned, hence the mutex.
type streamClock struct {
	mu   sync.Mutex
	cur  time.Time     // first streaming mark of the current pass; zero if none yet
	best time.Duration // longest streaming of an ended pass of this run
}

// mark records that the current pass is capturing; the first call of a pass
// counts.
func (c *streamClock) mark() {
	c.mu.Lock()
	if c.cur.IsZero() {
		c.cur = time.Now()
	}
	c.mu.Unlock()
}

// endPass closes the current pass at now (One is starting another).
func (c *streamClock) endPass(now time.Time) {
	c.mu.Lock()
	if !c.cur.IsZero() {
		c.best = max(c.best, now.Sub(c.cur))
		c.cur = time.Time{}
	}
	c.mu.Unlock()
}

// streamedFor is the longest pass of the run, the current one counted up to
// now; zero if no pass streamed.
func (c *streamClock) streamedFor(now time.Time) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := c.best
	if !c.cur.IsZero() {
		d = max(d, now.Sub(c.cur))
	}
	return d
}

// reset starts a new run.
func (c *streamClock) reset() {
	c.mu.Lock()
	c.cur, c.best = time.Time{}, 0
	c.mu.Unlock()
}
