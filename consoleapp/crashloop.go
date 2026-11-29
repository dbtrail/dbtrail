package consoleapp

import (
	"sync/atomic"
	"time"
)

// crashLoopPolicy is the restart policy shared by the supervised registry
// sources (monitorSupervisor.run) and the daemon's main source
// (runMainStreamWithWriteDeadlineRetry): exponential backoff plus a circuit
// breaker, in ONE implementation so the two cannot drift apart. It holds no
// clock of its own — callers pass when the run started STREAMING and the current
// time — so the arithmetic is testable at real constants without sleeping
// through them.
type crashLoopPolicy struct {
	attempt int
	// since is the first FAILURE of the current loop; zero means not looping.
	since time.Time
}

// failed records one failed run and returns how long to wait before restarting,
// how long the current loop has been going, and whether to stop retrying.
//
// streamed is when the run started capturing: its first checkpoint or batch
// written, which streamrun reports only from the stream loop, after the
// resume cleanup and StartSync. Zero means the run never got there.
func (p *crashLoopPolicy) failed(streamed, now time.Time) (delay, looping time.Duration, giveUp bool) {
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
	if !streamed.IsZero() && now.Sub(streamed) > monitorHealthyReset {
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

// streamClock records when one run of a stream started capturing, for
// crashLoopPolicy.failed. The hooks that mark it fire on the stream's own
// goroutine; the restart loop reads it after the run returned.
type streamClock struct{ at atomic.Int64 }

// mark records the first call of the run; later calls change nothing.
func (c *streamClock) mark() { c.at.CompareAndSwap(0, time.Now().UnixNano()) }

// since is when the run started capturing; zero if it never did.
func (c *streamClock) since() time.Time {
	if ns := c.at.Load(); ns != 0 {
		return time.Unix(0, ns)
	}
	return time.Time{}
}

// reset starts a new run.
func (c *streamClock) reset() { c.at.Store(0) }
