package consoleapp

import (
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/streamrun"
)

// The status line's word on watch's main source, the one `watch
// --source-dsn` (compose's SOURCE_DSN) streams itself. The supervisor has a
// job for every server of the list and answers for it (captureLine, #3537,
// #3549); the main source is no job, so it had no word: a source that was
// down, or a stream restarting after an index write deadline, read as a
// quiet capture. mainSourceLine is that word, fed by the main stream's hooks
// and its restart loop, and asked by the status logger for the main source's
// id only.

// mainSourceStatus is the main source's line while `watch --source-dsn` runs
// one, nil otherwise. Set once, before the main stream and the status log
// start; runMainStreamWithWriteDeadlineRetry reports its restarts to it.
var mainSourceStatus *mainSourceLine

// mainSourceLine holds what the status line says about the main source. mu
// guards every field; it is never held while calling anything else.
type mainSourceLine struct {
	mu sync.Mutex
	// id is the label the main stream's metrics carry (OnMetricsSource), ""
	// until the stream has one. The line answers for that id only.
	id string
	// failReason is the last failure of a run, kept through the restart until
	// the stream proves progress again; retrying says the loop will restart.
	failReason string
	retrying   bool
	// lostSince and lostReason: the running stream is cut off from its source
	// (OnSourceLost); cleared by progress and by a failed run.
	lostSince  time.Time
	lostReason string
	// failures counts the failed runs and the outages, each once.
	failures uint64
}

func (l *mainSourceLine) setID(id string) {
	l.mu.Lock()
	l.id = id
	l.mu.Unlock()
}

// ID is the main stream's metrics label, "" before it has one.
func (l *mainSourceLine) ID() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.id
}

// progress: the stream received and saved. A capture is healthy again when it
// saves progress, not when it tries.
func (l *mainSourceLine) progress() {
	l.mu.Lock()
	l.failReason, l.retrying = "", false
	l.lostSince, l.lostReason = time.Time{}, ""
	l.mu.Unlock()
}

// sourceLost is OnSourceLost: the first report of an outage counts once.
func (l *mainSourceLine) sourceLost(since time.Time, reason string) {
	l.mu.Lock()
	if l.lostSince.IsZero() {
		l.failures++
	}
	l.lostSince, l.lostReason = since.UTC(), reason
	l.mu.Unlock()
}

// runEnded: the main stream returned without a restart (the daemon stops,
// or it lost the capture lock and waits to take it back, for as long as
// another process captures). Its outage was the running stream's: the line
// must not go on saying "no data from the source … (retrying)" while
// nothing runs. A failed run's error stays, as it does through a restart.
func (l *mainSourceLine) runEnded() {
	l.mu.Lock()
	l.lostSince, l.lostReason = time.Time{}, ""
	l.mu.Unlock()
}

// failed records a run that ended with err (already scrubbed). The run that
// was cut off from its source is over, so its outage is too.
func (l *mainSourceLine) failed(err string, retrying bool) {
	l.mu.Lock()
	l.failReason, l.retrying = err, retrying
	l.lostSince, l.lostReason = time.Time{}, ""
	l.failures++
	l.mu.Unlock()
}

// line is the word for the status line, as captureLine is for a job: the
// running stream's outage first, then a failed run's error.
func (l *mainSourceLine) line(now time.Time) captureLineState {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := captureLineState{failures: l.failures}
	switch {
	case !l.lostSince.IsZero():
		s.state, s.retrying, s.reason = "failed", true, sourceLostText(l.lostSince, l.lostReason, now)
	case l.failReason != "":
		s.state, s.retrying, s.reason = "failed", l.retrying, l.failReason
	}
	return s
}

// withMainSourceLine returns a copy of hooks that also feeds l; the caller's
// hooks still run. nil l returns hooks unchanged.
func withMainSourceLine(hooks *streamrun.Hooks, l *mainSourceLine) *streamrun.Hooks {
	if l == nil {
		return hooks
	}
	h := streamrun.Hooks{}
	if hooks != nil {
		h = *hooks
	}
	onCheckpoint, onIndexed, onLost, onLabel := h.OnCheckpoint, h.OnIndexed, h.OnSourceLost, h.OnMetricsSource
	h.OnCheckpoint = func() {
		l.progress()
		if onCheckpoint != nil {
			onCheckpoint()
		}
	}
	h.OnIndexed = func(n int64) {
		l.progress()
		if onIndexed != nil {
			onIndexed(n)
		}
	}
	h.OnSourceLost = func(since time.Time, reason string) {
		l.sourceLost(since, reason)
		if onLost != nil {
			onLost(since, reason)
		}
	}
	h.OnMetricsSource = func(label string) {
		l.setID(label)
		if onLabel != nil {
			onLabel(label)
		}
	}
	return &h
}

// captureLineWithMain answers for main's id from main, and for every other id
// from state (the supervisor). ids gets main's id added once it has one.
func captureLineWithMain(state func(string) captureLineState, ids func() []string, main *mainSourceLine) (func(string) captureLineState, func() []string) {
	if main == nil {
		return state, ids
	}
	return func(id string) captureLineState {
			if id != "" && id == main.ID() {
				return main.line(time.Now())
			}
			return state(id)
		}, func() []string {
			out := ids()
			if id := main.ID(); id != "" {
				out = append(out, id)
			}
			return out
		}
}
