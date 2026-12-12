package consoleapp

import (
	"context"
	"sort"
	"time"
)

// What the capture status line says about a server whose capture is not
// running as usual (#3537). The metrics a line is made of stop moving when
// capture stops, so on their own a dead capture reads as a quiet one
// (changes=0 errors=0). The supervisor knows the difference.

// captureLineState is the supervisor's word on one source for the status
// line. The zero value is "nothing to add": the line is the usual one.
type captureLineState struct {
	// state is "" for a capture running as usual, "failed" for one whose
	// last run failed and that has not saved progress since (retrying or
	// not) or whose stream is cut off from its source (#3549), "stopped" for
	// one that is not running on purpose.
	state string
	// reason is the last run's error.
	reason   string
	retrying bool
	// failures counts the runs of this capture that failed since it was
	// started; the line adds the ones of its interval to errors.
	failures uint64
}

// captureLine is the job's word for the status line. A retry sets the job
// back to pending with no error, so the failure is read from failReason,
// which only progress clears: a capture is healthy again when it saves
// progress, not when it tries.
func (j *monitorJob) captureLine() captureLineState {
	j.mu.Lock()
	defer j.mu.Unlock()
	l := captureLineState{failures: j.failures}
	switch {
	case j.state == "stopped":
		l.state = "stopped"
	case j.sourceLostLive():
		// The run goes on while its client reconnects (#3549). Ahead of
		// failReason, which may still hold an earlier run's error (only
		// progress clears it): the line says what the console says.
		l.state, l.retrying = "failed", true
		l.reason = j.sourceLostMessage(time.Now())
	case j.failReason != "":
		l.state, l.reason = "failed", j.failReason
		// Pending after a failure is the retry itself.
		l.retrying = j.state != "failed" || j.retrying
	}
	return l
}

// captureLine answers for the source labelled id: its job when it runs one;
// for a server of the registry it does not run, "stopped" when the operator
// stopped it, and nothing while it is still to be captured (a Start, a
// schema reload or the boot's reconcile is about to run it); and nothing for
// a source that is not one of its capturing servers (watch's own
// --source-dsn stream). It holds m.mu only to find the job, never together
// with the job's own lock.
func (m *monitorSupervisor) captureLine(id string) captureLineState {
	m.mu.Lock()
	job, ok := m.jobs[id]
	m.mu.Unlock()
	if ok {
		return job.captureLine()
	}
	if m.registry != nil {
		if e, found := m.registry.Get(id); found && e.SourceDSN != "" && !e.MonitorDesired {
			return captureLineState{state: "stopped"}
		}
	}
	return captureLineState{}
}

// captureLineIDs lists the sources the supervisor has a word on, whether or
// not their capture ever published a metric: a run that failed before it
// did (the source or the index down at start) has no line otherwise. Every
// job, and every server of the registry that captures from a source.
func (m *monitorSupervisor) captureLineIDs() []string {
	seen := map[string]bool{}
	m.mu.Lock()
	for id := range m.jobs {
		seen[id] = true
	}
	m.mu.Unlock()
	if m.registry != nil {
		for _, e := range m.registry.List() {
			if e.SourceDSN != "" {
				seen[e.ID] = true
			}
		}
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// startCaptureStatusLog writes capture's status line every interval, with
// this supervisor's word on each server.
// watch's main source, which is no job, answers from mainSourceStatus.
func (m *monitorSupervisor) startCaptureStatusLog(ctx context.Context, nameOf func(string) string) {
	state, ids := captureLineWithMain(m.captureLine, m.captureLineIDs, mainSourceStatus)
	startCaptureStatusLog(ctx, nameOf, state, ids)
}
