package consoleapp

// What the capture status line says about a server whose capture is not
// running as usual (#3537). The metrics a line is made of stop moving when
// capture stops, so on their own a dead capture reads as a quiet one
// (changes=0 errors=0). The supervisor knows the difference.

// captureLineState is the supervisor's word on one source for the status
// line. The zero value is "nothing to add": the line is the usual one.
type captureLineState struct {
	// state is "" for a capture running as usual, "failed" for one whose
	// last run failed and that has not proved progress since (retrying or
	// not), "stopped" for one that is not running on purpose.
	state string
	// reason is the failure, as the web interface shows it.
	reason   string
	retrying bool
	// failures counts the runs of this capture that failed since it was
	// started; the line adds the ones of its interval to errors.
	failures uint64
}

// captureLine is the job's word for the status line. A retry sets the job
// back to pending with no error, so the failure is read from failReason,
// which only progress clears: a capture is healthy again when it records,
// not when it tries.
func (j *monitorJob) captureLine() captureLineState {
	j.mu.Lock()
	defer j.mu.Unlock()
	l := captureLineState{failures: j.failures}
	switch {
	case j.state == "stopped":
		l.state = "stopped"
	case j.failReason != "":
		l.state, l.reason = "failed", j.failReason
		// Pending after a failure is the retry itself.
		l.retrying = j.state != "failed" || j.retrying
	}
	return l
}

// captureLine answers for the source labelled id: its job when it runs one,
// "stopped" for a server of the registry it does not run (stopped by the
// operator, or never started), and nothing for a source that is not one of
// its servers (watch's own --source-dsn stream). It holds m.mu only to find
// the job, never together with the job's own lock.
func (m *monitorSupervisor) captureLine(id string) captureLineState {
	m.mu.Lock()
	job, ok := m.jobs[id]
	m.mu.Unlock()
	if ok {
		return job.captureLine()
	}
	if m.registry != nil {
		if _, found := m.registry.Get(id); found {
			return captureLineState{state: "stopped"}
		}
	}
	return captureLineState{}
}
