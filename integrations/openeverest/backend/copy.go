package main

import (
	"context"
	"log"
	"strings"
)

// The states of the copy reports read, as the tab shows them.
const (
	// copyNone: DBTrail records the database and holds no copy of it.
	copyNone = "none"
	// copyReading: a full read of the database is running.
	copyReading = "reading"
	// copyReady: a copy exists.
	copyReady = "ready"
	// copyFailed: the last full read failed.
	copyFailed = "failed"
	// copyUnknown: DBTrail did not say. The tab then shows what it showed
	// before it read the copy's state, the connection line included.
	copyUnknown = "unknown"
)

// firstRunSnapshotStep is the name DBTrail gives the snapshot step of its
// first-run list (backupStepName, internal/console/firstrun.go).
const firstRunSnapshotStep = "Take the first full DB snapshot"

// firstRunCouldNotCheck starts the text DBTrail adds to that step when it
// could not read its snapshot folders (withCheckError): then "waiting" does
// not mean there is no copy.
const firstRunCouldNotCheck = "Could not check for an existing snapshot"

// maxCopyText bounds a text of DBTrail's the tab shows on one line.
const maxCopyText = 300

// copyView is the state of the copy that reports read, for the one server
// that records the instance.
//
// No text of DBTrail's that can name a table reaches it: not last_error, not
// failure.summary (the first line of that same error, refusalSummary in
// consoleapp/baseline.go), not left_out_tables. A failure is said in the
// plugin's words, from the cause DBTrail sends as data, with the command
// that shows DBTrail's own message in the DBTrail pod.
type copyView struct {
	State string `json:"state"`
	// Line is DBTrail's progress line while it reads ("" when it sent none).
	// DBTrail builds it from sizes, counts and times only (progressLine,
	// consoleapp/read_progress_3442.go).
	Line string `json:"line,omitempty"`
	// Reason says why a read failed, or why the state is unknown.
	Reason string `json:"reason,omitempty"`
	// Command takes the full read in the DBTrail pod, for "none" and
	// "failed".
	Command string `json:"command,omitempty"`

	// scheduled: the failed read was one DBTrail's backup schedule started.
	scheduled bool
}

// showPortLine says whether the tab shows the connection line beside this
// state of the copy. Not before a copy exists: the port would have nothing
// to answer reports from. Kept when the state is unknown, as before the plugin
// read it, so an older DBTrail loses nothing; and after a failed scheduled
// read, which DBTrail runs on a server that had a copy, and that copy still
// answers.
func showPortLine(c copyView) bool {
	switch c.State {
	case copyReady, copyUnknown:
		return true
	case copyFailed:
		return c.scheduled
	}
	return false
}

// readCopy reads the state of server's copy with the monitoring token. The
// baseline state comes first: it has the progress line, and it is what this
// DBTrail process did. It lives in DBTrail's memory, so after a restart it says
// idle whatever the folders hold: then the first-run list, which reads them,
// says whether a copy exists. A read that fails is logged and gives unknown,
// never an error of the tab.
func (s *server) readCopy(ctx context.Context, id, name string) copyView {
	statusCmd := serverCommand("snapshot status", name)
	b, err := s.dbtrail.baseline(ctx, id)
	if err != nil {
		log.Printf("dbtrail baseline %s: %v", id, err)
	} else if v, ok := copyFromBaseline(b, statusCmd); ok {
		return withCommand(v, name)
	}
	f, ferr := s.dbtrail.firstRun(ctx, id)
	if ferr != nil {
		log.Printf("dbtrail first-run %s: %v", id, ferr)
		return copyView{State: copyUnknown, Reason: unknownReason(err, ferr)}
	}
	return withCommand(copyFromFirstRun(f, statusCmd), name)
}

func withCommand(v copyView, name string) copyView {
	if v.State == copyNone || v.State == copyFailed {
		v.Command = serverCommand("snapshot run", name)
	}
	return v
}

// copyFromBaseline is the state the baseline answer settles, and false when
// it settles none: idle (nothing ran in this process), or a state this plugin
// does not know.
func copyFromBaseline(b baselineState, statusCmd string) (copyView, bool) {
	switch {
	case b.Published || b.State == "succeeded":
		return copyView{State: copyReady}, true
	case b.State == "running":
		v := copyView{State: copyReading}
		if b.Progress != nil {
			v.Line = oneLine(b.Progress.Line)
		}
		return v, true
	case b.State == "failed":
		return copyView{
			State:     copyFailed,
			Reason:    failureReason(b.Failure, b.DiskRefused, statusCmd),
			scheduled: b.Failure != nil && b.Failure.Scheduled,
		}, true
	}
	return copyView{}, false
}

// copyFromFirstRun is the state the first-run list's snapshot step says.
// DBTrail marks it done when its folders hold a copy, whoever made it.
func copyFromFirstRun(f firstRunReport, statusCmd string) copyView {
	if f.CheckError != "" {
		// DBTrail could not read the server's index: it lists no step.
		return copyView{State: copyUnknown, Reason: "DBTrail could not read this server's index to say whether a copy exists."}
	}
	for _, st := range f.Steps {
		if st.Name != firstRunSnapshotStep {
			continue
		}
		switch st.State {
		case "done":
			return copyView{State: copyReady}
		case "running":
			return copyView{State: copyReading}
		case "failed":
			return copyView{
				State:     copyFailed,
				Reason:    failureReason(st.Failure, false, statusCmd),
				scheduled: st.Failure != nil && st.Failure.Scheduled,
			}
		case "waiting":
			if strings.Contains(st.Detail, firstRunCouldNotCheck) || strings.Contains(st.Note, firstRunCouldNotCheck) {
				return copyView{State: copyUnknown, Reason: "DBTrail could not read its snapshot folders to say whether a copy exists."}
			}
			return copyView{State: copyNone}
		}
		break
	}
	// No such step: a PostgreSQL server DBTrail cannot capture yet lists
	// none, and a newer DBTrail may name it otherwise.
	return copyView{State: copyUnknown, Reason: "DBTrail did not say whether a copy exists."}
}

// failureReason says why a full read failed, in the plugin's words. Two
// causes DBTrail sends as data are said with their fix; any other points at
// DBTrail's own message, which can name a table.
func failureReason(f *copyFailure, diskRefused bool, statusCmd string) string {
	switch {
	case f != nil && f.Kind == "missing_permission" && strings.TrimSpace(f.Grant) != "":
		return "The account DBTrail reads the database with lacks a permission the full read needs. Run this on the database: " + oneLine(f.Grant)
	case f != nil && f.Kind == "mydumper_too_old":
		if v := oneLine(f.MinVersion); v != "" {
			return "The full read needs mydumper " + v + " or later in the DBTrail pod."
		}
		return "The full read needs a newer mydumper in the DBTrail pod."
	case diskRefused:
		return "DBTrail's disk has no room for the copy. Give DBTrail's volume more space."
	}
	return "To see why, run " + statusCmd + " in the DBTrail pod."
}

// unknownReason says why the copy's state is unknown, from the two reads'
// errors: a 404 on both is a DBTrail without these routes.
func unknownReason(baselineErr, firstRunErr error) string {
	if answeredStatus(firstRunErr) == 404 && answeredStatus(baselineErr) == 404 {
		return "This DBTrail does not answer whether a copy exists (HTTP 404): it may be older than this plugin."
	}
	return "DBTrail did not answer whether a copy exists."
}

// oneLine is s on one line, cut to maxCopyText characters.
func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > maxCopyText {
		s = string(r[:maxCopyText]) + "..."
	}
	return s
}
