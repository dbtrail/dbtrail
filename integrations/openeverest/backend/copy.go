package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"unicode"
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
// first-run list (backupStepName, internal/console/firstrun.go). The core's
// openeverest_contract_test.go pins it.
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
// consoleapp/baseline.go), not left_out_tables, not the copy-job history's
// error, summary, why or skip_reason. A failure is said in the plugin's
// words, from the cause DBTrail sends as data, with the command that shows
// DBTrail's own message in the DBTrail pod.
type copyView struct {
	State string `json:"state"`
	// Line is DBTrail's progress line while it reads ("" when it sent none).
	// DBTrail builds it from sizes, counts and times only (progressLine,
	// consoleapp/read_progress_3442.go).
	Line string `json:"line,omitempty"`
	// Reason says why a read failed, why the state is unknown, or, on a
	// ready copy, that tables were left out of it.
	Reason string `json:"reason,omitempty"`
	// Command takes the full read, for "none" and "failed": kubectl exec
	// into DBTrail's pod (snapshotRunCommand).
	Command string `json:"command,omitempty"`
	// Earlier: while a read runs or after one failed, an earlier copy is
	// there, so reports keep reading that one. EarlierChecked: DBTrail read
	// its snapshot folders and said so itself (snapshot_exists on the
	// first-run list's snapshot step), so Earlier is a fact, true or false.
	// Without it Earlier comes from DBTrail's copy-job history, which only
	// says a run once left a copy. EarlierUnknown: neither could be read, so
	// whether there is one is not known.
	Earlier        bool `json:"earlier,omitempty"`
	EarlierChecked bool `json:"earlier_checked,omitempty"`
	EarlierUnknown bool `json:"earlier_unknown,omitempty"`
	// ReadsOff: DBTrail refuses full reads from its web interface (they are
	// turned off where it starts), so the command would be refused too.
	ReadsOff bool `json:"reads_off,omitempty"`
	// LeftOut counts the tables the last read left out of the copy. Only the
	// count: their names never reach the plugin's answer.
	LeftOut int `json:"left_out,omitempty"`
}

// showPortLine says whether the tab shows the connection line beside this
// state of the copy: once a copy exists; while a read runs or after one
// failed when an earlier copy is there; and when the state is unknown, as
// before the plugin read it, so an older DBTrail loses nothing.
func showPortLine(c copyView) bool {
	switch c.State {
	case copyReady, copyUnknown:
		return true
	case copyReading, copyFailed:
		return c.Earlier
	}
	return false
}

// copyLogs remembers, per server, the last line readCopy logged, so a state
// that stays the same (a DBTrail that refuses one route for good) is logged
// once, not on every status read of every open tab. The zero value is ready.
type copyLogs struct {
	mu   sync.Mutex
	last map[string]string
}

// note logs line about server id's copy unless it is the last one logged.
func (l *copyLogs) note(id, line string) { l.noteAbout("copy", id, line) }

// noteAbout logs line about what of server id unless it is the last one
// logged for it. An empty line logs nothing and forgets the last one, so the
// same line logs again after a change back.
func (l *copyLogs) noteAbout(what, id, line string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.last == nil {
		l.last = map[string]string{}
	}
	if l.last[id] == line {
		return
	}
	l.last[id] = line
	if line == "" {
		return
	}
	log.Printf("dbtrail %s of server %s: %s", what, id, line)
}

// copyReadStarts runs as readCopy starts; a test makes it panic.
var copyReadStarts = func() {}

// readCopy reads the state of server's copy with the monitoring token, all
// its reads within one budget (s.copyBudget). The baseline state comes first:
// it has the progress line, and it is what this DBTrail process did. It lives
// in DBTrail's memory, so after a restart it says idle whatever the folders
// hold: then the first-run list, which reads them, says whether a copy
// exists. While a read runs or after one failed, that list's snapshot step
// also says whether the folders hold an earlier copy (snapshot_exists); when
// it does not say (a DBTrail that does not send the field, folders it could
// not read, a read of the list that failed), the copy-job history says
// whether an earlier run left one. A read that fails gives unknown, never
// an error of the tab; what was set aside is logged once per change.
func (s *server) readCopy(ctx context.Context, id, name string) copyView {
	copyReadStarts()
	budget := s.copyBudget
	if budget <= 0 {
		budget = dbtrailRequestTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	statusCmd := statusCommand(name)
	var notes []string
	v, settled := copyView{}, false
	b, berr := s.dbtrail.baseline(ctx, id)
	switch {
	case berr != nil:
		notes = append(notes, route(id, "baseline")+": "+logText(berr))
	default:
		if v, settled = copyFromBaseline(b, statusCmd); !settled && b.State != "idle" {
			notes = append(notes, route(id, "baseline")+fmt.Sprintf(": state %q, which the plugin does not know", b.State))
		}
	}
	var f firstRunReport
	haveFirstRun := false
	if !settled {
		var ferr error
		f, ferr = s.dbtrail.firstRun(ctx, id)
		haveFirstRun = ferr == nil
		if ferr != nil {
			notes = append(notes, route(id, "first-run")+": "+logText(ferr))
			v = copyView{State: copyUnknown, Reason: unknownReason(berr, ferr)}
		} else {
			var note string
			v, note = copyFromFirstRun(f, statusCmd, answeredStatus(berr) == 403)
			if note != "" {
				notes = append(notes, route(id, "first-run")+": "+note)
			}
		}
	}
	if v.State == copyReading || v.State == copyFailed {
		if !haveFirstRun {
			var ferr error
			if f, ferr = s.dbtrail.firstRun(ctx, id); ferr != nil {
				notes = append(notes, route(id, "first-run")+": "+logText(ferr))
			}
		}
		if exists := snapshotExists(f); exists != nil {
			v.Earlier, v.EarlierChecked = *exists, true
		} else {
			earlier, err := s.dbtrail.earlierCopy(ctx, id)
			if err != nil {
				notes = append(notes, route(id, "copy-jobs")+": "+logText(err))
				v.EarlierUnknown = true
			}
			v.Earlier = earlier
		}
	}
	if (v.State == copyNone && !v.ReadsOff) || v.State == copyFailed {
		v.Command = snapshotRunCommand(s.secretNamespace, s.secretRelease, name)
		if field := unshownField(s.secretNamespace, s.secretRelease, name); field != "" {
			notes = append(notes, "no command to copy: the "+field+" holds a character the tab does not put in a command")
		}
	}
	s.copyLog.note(id, strings.Join(append([]string{"state " + v.State}, notes...), "; "))
	return v
}

// snapshotRunCommand takes a full read of server's copy, from a shell that
// reaches the cluster: kubectl exec into DBTrail's pod (podCommand). It is ""
// when the server's name, the namespace or the release holds a character a
// terminal or a page does not show as itself (unshownField): quoted, such a
// command still runs as built, but it can look like another one, so the tab
// says it in words instead.
func snapshotRunCommand(namespace, release, server string) string {
	if unshownField(namespace, release, server) != "" {
		return ""
	}
	return podCommand(namespace, release, serverCommand("snapshot run", server))
}

// unshownField names the first of namespace, release and server that holds
// an unshown character (unshown), "" when none does.
func unshownField(namespace, release, server string) string {
	return firstUnshown(namedValue{"namespace", namespace}, namedValue{"release", release}, namedValue{"server name", server})
}

// namedValue is a value that goes into a command, with the name the log
// gives it.
type namedValue struct{ name, value string }

// firstUnshown names the first of fields that holds an unshown character,
// "" when none does: every command the tab shows to copy is left out then.
func firstUnshown(fields ...namedValue) string {
	for _, f := range fields {
		if strings.IndexFunc(f.value, unshown) >= 0 {
			return f.name
		}
	}
	return ""
}

// unshown is a character a terminal or a page does not show as itself: a
// control character (a line break, a tab, an escape, DEL, U+0085), a format
// character (the bidi overrides U+202A to U+202E and U+2066 to U+2069, the
// zero-width ones) or a line or paragraph separator (U+2028, U+2029).
func unshown(r rune) bool {
	return unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp)
}

// statusCommand is the command, said in a sentence, that shows the state of
// server's full reads; in words without the name when the name holds an
// unshown character, which the sentence would carry as is.
func statusCommand(server string) string {
	if strings.IndexFunc(server, unshown) >= 0 {
		return "dbtrail snapshot status with this server's name"
	}
	return serverCommand("snapshot status", server)
}

// snapshotExists is what the first-run list's snapshot step says about
// DBTrail's snapshot folders, in any state of the step: whether they hold a
// copy, or nil when it does not say.
func snapshotExists(f firstRunReport) *bool {
	for _, st := range f.Steps {
		if st.Name == firstRunSnapshotStep {
			return st.SnapshotExists
		}
	}
	return nil
}

// copyFromBaseline is the state the baseline answer settles, and false when
// it settles none: idle (nothing ran in this process), or a state this plugin
// does not know.
func copyFromBaseline(b baselineState, statusCmd string) (copyView, bool) {
	switch {
	case b.Published || b.State == "succeeded":
		v := copyView{State: copyReady, LeftOut: len(b.LeftOutTables) + b.LeftOutOmitted}
		if v.LeftOut > 0 {
			v.Reason = fmt.Sprintf("The last full read left %s out of the copy. To see which, run %s in the DBTrail pod.", plural(v.LeftOut, "table"), statusCmd)
		}
		return v, true
	case b.State == "running":
		v := copyView{State: copyReading}
		if b.Progress != nil {
			v.Line = oneLine(b.Progress.Line)
		}
		return v, true
	case b.State == "failed":
		return copyView{State: copyFailed, Reason: failureReason(b.Failure, b.DiskRefused, statusCmd)}, true
	}
	return copyView{}, false
}

// copyFromFirstRun is the state the first-run list's snapshot step says,
// and what it set aside, for the log ("" when nothing). DBTrail marks the
// step done when its folders hold a copy, whoever made it. readsOff: the
// baseline route refused with 403, which DBTrail answers when full reads from
// its web interface are turned off.
func copyFromFirstRun(f firstRunReport, statusCmd string, readsOff bool) (copyView, string) {
	if f.CheckError != "" {
		// DBTrail could not read the server's index: it lists no step. Its
		// text is not logged: DBTrail's own page shows it.
		return copyView{State: copyUnknown, Reason: "DBTrail could not read this server's index to say whether a copy exists."},
			"check_error set: DBTrail could not read the server's index"
	}
	for _, st := range f.Steps {
		if st.Name != firstRunSnapshotStep {
			continue
		}
		switch st.State {
		case "done":
			return copyView{State: copyReady}, ""
		case "running":
			return copyView{State: copyReading}, ""
		case "failed":
			return copyView{State: copyFailed, Reason: failureReason(st.Failure, false, statusCmd)}, ""
		case "waiting":
			if strings.Contains(st.Detail, firstRunCouldNotCheck) || strings.Contains(st.Note, firstRunCouldNotCheck) {
				return copyView{State: copyUnknown, Reason: "DBTrail could not read its snapshot folders to say whether a copy exists."},
					"the snapshot step says DBTrail could not check its snapshot folders"
			}
			return copyView{State: copyNone, ReadsOff: readsOff}, ""
		}
		return copyView{State: copyUnknown, Reason: "DBTrail did not say whether a copy exists."},
			fmt.Sprintf("the snapshot step is in state %q, which the plugin does not know", st.State)
	}
	// No such step: a PostgreSQL server DBTrail cannot capture yet lists
	// none, and a newer DBTrail may name it otherwise.
	return copyView{State: copyUnknown, Reason: "DBTrail did not say whether a copy exists."},
		fmt.Sprintf("no step named %q", firstRunSnapshotStep)
}

// failureReason says why a full read failed, in the plugin's words. Two
// causes DBTrail sends as data are said with their fix; any other points at
// DBTrail's own message, which can name a table.
func failureReason(f *copyFailure, diskRefused bool, statusCmd string) string {
	switch {
	case f != nil && f.Kind == "missing_permission":
		// Shown only whole: a statement cut to fit cannot be run.
		if g := strings.Join(strings.Fields(f.Grant), " "); strings.HasPrefix(g, "GRANT ") && len([]rune(g)) <= maxCopyText {
			return "The account DBTrail reads the database with lacks a permission the full read needs. Run this on the database: " + g
		}
	case f != nil && f.Kind == "mydumper_too_old":
		if v := oneLine(f.MinVersion); v != "" && len(v) < 40 {
			return "The full read needs mydumper " + v + " or later in the DBTrail pod."
		}
		return "The full read needs a newer mydumper in the DBTrail pod."
	case diskRefused:
		return "DBTrail's disk has no room for the copy. Give DBTrail's volume more space."
	}
	return "To see why, run " + statusCmd + " in the DBTrail pod."
}

// unknownReason says why the copy's state is unknown, from the two reads'
// errors, the first-run one last asked.
func unknownReason(baselineErr, firstRunErr error) string {
	if answeredStatus(firstRunErr) == 404 && answeredStatus(baselineErr) == 404 {
		return "DBTrail does not know this server, or has no route for its copy (HTTP 404)."
	}
	var na *notAPIError
	switch {
	case errors.Is(firstRunErr, errPluginTimeout):
		return "DBTrail did not answer in time whether a copy exists."
	case errors.Is(firstRunErr, errDBTrailToken):
		return "DBTrail refused the plugin's monitoring token when asked whether a copy exists."
	case answeredStatus(firstRunErr) != 0:
		return fmt.Sprintf("DBTrail answered HTTP %d when asked whether a copy exists.", answeredStatus(firstRunErr))
	case errors.As(firstRunErr, &na):
		return "DBTrail's answer to whether a copy exists could not be read."
	}
	return "DBTrail did not answer whether a copy exists."
}

// route names a copy read in the log.
func route(id, tail string) string { return "GET /api/servers/" + id + "/" + tail }

// logText is a read's error for the log: its kind, not DBTrail's own
// message, which can name a table, nor the long fix the tab shows.
func logText(err error) string {
	var na *notAPIError
	switch {
	case answeredStatus(err) != 0:
		return fmt.Sprintf("DBTrail answered HTTP %d", answeredStatus(err))
	case errors.Is(err, errDBTrailToken):
		return "DBTrail refused the monitoring token (HTTP 401)"
	case errors.Is(err, errPluginTimeout):
		return "no answer within the plugin's time"
	case errors.As(err, &na):
		return "the answer is not DBTrail's API"
	}
	return err.Error()
}

// oneLine is s on one line, cut to maxCopyText characters.
func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > maxCopyText {
		s = string(r[:maxCopyText]) + "..."
	}
	return s
}

// plural is "1 table" or "3 tables".
func plural(n int, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return fmt.Sprintf("%d %ss", n, word)
}
