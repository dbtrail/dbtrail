package consoleapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

// How the copy of a server is kept current, as `snapshot run` and `snapshot
// status` say it. Both read GET /api/servers/{id}/backup-schedule, the
// rendering the Snapshots page gets, and say only what it carries: a field an
// older daemon does not send is left out, never guessed.

// ctlNow is the clock the relative times ("2m ago") read. A test pins it.
var ctlNow = time.Now

// scheduleSettleWait bounds how long `snapshot run` waits, once a read ended
// well, for the daemon to start or refuse the schedule a new server gets with
// its first snapshot. The daemon starts it off the read's own path
// (baselineSupervisor.finishDump marks the read succeeded under its lock,
// then hands the server to ActivateDefaultSchedule in a goroutine, which
// writes the registry under the registry's lock), so the first answer after
// "succeeded" can still carry the mark. It takes milliseconds; the bound is
// for a daemon that is stuck.
var scheduleSettleWait = 10 * time.Second

type ctlScheduleRun struct {
	Method       string `json:"method"`
	Why          string `json:"why"`
	StartedAt    string `json:"started_at"`
	FinishedAt   string `json:"finished_at"`
	OK           bool   `json:"ok"`
	Error        string `json:"error"`
	Published    bool   `json:"published"`
	SnapshotTime string `json:"snapshot_time"`
	Tables       int    `json:"tables"`
}

type ctlScheduleSkip struct {
	At     string `json:"at"`
	Reason string `json:"reason"`
}

// ctlSchedule is the daemon's backupScheduleDTO, as far as these commands
// read it.
type ctlSchedule struct {
	Every              string           `json:"every"`
	At                 string           `json:"at"`
	Runnable           bool             `json:"runnable"`
	Reason             string           `json:"reason"`
	NextRun            string           `json:"next_run"`
	NextMethod         string           `json:"next_method"`
	NextMethodWhy      string           `json:"next_method_why"`
	NextMethodWhyCode  string           `json:"next_method_why_code"`
	NextMethodError    string           `json:"next_method_error"`
	FullReadsBetween   string           `json:"full_reads_between"`
	FullReadWaiting    bool             `json:"full_read_waiting"`
	FullReadWaitingFor string           `json:"full_read_waiting_for"`
	FullReadWaitingWhy string           `json:"full_read_waiting_why"`
	Running            bool             `json:"running"`
	HistoryUnavailable bool             `json:"history_unavailable"`
	LastRun            *ctlScheduleRun  `json:"last_run"`
	LastSkipped        *ctlScheduleSkip `json:"last_skipped"`
}

type ctlScheduleState struct {
	Schedule       *ctlSchedule `json:"schedule"`
	DefaultOnFirst bool         `json:"default_on_first"`
	DefaultEvery   string       `json:"default_every"`
}

// errScheduleNotServed: the daemon is older than the route. It has the PUT
// and DELETE at the same path, so its router answers 405, not 404.
var errScheduleNotServed = errors.New("this DBTrail does not say how its copies are updated")

// isForbidden: DBTrail refused to show what was asked (403), such as the
// schedule under an access-control profile.
func isForbidden(err error) bool {
	var apiErr *ctlAPIError
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusForbidden
}

func readSchedule(ctx context.Context, c *ctlClient, id string) (ctlScheduleState, error) {
	var raw map[string]json.RawMessage
	err := c.do(ctx, http.MethodGet, "/api/servers/"+id+scheduleRouteSuffix, nil, &raw)
	var apiErr *ctlAPIError
	if errors.As(err, &apiErr) && apiErr.Status == http.StatusMethodNotAllowed {
		return ctlScheduleState{}, errScheduleNotServed
	}
	if err != nil {
		return ctlScheduleState{}, err
	}
	// The key is always there, null for no schedule. An answer without it
	// (an empty body, something that is not DBTrail) says nothing, and must
	// not read as "no schedule": that would advise making one.
	if _, ok := raw["schedule"]; !ok {
		return ctlScheduleState{}, errors.New("DBTrail answered without saying whether the copy has an update schedule")
	}
	var st ctlScheduleState
	if err := remarshal(raw, &st); err != nil {
		return ctlScheduleState{}, err
	}
	return st, nil
}

// remarshal decodes an answer already split into its keys.
func remarshal(raw map[string]json.RawMessage, out any) error {
	data, err := json.Marshal(raw)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("the update schedule DBTrail answered cannot be read: %w", err)
	}
	return nil
}

// scheduleAfterRead reads the schedule once a read ended well, waiting while
// the default one is still to be started or refused. Still pending when the
// wait ends (or the wait is stopped), it returns the pending answer: the
// caller then promises nothing.
func scheduleAfterRead(ctx context.Context, c *ctlClient, id string) (ctlScheduleState, error) {
	deadline := time.Now().Add(scheduleSettleWait)
	for {
		st, err := readSchedule(ctx, c, id)
		if err != nil || st.Schedule != nil || !st.DefaultOnFirst {
			return st, err
		}
		if !time.Now().Before(deadline) {
			return st, nil
		}
		select {
		case <-ctx.Done():
			return st, nil
		case <-time.After(snapshotPoll):
		}
	}
}

// yourDatabase names the database a server copies, in its own family's word:
// a PostgreSQL user never reads "MySQL".
func yourDatabase(flavor string) string {
	switch flavor {
	case console.FlavorPostgres:
		return "your PostgreSQL"
	case console.FlavorMariaDB:
		return "your MariaDB"
	default:
		return "your MySQL"
	}
}

// sentence ends s with a full stop unless it ends a sentence already (a
// daemon reason often does).
func sentence(s string) string {
	s = strings.TrimSpace(s)
	if s == "" || strings.HasSuffix(s, ".") || strings.HasSuffix(s, "!") || strings.HasSuffix(s, "?") {
		return s
	}
	return s + "."
}

func orNoReason(s string) string {
	if strings.TrimSpace(s) == "" {
		return "DBTrail gave no reason; its log has it"
	}
	return s
}

// portAnswersFresh says whether the SQL port answers server s (answered)
// and whether in fresh mode, by the rule `server list` shows (ctlServer.mode):
// the server DBTrail was started with is fast, one with no source is not
// answered, any other has its saved choice or the default. It is the saved
// mode, not what the router applies: SQL_FRESH in the compose .env overrides
// it for every server, and only `port mode` reads that.
func portAnswersFresh(s ctlServer) (answered, fresh bool) {
	switch {
	case s.Kind == "ephemeral":
		return true, false
	case !s.HasSource:
		return false, false
	}
	return true, s.SQLFresh
}

// answersAgeLine says how old the port's answers for server s are (#3563):
// in fresh mode they include the changes captured since the last update, so
// the schedule is not their age; in fast mode it is. "" for a server the
// port does not answer.
func answersAgeLine(s ctlServer) string {
	answered, fresh := portAnswersFresh(s)
	switch {
	case !answered:
		return ""
	case !fresh:
		return "Answers are as old as its last update: this server answers in fast mode."
	case s.Flavor == console.FlavorPostgres:
		// The PostgreSQL port has no SHOW WARNINGS: the age of the last
		// answer is a row of its status statement.
		return "Answers include the changes captured since then. SHOW dbtrail.router_status says how old the last one was."
	}
	return "Answers include the changes captured since then and say how old they are (SHOW WARNINGS)."
}

// scheduleDoneLine is the line `snapshot run` prints after a read that ended
// well: how the copy is kept current from now on, and how old the port's
// answers are.
func scheduleDoneLine(s ctlServer, st ctlScheduleState, err error) string {
	name, db := s.Name, yourDatabase(s.Flavor)
	switch {
	case errors.Is(err, errScheduleNotServed):
		return "Whether it is updated by itself is on the " + console.PageSnapshots + " page."
	case isForbidden(err):
		return "Whether it is updated by itself is not shown here: " + sentence(err.Error())
	case err != nil:
		return fmt.Sprintf("Whether it is updated by itself could not be read: %s\nSee it:  %sbintrail-console snapshot status %s", sentence(err.Error()), sudoPrefix(), name)
	case st.Schedule == nil && st.DefaultOnFirst:
		return "Whether it is updated by itself is not settled yet. See:  " + sudoPrefix() + "bintrail-console snapshot status " + name
	case st.Schedule == nil:
		return fmt.Sprintf("It is not updated by itself. To update it from the recorded changes, with no load on %s:  %sbintrail-console snapshot schedule %s --every %s",
			db, sudoPrefix(), name, console.DefaultBackupEvery)
	}
	sc := st.Schedule
	every := everyWords(sc.Every)
	answers := answersAgeLine(s)
	if answers != "" {
		answers += "\n"
	}
	switch {
	case !sc.Runnable:
		return fmt.Sprintf("It has an update every %s that this DBTrail does not run: %s", every, sentence(orNoReason(sc.Reason)))
	case sc.NextMethodError != "":
		return fmt.Sprintf("It is set to update every %s, and the next update cannot start: %s", every, sentence(sc.NextMethodError))
	case sc.NextMethod == console.BackupMethodFull:
		why := "."
		if w := strings.TrimSpace(sc.NextMethodWhy); w != "" {
			why = ": " + sentence(w)
		}
		return fmt.Sprintf("%sIt is updated every %s. The next update reads every table of %s again%s", answers, every, db, why)
	}
	// In fresh mode the schedule is when the files are rewritten, not how
	// old an answer is: said alone, "updated every 5 minutes" read as
	// answers 5 minutes old (#3563).
	if _, fresh := portAnswersFresh(s); fresh {
		return fmt.Sprintf("%sThe files are rewritten every %s, with no load on %s.", answers, every, db)
	}
	return fmt.Sprintf("%sIt is updated from the recorded changes every %s, with no load on %s.", answers, every, db)
}

// scheduleStatusText is what `snapshot status` adds to the last read: the
// schedule, its last run and its next one.
func scheduleStatusText(name string, st ctlScheduleState, now time.Time) string {
	var b strings.Builder
	sc := st.Schedule
	if sc == nil {
		if st.DefaultOnFirst {
			every := strings.TrimSpace(st.DefaultEvery)
			if every == "" {
				every = console.DefaultBackupEvery
			}
			fmt.Fprintf(&b, "Updates: every %s, starting when a read of every table ends well.\n", everyWords(every))
		} else {
			fmt.Fprintf(&b, "Updates: none. The copy is not updated by itself. Keep it current:  bintrail-console snapshot schedule %s --every %s\n",
				name, console.DefaultBackupEvery)
		}
		return b.String()
	}
	every := everyWords(sc.Every)
	if sc.Runnable {
		// "From the recorded changes" only where the next run is one: the
		// Next line below would otherwise contradict it.
		if sc.NextMethod == "" || sc.NextMethod == console.BackupMethodRefresh {
			fmt.Fprintf(&b, "Updates: every %s, from the recorded changes.\n", every)
		} else {
			fmt.Fprintf(&b, "Updates: every %s.\n", every)
		}
	} else {
		fmt.Fprintf(&b, "Updates: every %s, and this DBTrail does not run them: %s\n", every, sentence(orNoReason(sc.Reason)))
	}
	if w := strings.TrimSpace(sc.FullReadsBetween); w != "" {
		b.WriteString("  Full reads DBTrail starts on its own: only " + fullReadsWords(w) + ".\n")
	}
	if sc.Running {
		b.WriteString("  An update is running now.\n")
	}
	if sc.HistoryUnavailable {
		b.WriteString("  The run history could not be opened, so runs from before DBTrail started are not shown.\n")
	}
	if r := sc.LastRun; r != nil {
		b.WriteString("  Last update: " + runText(r, now) + "\n")
	} else if !sc.Running && !sc.HistoryUnavailable && sc.LastSkipped == nil {
		b.WriteString("  No scheduled update has run yet.\n")
	}
	if sk := sc.LastSkipped; sk != nil && skipIsNewer(sk.At, sc.LastRun) {
		at := ""
		if sk.At != "" {
			at = sk.At + agoText(now, sk.At) + ": "
		}
		b.WriteString("  Skipped: " + at + sentence(orNoReason(sk.Reason)) + "\n")
	}
	if sc.Runnable {
		if line := nextText(sc, now); line != "" {
			b.WriteString("  " + line + "\n")
		}
		if line := fullReadWaitingText(sc, now); line != "" {
			b.WriteString("  " + line + "\n")
		}
	}
	return b.String()
}

// fullReadsWords is a stored window ("02:00-05:00") in a sentence: "between
// 02:00 and 05:00 UTC". One that does not parse (a newer daemon's grammar)
// is quoted as it is.
func fullReadsWords(w string) string {
	win, err := console.ParseFullReadWindow(w)
	if err != nil || !win.Set {
		return "within " + w + " UTC"
	}
	return win.Words()
}

// fullReadWaitingText says a full read DBTrail chose on its own and its
// window held back (#3441): until when, and why it is needed.
func fullReadWaitingText(sc *ctlSchedule, now time.Time) string {
	if !sc.FullReadWaiting {
		return ""
	}
	window := ""
	if w := strings.TrimSpace(sc.FullReadsBetween); w != "" {
		window = " DBTrail starts full reads on its own only " + fullReadsWords(w) + "."
	}
	why := ""
	if c := strings.TrimSpace(sc.FullReadWaitingWhy); c != "" {
		why = " It is needed because " + sentence(c)
	}
	if sc.FullReadWaitingFor == "" {
		return "A full read is waiting, and no run of this schedule starts inside its window, so it does not start until the window or the schedule changes." + window + why
	}
	at := sc.FullReadWaitingFor
	if t, err := time.Parse(time.RFC3339, at); err == nil {
		at = t.UTC().Format("15:04") + " UTC"
		if t.Sub(now) >= 24*time.Hour {
			at = t.UTC().Format("2006-01-02 15:04") + " UTC"
		}
	}
	return "A full read is waiting for " + at + agoText(now, sc.FullReadWaitingFor) + "." + window + why
}

// runText says one scheduled run: when it ended, how it was made, how it
// ended. A part the daemon did not send is left out.
func runText(r *ctlScheduleRun, now time.Time) string {
	var parts []string
	if at := firstNonEmpty(r.FinishedAt, r.StartedAt); at != "" {
		parts = append(parts, at+agoText(now, at))
	}
	switch r.Method {
	case console.BackupMethodRefresh:
		parts = append(parts, "from the recorded changes")
	case console.BackupMethodFull:
		how := "a full read of every table"
		if w := strings.TrimSpace(r.Why); w != "" {
			how += " (" + strings.TrimSuffix(w, ".") + ")"
		}
		parts = append(parts, how)
	}
	switch {
	case r.OK && r.Tables > 0:
		parts = append(parts, "ended well: "+plural(r.Tables, "table")+".")
	case r.OK:
		parts = append(parts, "ended well.")
	case r.SnapshotTime != "" || r.Published:
		// The one failure that left a snapshot: only sending it failed.
		parts = append(parts, "wrote the snapshot on this machine and could not send it to its S3 location: "+sentence(orNoReason(r.Error)))
	default:
		parts = append(parts, "failed: "+sentence(orNoReason(r.Error)))
	}
	return strings.Join(parts, ", ")
}

// nextText says the next slot and how it will be made, as things stand.
func nextText(sc *ctlSchedule, now time.Time) string {
	if sc.NextRun == "" {
		if sc.NextMethodError != "" {
			return "The next update cannot start as things stand: " + sentence(sc.NextMethodError)
		}
		return ""
	}
	line := "Next update: " + sc.NextRun + agoText(now, sc.NextRun)
	why := strings.TrimSpace(sc.NextMethodWhy)
	switch {
	case sc.NextMethodError != "":
		return line + " cannot start as things stand: " + sentence(sc.NextMethodError)
	case sc.NextMethod == console.BackupMethodSkip && sc.NextMethodWhyCode == console.BackupWhyCodeFullReadWaiting:
		// The line after this one says the wait and why (fullReadWaitingText).
		return line + ", no new snapshot as things stand: the full read it needs waits for its window, and an update cannot stand in for it."
	case sc.NextMethod == console.BackupMethodSkip:
		return line + ", no new snapshot as things stand: " + sentence(orNoReason(why))
	case sc.NextMethod == console.BackupMethodFull:
		if why != "" {
			return line + ", a full read of every table (" + strings.TrimSuffix(why, ".") + ")."
		}
		return line + ", a full read of every table."
	case sc.NextMethod == console.BackupMethodRefresh:
		return line + ", from the recorded changes."
	}
	return line + "."
}

// skipIsNewer: a skipped slot is said when it is the newest fact. The same
// rule as the Snapshots page: at or after the last run's end, because the
// stamps are whole seconds and a skip in the second a run finished is newer.
func skipIsNewer(at string, run *ctlScheduleRun) bool {
	if run == nil || run.FinishedAt == "" {
		return true
	}
	s, serr := time.Parse(time.RFC3339, at)
	f, ferr := time.Parse(time.RFC3339, run.FinishedAt)
	if serr != nil || ferr != nil {
		return at >= run.FinishedAt
	}
	return !s.Before(f)
}

func firstNonEmpty(s ...string) string {
	for _, v := range s {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// agoText is " (2 minutes ago)" or " (in 3 minutes)" for an RFC3339 instant, "" for one
// that does not parse.
func agoText(now time.Time, at string) string {
	t, err := time.Parse(time.RFC3339, at)
	if err != nil {
		return ""
	}
	d := now.Sub(t)
	future := d < 0
	if future {
		d = -d
	}
	var span string
	switch {
	case d < time.Minute:
		span = "less than a minute"
	case d < time.Hour:
		span = plural(int(d/time.Minute), "minute")
	case d < 48*time.Hour:
		span = plural(int(d/time.Hour), "hour")
	default:
		span = plural(int(d/(24*time.Hour)), "day")
	}
	if future {
		return " (in " + span + ")"
	}
	return " (" + span + " ago)"
}
