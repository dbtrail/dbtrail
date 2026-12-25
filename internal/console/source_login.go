package console

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// POST /api/servers/{id}/source-login changes the user and password DBTrail
// connects to a saved source with, and nothing else of the server: the
// address, database, TLS, replication slot, publication and databases stay as
// saved. PUT /api/servers/{id} can do it too, but only on a stopped server,
// and stopping one acknowledges any recorded capture loss.
//
// The order: the checks a start runs, with the new login; the login saved,
// only over the source the checks started from; the capture restarted, when
// it is wanted (MonitorController.RestartCapture, which acknowledges
// nothing). Only a capture the source refuses for its user or permissions
// (MonitorErrSourceLogin) goes back to the previous login, and only while the
// answer waits for it: the usual reason for the change is a password that was
// rotated, and the previous one may no longer work. Any other failure keeps
// the new login, which passed the checks.
//
// Any status other than 200 means nothing was changed. A 200 says which login
// is saved and whether the capture runs, and error_code what went wrong.

// sourceLoginResponse is the answer. Doctor is the report of the checks, as
// POST /api/servers/{id}/monitor/start gives it.
type sourceLoginResponse struct {
	Doctor *DoctorReport `json:"doctor"`
	// Login is the login the server is saved with now: "new", "old", or
	// "other" when somebody edited or removed the server meanwhile.
	Login string `json:"login"`
	// Capturing: the capture runs and reached the source. False with
	// monitor.state "pending" is a capture still starting; the server of a
	// stopped capture stays "stopped".
	Capturing bool          `json:"capturing"`
	Monitor   MonitorStatus `json:"monitor"`
	// ErrorCode says what went wrong, one of the sourceLoginErr* words; ""
	// when nothing did. A program decides on it, never on Error.
	ErrorCode string `json:"error_code,omitempty"`
	// Error is what went wrong, "" when nothing did.
	Error string `json:"error,omitempty"`
	// ForwardingOff: the PostgreSQL port was sending this server's queries to
	// the source as the capture account, on a yes given about the previous
	// user. It is asked again for another user, as with any edit of the source.
	ForwardingOff bool `json:"forwarding_off,omitempty"`
}

const (
	sourceLoginNew   = "new"
	sourceLoginOld   = "old"
	sourceLoginOther = "other"
)

// The error_code of a 200. After a way back it is rolled_back or
// rollback_failed whatever the restart that followed did: the code says what
// happened to the login, and login, capturing and monitor say the rest.
const (
	// A required check failed; nothing was changed.
	sourceLoginErrChecksFailed = "checks_failed"
	// The source refused the new login, and the previous one is saved and
	// restarted.
	sourceLoginErrRolledBack = "rolled_back"
	// The source refused the new login, and the previous one could not be
	// saved back, or capture failed with it too.
	sourceLoginErrRollbackFailed = "rollback_failed"
	// The capture failed for another reason; the new login stays.
	sourceLoginErrRestartFailed = "restart_failed"
	// The stream did not end in time; it starts again by itself.
	sourceLoginErrStillStopping = "still_stopping"
	// The capture waits for its lock on the index; the run that holds it is
	// the one capturing.
	sourceLoginErrLockWaiting = "lock_waiting"
	// The capture had not reached the source when the wait ended.
	sourceLoginErrNotReachedYet = "not_reached_yet"
	// The change ran out of its time while it waited for the capture.
	sourceLoginErrWaitCut = "wait_cut"
)

// The "code" of the refusals a program treats each in its own way: try again,
// read the server again, or ask a person.
const (
	sourceLoginBusy                = "source_login_busy"
	sourceLoginEdited              = "source_login_edited"
	sourceLoginForwardingIsCapture = "source_login_forwarding_is_capture"
	sourceLoginForwardingUser      = "source_login_forwarding_user"
	sourceLoginNotEditable         = "source_login_not_editable"
	sourceLoginUnstorable          = "source_login_unstorable"
	sourceLoginBootServer          = "source_login_boot_server"
	sourceLoginLockWaiting         = "source_login_lock_waiting"
	sourceLoginChecksDidNotRun     = "source_login_checks_did_not_run"
	sourceLoginNotSaved            = "source_login_not_saved"
)

// sourceLoginApplyTimeout bounds the change once the checks passed, and the
// way back on its own. Each has a context of its own: a closed browser must
// not leave the capture stopped.
var sourceLoginApplyTimeout = 60 * time.Second // a variable so a test can shorten it

// How long the answer waits for the restarted capture to reach the source,
// and how long it must then hold. A bad login fails inside it; a longer
// startup step answers as "pending". Variables so a test can shorten them.
var (
	sourceLoginSettle = 8 * time.Second
	sourceLoginHold   = time.Second
)

// errSourceEdited: the source is not the one this change started from.
var errSourceEdited = errors.New("the server's source was edited while the new login was being checked; nothing was changed. Try again")

// handleSourceLogin serves POST /api/servers/{id}/source-login.
func (s *Server) handleSourceLogin(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	registration := authKindFrom(r.Context()) == authKindRegistration
	if registration {
		// One line for every end of a call with this token, refused or not.
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		w = rec
		defer func() {
			status := rec.status
			if !rec.wroteHeader {
				status = 0 // the caller left before an answer
			}
			slog.Info("console: source login change sent with the registration token",
				"actor", registrationTokenActor, "id", id, "status", status)
		}()
	}
	if id == bootServerID {
		writeJSONErrorCode(w, http.StatusConflict,
			"the command-line server is already streamed by this process; its login is the one given on the command line", sourceLoginBootServer)
		return
	}
	if s.monitorCtrl == nil && registration {
		registrationRefused(w, r, http.StatusForbidden, readOnlyConsoleRefusal, reasonRegistrationNeedsWatch, "", id)
		return
	}
	e, ok := s.requireMonitorEntry(w, id)
	if !ok {
		return
	}
	if e.SourceDSN == "" {
		const msg = "this server has no source configured; set the source connection first"
		if registration {
			registrationRefused(w, r, http.StatusBadRequest, msg, reasonRegistrationNoSource, e.Name, e.ID)
		} else {
			writeJSONError(w, http.StatusBadRequest, msg)
		}
		return
	}
	if registration && !(registrationMayUseSource(w, r, e) && registrationMaySendLogin(w, r, e)) {
		return
	}
	user, password, ok := readSourceLogin(w, r, e, registration)
	if !ok {
		return
	}
	if _, busy := s.sourceLogins.LoadOrStore(e.ID, struct{}{}); busy {
		writeJSONErrorCode(w, http.StatusConflict, "another change of this server's login is running; try again when it ends", sourceLoginBusy)
		return
	}
	defer s.sourceLogins.Delete(e.ID)

	next := e
	var err error
	if next.SourceDSN, err = sourceDSNWithLogin(e.SourceDSN, e.SourceFlavor(), user, password); err == nil {
		err = loginRouteRefusal(e, next.SourceDSN)
	}
	if err != nil {
		writeLoginRefusal(w, err)
		return
	}
	hide := hideLogins(e, next)

	slog.Info("monitor: change of the source login requested", "server", e.Name, "id", e.ID)
	report, err := s.monitorCtrl.Doctor(r.Context(), next)
	if r.Context().Err() != nil {
		slog.Warn("monitor: the caller left while the new source login was being checked; nothing was changed", "server", e.Name, "id", e.ID)
		return
	}
	if err != nil {
		msg := hide(err.Error())
		slog.Error("monitor: the checks of the new source login could not run", "server", e.Name, "id", e.ID, "error", msg)
		writeJSONErrorCode(w, http.StatusInternalServerError, "doctor: "+msg, sourceLoginChecksDidNotRun)
		return
	}
	hideReport(report, hide)
	if report.Failed > 0 {
		slog.Warn("monitor: the new source login failed the checks; nothing was changed",
			"server", e.Name, "id", e.ID, "failed", report.Failed, "failures", failedCheckSummary(report))
		s.answerSourceLogin(w, e, next, sourceLoginResponse{Doctor: report,
			ErrorCode: sourceLoginErrChecksFailed, Error: failedCheckSummary(report)}, hide)
		return
	}
	// A capture that waits for its lock is not this run's to restart: the run
	// that holds the lock keeps capturing with the login it started with.
	if s.monitorCtrl.Status(e.ID).Phase == monitorPhaseLockWaiting {
		writeJSONErrorCode(w, http.StatusConflict,
			"this server's capture is waiting for its lock on the index, which another run holds; nothing was changed. Try again once it captures",
			sourceLoginLockWaiting)
		return
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), sourceLoginApplyTimeout)
	defer cancel()
	// The checks ran with e. What the login goes with is asked again on the
	// server as it is now: its forwarding account may have changed since.
	changed := false
	was, saved, err := s.swapSourceDSN(e.ID, e.SourceDSN, next.SourceDSN, func(cur ServerEntry) error {
		if cur.SourceSSL() != e.SourceSSL() {
			return errSourceEdited
		}
		err := loginRouteRefusal(cur, next.SourceDSN)
		changed = err != nil
		return err
	})
	if err != nil {
		msg := hide(err.Error())
		code := sourceLoginNotSaved
		switch {
		case errors.Is(err, errRouteWasCapture):
			code = sourceLoginForwardingIsCapture
		case changed || errors.Is(err, errSourceEdited):
			code = sourceLoginEdited
		}
		slog.Warn("monitor: the new source login passed the checks but was not saved; nothing was changed",
			"server", e.Name, "id", e.ID, "code", code, "error", msg)
		status := http.StatusConflict
		if code == sourceLoginNotSaved {
			status = registryErrStatus(err)
		}
		writeJSONErrorCode(w, status, msg, code)
		return
	}
	out := sourceLoginResponse{Doctor: report}
	same := next.SourceDSN == e.SourceDSN
	// A stopped server stays stopped. The login already in use changes
	// nothing under a capture that runs with it (a repeated click).
	if saved.MonitorDesired && !(same && captureUp(s.monitorCtrl.Status(e.ID))) {
		res := s.restartCapture(ctx, e.ID)
		switch {
		case res.code == "":
		case res.loginRefused && !same:
			s.goBack(&out, e, next, res, hide)
		default:
			out.ErrorCode, out.Error = res.code, res.msg
			slog.Error("monitor: capture did not come back after the change of the source login; the new login stays",
				"server", e.Name, "id", e.ID, "error_code", res.code, "error", hide(res.msg))
		}
	}
	s.answerSourceLogin(w, was, next, out, hide)
}

// goBack saves e's previous login back after the source refused next's, and
// restarts the capture with what is saved then, with a time of its own.
func (s *Server) goBack(out *sourceLoginResponse, e, next ServerEntry, res restartResult, hide func(string) string) {
	slog.Error("monitor: the source refused the new login; going back to the previous one",
		"server", e.Name, "id", e.ID, "error", hide(res.msg))
	ctx, cancel := context.WithTimeout(context.Background(), sourceLoginApplyTimeout)
	defer cancel()
	out.ErrorCode = sourceLoginErrRolledBack
	out.Error = "the source refused the new login: " + res.msg
	// An answer yes about forwarding with the capture account went with the
	// login and is not given back: somebody may have taken it back meanwhile.
	// ForwardingOff says so.
	if _, _, err := s.swapSourceDSN(e.ID, next.SourceDSN, e.SourceDSN, nil); err != nil {
		why := err.Error()
		if errors.Is(err, errSourceEdited) {
			why = "somebody edited the source meanwhile, and that edit stays"
		}
		out.ErrorCode = sourceLoginErrRollbackFailed
		out.Error += ". The previous login could not be saved back: " + why
	} else {
		out.Error += ". The previous login was saved back"
	}
	// Whatever is saved now, the capture has to come back.
	if again := s.restartCapture(ctx, e.ID); again.code != "" {
		if again.code == sourceLoginErrRestartFailed {
			out.ErrorCode = sourceLoginErrRollbackFailed
		}
		out.Error += ". Then: " + again.msg
	}
}

// answerSourceLogin writes the 200 with what is saved and running now. was is
// the server before the change, next with the new login.
func (s *Server) answerSourceLogin(w http.ResponseWriter, was, next ServerEntry, out sourceLoginResponse, hide func(string) string) {
	now, ok := s.cm.reg.Get(was.ID)
	switch {
	case ok && now.SourceDSN == next.SourceDSN && out.Doctor.Failed == 0:
		out.Login = sourceLoginNew
	case ok && now.SourceDSN == was.SourceDSN:
		out.Login = sourceLoginOld
	default:
		out.Login = sourceLoginOther
	}
	// Of another login, saved by somebody else, this change says nothing.
	if out.Doctor.Failed == 0 && out.Login != sourceLoginOther {
		out.ForwardingOff = ok && pgForwardTargetOf(was).DSN != "" && pgForwardTargetOf(now).DSN == ""
	}
	if out.ForwardingOff && out.Error != "" {
		out.Error += ". The port stopped sending this server's queries to the source as the capture account: turn that on again if it is still wanted"
	}
	out.Monitor = s.monitorCtrl.Status(was.ID)
	out.Monitor.LastError = hide(out.Monitor.LastError)
	out.Capturing = captureUp(out.Monitor)
	if out.Error == "" && out.Monitor.State == "failed" {
		// It failed after the wait ended.
		out.ErrorCode, out.Error = sourceLoginErrRestartFailed, out.Monitor.LastError
	}
	out.Error = hide(out.Error)
	level := slog.LevelInfo
	if out.Error != "" {
		level = slog.LevelError
	}
	slog.Log(context.Background(), level, "monitor: change of the source login ended", "server", was.Name, "id", was.ID,
		"login", out.Login, "capturing", out.Capturing, "state", out.Monitor.State, "error_code", out.ErrorCode, "error", out.Error)
	writeJSON(w, http.StatusOK, out)
}

// hideReport takes the passwords out of every text of a report.
func hideReport(report *DoctorReport, hide func(string) string) {
	for i := range report.Checks {
		c := &report.Checks[i]
		c.Detail, c.Remediation = hide(c.Detail), hide(c.Remediation)
		for j := range c.Statements {
			c.Statements[j] = hide(c.Statements[j])
		}
	}
	report.FixBlock = hide(report.FixBlock)
	for j := range report.FixNotes {
		report.FixNotes[j] = hide(report.FixNotes[j])
	}
}

// swapSourceDSN saves to as entry id's source, only over from and when check
// (nil: none) accepts the entry as it is now, and does what an edit of the
// source does after its save (updateServer). It returns the entry before and
// after.
func (s *Server) swapSourceDSN(id, from, to string, check func(ServerEntry) error) (old, saved ServerEntry, err error) {
	var refused error
	if err := s.cm.reg.UpdateWith(id, func(cur ServerEntry) (ServerEntry, bool) {
		old = cur
		if cur.SourceDSN != from {
			refused = errSourceEdited
		} else if check != nil {
			refused = check(cur)
		}
		cur.SourceDSN = to
		return cur, refused == nil
	}); err != nil {
		return old, old, err
	}
	if refused != nil {
		return old, old, refused
	}
	// Read back: the registry settles fields of its own on a save.
	saved, ok := s.cm.reg.Get(id)
	if !ok {
		return old, saved, ErrUnknownServer
	}
	if forwardChanged(old, saved) {
		s.dropRoutedConns(id, "the account the port forwards with changed", forwardDSNOf(old), old.SourceSSL())
	}
	s.cm.rebuildDerived(saved)
	return old, saved, nil
}

// monitorPhaseLockWaiting is MonitorStatus.Phase of a capture waiting for its
// lock on the index, which another run holds.
const monitorPhaseLockWaiting = "lock_waiting"

// restartResult is how a restart ended: code "" when the capture reached the
// source and held, or was stopped meanwhile; otherwise a sourceLoginErr* word
// and its text. loginRefused: the source refused the login it was started
// with (MonitorErrSourceLogin).
type restartResult struct {
	code, msg    string
	loginRefused bool
}

// restartCapture restarts entry id's capture with what is saved and waits for
// it to reach the source.
func (s *Server) restartCapture(ctx context.Context, id string) restartResult {
	follow := "; follow it with GET /api/servers/" + id + "/monitor"
	cut := restartResult{code: sourceLoginErrWaitCut,
		msg: "the change ran out of time before the capture reached the source" + follow}
	if err := s.monitorCtrl.RestartCapture(ctx, id); err != nil {
		switch {
		case errors.Is(err, ErrCaptureStillStopping):
			return restartResult{code: sourceLoginErrStillStopping, msg: err.Error()}
		case errors.Is(err, ErrCaptureLockWaiting):
			return restartResult{code: sourceLoginErrLockWaiting, msg: err.Error()}
		case ctx.Err() != nil:
			return cut
		}
		return restartResult{code: sourceLoginErrRestartFailed, msg: err.Error()}
	}
	deadline := time.Now().Add(sourceLoginSettle)
	var up time.Time
	for {
		st := s.monitorCtrl.Status(id)
		now := time.Now()
		switch {
		case st.State == "failed":
			return restartResult{code: sourceLoginErrRestartFailed,
				msg:          strings.TrimSuffix(st.LastError, " (retrying)"),
				loginRefused: st.ErrorCode == MonitorErrSourceLogin}
		case st.State == "stopped":
			return restartResult{}
		case st.Phase == monitorPhaseLockWaiting:
			return restartResult{code: sourceLoginErrLockWaiting, msg: ErrCaptureLockWaiting.Error()}
		case !captureUp(st):
			up = time.Time{}
		case up.IsZero():
			up = now
		}
		if !up.IsZero() && now.Sub(up) >= sourceLoginHold {
			return restartResult{}
		}
		if now.After(deadline) {
			if !up.IsZero() {
				return restartResult{} // reached it, and the wait is over
			}
			return restartResult{code: sourceLoginErrNotReachedYet,
				msg: "the capture has not reached the source yet" + follow}
		}
		select {
		case <-ctx.Done():
			return cut
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// captureUp reports a capture that runs and opened the connection it
// captures with: for the MySQL family the replication connection, not the
// helper one that opens first, so a login the stream itself is refused with
// is not taken for one that works.
func captureUp(st MonitorStatus) bool {
	switch st.State {
	case "running", "pending", "lost_position":
		return st.CaptureConnected
	}
	return false
}

// readSourceLogin reads the body: "user" and "password", both text and not
// empty, and no other key. Keys are matched exactly (encoding/json folds
// case). The errors never repeat the body. ok false: the refusal is written.
func readSourceLogin(w http.ResponseWriter, r *http.Request, e ServerEntry, registration bool) (user, password string, ok bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		writeBodyDecodeError(w, err)
		return "", "", false
	}
	const want = `send {"user": "...", "password": "..."}, both text and not empty`
	var keys map[string]json.RawMessage
	if json.Unmarshal(raw, &keys) != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+want)
		return "", "", false
	}
	var bad []string
	for k := range keys {
		if k != "user" && k != "password" {
			bad = append(bad, strconv.Quote(k))
		}
	}
	if len(bad) > 0 {
		sort.Strings(bad)
		msg := "this request does not set " + strings.Join(bad, ", ") + ": it changes the user and password only; " + want
		if registration {
			registrationRefused(w, r, http.StatusBadRequest, msg, reasonRegistrationFields, e.Name, e.ID)
		} else {
			writeJSONError(w, http.StatusBadRequest, msg)
		}
		return "", "", false
	}
	if json.Unmarshal(keys["user"], &user) != nil || json.Unmarshal(keys["password"], &password) != nil ||
		strings.TrimSpace(user) == "" || password == "" {
		writeJSONError(w, http.StatusBadRequest, want)
		return "", "", false
	}
	return user, password, true
}

// errLoginNotEditable refuses a saved source this file cannot change the login
// of and nothing else. It never repeats the source.
var errLoginNotEditable = errors.New("the login of this server's saved source cannot be changed by itself; edit the server and give its whole source_dsn")

// The refusals of a login that cannot be saved as it was sent.
var (
	errLoginUnstorable = errors.New("that user or password cannot be saved as written (the source would read back as another account)")
	errLoginColon      = errors.New("the user cannot contain a colon")
)

// errForwardingUser is a refusal of the forwarding account for the new login
// (buildRouteDSN), as an edit of the source gets it.
type errForwardingUser struct{ error }

// writeLoginRefusal answers a login refused before the checks, with its code.
func writeLoginRefusal(w http.ResponseWriter, err error) {
	var fwd errForwardingUser
	switch {
	case errors.Is(err, errRouteWasCapture):
		writeJSONErrorCode(w, http.StatusConflict, err.Error(), sourceLoginForwardingIsCapture)
	case errors.As(err, &fwd):
		writeJSONErrorCode(w, http.StatusBadRequest, err.Error(), sourceLoginForwardingUser)
	case errors.Is(err, errLoginNotEditable):
		writeJSONErrorCode(w, http.StatusBadRequest, err.Error(), sourceLoginNotEditable)
	default: // errLoginUnstorable, errLoginColon
		writeJSONErrorCode(w, http.StatusBadRequest, err.Error(), sourceLoginUnstorable)
	}
}

// sourceDSNWithLogin is dsn with its user and password replaced. The rest is
// kept byte for byte. The result is read back, and refused unless it is that
// login on the same source.
func sourceDSNWithLogin(dsn, flavor, user, password string) (string, error) {
	errLogin := errLoginUnstorable
	if strings.ContainsRune(user+password, 0) {
		return "", errLogin // both protocols end the text there
	}
	if flavor == FlavorPostgres {
		old, err := parsePGRouteURL(dsn)
		if err != nil {
			return "", errLoginNotEditable
		}
		q := old.u.Query()
		// The driver lets these replace the login written in the URL.
		if slices.ContainsFunc([]string{"user", "password", "passfile", "service", "servicefile"}, q.Has) {
			return "", errLoginNotEditable
		}
		at := strings.Index(dsn, "://") + len("://")
		authority, rest := dsn[at:], ""
		if i := strings.IndexAny(authority, "/?#"); i >= 0 {
			authority, rest = authority[:i], authority[i:]
		}
		out := dsn[:at] + url.UserPassword(user, password).String() + "@" + authority[strings.LastIndexByte(authority, '@')+1:] + rest
		back, err := parsePGRouteURL(out)
		if err != nil || back.user != user || back.password != password || back.withAccount("", "") != old.withAccount("", "") {
			return "", errLogin
		}
		return out, nil
	}
	old, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", errLoginNotEditable
	}
	if strings.Contains(user, ":") {
		return "", errLoginColon
	}
	// As mysql.ParseDSN reads it: the login ends at the last '@' before the
	// last '/'.
	at := strings.LastIndexByte(dsn[:strings.LastIndexByte(dsn, '/')], '@') + 1
	out := user + ":" + password + "@" + dsn[at:]
	back, err := mysql.ParseDSN(out)
	if err != nil || back.User != user || back.Passwd != password {
		return "", errLogin
	}
	back.User, back.Passwd, old.User, old.Passwd = "", "", "", ""
	if back.FormatDSN() != old.FormatDSN() {
		return "", errLogin
	}
	return out, nil
}

// hideLogins returns a function that takes the passwords of the entries'
// sources out of a text, as typed and as a URL writes them, for MySQL and
// PostgreSQL alike (config.ScrubDSNText alone does not read a PostgreSQL URL).
// The longest password goes first, so one that starts with another is not
// left half shown. A password shorter than minHiddenPassword could match
// ordinary words (an old "min" inside "Access denied for user
// 'dbtrail_min'"), so a text that holds it is withheld whole instead, as the
// OpenEverest plugin does.
func hideLogins(entries ...ServerEntry) func(string) string {
	var dsns, long, short []string
	add := func(password string) {
		if password == "" {
			return
		}
		forms := []string{password, strings.TrimPrefix(url.UserPassword("", password).String(), ":")}
		if len(password) < minHiddenPassword {
			short = append(short, forms...)
			return
		}
		long = append(long, forms...)
	}
	for _, e := range entries {
		if e.SourceDSN == "" {
			continue
		}
		dsns = append(dsns, e.SourceDSN)
		if e.IsPostgres() {
			if p, err := parsePGRouteURL(e.SourceDSN); err == nil {
				add(p.password)
			}
		} else if cfg, err := mysql.ParseDSN(e.SourceDSN); err == nil {
			add(cfg.Passwd)
		}
	}
	byLength := func(s []string) {
		sort.SliceStable(s, func(i, j int) bool { return len(s[i]) > len(s[j]) })
	}
	byLength(dsns)
	byLength(long)
	pairs := make([]string, 0, 2*len(long))
	for _, p := range long {
		pairs = append(pairs, p, "***")
	}
	plain := strings.NewReplacer(pairs...)
	return func(text string) string {
		for _, d := range dsns {
			text = strings.ReplaceAll(text, d, "<dsn>")
		}
		for _, p := range short {
			if strings.Contains(text, p) {
				return withheldLoginText
			}
		}
		return plain.Replace(text)
	}
}

// minHiddenPassword is the shortest password replaced inside a text.
const minHiddenPassword = 8

// withheldLoginText replaces a text that holds a password too short to
// replace safely.
const withheldLoginText = "(this message is withheld because it could contain the database's password)"

// errRouteWasCapture refuses a change that would turn a forwarding account
// the port does not use into one it does.
var errRouteWasCapture = errors.New("this server's saved forwarding user is the user it is captured with, so the port does not forward with it; with another capture user the port would start to. Remove or change the forwarding user first; nothing was changed")

// loginRouteRefusal is why e cannot be captured with the source to because of
// its forwarding account, nil when it can. The new login may not be the
// forwarding account, as in any edit of the source; and a forwarding account
// that is the capture account may not become a separate one by this change,
// which would have the port send queries as the login that is being replaced,
// often an administrator's.
func loginRouteRefusal(e ServerEntry, to string) error {
	state := func(source string) routeState {
		if e.IsPostgres() {
			st, _ := pgRouteAccountState(e.RouteDSN, source)
			return st
		}
		st, _ := routeAccountState(e.RouteDSN, source)
		return st
	}
	if state(e.SourceDSN) == routeIsCapture && state(to) != routeIsCapture {
		return errRouteWasCapture
	}
	if _, err := buildRouteDSN(serverRequest{}, e.RouteDSN, e.SourceDSN, to, e.SourceFlavor()); err != nil {
		return errForwardingUser{err}
	}
	return nil
}

// registrationMaySendLogin holds the registration token to saved sources that
// are always read over TLS: a server somebody added by hand may allow plain
// text, and the checks would already send the new password over it. False:
// the 403 is written, logged and audited.
func registrationMaySendLogin(w http.ResponseWriter, r *http.Request, e ServerEntry) bool {
	if sourceRequiresTLS(e) {
		return true
	}
	fix := "set ssl_mode to required, verify-ca or verify-identity (and no weaker tls= in its source_dsn)"
	if e.IsPostgres() {
		fix = "set sslmode=require, verify-ca or verify-full in its source URL"
	}
	recordConsoleDeny(r, "authz.denied", "", map[string]string{"reason": reasonRegistrationSourceTLS})
	registrationRefused(w, r, http.StatusForbidden,
		"the registration token changes the login only of a server whose source connection requires TLS: "+fix, reasonRegistrationSourceTLS, e.Name, e.ID)
	return false
}

// sourceRequiresTLS reports whether every connection to e's source is
// encrypted or fails. For MySQL and MariaDB two settings decide it: ssl_mode
// (replication reads that one alone) and a tls= in the source, which wins
// over it on the other connections (config.ConnectSSL).
func sourceRequiresTLS(e ServerEntry) bool {
	if e.IsPostgres() {
		u, err := url.Parse(e.SourceDSN)
		if err != nil {
			return false
		}
		switch u.Query().Get("sslmode") {
		case "require", "verify-ca", "verify-full":
			return true
		}
		return false
	}
	switch e.SourceSSL().Mode {
	case "required", "verify-ca", "verify-identity":
	default:
		return false
	}
	cfg, err := mysql.ParseDSN(e.SourceDSN)
	if err != nil || cfg.AllowFallbackToPlaintext {
		return false
	}
	switch cfg.TLSConfig {
	case "", "true", "skip-verify":
		return true
	}
	return false
}
