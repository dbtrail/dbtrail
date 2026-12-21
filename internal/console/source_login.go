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

	"github.com/dbtrail/dbtrail/internal/config"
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
// nothing). A capture that does not come up with the new login goes back to
// the previous one.
//
// Any status other than 200 means nothing was changed. A 200 says which login
// is saved and whether the capture runs.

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
	// Error is what went wrong after the checks passed, "" when nothing did.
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

// sourceLoginApplyTimeout bounds the change once the checks passed. It has a
// context of its own: a closed browser must not leave the capture stopped.
const sourceLoginApplyTimeout = 60 * time.Second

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
	e, ok := s.requireMonitorEntry(w, r.PathValue("id"))
	if !ok {
		return
	}
	if e.SourceDSN == "" {
		writeJSONError(w, http.StatusBadRequest,
			"this server has no source configured; set the source connection first")
		return
	}
	registration := authKindFrom(r.Context()) == authKindRegistration
	if registration && !registrationMayUseSource(w, r, e) {
		return
	}
	user, password, ok := readSourceLogin(w, r, e, registration)
	if !ok {
		return
	}
	if _, busy := s.sourceLogins.LoadOrStore(e.ID, struct{}{}); busy {
		writeJSONError(w, http.StatusConflict, "another change of this server's login is running; try again when it ends")
		return
	}
	defer s.sourceLogins.Delete(e.ID)

	next := e
	var err error
	if next.SourceDSN, err = sourceDSNWithLogin(e.SourceDSN, e.SourceFlavor(), user, password); err == nil {
		// Only for its refusal: the forwarding user cannot become the capture
		// account. The forwarding account itself is not touched.
		_, err = buildRouteDSN(serverRequest{}, e.RouteDSN, e.SourceDSN, next.SourceDSN, e.SourceFlavor())
	}
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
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
		writeJSONError(w, http.StatusInternalServerError, "doctor: "+msg)
		return
	}
	for i := range report.Checks {
		report.Checks[i].Detail = hide(report.Checks[i].Detail)
	}
	if report.Failed > 0 {
		slog.Warn("monitor: the new source login failed the checks; nothing was changed",
			"server", e.Name, "id", e.ID, "failed", report.Failed, "failures", failedCheckSummary(report))
		s.answerSourceLogin(w, e, next, sourceLoginResponse{Doctor: report}, hide)
		return
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), sourceLoginApplyTimeout)
	defer cancel()
	saved, err := s.swapSourceDSN(e.ID, e.SourceDSN, next.SourceDSN)
	if err != nil {
		status := registryErrStatus(err)
		if errors.Is(err, errSourceEdited) {
			status = http.StatusConflict
		}
		writeJSONError(w, status, err.Error())
		return
	}
	out := sourceLoginResponse{Doctor: report}
	same := next.SourceDSN == e.SourceDSN
	// A stopped server stays stopped. The login already in use changes
	// nothing under a capture that runs with it (a repeated click).
	if saved.MonitorDesired && !(same && captureUp(s.monitorCtrl.Status(e.ID))) {
		err := s.restartCapture(ctx, e.ID)
		switch {
		case err == nil:
		case errors.Is(err, ErrCaptureStillStopping), same:
			out.Error = err.Error()
		default:
			out.Error = "capture did not start with the new login: " + err.Error()
			slog.Error("monitor: capture did not start with the new source login; going back to the previous one",
				"server", e.Name, "id", e.ID, "error", hide(err.Error()))
			if _, err := s.swapSourceDSN(e.ID, next.SourceDSN, e.SourceDSN); err != nil {
				out.Error += ". The previous login could not be saved back: " + err.Error()
			} else if captureAnswerHolds(e) {
				// The save above took the answer back with the user it was
				// given about; this is that user again.
				if _, err := s.cm.reg.SetForwardWithCaptureAccount(e.ID, true); err != nil {
					out.Error += ". The answer about forwarding with the capture account could not be saved back: " + err.Error()
				}
			}
			// Whatever is saved now, the capture has to come back.
			if err := s.restartCapture(ctx, e.ID); err != nil {
				out.Error += ". Capture did not start again: " + err.Error()
			}
		}
	}
	s.answerSourceLogin(w, e, next, out, hide)
	if registration {
		slog.Info("console: source login change sent with the registration token", "actor", registrationTokenActor, "server", e.Name, "id", e.ID)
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
	out.ForwardingOff = ok && pgForwardTargetOf(was).DSN != "" && pgForwardTargetOf(now).DSN == ""
	out.Monitor = s.monitorCtrl.Status(was.ID)
	out.Monitor.LastError = hide(out.Monitor.LastError)
	out.Capturing = captureUp(out.Monitor)
	out.Error = hide(out.Error)
	level := slog.LevelInfo
	if out.Error != "" {
		level = slog.LevelError
	}
	slog.Log(context.Background(), level, "monitor: change of the source login ended", "server", was.Name, "id", was.ID,
		"login", out.Login, "capturing", out.Capturing, "state", out.Monitor.State, "error", out.Error)
	writeJSON(w, http.StatusOK, out)
}

// swapSourceDSN saves to as entry id's source, only over from, and does what
// an edit of the source does after its save (updateServer). It returns the
// entry as saved.
func (s *Server) swapSourceDSN(id, from, to string) (ServerEntry, error) {
	var old ServerEntry
	edited := false
	if err := s.cm.reg.UpdateWith(id, func(cur ServerEntry) (ServerEntry, bool) {
		old = cur
		if edited = cur.SourceDSN != from; edited {
			return cur, false
		}
		cur.SourceDSN = to
		return cur, true
	}); err != nil {
		return ServerEntry{}, err
	}
	if edited {
		return ServerEntry{}, errSourceEdited
	}
	// Read back: the registry settles fields of its own on a save.
	saved, ok := s.cm.reg.Get(id)
	if !ok {
		return ServerEntry{}, ErrUnknownServer
	}
	if forwardChanged(old, saved) {
		s.dropRoutedConns(id, "the account the port forwards with changed", forwardDSNOf(old), old.SourceSSL())
	}
	s.cm.rebuildDerived(saved)
	return saved, nil
}

// restartCapture restarts entry id's capture with what is saved and waits for
// it to reach the source. A nil error is a capture that did, one still
// starting when the wait ended, or one somebody stopped meanwhile.
func (s *Server) restartCapture(ctx context.Context, id string) error {
	if err := s.monitorCtrl.RestartCapture(ctx, id); err != nil {
		return err
	}
	deadline := time.Now().Add(sourceLoginSettle)
	var up time.Time
	for {
		st := s.monitorCtrl.Status(id)
		now := time.Now()
		switch {
		case st.State == "failed":
			return errors.New(strings.TrimSuffix(st.LastError, " (retrying)"))
		case st.State == "stopped":
			return nil
		case !captureUp(st):
			up = time.Time{}
		case up.IsZero():
			up = now
		}
		if !up.IsZero() && now.Sub(up) >= sourceLoginHold || now.After(deadline) {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// captureUp reports a capture that runs and reached its source.
func captureUp(st MonitorStatus) bool {
	switch st.State {
	case "running", "pending", "lost_position":
		return st.SourceConnected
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
			registrationRefused(w, http.StatusBadRequest, msg, reasonRegistrationFields, e.Name, e.ID)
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

// sourceDSNWithLogin is dsn with its user and password replaced. The rest is
// kept byte for byte. The result is read back, and refused unless it is that
// login on the same source.
func sourceDSNWithLogin(dsn, flavor, user, password string) (string, error) {
	errLogin := errors.New("that user or password cannot be saved as written (the source would read back as another account)")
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
		return "", errors.New("the user cannot contain a colon")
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
// sources out of a text, as typed and as a URL writes them.
// config.ScrubDSNText alone does not read a PostgreSQL URL.
func hideLogins(entries ...ServerEntry) func(string) string {
	var dsns, pairs []string
	for _, e := range entries {
		dsns = append(dsns, e.SourceDSN)
		if !e.IsPostgres() {
			continue
		}
		if p, err := parsePGRouteURL(e.SourceDSN); err == nil && p.password != "" {
			escaped := strings.TrimPrefix(url.UserPassword("", p.password).String(), ":")
			pairs = append(pairs, escaped, "***", p.password, "***")
		}
	}
	plain := strings.NewReplacer(pairs...)
	return func(text string) string { return plain.Replace(config.ScrubDSNText(text, dsns...)) }
}
