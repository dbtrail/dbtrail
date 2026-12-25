package main

// Prepare reports: what is left, after Turn on DBTrail, before reports work
// through DBTrail's port. Two things, both with DBTrail's registration token:
//
//   - the first full read of the database into the copy that reports read
//     (POST /api/servers/{id}/baseline). Nothing in DBTrail starts it for a
//     server added through its API;
//   - on PostgreSQL, letting DBTrail's port send to the database, as the
//     account DBTrail captures with, what the copy does not answer (PUT
//     /api/servers/{id}/route with {"capture_account": true}). The port
//     serves a server only then. The plugin does it only when DBTrail
//     connects with its own login (the one the own-login button creates,
//     ownAccountName): never with the account OpenEverest publishes, which
//     can do everything.
//
// Three places run it: Turn on DBTrail, when its dialog's box is ticked; the
// Prepare reports button (POST /api/prepare-reports), which also covers a
// server turned on with an earlier release; and the own-login button, for the
// forwarding alone, once DBTrail uses the new login, since a change of login
// turns forwarding off.
//
// Neither step fails the click it is part of: each says how it went, and the
// Reports row of the tab shows the state of the copy from then on.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
)

// reportsView is what the status answer says about preparing reports, for
// the one server that records the instance.
type reportsView struct {
	// Button: the tab offers Prepare reports. The plugin has a registration
	// token, the user may update the instance in OpenEverest, and a click
	// would do Read or Forward.
	Button bool `json:"button,omitempty"`
	// Read: a click starts the first full read of the database into the
	// copy: there is no copy. After a full read that failed DBTrail refuses
	// the token another (registration_read_failed), so that is not offered.
	Read bool `json:"read,omitempty"`
	// Forward: on PostgreSQL, a click lets DBTrail's port forward as the
	// login DBTrail captures with, which is DBTrail's own.
	Forward bool `json:"forward,omitempty"`
	// NeedsOwnLogin: on PostgreSQL, DBTrail's port does not serve the server
	// and DBTrail connects with another account than its own login, so the
	// plugin does not turn forwarding on: DBTrail's own login comes first.
	NeedsOwnLogin bool `json:"needs_own_login,omitempty"`
}

// reportsNeeds is what preparing reports would still do for srv, from the
// state of its copy and, on PostgreSQL, from why DBTrail's port does not
// serve it. A server with a forwarding account of its own is left alone: the
// port forwards with that one, whatever is said about the capture account.
func reportsNeeds(family, instance string, srv dbtrailServer, cp copyView) reportsView {
	v := reportsView{Read: cp.State == copyNone && !cp.ReadsOff}
	switch forwardStep(family, instance, srv) {
	case forwardAllow:
		v.Forward = true
	case forwardNeedsOwnLogin:
		v.NeedsOwnLogin = true
	}
	return v
}

// What forwardStep finds.
const (
	// forwardNothing: nothing for the plugin to do. Not PostgreSQL, the port
	// serves the server already, the server has a forwarding account of its
	// own, or DBTrail's list does not say which account it captures with.
	forwardNothing = iota
	// forwardAllow: DBTrail captures with its own login, so the plugin may
	// let the port forward as it.
	forwardAllow
	// forwardNeedsOwnLogin: DBTrail captures with another account.
	forwardNeedsOwnLogin
)

func forwardStep(family, instance string, srv dbtrailServer) int {
	if family != familyPostgres || srv.PGPortRefused == "" || srv.RouteUser != "" || srv.RouteIsCapture {
		return forwardNothing
	}
	switch user := strings.TrimSpace(srv.SourceUser); {
	case user == "":
		return forwardNothing
	case user == ownAccountName(instance, family):
		return forwardAllow
	}
	return forwardNeedsOwnLogin
}

// The words of a reportsResult.
const (
	// For Read. reportsStarted: this click started the full read.
	// reportsRunning: one was running already. reportsReady: a copy exists, so
	// none was started. reportsUnknown: DBTrail did not say whether a copy
	// exists, so none was started. reportsOff: DBTrail refuses full reads from
	// its web interface. reportsBusy: another job of the server runs (an
	// update of the copy, a send to S3, a restore), so none was started.
	reportsStarted = "started"
	reportsRunning = "running"
	reportsBusy    = "busy"
	reportsReady   = "ready"
	reportsUnknown = "unknown"
	reportsOff     = "off"
	// For Forward. reportsOn: DBTrail saved the yes. reportsNeedsOwnLogin:
	// DBTrail connects with another account than its own login, so the plugin
	// asked for nothing.
	reportsOn            = "on"
	reportsNeedsOwnLogin = "needs_own_login"
	// For both. reportsRefused: DBTrail refused, Note says why.
	// reportsOldDBTrail: this DBTrail does not let the registration token call
	// the route. reportsMaybe: DBTrail's answer did not arrive, so it may have
	// done it.
	reportsRefused    = "refused"
	reportsOldDBTrail = "old_dbtrail"
	reportsMaybe      = "maybe"
)

// reportsResult says how preparing reports went. A step that was not needed
// is left out.
type reportsResult struct {
	Server string `json:"server"`
	// Read is how starting the full read went, ReadNote why it was refused or
	// is not known, in DBTrail's words or the plugin's.
	Read     string `json:"read,omitempty"`
	ReadNote string `json:"read_note,omitempty"`
	// ReadCommand takes the full read in the DBTrail pod, when the plugin
	// asked DBTrail for one and it did not start, or may not have.
	ReadCommand string `json:"read_command,omitempty"`
	// Forward is how letting the port forward as DBTrail's login went, on
	// PostgreSQL; ForwardNote why it was refused; ForwardWarning what DBTrail
	// warned about that login's rights when it saved the yes.
	Forward        string `json:"forward,omitempty"`
	ForwardNote    string `json:"forward_note,omitempty"`
	ForwardWarning string `json:"forward_warning,omitempty"`
}

// logLine is the result for the plugin's log: the words, never a note.
func (r reportsResult) logLine() string {
	word := func(s string) string {
		if s == "" {
			return "not needed"
		}
		return s
	}
	return fmt.Sprintf("server %q, full read %s, forwarding %s", r.Server, word(r.Read), word(r.Forward))
}

// DBTrail's codes the plugin decides by (internal/console/registration_copy.go).
const (
	codeTokenRoute     = "registration_token_route"
	codeReadRunning    = "baseline_running"
	codeReadBusy       = "baseline_busy"
	codeSnapshotExists = "registration_snapshot_exists"
)

// refusalCode is the code DBTrail put beside its refusal ("" when none).
func refusalCode(err error) string {
	var se *statusError
	if errors.As(err, &se) && se.jsonBody {
		return se.code
	}
	return ""
}

// oldDBTrailRoute says whether err is DBTrail's refusal of a route its
// registration token does not have: a 403 in DBTrail's own words that names
// the token's routes (registrationRouteMessage in internal/console).
func oldDBTrailRoute(err error) bool {
	var se *statusError
	return errors.As(err, &se) && se.upstream == http.StatusForbidden && se.jsonBody &&
		(se.code == "" || se.code == codeTokenRoute) &&
		strings.Contains(se.message, "the registration token only calls")
}

// firstRead starts the full read of server id into the copy. DBTrail answers
// 202 with the state of the read, of which the plugin needs nothing.
func (c *registrationClient) firstRead(ctx context.Context, id, password string) error {
	if id == "" {
		return badGateway("DBTrail listed this database's server without an id, so the plugin cannot start its full read")
	}
	path := "/api/servers/" + url.PathEscape(id) + "/baseline"
	var out struct {
		Baseline json.RawMessage `json:"baseline"`
	}
	if err := c.post(ctx, path, struct{}{}, password, http.StatusAccepted, &out); err != nil {
		return err
	}
	if len(out.Baseline) == 0 || string(out.Baseline) == "null" {
		return c.unreadable("POST " + path)
	}
	return nil
}

// captureAccount lets DBTrail's port forward for server id as the account
// DBTrail captures with. The body is the only one DBTrail takes from the
// registration token on this route. warning is what DBTrail says about that
// account's rights ("" when nothing). DBTrail also says what its port does
// with the server now: when that is "off" the yes changed nothing, and the
// error carries DBTrail's reason.
func (c *registrationClient) captureAccount(ctx context.Context, id, password string) (warning string, err error) {
	if id == "" {
		return "", badGateway("DBTrail listed this database's server without an id, so the plugin cannot change how its port forwards")
	}
	path := "/api/servers/" + url.PathEscape(id) + "/route"
	body := struct {
		CaptureAccount bool `json:"capture_account"`
	}{true}
	var out struct {
		ID         string `json:"id"`
		Warning    string `json:"capture_account_warning"`
		Forwarding string `json:"forwarding"`
		Note       string `json:"forwarding_note"`
	}
	if err := c.send(ctx, http.MethodPut, path, body, password, http.StatusOK, &out); err != nil {
		return "", err
	}
	if out.ID == "" {
		return "", c.unreadable("PUT " + path)
	}
	if out.Forwarding == "off" {
		why := strings.TrimSpace(out.Note)
		if why == "" {
			why = "DBTrail did not say why"
		}
		return "", &statusError{status: http.StatusConflict, message: "DBTrail saved the answer and its port still does not forward for this server: " + why}
	}
	return out.Warning, nil
}

// refusalWords turns an error of a call to DBTrail into a word of a
// reportsResult and its note, with clean applied to DBTrail's text.
func refusalWords(err error, clean func(string) string) (word, note string) {
	switch {
	case errors.Is(err, errMaybeDone):
		return reportsMaybe, clean(statusText(err))
	case oldDBTrailRoute(err):
		return reportsOldDBTrail, ""
	}
	return reportsRefused, clean(statusText(err))
}

// allowForward lets DBTrail's port forward for saved as the account DBTrail
// captures with, and words how it went.
func (s *server) allowForward(ctx context.Context, saved dbtrailServer, clean func(string) string) (word, note, warning string) {
	warning, err := s.registration.captureAccount(ctx, saved.ID, "")
	if err != nil {
		word, note = refusalWords(err, clean)
		return word, note, ""
	}
	return reportsOn, "", clean(warning)
}

// startReports does what reports still need for saved, the server that
// records the instance: on PostgreSQL the forwarding, then the full read when
// there is no copy. added: this click added the server, so DBTrail's list was
// not read for it: it has no copy, and DBTrail captures it with the account
// OpenEverest publishes. password is that account's, kept out of every text.
// It never fails: each step says how it went.
func (s *server) startReports(ctx context.Context, ref instanceRef, family string, saved dbtrailServer, added bool, password string) reportsResult {
	res := reportsResult{Server: saved.Name}
	clean := func(v string) string { return cutText(redactText(v, password), turnOnMaxMessage) }
	step := forwardStep(family, ref.name, saved)
	if added && family == familyPostgres {
		step = forwardNeedsOwnLogin
	}
	switch step {
	case forwardAllow:
		res.Forward, res.ForwardNote, res.ForwardWarning = s.allowForward(ctx, saved, clean)
	case forwardNeedsOwnLogin:
		res.Forward = reportsNeedsOwnLogin
	}

	// The copy's state decides, read now: a copy made meanwhile, or one a
	// server added again finds in its snapshot folder, is not read again.
	cp := s.readCopy(ctx, saved.ID, saved.Name)
	switch {
	case cp.State == copyReady:
		res.Read = reportsReady
		return res
	case cp.State == copyReading:
		res.Read = reportsRunning
		return res
	case cp.State == copyNone && cp.ReadsOff:
		res.Read = reportsOff
		return res
	case cp.State != copyNone && cp.State != copyFailed:
		res.Read, res.ReadNote = reportsUnknown, cp.Reason
		return res
	}
	err := s.registration.firstRead(ctx, saved.ID, password)
	switch {
	case err == nil:
		res.Read = reportsStarted
	case refusalCode(err) == codeReadRunning:
		res.Read = reportsRunning
	case refusalCode(err) == codeSnapshotExists:
		// DBTrail found a copy the plugin's reading of it did not.
		res.Read = reportsReady
	case refusalCode(err) == codeReadBusy:
		res.Read, res.ReadNote = reportsBusy, clean(statusText(err))
	case isStatus(err, http.StatusConflict):
		// A 409 with another code or none: a full read that failed before, a
		// snapshot folder another server writes too, or a DBTrail that sends
		// no codes, whose own state says whether a read runs.
		if b, berr := s.dbtrail.baseline(ctx, saved.ID); berr == nil && b.State == "running" {
			res.Read = reportsRunning
		} else {
			res.Read, res.ReadNote = reportsRefused, clean(statusText(err))
		}
	default:
		res.Read, res.ReadNote = refusalWords(err, clean)
	}
	if res.Read == reportsRefused || res.Read == reportsOldDBTrail || res.Read == reportsMaybe {
		res.ReadCommand = serverCommand("snapshot run", saved.Name)
	}
	return res
}

// clickReportsDoing is what Prepare reports's refusals say the user does.
const clickReportsDoing = "prepare reports for it"

// POST /api/prepare-reports?k8sCluster=&namespace=&instance=
//
// Does what reports still need for the server that records the instance
// (startReports). The body is not read.
func (s *server) handlePrepareReports(w http.ResponseWriter, r *http.Request) {
	// Not the request's context: a closed tab must not cut the work off
	// between the two steps.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), turnOnDeadline)
	defer cancel()
	token, err := userToken(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ref, err := parseInstanceRef(r)
	if err != nil {
		writeError(w, err)
		return
	}
	user := "a user OpenEverest did not confirm"
	res, err := s.prepareReports(ctx, token, ref, &user)
	where := fmt.Sprintf("prepare reports: %s/%s/%s by %q", ref.k8sCluster, ref.namespace, ref.name, user)
	if err != nil {
		// Worded for the tab, without the password.
		log.Printf("%s: %v", where, err)
		writeError(w, err)
		return
	}
	log.Printf("%s: %s", where, res.logLine())
	writeJSON(w, http.StatusOK, res)
}

// prepareReports runs one click of the button. It sets user once OpenEverest
// accepted the token.
func (s *server) prepareReports(ctx context.Context, token string, ref instanceRef, user *string) (reportsResult, error) {
	var none reportsResult
	t, err := s.clickTarget(ctx, token, ref, user, clickReportsDoing)
	if err != nil {
		return none, err
	}
	if refusal, held := s.turnOns.take(ref, clickReports); refusal != "" {
		return none, &statusError{status: http.StatusConflict, message: refusal, unknown: held}
	}
	defer s.turnOns.end(ref)
	saved, err := s.findSaved(ctx, ref, t.provider, t.family, t.in, t.conn)
	if err != nil {
		return none, err
	}
	if saved == nil {
		return none, &statusError{status: http.StatusConflict, message: "DBTrail does not record this database yet: press Turn on DBTrail first"}
	}
	return s.startReports(ctx, ref, t.family, *saved, false, t.conn.Password), nil
}
