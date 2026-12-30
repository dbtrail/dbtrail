package main

// Allow forwarding: on PostgreSQL, DBTrail's port serves a server only once
// it may send to the database what the copy does not answer. The plugin lets
// it do so as the account DBTrail captures with (PUT /api/servers/{id}/route
// with {"capture_account": true}, with DBTrail's registration token), and
// only when DBTrail connects with its own login (the one the own-login
// button creates, ownAccountName): never with the account OpenEverest
// publishes, which can do everything.
//
// Two places run it: the own-login button, once DBTrail uses the new login,
// since a change of login turns forwarding off; and the Allow forwarding
// button (POST /api/allow-forwarding), for a server whose port still waits.
//
// The first full read of the database into the copy is not the plugin's: the
// registration token does not start one. The Reports row shows the command.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
)

// reportsView is what the status answer says about forwarding on DBTrail's
// PostgreSQL port, for the one server that records the instance.
type reportsView struct {
	// Button: the tab offers Allow forwarding. The plugin has a registration
	// token, the user may update the instance in OpenEverest, and a click
	// would do Forward.
	Button bool `json:"button,omitempty"`
	// Forward: a click lets DBTrail's port forward as the login DBTrail
	// captures with, which is DBTrail's own.
	Forward bool `json:"forward,omitempty"`
	// NeedsOwnLogin: DBTrail's port does not serve the server and DBTrail
	// connects with another account than its own login, so the plugin does
	// not turn forwarding on: DBTrail's own login comes first.
	NeedsOwnLogin bool `json:"needs_own_login,omitempty"`
	// PublishedAccount, with NeedsOwnLogin: that other account is the one
	// OpenEverest publishes for the instance. Left out for an account made by
	// hand, so the tab names the published account only when DBTrail
	// connects with it.
	PublishedAccount bool `json:"published_account,omitempty"`
}

// publishedAccount says whether srv connects with the account OpenEverest
// publishes in conn. False when either does not name one.
func publishedAccount(conn *connection, srv dbtrailServer) bool {
	if conn == nil {
		return false
	}
	user := strings.TrimSpace(srv.SourceUser)
	return user != "" && user == strings.TrimSpace(conn.Username)
}

// reportsNeeds is what is left for srv before DBTrail's PostgreSQL port
// serves it, from why the port does not. A server with a forwarding account
// of its own is left alone: the port forwards with that one, whatever is
// said about the capture account. conn is what OpenEverest publishes for the
// instance.
func reportsNeeds(family, instance string, srv dbtrailServer, conn *connection) reportsView {
	var v reportsView
	switch forwardStep(family, instance, srv) {
	case forwardAllow:
		v.Forward = true
	case forwardNeedsOwnLogin:
		v.NeedsOwnLogin = true
		v.PublishedAccount = publishedAccount(conn, srv)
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
	// reportsOn: DBTrail saved the yes and its port forwards.
	// reportsNeedsOwnLogin: DBTrail connects with another account than its
	// own login, so the plugin asked for nothing. reportsNothing: there was
	// nothing to allow (not PostgreSQL, or the port serves the server).
	reportsOn            = "on"
	reportsNeedsOwnLogin = "needs_own_login"
	reportsNothing       = "nothing"
	// reportsRefused: DBTrail refused, Note says why. reportsOldDBTrail: this
	// DBTrail does not let the registration token call the route.
	// reportsMaybe: DBTrail's answer did not arrive, so it may have done it.
	reportsRefused    = "refused"
	reportsOldDBTrail = "old_dbtrail"
	reportsMaybe      = "maybe"
)

// reportsResult says how allowing the forwarding went.
type reportsResult struct {
	Server string `json:"server"`
	// Forward is how letting the port forward as DBTrail's login went;
	// ForwardNote why it was refused; ForwardWarning what DBTrail warned
	// about that login's rights when it saved the yes.
	Forward        string `json:"forward"`
	ForwardNote    string `json:"forward_note,omitempty"`
	ForwardWarning string `json:"forward_warning,omitempty"`
	// PublishedAccount, with Forward needs_own_login: the account DBTrail
	// connects with is the one OpenEverest publishes (reportsView).
	PublishedAccount bool `json:"published_account,omitempty"`
}

// logLine is the result for the plugin's log: the word, never a note.
func (r reportsResult) logLine() string {
	return fmt.Sprintf("server %q, forwarding %s", r.Server, r.Forward)
}

// codeTokenRoute is the code of DBTrail's 403 for a route its registration
// token does not have (internal/console).
const codeTokenRoute = "registration_token_route"

// oldDBTrailRoute says whether err is DBTrail's refusal of a route its
// registration token does not have: a 403 in DBTrail's own words that names
// the token's routes (registrationRouteMessage in internal/console).
func oldDBTrailRoute(err error) bool {
	var se *statusError
	return errors.As(err, &se) && se.upstream == http.StatusForbidden && se.jsonBody &&
		(se.code == "" || se.code == codeTokenRoute) &&
		strings.Contains(se.message, "the registration token only calls")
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
	// Trimmed here, once: a warning of only spaces is none, for the words of
	// the result and for the tab, which draws a result with one as a warning.
	return strings.TrimSpace(out.Warning), nil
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

// clickForwardDoing is what Allow forwarding's refusals say the user does.
const clickForwardDoing = "allow DBTrail's port to forward for it"

// POST /api/allow-forwarding?k8sCluster=&namespace=&instance=
//
// Lets DBTrail's PostgreSQL port forward for the server that records the
// instance, as DBTrail's own login (allowForwarding). The body is not read.
func (s *server) handleAllowForwarding(w http.ResponseWriter, r *http.Request) {
	// Not the request's context: a closed tab must not leave the answer
	// unread.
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
	res, err := s.allowForwarding(ctx, token, ref, &user)
	where := fmt.Sprintf("allow forwarding: %s/%s/%s by %q", ref.k8sCluster, ref.namespace, ref.name, user)
	if err != nil {
		// Worded for the tab, without the password.
		log.Printf("%s: %v", where, err)
		writeError(w, err)
		return
	}
	log.Printf("%s: %s", where, res.logLine())
	writeJSON(w, http.StatusOK, res)
}

// allowForwarding runs one click of the button. It sets user once OpenEverest
// accepted the token. The step is decided from DBTrail's list as it is now,
// not from what the tab showed.
func (s *server) allowForwarding(ctx context.Context, token string, ref instanceRef, user *string) (reportsResult, error) {
	var none reportsResult
	t, err := s.clickTarget(ctx, token, ref, user, clickForwardDoing)
	if err != nil {
		return none, err
	}
	if refusal, held := s.turnOns.take(ref, clickForward); refusal != "" {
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
	res := reportsResult{Server: saved.Name, Forward: reportsNothing}
	clean := func(v string) string { return cutText(redactText(v, t.conn.Password), turnOnMaxMessage) }
	switch forwardStep(t.family, ref.name, *saved) {
	case forwardAllow:
		res.Forward, res.ForwardNote, res.ForwardWarning = s.allowForward(ctx, *saved, clean)
	case forwardNeedsOwnLogin:
		res.Forward = reportsNeedsOwnLogin
		res.PublishedAccount = publishedAccount(t.conn, *saved)
	}
	return res, nil
}
