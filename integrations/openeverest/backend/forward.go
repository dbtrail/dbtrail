package main

// Forwarding with DBTrail's own login. DBTrail's PostgreSQL port answers
// reports from the copy, and may send the statements the copy cannot answer
// to the database, logged in as the account DBTrail captures with, once
// DBTrail is told it may: PUT /api/servers/{id}/route with the registration
// token and the body {"capture_account": true}, nothing else
// (registrationCaptureAnswer in internal/console/route_user_api.go).
//
// The plugin tells DBTrail so on PostgreSQL only, and only while DBTrail
// captures with the login the own-login button creates (ownLoginInUse),
// never with the account OpenEverest publishes, which can do everything.
//
// It asks once per press: right after the own-login button gave DBTrail
// that login (applyOwnLogin), and when the user presses the button for it in
// the tab (POST /api/forward). Never from the status, which the tab reads
// every 30 seconds: each call makes DBTrail log in to the database to check
// the account (#3831). The status reads what DBTrail saved from its list of
// servers, which logs in to nothing.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// The states of forwarding with the capture account. The first three are
// DBTrail's own words (registrationForwarding in internal/console); the
// others are the plugin's.
const (
	forwardCapture  = "capture_account"
	forwardUser     = "forwarding_user"
	forwardOff      = "off"
	forwardNotAsked = "not_asked"
	forwardRefused  = "refused"
	forwardOld      = "old_dbtrail"
	forwardUnknown  = "unknown"
)

// forwardTimeout bounds one call of the route, and forwardDeadline one press
// of the button, which reads DBTrail's list first. Vars for tests.
var (
	forwardTimeout  = 15 * time.Second
	forwardDeadline = 20 * time.Second
)

// forwardDoing is what the button's refusals say the user does.
const forwardDoing = "let DBTrail's port forward with DBTrail's own login"

// forwardResult is what the tab shows about forwarding after a press: the
// state and the plugin's sentence about it. Warning is DBTrail's fixed
// sentence about the capture account, "" for none.
type forwardResult struct {
	State   string `json:"state"`
	Message string `json:"message"`
	Warning string `json:"warning,omitempty"`
}

// forwardAnswer is DBTrail's 200 to the route (registrationCaptureAnswerDTO).
type forwardAnswer struct {
	Forwarding            string `json:"forwarding"`
	ForwardingNote        string `json:"forwarding_note"`
	CaptureAccountWarning string `json:"capture_account_warning"`
}

// forwardCapture tells DBTrail its ports may forward server id's statements
// as the account it captures with. passwords are redacted from its refusals.
func (c *registrationClient) forwardCapture(ctx context.Context, id string, passwords ...string) (forwardAnswer, error) {
	var out forwardAnswer
	if id == "" {
		return out, badGateway("DBTrail listed this database's server without an id, so the plugin cannot ask it")
	}
	path := "/api/servers/" + url.PathEscape(id) + "/route"
	body := struct {
		CaptureAccount bool `json:"capture_account"`
	}{true}
	if err := c.send(ctx, http.MethodPut, path, body, http.StatusOK, &out, passwords...); err != nil {
		return out, err
	}
	if !slices.Contains([]string{forwardCapture, forwardUser, forwardOff}, out.Forwarding) {
		return out, noted(c.unreadable("PUT "+path), http.StatusOK, false)
	}
	return out, nil
}

// ownLoginInUse says whether DBTrail captures srv with the login the
// own-login button creates for the instance: the account it connects with is
// the one named after the instance (ownAccountName), as the button's plan
// "already" decides, and is not the account OpenEverest publishes.
func ownLoginInUse(srv dbtrailServer, own, published string) bool {
	user := strings.TrimSpace(srv.SourceUser)
	return user != "" && user == own && user != strings.TrimSpace(published)
}

// captureForwarding is what DBTrail's port does with srv's statements, from
// DBTrail's list (the same rules as pgForwardTargetOf in internal/console),
// while DBTrail captures with its own login; "" when it does not.
func captureForwarding(srv dbtrailServer, own, published string) string {
	if !ownLoginInUse(srv, own, published) {
		return ""
	}
	switch {
	case srv.RouteUnreadable:
		return forwardOff
	case srv.HasRoute && !srv.RouteIsCapture:
		return forwardUser
	case srv.ForwardWithCaptureAccount && srv.CaptureAccountRefused != "":
		return forwardOff
	case srv.ForwardWithCaptureAccount:
		return forwardCapture
	}
	return forwardNotAsked
}

// The fixed reasons the section gives for "off", chosen from DBTrail's list
// (the same causes as registrationForwarding in internal/console). DBTrail's
// own text about the cause is not passed through.
const (
	forwardOffRouteUnreadable = "the forwarding account saved on the server cannot be read"
	forwardOffSourceRefused   = "the source address is not one the port can forward with as the capture account"
)

// captureForwardingReason is why the port does not forward srv's statements
// with the capture account when captureForwarding says "off", "" for any
// other state.
func captureForwardingReason(srv dbtrailServer, own, published string) string {
	if captureForwarding(srv, own, published) != forwardOff {
		return ""
	}
	if srv.RouteUnreadable {
		return forwardOffRouteUnreadable
	}
	return forwardOffSourceRefused
}

// urlUserInfo is a URL's scheme and user info: everything up to the last @
// before the host ends, so a password holding an @ is taken whole.
var urlUserInfo = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.-]*://)([^\s/?#]*)@`)

// hiddenPassword stands for a password= value taken out, as redact writes a
// known password.
const hiddenPassword = "[password]"

// passwordValue is a password=value pair, bare or quoted, as a URL query or
// a key=value connection string writes it.
var passwordValue = regexp.MustCompile(`(?i)(\bpassword[ \t]*=[ \t]*)('[^']*'|"[^"]*"|[^\s&;'"]+)`)

// hideURLPasswords takes out of s the password of every URL
// (scheme://user:password@host keeps scheme://user@host) and the value of
// every password=. DBTrail's sentences may name a source, whose password the
// plugin does not know, so it cannot be redacted by value. send calls it
// before it cuts DBTrail's sentence, so a cut never leaves part of one.
func hideURLPasswords(s string) string {
	s = urlUserInfo.ReplaceAllStringFunc(s, func(m string) string {
		sub := urlUserInfo.FindStringSubmatch(m)
		user, _, withPassword := strings.Cut(sub[2], ":")
		if !withPassword {
			return m
		}
		return sub[1] + user + "@"
	})
	return passwordValue.ReplaceAllString(s, "${1}"+hiddenPassword)
}

// forwardAsk is one call of the route: where names the instance and the user
// for the log, passwords are the ones the plugin knows DBTrail may name (send
// redacts them before it hides the patterns and cuts), hide takes out the
// same passwords from what the plugin writes.
type forwardAsk struct {
	where, id, account string
	passwords          []string
	hide               func(string) string
}

// askForwarding calls the route once and says how it ended, in one log line.
// It never asks again: the route makes DBTrail log in to the database.
func (s *server) askForwarding(ctx context.Context, a forwardAsk) forwardResult {
	clean := func(v string) string { return hideURLPasswords(a.hide(v)) }
	ans, err := s.registration.forwardCapture(ctx, a.id, a.passwords...)
	var r forwardResult
	status, code, detail := http.StatusOK, "", ""
	if err != nil {
		status, detail = 0, ": "+clean(err.Error())
		var se *statusError
		if errors.As(err, &se) {
			status, code = se.upstream, se.code
			if status == 0 {
				status = se.answered
			}
			if se.logged {
				// send logged this failure itself, with the transport's words.
				detail = ""
			}
		}
		r = forwardRefusal(err, a.account, s.registration.base, clean)
	} else {
		r = forwardWords(ans, a.account, clean)
	}
	httpText := "no HTTP answer"
	if status != 0 {
		httpText = fmt.Sprintf("HTTP %d", status)
	}
	log.Printf("forward: %s, DBTrail server %s: %s, code %q, state %s, warning %t%s", a.where, a.id, httpText, cutText(code, 64), r.State, r.Warning != "", detail)
	return r
}

// forwardWords says what DBTrail's 200 means, from its forwarding word.
func forwardWords(ans forwardAnswer, account string, clean func(string) string) forwardResult {
	r := forwardResult{State: ans.Forwarding}
	switch ans.Forwarding {
	case forwardCapture:
		r.Message = fmt.Sprintf("DBTrail's port may now forward to this database, logged in as %s, the statements the copy cannot answer. "+
			"Such a statement can do only what %s may do on the database.", account, account)
		if w := strings.TrimSpace(ans.CaptureAccountWarning); w != "" {
			r.Warning = cutText(clean(w), turnOnMaxMessage)
		}
	case forwardUser:
		r.Message = fmt.Sprintf("DBTrail saved the answer, and its port forwards this server's statements with the forwarding user saved for it in DBTrail, not with %s, while that user is set.", account)
	default:
		note := strings.TrimSuffix(strings.TrimSpace(cutText(clean(ans.ForwardingNote), turnOnMaxMessage)), ".")
		if note == "" {
			note = "its answer does not say why"
		}
		r.Message = fmt.Sprintf("DBTrail saved the answer, but its port does not forward this server's statements with %s: %s.", account, note)
	}
	return r
}

// The texts of an answer that is not a 200.
const (
	forwardMismatchText = "DBTrail refused the request the plugin sent, so nothing changed: this plugin and this DBTrail do not match. Upgrade the one that is older."
	forwardOldText      = "This DBTrail cannot do this: it does not let the plugin allow its port to forward with DBTrail's own login, so nothing changed. Upgrade DBTrail to a release after 0.175.0."
)

// forwardWarningLost is said when the answer is not known: DBTrail's warning
// about the account comes only in that answer.
func forwardWarningLost(account string) string {
	return fmt.Sprintf(" If DBTrail had a warning about %s, it did not arrive either: a person with full access sees it when saving this setting in DBTrail's web interface.", account)
}

// forwardRefusal words an answer of DBTrail's that is not a 200, by its code
// and status, never by its sentence. clean takes the passwords out of the
// sentences it passes through.
func forwardRefusal(err error, account, base string, clean func(string) string) forwardResult {
	refused := func(text string) forwardResult { return forwardResult{State: forwardRefused, Message: text} }
	unknown := func(text string) forwardResult {
		return forwardResult{State: forwardUnknown, Message: text + forwardWarningLost(account)}
	}
	if errors.Is(err, errMaybeDone) {
		return unknown(fmt.Sprintf("The plugin asked DBTrail to let its port forward with %s, and DBTrail's answer did not arrive or cannot be read, "+
			"so whether it does is not known. This section says it once the tab reads DBTrail again.", account))
	}
	var se *statusError
	if !errors.As(err, &se) {
		return refused("The plugin could not ask DBTrail: " + strings.TrimSuffix(clean(err.Error()), ".") + ".")
	}
	if se.upstream == 0 {
		// The plugin's own words about the call: nothing reached DBTrail, or
		// DBTrail refused the token itself.
		return refused("The plugin could not ask DBTrail: " + strings.TrimSuffix(clean(se.message), ".") + ".")
	}
	switch se.code {
	case "registration_fields", "invalid_body", "body_too_large", "body_unreadable":
		return refused(forwardMismatchText)
	case "registration_token_route":
		return forwardResult{State: forwardOld, Message: forwardOldText}
	case "registration_source_refused":
		return refused("DBTrail takes this answer from the plugin only for a server whose address is a service name of the cluster, and this server's is not, so nothing changed. " +
			"A person can give the answer when editing the server in DBTrail's web interface.")
	case "no_source":
		return refused("DBTrail has no source saved for this server, so there is nothing to forward to, and nothing changed.")
	case "source_unreadable":
		return refused("DBTrail cannot read the source saved for this server, so nothing changed. Check the server in DBTrail's web interface.")
	case "unknown_server":
		return refused("DBTrail no longer has this server, so nothing changed.")
	case "boot_server":
		return refused("This is the server given on DBTrail's command line, which DBTrail does not change from here, so nothing changed.")
	case "registry_read_only":
		return refused("DBTrail's list of servers is read-only, so the answer was not saved.")
	case "save_failed":
		return refused("DBTrail could not save the answer, so nothing changed. DBTrail's log says why.")
	case "":
		switch {
		case se.upstream == http.StatusForbidden && se.jsonBody, se.upstream == http.StatusNotFound:
			// A DBTrail without the route: its token refuses every route
			// outside its list with a 403 of its own, with no code.
			return forwardResult{State: forwardOld, Message: forwardOldText}
		case se.upstream == http.StatusForbidden:
			return refused(fmt.Sprintf("Something between the plugin and DBTrail answered HTTP 403, without DBTrail's own words: a proxy, a service mesh, "+
				"or a dbtrail.url that does not point at DBTrail's web interface (it is %s).", base))
		}
	}
	if se.upstream >= 500 {
		// Not one of the route's refusals: DBTrail may have saved the answer.
		return unknown(fmt.Sprintf("The plugin asked DBTrail to let its port forward with %s, and DBTrail answered HTTP %d, "+
			"which does not say whether it saved the answer. This section says it once the tab reads DBTrail again.", account, se.upstream))
	}
	said := strings.TrimSuffix(clean(se.message), ".")
	const notKnown = " The plugin does not know this answer, so whether DBTrail saved it is not known: this section shows what DBTrail's port does once the tab reads DBTrail again."
	word := ""
	if se.code != "" {
		// A code of a newer DBTrail: shown, as a word only.
		word = " (an unknown code)"
		if plainWord.MatchString(se.code) && len(se.code) <= 64 {
			word = " (" + se.code + ")"
		}
	}
	if !se.jsonBody {
		// Not DBTrail's format: something else may have answered.
		return unknown(said + word + "." + notKnown)
	}
	// DBTrail's own refusal: the route checks before it saves.
	return refused(said + word + ". Nothing changed.")
}

// forwardAfterLogin is askForwarding at the end of a click of the own-login
// button, when there is time left in it for one call; else it does not ask.
func (s *server) forwardAfterLogin(ctx context.Context, a forwardAsk) forwardResult {
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) < forwardTimeout+2*time.Second {
		log.Printf("forward: %s, DBTrail server %s: not asked, no time left in the click", a.where, a.id)
		return forwardResult{State: forwardNotAsked, Message: "The plugin did not ask DBTrail to let its port forward with " + a.account +
			": this click had no time left for it. Use the button for it in this section."}
	}
	c, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	return s.askForwarding(c, a)
}

// POST /api/forward?k8sCluster=&namespace=&instance=
//
// Tells DBTrail its port may forward the instance's statements with
// DBTrail's own login, when DBTrail captures with it and has not been told.
func (s *server) handleForward(w http.ResponseWriter, r *http.Request) {
	// Not the request's context: a closed tab must not cut the call off.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), forwardDeadline)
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
	res, asked, err := s.forward(ctx, token, ref, &user)
	where := fmt.Sprintf("%s/%s/%s by %q", ref.k8sCluster, ref.namespace, ref.name, user)
	switch {
	case err != nil:
		log.Printf("forward: %s: not asked: %v", where, err)
		writeError(w, err)
		return
	case !asked:
		// askForwarding logs the presses that called the route.
		log.Printf("forward: %s: not asked, DBTrail's list says %s", where, res.State)
	}
	writeJSON(w, http.StatusOK, res)
}

// forward is handleForward's work. It calls the route only when DBTrail's
// list says DBTrail captures with its own login and was not told yet; asked
// says whether it did.
func (s *server) forward(ctx context.Context, token string, ref instanceRef, user *string) (forwardResult, bool, error) {
	var none forwardResult
	fail := func(status int, format string, a ...any) (forwardResult, bool, error) {
		return none, false, &statusError{status: status, message: fmt.Sprintf(format, a...)}
	}
	t, err := s.clickTarget(ctx, token, ref, user, forwardDoing)
	if err != nil {
		return none, false, err
	}
	if t.family != familyPostgres {
		return fail(http.StatusUnprocessableEntity, "the plugin lets DBTrail's port forward with DBTrail's own login on PostgreSQL databases only")
	}
	if strings.TrimSpace(t.conn.Host) == "" {
		return fail(http.StatusUnprocessableEntity, "OpenEverest publishes no address for this database")
	}
	if refusal, held := s.turnOns.take(ref, clickForward); refusal != "" {
		return none, false, &statusError{status: http.StatusConflict, message: refusal, unknown: held}
	}
	defer s.turnOns.end(ref)
	servers, err := s.dbtrail.servers(ctx)
	if err != nil {
		return fail(http.StatusBadGateway, "%s", err.Error())
	}
	saved, err := s.findSavedIn(servers, ref, t.provider, t.family, t.in, t.conn)
	if err != nil {
		return none, false, err
	}
	if saved == nil {
		return fail(http.StatusConflict, "DBTrail does not record this database yet: press Turn on DBTrail first")
	}
	account := ownAccountName(ref.name, familyPostgres)
	state := captureForwarding(*saved, account, t.conn.Username)
	switch state {
	case "":
		current := strings.TrimSpace(saved.SourceUser)
		switch {
		case current == "":
			return fail(http.StatusConflict, "DBTrail's list does not say which account it connects to this database with, so the plugin does not let its port forward with it. Upgrade DBTrail")
		case current == account:
			// Named like the own login, and the account OpenEverest publishes.
			return fail(http.StatusConflict, "DBTrail connects to this database as %s, which is also the account OpenEverest publishes, so the plugin does not let its port forward with it: "+
				"that account may do more than DBTrail needs. Give the database another account to publish, then create DBTrail's own login in this section", current)
		}
		return fail(http.StatusConflict, "DBTrail connects to this database as %s, not with its own login %s, so the plugin does not let its port forward with that account. "+
			"Create DBTrail's own login first, in this section", current, account)
	case forwardNotAsked:
		c, cancel := context.WithTimeout(ctx, forwardTimeout)
		defer cancel()
		hide := func(v string) string { return redactText(v, t.conn.Password) }
		where := fmt.Sprintf("%s/%s/%s by %q", ref.k8sCluster, ref.namespace, ref.name, *user)
		return s.askForwarding(c, forwardAsk{where: where, id: saved.ID, account: account, passwords: []string{t.conn.Password}, hide: hide}), true, nil
	}
	// Told already: asking again would only make DBTrail log in once more.
	reason := captureForwardingReason(*saved, account, t.conn.Username)
	return forwardResult{State: state, Message: forwardStateText(state, account, reason)}, false, nil
}

// forwardStateText is forwardWords for a state read from DBTrail's list,
// with nothing asked. reason is captureForwardingReason.
func forwardStateText(state, account, reason string) string {
	switch state {
	case forwardCapture:
		return fmt.Sprintf("DBTrail was told already that its port may forward to this database, logged in as %s, the statements the copy cannot answer. "+
			"A warning DBTrail may have about %s shows to a person with full access who saves this setting in DBTrail's web interface. Nothing was asked again.", account, account)
	case forwardUser:
		return fmt.Sprintf("DBTrail's port forwards this server's statements with the forwarding user saved for it in DBTrail, not with %s, while that user is set. Nothing was asked.", account)
	}
	if reason == "" {
		reason = "the server's settings in DBTrail's web interface say why"
	}
	return fmt.Sprintf("DBTrail's port does not forward this server's statements with %s: %s. Nothing was asked.", account, reason)
}
