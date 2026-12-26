package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/dbtrail/dbtrail/internal/config"
)

// PUT and DELETE /api/servers/{id}/route: the forwarding account of one
// server, and nothing else of it.
//
// The account is also a field of PUT /api/servers/{id}. That route is the
// edit form's: it replaces the entry, so a field the body leaves out is
// cleared (the schema filter, the S3 store...). Fine for a form that always
// sends every field, and a trap for a script or a command that means to
// change one thing. This route changes that one thing.

// handleRouteUserPut serves PUT /api/servers/{id}/route: {"user": ...,
// "password": ...}. A user alone keeps the password when it is the stored
// account's; a password alone replaces the stored account's. On a MySQL or
// MariaDB the login is tried first, and one that fails saves nothing.
func (s *Server) handleRouteUserPut(w http.ResponseWriter, r *http.Request) {
	if authKindFrom(r.Context()) == authKindRegistration {
		s.registrationCaptureAnswer(w, r)
		return
	}
	var body struct {
		User     *string `json:"user"`
		Password *string `json:"password"`
		// CaptureAccount is the answer about forwarding with the capture
		// account (#3054, capture_forward.go), sent alone.
		CaptureAccount *bool `json:"capture_account"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		writeRouteBodyError(w, err)
		return
	}
	if dec.More() {
		writeJSONErrorCode(w, http.StatusBadRequest, "the body holds more than one JSON value", codeInvalidBody)
		return
	}
	if body.CaptureAccount != nil {
		if body.User != nil || body.Password != nil {
			writeJSONErrorCode(w, http.StatusBadRequest, `send "capture_account" alone, or "user" and "password" without it: they are two settings`, codeInvalidBody)
			return
		}
		s.saveCaptureAnswer(w, r, *body.CaptureAccount)
		return
	}
	// An empty user here would remove the account, which is what DELETE is
	// for; an empty password is not a password.
	if (body.User == nil && body.Password == nil) ||
		(body.User != nil && strings.TrimSpace(*body.User) == "") ||
		(body.Password != nil && *body.Password == "") {
		writeJSONErrorCode(w, http.StatusBadRequest, `send "user", "password" or both, none of them empty, or "capture_account" alone; DELETE removes the forwarding account`, codeInvalidBody)
		return
	}
	s.saveRouteUser(w, r, serverRequest{RouteUser: body.User, RoutePassword: body.Password})
}

// handleRouteUserDelete serves DELETE /api/servers/{id}/route.
func (s *Server) handleRouteUserDelete(w http.ResponseWriter, r *http.Request) {
	empty := ""
	s.saveRouteUser(w, r, serverRequest{RouteUser: &empty})
}

func (s *Server) saveRouteUser(w http.ResponseWriter, r *http.Request, req serverRequest) {
	id := r.PathValue("id")
	if id == bootServerID {
		writeJSONErrorCode(w, http.StatusConflict, "the command-line server cannot be edited; it mirrors --index-dsn", codeBootServer)
		return
	}
	// The login is tried before anything is saved, and outside the registry's
	// lock: it is network time (routeProbeTimeout at most), and every other
	// request of the interface waits on that lock.
	try := s.tryRouteLogin(r.Context(), id, req)
	if try.err != "" {
		writeJSONErrorCode(w, http.StatusBadRequest, try.err, codeForwardingLoginFailed)
		return
	}
	// Worked out and saved under one hold of the registry's lock, from the
	// entry as it is at that moment: every other field is the one stored.
	var old, saved ServerEntry
	var buildErr, changedErr error
	err := s.cm.reg.UpdateWith(id, func(cur ServerEntry) (ServerEntry, bool) {
		old = cur
		dsn, err := buildRouteDSN(req, cur.RouteDSN, cur.SourceDSN, cur.SourceDSN, cur.SourceFlavor())
		if err != nil {
			buildErr = err
			return cur, false
		}
		// The entry may have changed while the login was being tried (its
		// address, its TLS): what is saved is what was tried, or nothing.
		if s.routeLoginNeeded(cur, dsn) && (dsn != try.dsn || cur.SourceSSL() != try.ssl) {
			changedErr = errors.New("the server was changed while the forwarding user's login was being tried, so nothing was saved; try again")
			return cur, false
		}
		cur.RouteDSN = dsn
		saved = cur
		return cur, true
	})
	switch {
	case buildErr != nil:
		writeJSONErrorCode(w, http.StatusBadRequest, buildErr.Error(), codeInvalidForwardingUser)
		return
	case changedErr != nil:
		writeJSONErrorCode(w, http.StatusConflict, changedErr.Error(), codeServerChanged)
		return
	case errors.Is(err, ErrUnknownServer):
		writeJSONErrorCode(w, http.StatusNotFound, ErrUnknownServer.Error(), codeUnknownServer)
		return
	case err != nil:
		writeJSONErrorCode(w, registryErrStatus(err), err.Error(), registryErrCode(err))
		return
	}
	// Connections the port opened as the old account must not outlive it.
	if forwardChanged(old, saved) {
		s.dropRoutedConns(id, "the account the port forwards with changed", forwardDSNOf(old), old.SourceSSL())
	}
	if try.dsn != "" {
		// This login worked just now: whatever the Connect page says about
		// the source having refused it is over, as in probeRouteAccount.
		s.routing.setAccountRefused(id, "")
	}
	dto := s.entryDTO(saved)
	dto.RouteNotTried = try.notTried
	writeJSON(w, http.StatusOK, dto)
}

// routeLoginTry is what came of trying the forwarding account a request would
// save. All zero: there is no login to try (a removal, a PostgreSQL, an
// account saveRouteUser itself refuses or that the port never opens).
type routeLoginTry struct {
	// dsn and ssl: the login worked, with exactly these.
	dsn string
	ssl config.SSL
	// notTried: this process has no client to log in with, and why.
	notTried string
	// err: the login failed, worded for the person. Never a password.
	err string
}

// tryRouteLogin logs in with the forwarding account req would leave server id
// with, as the MySQL port would: same address, same TLS, the port's own
// client. Saved untried, an account that does not exist was found by the
// port's first client, as error 2006, after the command had said "forwards
// as".
func (s *Server) tryRouteLogin(ctx context.Context, id string, req serverRequest) routeLoginTry {
	cur, ok := s.cm.reg.Get(id)
	if !ok {
		return routeLoginTry{} // the save says so
	}
	dsn, err := buildRouteDSN(req, cur.RouteDSN, cur.SourceDSN, cur.SourceDSN, cur.SourceFlavor())
	if err != nil {
		return routeLoginTry{} // the save says so
	}
	if !s.routeLoginNeeded(cur, dsn) {
		if s.routeAccountProbe == nil && routeLoginPossible(cur, dsn) {
			return routeLoginTry{notTried: "this DBTrail process serves no MySQL port to forward from"}
		}
		return routeLoginTry{}
	}
	ctx, cancel := context.WithTimeout(ctx, routeProbeTimeout)
	defer cancel()
	ssl := cur.SourceSSL()
	if err := s.routeAccountProbe(ctx, dsn, ssl, routeProbeTimeout); err != nil {
		text := scrubDSNError(err, dsn)
		slog.Info("console: forwarding user not saved, its login failed", "id", id, "user", config.DSNUser(dsn), "error", text)
		return routeLoginTry{err: fmt.Sprintf("DBTrail could not log in as %s to %s from the machine this process runs on: %s. The forwarding user was not saved. If that user may log in only from a router on another machine, save it in the web interface (edit the server), which does not try the login",
			config.DSNUser(dsn), config.DSNHost(dsn), text)}
	}
	return routeLoginTry{dsn: dsn, ssl: ssl}
}

// routeLoginPossible: dsn is an account the MySQL port would open for cur. Not
// a removal, not a PostgreSQL, and not the capture account, which the port
// never opens: the answer says that one is set and refused.
func routeLoginPossible(cur ServerEntry, dsn string) bool {
	if cur.SourceFlavor() == FlavorPostgres {
		return false
	}
	state, _ := routeAccountState(dsn, cur.SourceDSN)
	return state == routeSeparate
}

func (s *Server) routeLoginNeeded(cur ServerEntry, dsn string) bool {
	return s.routeAccountProbe != nil && routeLoginPossible(cur, dsn)
}

// saveCaptureAnswer saves the answer about forwarding with the capture
// account (#3054) through the registry's only writer of it.
func (s *Server) saveCaptureAnswer(w http.ResponseWriter, r *http.Request, on bool) {
	saved, warning, ok := s.storeCaptureAnswer(w, r, r.PathValue("id"), on, nil)
	if !ok {
		return
	}
	dto := s.entryDTO(saved)
	dto.CaptureAccountWarning = warning
	writeJSON(w, http.StatusOK, dto)
}

// storeCaptureAnswer is saveCaptureAnswer up to its answer: it saves the
// answer for server id and returns the entry saved and, for a yes, the
// warning about the capture role. allow, when set, runs on the stored entry
// under the registry's lock before the save (SetForwardWithCaptureAccountIf);
// a *sourceRefusal from it is the registration token's 403, and
// errRegistrationNotPostgres its 400. False: the refusal is written, with a
// code.
func (s *Server) storeCaptureAnswer(w http.ResponseWriter, r *http.Request, id string, on bool, allow func(ServerEntry) error) (ServerEntry, string, bool) {
	registration := authKindFrom(r.Context()) == authKindRegistration
	name := ""
	refuse := func(status int, msg, code string) {
		if registration {
			registrationRefused(w, r, status, msg, code, name, id)
			return
		}
		writeJSONErrorCode(w, status, msg, code)
	}
	if id == bootServerID {
		refuse(http.StatusConflict, "the command-line server cannot be edited; it mirrors --index-dsn", codeBootServer)
		return ServerEntry{}, "", false
	}
	old, ok := s.cm.reg.Get(id)
	if !ok {
		refuse(http.StatusNotFound, ErrUnknownServer.Error(), codeUnknownServer)
		return ServerEntry{}, "", false
	}
	name = old.Name
	saved, err := s.cm.reg.SetForwardWithCaptureAccountIf(id, on, allow)
	var refused *sourceRefusal
	switch {
	case errors.As(err, &refused):
		recordConsoleDeny(r, "authz.denied", "", map[string]string{"reason": reasonRegistrationSourceRefused})
		refuse(http.StatusForbidden, refused.Error(), reasonRegistrationSourceRefused)
		return ServerEntry{}, "", false
	case errors.Is(err, errRegistrationNotPostgres):
		// Not a denial: the token may reach this server, and the setting
		// means nothing on it (#3832).
		refuse(http.StatusBadRequest, err.Error(), reasonRegistrationNotPostgres)
		return ServerEntry{}, "", false
	case errors.Is(err, errNoSourceToForward):
		refuse(http.StatusBadRequest, err.Error(), codeNoSource)
		return ServerEntry{}, "", false
	case errors.Is(err, errSourceUnreadable):
		refuse(http.StatusBadRequest, err.Error(), codeSourceUnreadable)
		return ServerEntry{}, "", false
	case err != nil:
		status, msg, code := registryErrStatus(err), err.Error(), registryErrCode(err)
		if registration && status >= http.StatusInternalServerError {
			// The real error is for the log only (registrationSaveFailedMessage).
			slog.Warn("console: forwarding answer could not be saved (registration token)", "server", name, "id", id, "error", msg)
			msg = registrationSaveFailedMessage
		}
		refuse(status, msg, code)
		return ServerEntry{}, "", false
	}
	changed := forwardChanged(old, saved)
	if changed {
		s.dropRoutedConns(id, "the account the port forwards with changed", forwardDSNOf(old), old.SourceSSL())
	}
	warning := ""
	// The check opens a connection to the source. The registration token
	// gets a fixed sentence for whatever it finds, and a controller repeats
	// this request on a timer, so for that token it runs only on the request
	// that changes what the port forwards as (#3831). A person gets the
	// check, and its words, on every save.
	if on && (!registration || changed) {
		warning = s.captureRoleWarning(r.Context(), saved)
	}
	return saved, warning, true
}

// registrationCaptureBeforeSave, when set, runs in registrationCaptureAnswer
// between the first check of the source and the save. Only a test sets it,
// to edit the server in that window: the check under the registry's lock is
// what refuses then.
var registrationCaptureBeforeSave func(id string)

// sourceRefusal is registrationSourceRefusal's answer when it comes back
// from under the registry's lock.
type sourceRefusal struct{ error }

// registrationCaptureAnswer is PUT /api/servers/{id}/route from the
// registration token: {"capture_account": true} only, for a server whose
// source is inside the cluster, answered with the short view of the server
// GET /api/servers gives the token, what the ports now do with it, and a
// fixed sentence for any warning about the capture role. Checked in this
// order, each before anything is saved: the body (400, 413), the
// command-line server (409), the server (404), its source (403, checked
// again under the registry's lock when the answer is saved). Every refusal
// is logged (registrationRefused).
func (s *Server) registrationCaptureAnswer(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			registrationRefused(w, r, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body too large (limit %d bytes)", tooLarge.Limit), codeBodyTooLarge, "", id)
			return
		}
		registrationRefused(w, r, http.StatusBadRequest, registrationBodyUnreadableMessage, codeBodyUnreadable, "", id)
		return
	}
	if registrationRouteBodyRefusal(body) {
		registrationRefused(w, r, http.StatusBadRequest, registrationRouteBodyMessage, reasonRegistrationFields, "", id)
		return
	}
	if id != bootServerID {
		e, ok := s.cm.reg.Get(id)
		if !ok {
			registrationRefused(w, r, http.StatusNotFound, ErrUnknownServer.Error(), codeUnknownServer, "", id)
			return
		}
		// A server with no source goes on to the save's 400 no_source.
		if e.SourceDSN != "" && !registrationMayUseSource(w, r, e) {
			return
		}
	}
	allow := func(e ServerEntry) error {
		if e.SourceDSN == "" {
			return nil // refused by the save: errNoSourceToForward
		}
		if err := registrationSourceRefusal(e.SourceFlavor(), e.SourceDSN); err != nil {
			return &sourceRefusal{err}
		}
		// Only the PostgreSQL port forwards with the capture account
		// (capture_forward.go): on any other server the yes would sit stored
		// and change nothing but the MySQL port's refusal sentence.
		if !e.IsPostgres() {
			return errRegistrationNotPostgres
		}
		return nil
	}
	if registrationCaptureBeforeSave != nil {
		registrationCaptureBeforeSave(id)
	}
	saved, warning, ok := s.storeCaptureAnswer(w, r, id, true, allow)
	if !ok {
		return
	}
	if warning != "" {
		warning = registrationCaptureWarning
	}
	state, note := registrationForwarding(saved)
	slog.Info("console: forwarding with the capture account allowed with the registration token", "actor", registrationTokenActor,
		"server", saved.Name, "id", saved.ID, "forwarding", state, "remote", r.RemoteAddr)
	writeJSON(w, http.StatusOK, registrationCaptureAnswerDTO{
		scopedServerDTO:       scopedServerView(s.entryDTO(saved)),
		Forwarding:            state,
		ForwardingNote:        note,
		CaptureAccountWarning: warning,
	})
}

// registrationCaptureAnswerDTO is the answer to registrationCaptureAnswer:
// the short view; forwarding, what the ports do with the server now
// (registrationForwarding), and why when it is "off"; and the fixed sentence
// registrationCaptureWarning when the request turned the setting on and
// DBTrail has a warning about the capture role.
type registrationCaptureAnswerDTO struct {
	scopedServerDTO
	Forwarding            string `json:"forwarding"`
	ForwardingNote        string `json:"forwarding_note,omitempty"`
	CaptureAccountWarning string `json:"capture_account_warning,omitempty"`
}
