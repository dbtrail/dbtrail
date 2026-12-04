package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
		writeBodyDecodeError(w, err)
		return
	}
	if dec.More() {
		writeJSONError(w, http.StatusBadRequest, "the body holds more than one JSON value")
		return
	}
	if body.CaptureAccount != nil {
		if body.User != nil || body.Password != nil {
			writeJSONError(w, http.StatusBadRequest, `send "capture_account" alone, or "user" and "password" without it: they are two settings`)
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
		writeJSONError(w, http.StatusBadRequest, `send "user", "password" or both, none of them empty, or "capture_account" alone; DELETE removes the forwarding account`)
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
		writeJSONError(w, http.StatusConflict, "the command-line server cannot be edited; it mirrors --index-dsn")
		return
	}
	// The login is tried before anything is saved, and outside the registry's
	// lock: it is network time (routeProbeTimeout at most), and every other
	// request of the interface waits on that lock.
	try := s.tryRouteLogin(r.Context(), id, req)
	if try.err != "" {
		writeJSONError(w, http.StatusBadRequest, try.err)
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
		writeJSONError(w, http.StatusBadRequest, buildErr.Error())
		return
	case changedErr != nil:
		writeJSONError(w, http.StatusConflict, changedErr.Error())
		return
	case errors.Is(err, ErrUnknownServer):
		writeJSONError(w, http.StatusNotFound, ErrUnknownServer.Error())
		return
	case err != nil:
		writeJSONError(w, registryErrStatus(err), err.Error())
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
	id := r.PathValue("id")
	if id == bootServerID {
		writeJSONError(w, http.StatusConflict, "the command-line server cannot be edited; it mirrors --index-dsn")
		return
	}
	old, ok := s.cm.reg.Get(id)
	if !ok {
		writeJSONError(w, http.StatusNotFound, ErrUnknownServer.Error())
		return
	}
	saved, err := s.cm.reg.SetForwardWithCaptureAccount(id, on)
	switch {
	case errors.Is(err, errNoSourceToForward), errors.Is(err, errSourceUnreadable):
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	case errors.Is(err, ErrUnknownServer):
		writeJSONError(w, http.StatusNotFound, ErrUnknownServer.Error())
		return
	case err != nil:
		writeJSONError(w, registryErrStatus(err), err.Error())
		return
	}
	if forwardChanged(old, saved) {
		s.dropRoutedConns(id, "the account the port forwards with changed", forwardDSNOf(old), old.SourceSSL())
	}
	dto := s.entryDTO(saved)
	if on {
		dto.CaptureAccountWarning = s.captureRoleWarning(r.Context(), saved)
	}
	writeJSON(w, http.StatusOK, dto)
}
