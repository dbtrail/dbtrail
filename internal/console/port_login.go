package console

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// A server's application login on the MySQL-protocol port: a username and a
// password that open the port for that server alone.
//
// It exists for a proxy in front of the application, ProxySQL first among
// them. A proxy logs into every backend with the username and password the
// application logged into it with (ProxySQL separates the two only for LDAP
// and AWS IAM logins), so with the port's shared password the application's
// password on its MySQL would have to change. With a login saved here, the
// proxy reaches the port with the credentials the application already uses,
// and the port answers for this server only.

// CopyOnlySuffix, after a server's id or name in the username a client
// connects as, asks for the copy alone (#2341): "shop@copy". A login may not
// end in it, or "<login>@copy" would mean two things.
const CopyOnlySuffix = "@copy"

// maxPortUserLen is MySQL's limit on a username (8.0 and later): no
// application can log into MySQL with a longer one.
const maxPortUserLen = 32

// maxPortPasswordLen bounds what is kept; it is far above any real password.
const maxPortPasswordLen = 512

// errPortLoginInvalid marks a login refused for its own shape (the value
// sent), which the API answers with 400.
var errPortLoginInvalid = errors.New("invalid application login")

// validatePortLoginShape checks the parts of a login that do not depend on
// the other servers.
func validatePortLoginShape(user, password string) error {
	if err := portLoginShape(user, password); err != nil {
		if errors.Is(err, ErrPortLoginConflict) {
			return err
		}
		return fmt.Errorf("%w: %w", errPortLoginInvalid, err)
	}
	return nil
}

func portLoginShape(user, password string) error {
	switch {
	case user == "":
		return errors.New("the login's username is required")
	case password == "":
		return errors.New("the login's password is required")
	case !utf8.ValidString(user):
		return errors.New("the login's username is not valid UTF-8")
	case strings.TrimSpace(user) != user:
		return errors.New("the login's username starts or ends with a space: a client sends it as typed, so it would never match")
	case utf8.RuneCountInString(user) > maxPortUserLen:
		return fmt.Errorf("the login's username is longer than %d characters, the most MySQL and ProxySQL accept", maxPortUserLen)
	case len(password) > maxPortPasswordLen:
		return fmt.Errorf("the login's password is longer than %d bytes", maxPortPasswordLen)
	case strings.ContainsRune(password, 0):
		return errors.New("the login's password holds a NUL byte, which no MySQL client can send")
	}
	for _, r := range user {
		if unicode.IsControl(r) {
			return errors.New("the login's username holds a control character")
		}
	}
	if strings.EqualFold(user, bootServerID) {
		return fmt.Errorf("%w: %q names the command-line server", ErrPortLoginConflict, bootServerID)
	}
	if len(user) >= len(CopyOnlySuffix) && strings.EqualFold(user[len(user)-len(CopyOnlySuffix):], CopyOnlySuffix) {
		return fmt.Errorf("the login's username ends in %q, which asks for the copy alone", CopyOnlySuffix)
	}
	return nil
}

// portLoginConflict reports what makes user, as entry id's login, the same
// username as something else on the port: another server's id or name, or
// another server's login. Case is ignored on purpose, though the port
// matches exactly: two usernames that differ only in case are a trap.
// Entry id's own name and id are allowed: either one selects the same server.
func portLoginConflict(entries []ServerEntry, id, user string) error {
	for _, e := range entries {
		if e.ID == id {
			continue
		}
		switch {
		case strings.EqualFold(e.ID, user):
			return fmt.Errorf("%w: %q is the id of server %q", ErrPortLoginConflict, user, e.Name)
		case strings.EqualFold(e.Name, user):
			return fmt.Errorf("%w: %q is the name of another server", ErrPortLoginConflict, user)
		case e.PortUser != "" && strings.EqualFold(e.PortUser, user):
			return fmt.Errorf("%w: %q is the application login of server %q", ErrPortLoginConflict, user, e.Name)
		}
	}
	return nil
}

// groupLoginConflict refuses a login that is a server group's name: the port
// takes that username as the group (#3925).
func groupLoginConflict(groups []ServerGroup, user string) error {
	for _, g := range groups {
		if strings.EqualFold(g.Name, user) {
			return fmt.Errorf("%w: %q is a server group", ErrPortLoginConflict, user)
		}
	}
	return nil
}

// SetPortLogin saves entry id's application login. It is the only writer of
// ServerEntry.PortUser and PortPassword: an empty user removes the login (and
// the password must be empty too). It changes nothing else in the entry.
func (r *Registry) SetPortLogin(id, user, password string) (ServerEntry, error) {
	e, _, err := r.setPortLogin(id, user, password)
	return e, err
}

// setPortLogin is SetPortLogin that also returns the entry as it was before,
// read under the same lock as the change, so a caller deciding what the
// change revokes compares against what it actually replaced.
func (r *Registry) setPortLogin(id, user, password string) (ServerEntry, ServerEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readOnly {
		return ServerEntry{}, ServerEntry{}, ErrRegistryReadOnly
	}
	if user != "" {
		if err := validatePortLoginShape(user, password); err != nil {
			return ServerEntry{}, ServerEntry{}, err
		}
		if err := portLoginConflict(r.file.Servers, id, user); err != nil {
			return ServerEntry{}, ServerEntry{}, err
		}
		if err := groupLoginConflict(r.file.Groups, user); err != nil {
			return ServerEntry{}, ServerEntry{}, err
		}
		if r.reservedUser != nil {
			if u := r.reservedUser(); u != "" && strings.EqualFold(u, user) {
				return ServerEntry{}, ServerEntry{}, fmt.Errorf("%w: %q is the MySQL port's monitor login", ErrPortLoginConflict, user)
			}
		}
	} else if password != "" {
		return ServerEntry{}, ServerEntry{}, fmt.Errorf("%w: a password was sent with no username; name the login, or send neither to remove it", errPortLoginInvalid)
	}
	for i, old := range r.file.Servers {
		if old.ID != id {
			continue
		}
		r.file.Servers[i].PortUser, r.file.Servers[i].PortPassword = user, password
		if err := r.save(); err != nil {
			r.file.Servers[i] = old // roll back
			return ServerEntry{}, ServerEntry{}, err
		}
		return r.file.Servers[i], old, nil
	}
	return ServerEntry{}, ServerEntry{}, ErrUnknownServer
}

// portLoginMatch is what a username means as an application login on the
// port: the entry whose login it is, exactly as typed (MySQL compares
// usernames by case), and whether it is ambiguous, which the port refuses
// rather than pick one. A saved registry cannot hold an ambiguous login
// (SetPortLogin and checkName refuse it), but one edited by hand can.
func portLoginMatch(entries []ServerEntry, user string) (id string, ok, ambiguous bool) {
	if user == "" {
		return "", false, false
	}
	for _, e := range entries {
		if e.PortUser == "" || e.PortUser != user {
			continue
		}
		if ok {
			return "", false, true // two logins with one username
		}
		id, ok = e.ID, true
	}
	if !ok {
		return "", false, false
	}
	for _, e := range entries {
		if e.ID != id && (e.ID == user || e.Name == user) {
			return "", false, true // the username also selects another server
		}
	}
	return id, true, false
}

// ErrAmbiguousPortLogin: the username is the application login of a server
// and also selects another one (a registry edited by hand). The port refuses
// it rather than choose.
var ErrAmbiguousPortLogin = errors.New("this username is the application login of one server and also names another; fix the server registry so it names one")

// portLoginTarget resolves selector as an application login: the server id
// it opens, ok, and ErrAmbiguousPortLogin when it cannot be told apart.
func (s *Server) portLoginTarget(selector string) (string, bool, error) {
	id, ok, ambiguous := portLoginMatch(s.cm.reg.List(), selector)
	if ambiguous {
		return "", false, ErrAmbiguousPortLogin
	}
	return id, ok, nil
}

// FlashbackPasswordsFor is the passwords that authenticate user on the
// MySQL-protocol port: the port's own (FlashbackPasswords) and, when user is
// a server's application login, that login's password; loginServer is that
// server's id ("" when no login password is offered). Both come from one
// reading of the registry, and the caller binds a connection authenticated
// with them to loginServer itself, never to what the username resolves to
// later. A login password is accepted under its own username only, only
// while the port is open (a port with no password of its own is closed, and
// a login does not open it), and only while the followed registry can be
// read (setLoginsUnreadable). Read per handshake, so a login saved, changed
// or removed in the web interface is the one the next client needs.
func (s *Server) FlashbackPasswordsFor(user string) (passwords []string, loginServer string) {
	out := s.FlashbackPasswords()
	if len(out) == 0 || s.loginsUnreadable.Load() {
		return out, ""
	}
	entries := s.cm.reg.List()
	id, ok, ambiguous := portLoginMatch(entries, user)
	if !ok || ambiguous {
		return out, ""
	}
	for _, e := range entries {
		if e.ID == id && e.PortPassword != "" {
			return append(out, e.PortPassword), id
		}
	}
	return out, ""
}

// AllFlashbackPasswords is every password a login on the port can be checked
// with, for any username: the port's own, every application login's
// (FlashbackPasswordsFor) and the monitor login's (MonitorPasswordFor), each
// under the conditions it is accepted in. A front end that derives each
// password ahead of a login (SCRAM) reads them all here, so that the work a
// login does never depends on which username it names: a password left out
// would be derived at the login of the one username it belongs to.
func (s *Server) AllFlashbackPasswords() []string {
	out := s.FlashbackPasswords()
	if len(out) == 0 {
		return out
	}
	if mp := s.usableMonitorPassword(); mp != "" {
		out = append(out, mp)
	}
	if s.loginsUnreadable.Load() {
		return out
	}
	for _, e := range s.cm.reg.List() {
		if e.PortPassword != "" {
			out = append(out, e.PortPassword)
		}
	}
	return out
}

// usableMonitorPassword is the monitor login's password while
// MonitorPasswordFor would give it for the monitor's username ("" when
// there is none, or the saved login cannot be used). It warns of nothing:
// the login itself does (warnMonitorProblem).
func (s *Server) usableMonitorPassword() string {
	fb := &s.flashback
	fb.mu.Lock()
	mu, mp, startup := fb.saved.MonitorUser, fb.saved.MonitorPassword, fb.startup
	fb.mu.Unlock()
	if startup || mu == "" || mp == "" || s.monitorProblem(mu, mp) != "" {
		return ""
	}
	return mp
}

// setLoginsUnreadable records whether the registry file this process follows
// could be read the last time it looked (RefreshFollowedFiles). While it
// cannot, no application login opens the port: what this process still holds
// may be a login removed since, and a credential this process cannot read is
// not one it goes on accepting (the port's own password is handled the same
// way, refreshFlashbackPassword). The connections opened with a login are
// closed when that starts. The port's own password and the token still work.
func (s *Server) setLoginsUnreadable(unreadable bool) {
	if s.loginsUnreadable.Swap(unreadable) == unreadable || !unreadable {
		return
	}
	if n := s.loginConns.dropAll(); n > 0 {
		slog.Warn("console: closed the MySQL-protocol port's connections opened with application logins: the server registry cannot be read, so no login is accepted until it can",
			"connections", n)
	}
}

// loginConnSet holds the port's open connections opened with an
// application login, per server, and an epoch that every login change,
// server removal, or registry that stops being readable moves on. A connection reads the epoch before its handshake checks its password
// (LoginEpoch) and is tracked only while the epoch is still that one: a
// change made in between, to any server's login, refuses it, and a change
// made after it was tracked closes it. One epoch for every server keeps that
// exact without knowing beforehand which server a username will open. The
// zero value is ready to use (a Server built without New in a test has one).
type loginConnSet struct {
	mu    sync.Mutex
	epoch uint64
	next  uint64
	conns map[string]map[uint64]func()
}

func (l *loginConnSet) current() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.epoch
}

func (l *loginConnSet) track(serverID string, epoch uint64, drop func()) (func(), bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.epoch != epoch {
		return func() {}, false
	}
	l.next++
	n := l.next
	if l.conns == nil {
		l.conns = map[string]map[uint64]func(){}
	}
	if l.conns[serverID] == nil {
		l.conns[serverID] = map[uint64]func(){}
	}
	l.conns[serverID][n] = drop
	return func() {
		l.mu.Lock()
		delete(l.conns[serverID], n)
		l.mu.Unlock()
	}, true
}

// dropAll moves the epoch on and closes every tracked connection.
func (l *loginConnSet) dropAll() int {
	l.mu.Lock()
	l.epoch++
	all := l.conns
	l.conns = nil
	l.mu.Unlock()
	n := 0
	for _, conns := range all {
		for _, d := range conns {
			d()
			n++
		}
	}
	return n
}

// drop moves the epoch on and closes serverID's tracked connections.
func (l *loginConnSet) drop(serverID string) int {
	l.mu.Lock()
	l.epoch++
	dropped := l.conns[serverID]
	delete(l.conns, serverID)
	l.mu.Unlock()
	for _, d := range dropped {
		d()
	}
	return len(dropped)
}

// LoginEpoch is the epoch of the port's application logins (loginConnSet):
// any login change, server removal, or registry that stops being readable
// moves it on. Read it BEFORE a connection's handshake and hand it to
// TrackLoginConn. It is about REVOCATION only: it moves when the connections
// are dropped, a moment after the change is visible in the registry, and
// that is enough, because a connection tracked in that moment is in the set
// the drop closes. Which server a login password opens is not decided by it:
// the handshake records the server whose password it offered
// (FlashbackPasswordsFor) and the connection is bound to that server alone.
func (s *Server) LoginEpoch() uint64 { return s.loginConns.current() }

// TrackLoginConn registers a client connection of the port opened with
// server serverID's application login, so it is closed when that login is
// changed or removed (dropLoginConns): a credential that no longer opens the
// port must not go on reading through a connection it opened. epoch is
// LoginEpoch read before the connection's handshake; ok is false when a
// login changed since, and the connection must not be served.
func (s *Server) TrackLoginConn(serverID string, epoch uint64, drop func()) (untrack func(), ok bool) {
	return s.loginConns.track(serverID, epoch, drop)
}

// dropLoginConns closes the port's open connections opened with server
// serverID's application login.
func (s *Server) dropLoginConns(serverID, why string) {
	if n := s.loginConns.drop(serverID); n > 0 {
		slog.Info("console: closed the MySQL-protocol port's connections opened with this server's application login",
			"server", serverID, "connections", n, "reason", why)
	}
}

// portLoginDTO is the answer of PUT and DELETE /api/servers/{id}/port-login.
// The password is never sent back.
type portLoginDTO struct {
	PortUser        string `json:"port_user"`
	HasPortPassword bool   `json:"has_port_password"`
}

const portLoginBootRefusal = "the command-line server cannot have an application login; " +
	"add the server from the web interface (+ Add server) to give it one"

// handlePortLoginPut serves PUT /api/servers/{id}/port-login: {"user": ...,
// "password": ...} saves the server's application login on the MySQL port,
// replacing the one saved before.
func (s *Server) handlePortLoginPut(w http.ResponseWriter, r *http.Request) {
	s.savePortLogin(w, r, true)
}

// handlePortLoginDelete serves DELETE /api/servers/{id}/port-login.
func (s *Server) handlePortLoginDelete(w http.ResponseWriter, r *http.Request) {
	s.savePortLogin(w, r, false)
}

func (s *Server) savePortLogin(w http.ResponseWriter, r *http.Request, put bool) {
	if flashbackRefuseRestricted(w, r) {
		return
	}
	id := r.PathValue("id")
	if id == bootServerID {
		writeJSONError(w, http.StatusConflict, portLoginBootRefusal)
		return
	}
	if _, ok := s.cm.reg.Get(id); !ok {
		writeJSONError(w, http.StatusNotFound, ErrUnknownServer.Error())
		return
	}
	var user, password string
	if put {
		var body struct {
			User     *string `json:"user"`
			Password *string `json:"password"`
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
		// Both are required on a PUT: an empty username here would remove
		// the login, which is what DELETE is for.
		if body.User == nil || body.Password == nil || *body.User == "" || *body.Password == "" {
			writeJSONError(w, http.StatusBadRequest, `send "user" and "password", both not empty; DELETE removes the login`)
			return
		}
		user, password = *body.User, *body.Password
	}
	e, old, err := s.cm.reg.setPortLogin(id, user, password)
	if err != nil {
		status := registryErrStatus(err)
		switch {
		case errors.Is(err, ErrPortLoginConflict):
			status = http.StatusConflict
		case errors.Is(err, errPortLoginInvalid):
			status = http.StatusBadRequest
		}
		writeJSONError(w, status, err.Error())
		return
	}
	if old.PortUser != e.PortUser || old.PortPassword != e.PortPassword {
		// A connection opened with the login before keeps reading through
		// what that login opened: close them, so a removed or changed login
		// revokes at once. This process serves the port in some setups; the
		// router, which serves it in the others, does the same when it reads
		// the registry again (applyRegistryChange).
		s.dropLoginConns(id, "the server's application login changed")
	}
	if put {
		slog.Info("console: application login saved for the MySQL port", "actor", consoleActor(r), "server", e.Name, "id", id, "user", e.PortUser)
	} else {
		slog.Info("console: application login removed from the MySQL port", "actor", consoleActor(r), "server", e.Name, "id", id)
	}
	writeJSON(w, http.StatusOK, portLoginDTO{PortUser: e.PortUser, HasPortPassword: e.PortPassword != ""})
}
