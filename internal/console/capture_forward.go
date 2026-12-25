package console

import (
	"errors"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// Forwarding with the capture account (#3054).
//
// Since #2317 the ports never forward with the account DBTrail captures
// with, so a server needed a second account on its source before anything
// went there. The capture account can already read every table the copy
// holds (the first snapshot read them), so a server may instead carry an
// explicit answer, ServerEntry.ForwardWithCaptureAccount: yes, the port may
// send to the source, as that account, what the copy does not answer.
//
// That account can read more than the copy holds (SELECT ON *.* covers the
// mysql schema and its password hashes; a PostgreSQL capture role can be the
// master user), so a port forwards with it only behind a gate of its own:
// a plain read, and every table it reads one the copy holds for the server.
// Anything that cannot be shown to be that is not sent.
//
// Which port has that gate:
//
//   - PostgreSQL: the port proves a statement's tables from its text and
//     from the source's own catalog before it sends it (pgshim, the capture
//     gate), so a PostgreSQL server with the answer yes and no account of
//     its own forwards with the capture account (PostgresForwardTarget).
//   - MySQL and MariaDB: the MySQL port has no such proof, so it does not
//     forward with the capture account at all. A server with the answer yes
//     and no account of its own is not forwarded for there, and says so
//     (RouteRefusedCaptureNotOnThisPort), so nobody reads the yes as working.
//
// A separate forwarding account, when one is set, is used as before and the
// capture account is not, whatever the answer.

// PGForwardsWithCapture is how the PostgreSQL port's status names the
// account it forwards with when that is the capture account.
const PGForwardsWithCapture = "capture account, read-only, tables of the copy only"

// RouteRefusedCaptureNotOnThisPort completes "cannot be routed: ..." on the
// MySQL port for a server whose answer is yes and that has no account of its
// own: the yes is saved, and this port does not act on it.
const RouteRefusedCaptureNotOnThisPort = "the server allows forwarding with the account DBTrail captures with, but this port does not forward with that account yet: it forwards only with a separate forwarding user. Set one (`dbtrail server forward-user <server> -u <user> -p`, or in the web interface, edit the server), then reconnect"

// sameSourceAccount reports whether an edit leaves the source on the same
// account: the same family, user and address. Anything that cannot be read
// is taken as another account, so the answer is asked for again.
func sameSourceAccount(old, next ServerEntry) bool {
	if old.SourceDSN == next.SourceDSN && old.SourceFlavor() == next.SourceFlavor() {
		return true
	}
	if old.SourceDSN == "" || next.SourceDSN == "" || old.IsPostgres() != next.IsPostgres() {
		return false
	}
	if old.IsPostgres() {
		a, errA := parsePGRouteURL(old.SourceDSN)
		b, errB := parsePGRouteURL(next.SourceDSN)
		return errA == nil && errB == nil && samePGAccount(a, b)
	}
	a, errA := mysql.ParseDSN(old.SourceDSN)
	b, errB := mysql.ParseDSN(next.SourceDSN)
	return errA == nil && errB == nil && sameAccount(a, b)
}

// SetForwardWithCaptureAccount saves the answer for entry id. It is the only
// writer of ServerEntry.ForwardWithCaptureAccount and changes nothing else.
// A server with no source has nothing to forward to: refused.
func (r *Registry) SetForwardWithCaptureAccount(id string, on bool) (ServerEntry, error) {
	return r.SetForwardWithCaptureAccountIf(id, on, nil)
}

// SetForwardWithCaptureAccountIf is SetForwardWithCaptureAccount that first
// runs allow on the entry as stored, under the registry's lock, and saves
// nothing when it refuses: a check made before the lock could pass on an
// entry that an edit changes before the save. nil allows.
func (r *Registry) SetForwardWithCaptureAccountIf(id string, on bool, allow func(ServerEntry) error) (ServerEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readOnly {
		return ServerEntry{}, ErrRegistryReadOnly
	}
	for i, old := range r.file.Servers {
		if old.ID != id {
			continue
		}
		if allow != nil {
			if err := allow(old); err != nil {
				return ServerEntry{}, err
			}
		}
		if on && old.SourceDSN == "" {
			return ServerEntry{}, errNoSourceToForward
		}
		key := ""
		if on {
			var ok bool
			if key, ok = captureAccountKey(old); !ok {
				return ServerEntry{}, errSourceUnreadable
			}
		}
		r.file.Servers[i].ForwardWithCaptureAccount, r.file.Servers[i].ForwardWithCaptureAccountFor = on, key
		if err := r.save(); err != nil {
			r.file.Servers[i] = old // roll back
			return ServerEntry{}, err
		}
		return r.file.Servers[i], nil
	}
	return ServerEntry{}, ErrUnknownServer
}

// errNoSourceToForward refuses the answer yes on a server with no source.
var errNoSourceToForward = errors.New("the server has no source database, so there is nothing to forward to; set its source first")

// errSourceUnreadable refuses the answer yes on a server whose source cannot
// be read: there is no account to give it about.
var errSourceUnreadable = errors.New("the server's source cannot be read, so the account it captures with is not known; fix the source first")

// captureAccountKey is the account e's source names, "user@host:port", ok
// false when the source does not read.
func captureAccountKey(e ServerEntry) (string, bool) {
	if e.SourceDSN == "" {
		return "", false
	}
	if e.IsPostgres() {
		cfg, err := parsePGRouteURL(e.SourceDSN)
		if err != nil {
			return "", false
		}
		return cfg.user + "@" + cfg.addr(), true
	}
	cfg, err := mysql.ParseDSN(e.SourceDSN)
	if err != nil {
		return "", false
	}
	return cfg.User + "@" + cfg.Addr, true
}

// captureAnswerHolds reports whether e carries the answer yes about the
// account its source names now. A yes saved about another account (the
// source edited by a build that did not know to take it back) is no.
func captureAnswerHolds(e ServerEntry) bool {
	if !e.ForwardWithCaptureAccount || e.ForwardWithCaptureAccountFor == "" {
		return false
	}
	now, ok := captureAccountKey(e)
	if !ok {
		return false
	}
	at := strings.LastIndexByte(e.ForwardWithCaptureAccountFor, '@')
	cur := strings.LastIndexByte(now, '@')
	if at < 0 || cur < 0 {
		return false
	}
	return e.ForwardWithCaptureAccountFor[:at] == now[:cur] && sameAddr(e.ForwardWithCaptureAccountFor[at+1:], now[cur+1:])
}

// forwardChanged reports whether an edit changed what a server's routed
// connections were opened as, so that they are closed and what was said
// about the server's forwarding is forgotten: the account (forwardDSNOf),
// or, on a server with no account of its own, the answer about the capture
// account, which decides whether anything is forwarded at all. With an
// account of its own the answer changes nothing the port does. On a MySQL or
// MariaDB server the TLS to the source too (#3257): the port reaches the
// source over the TLS capture uses, and a connection opened under the old
// settings would keep them.
func forwardChanged(old, next ServerEntry) bool {
	if forwardDSNOf(old) != forwardDSNOf(next) {
		return true
	}
	if !old.IsPostgres() && old.SourceSSL() != next.SourceSSL() {
		return true
	}
	return !ownForwardAccount(old) && !ownForwardAccount(next) && captureAnswerHolds(old) != captureAnswerHolds(next)
}

// ownForwardAccount reports whether e forwards with an account of its own,
// whatever the answer about the capture account says. For a PostgreSQL that
// is a separate account only: the capture account saved as the forwarding
// user forwards as the capture account once the answer is yes.
func ownForwardAccount(e ServerEntry) bool {
	if e.IsPostgres() {
		state, _ := pgRouteAccountState(e.RouteDSN, e.SourceDSN)
		return state == routeSeparate
	}
	return e.RouteDSN != ""
}

// PGForwardTarget is what the PostgreSQL port forwards with for a server.
type PGForwardTarget struct {
	// DSN is the URL the port opens on the source, "" when it forwards
	// nothing for the server; Refused then says why (empty too for a server
	// that is not PostgreSQL or has no source).
	DSN     string
	Refused string
	// Gen is the server's routed-connection generation, read BEFORE the
	// entry, for TrackRoutedConn.
	Gen uint64
	// CaptureAccount: DSN is the capture account's, and the port must hold
	// every statement to the capture gate.
	CaptureAccount bool
	// Account names the account for the port's status: "forwarding user
	// <name>", or PGForwardsWithCapture.
	Account string
}

// PostgresForwardTarget is PostgresForwardAccount with the capture account
// (#3054): a server with an account of its own forwards with it as before;
// one with none and the answer yes forwards with its source URL, marked
// CaptureAccount. The other states are refused as before.
func (s *Server) PostgresForwardTarget(id string) PGForwardTarget {
	gen := s.routed.generation(id)
	entry, ok := s.cm.reg.Get(id)
	if !ok {
		return PGForwardTarget{Gen: gen}
	}
	t := pgForwardTargetOf(entry)
	t.Gen = gen
	return t
}

// pgForwardTargetOf is PostgresForwardTarget for one entry, with no
// generation: empty for a server that is not PostgreSQL or has no source.
// The capture account saved as the forwarding user is used as the capture
// account once the answer is yes (behind its gate, as when the field is
// empty), and refused while it is not.
func pgForwardTargetOf(entry ServerEntry) PGForwardTarget {
	if entry.SourceDSN == "" || !entry.IsPostgres() {
		return PGForwardTarget{}
	}
	state, cfg := pgRouteAccountState(entry.RouteDSN, entry.SourceDSN)
	switch state {
	case routeSeparate:
		return PGForwardTarget{DSN: entry.RouteDSN, Account: "forwarding user " + cfg.user}
	case routeIsCapture:
		if !captureAnswerHolds(entry) {
			return PGForwardTarget{Refused: PGRouteRefusedIsCapture}
		}
	case routeUnreadable:
		return PGForwardTarget{Refused: PGRouteRefusedUnreadable}
	}
	if !captureAnswerHolds(entry) {
		return PGForwardTarget{Refused: PGRouteRefusedNoAccount}
	}
	if why := pgCaptureURLRefusal(entry.SourceDSN); why != "" {
		return PGForwardTarget{Refused: why}
	}
	return PGForwardTarget{DSN: entry.SourceDSN, CaptureAccount: true, Account: PGForwardsWithCapture}
}

// pgCaptureFix ends both refusals of a source URL the port cannot forward
// with as the capture account.
const pgCaptureFix = "the port forwards with the capture account only over a plain postgres:// URL with a host, a user, and no parameter that names the account or asks for replication; set a separate forwarding user instead, or correct the source"

// pgCaptureURLRefusal is why the capture account's URL cannot be forwarded
// with, "" when it can: the same rules a forwarding account's URL is held
// to (pgRouteAccountState), and no replication parameter, which would open a
// replication connection in place of a session.
func pgCaptureURLRefusal(source string) string {
	cfg, err := parsePGRouteURL(source)
	if err != nil || cfg.user == "" || !cfg.overTCP() || cfg.accountParam() != "" {
		return "the server's source URL cannot be used to forward: " + pgCaptureFix
	}
	for k := range cfg.u.Query() {
		if strings.EqualFold(k, "replication") {
			return "the server's source URL asks for replication: " + pgCaptureFix
		}
	}
	return ""
}

// forwardingRows are the rows SHOW ROUTER STATUS names the account the
// MySQL port forwards a server's statements with: "forwarding user <name>"
// (never the capture account on this port), or "none" and why. Whether
// Engine Routing is on for the port is not said here. None for a server with
// no source: there is nothing to forward to.
func (s *Server) forwardingRows(id string) [][2]string {
	dsn, refused := s.flashbackForwardDSN(id)
	switch {
	case dsn != "":
		user := ""
		if cfg, err := mysql.ParseDSN(dsn); err == nil {
			user = cfg.User
		}
		return [][2]string{{"forwarding_account", "forwarding user " + user}}
	case refused != "":
		return [][2]string{{"forwarding_account", "none"}, {"forwarding_account_reason", refused}}
	}
	return nil
}
