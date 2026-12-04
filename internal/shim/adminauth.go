package shim

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
)

// AdminAuth logs in a user the port holds no password for: the web
// console's login, whose password is kept only as a bcrypt hash and is
// checked by the console itself (#3257). go-mysql compares every password
// against a plaintext copy (server.Credential.Passwords); this provider takes
// the admin out of that comparison and hands the password to Verify instead.
//
// The password reaches the port in clear only one way: caching_sha2_password's
// full authentication over TLS, which every MySQL client speaks (verified:
// mysql 8.0 and 8.4, mariadb 10.11 and 11.4, PyMySQL, mysql-connector-python,
// go-sql-driver/mysql). The fast path of caching_sha2 (a cached hash) is
// never used, so a password changed in the web interface is the one the next
// login needs.
//
// Nobody may tell the admin's username apart from any other by the way the
// port answers it (#3257): not by the plugin, the packets, the error or,
// within reason, the time. So the method a login is offered depends on the
// connection, never on the username (Login, NewConnWithLogin):
//
//   - without TLS, every username gets the port's own method and go-mysql's
//     own check, the admin's username as any other: it can only fail there,
//     with go-mysql's own 1045;
//   - over TLS, every username gets caching_sha2_password's full
//     authentication, and this provider checks the password it carries: the
//     admin's with Verify, any other against the passwords its credential
//     offered (constant time, no cache). A failure is answered with
//     go-mysql's own 1045 (or Fail's refusal), never sooner than FailFloor
//     after the password was read.
type AdminAuth struct {
	// IsAdmin reports whether user is the console's login, read now. The
	// credential the port offered must say the same (AdminCredential): a user
	// is taken as the admin only when both agree, so a change of the login
	// between the two readings fails closed.
	IsAdmin func(user string) bool
	// Verify checks password for user, from remote. It returns what the
	// connection keeps for its life (a console session) or the error sent to
	// the client: server.ErrAccessDenied for anything a client without the
	// password can cause, so it reads what every other username reads. The
	// password is never logged or kept here.
	Verify func(remote net.Addr, user, password string) (any, error)
	// Release ends a ticket Verify returned, for a connection that does not
	// live to use it (its handshake failed after the password was checked).
	Release func(ticket any)
	// Fail answers, over TLS, a username that is not the admin's whose
	// password matched nothing, so it is counted and limited per address
	// like the admin's wrong passwords: server.ErrAccessDenied, or the
	// refusal of an address that used up its attempts (the same one Verify
	// gives the admin then). nil: server.ErrAccessDenied.
	Fail func(remote net.Addr, user string) error
	// Pause is how long a login over TLS waits before its password is
	// checked by Verify, or before Fail answers a wrong one: the slowdown
	// of many failed logins. It is waited out before the answer's floor
	// (FailFloor) starts, for the admin and for every other username alike,
	// so no wait hides one check's time and not another's. nil: none.
	Pause func(remote net.Addr) time.Duration

	def server.DefaultAuthenticationProvider

	mu      sync.Mutex
	tickets map[uint32]adminTicket // connection id → ticket, until Take
}

type adminTicket struct {
	ticket any
	at     time.Time
}

// adminTicketTTL is how long a ticket waits for Take. A handshake that
// failed after the password was checked never takes its own: the next login
// releases it past this age.
const adminTicketTTL = 2 * time.Minute

// adminPlaceholder is the admin credential's password, and unusablePlaceholder
// the password of a credential that opens nothing (UnusableCredential): go-mysql
// refuses a user with none, and neither is ever matched. Random per process,
// and each starts with a NUL byte no client can send in a password.
var adminPlaceholder, unusablePlaceholder = placeholder(), placeholder()

func placeholder() string {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	return "\x00" + hex.EncodeToString(b)
}

// AdminCredential is the credential the port offers for the admin's
// username over TLS: caching_sha2_password, whatever the port's own method,
// so go-mysql switches the client to the plugin whose full authentication
// carries the password.
func AdminCredential() server.Credential {
	return server.Credential{Passwords: []string{adminPlaceholder}, AuthPluginName: mysql.AUTH_CACHING_SHA2_PASSWORD}
}

// UnusableCredential is a credential under plugin that no password opens: what
// a port with the admin login offers a username it has no password for (the
// port turned off, say) instead of "no such user", which go-mysql answers
// with another error than a wrong password's.
func UnusableCredential(plugin string) server.Credential {
	return server.Credential{Passwords: []string{unusablePlaceholder}, AuthPluginName: plugin}
}

// Login is what one connection's handshake learns before its password is
// checked: whether the client asked for TLS (its first packet an SSLRequest,
// the test go-mysql itself makes before it upgrades), and what the
// credential chosen for its username offered. One per connection
// (NewConnWithLogin); nil-safe.
type Login struct {
	mu      sync.Mutex
	hdr     [4]byte
	n       int
	offered []string
	admin   bool
}

// observe reads the first bytes the client sent: the first packet's header.
// It reports whether the header is complete (nothing more to read).
func (l *Login) observe(p []byte) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := 0; i < len(p) && l.n < len(l.hdr); i++ {
		l.hdr[l.n] = p[i]
		l.n++
	}
	return l.n >= len(l.hdr)
}

// sslRequestLen is the length of an SSLRequest packet's payload: the
// handshake response cut after its fixed part (go-mysql's decodeFirstPart).
const sslRequestLen = 4 + 4 + 1 + 23

// TLSRequested reports whether the client's first packet asked for TLS. Read
// once the username is known (GetCredential), it says whether the login
// that follows runs over TLS.
func (l *Login) TLSRequested() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.n < len(l.hdr) {
		return false
	}
	return int(l.hdr[0])|int(l.hdr[1])<<8|int(l.hdr[2])<<16 == sslRequestLen
}

func (l *Login) offer(cred server.Credential) {
	if l == nil {
		return
	}
	var offered []string
	admin := false
	for _, p := range cred.Passwords {
		switch p {
		case adminPlaceholder:
			admin = true
		case unusablePlaceholder, "":
		default:
			offered = append(offered, p)
		}
	}
	l.mu.Lock()
	l.offered, l.admin = offered, admin
	l.mu.Unlock()
}

// matches: password is one the credential offered, compared in constant time
// with each.
func (l *Login) matches(password string) bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	offered := l.offered
	l.mu.Unlock()
	ok := false
	for _, p := range offered {
		if subtle.ConstantTimeCompare([]byte(p), []byte(password)) == 1 {
			ok = true
		}
	}
	return ok
}

func (l *Login) offeredAdmin() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.admin
}

// loginOf is the Login of the connection c was opened on (NewConnWithLogin),
// under its TLS layer when there is one; nil for any other connection.
func loginOf(c *server.Conn) *Login {
	if c == nil || c.Conn == nil {
		return nil
	}
	nc := c.Conn.Conn
	if t, ok := nc.(*tls.Conn); ok {
		nc = t.NetConn()
	}
	if h, ok := nc.(*handshakeConn); ok {
		return h.login
	}
	return nil
}

// sameMethodCreds is the credentials of a connection with a Login: over TLS
// every username is offered caching_sha2_password, and a username with no
// password a credential that opens nothing (never "no such user"); without
// TLS the admin's credential is offered as one that opens nothing under
// mysql_native_password (the caller should offer the port's own passwords
// there; this is the belt). What each credential offered is kept on the
// Login for the provider.
type sameMethodCreds struct {
	server.AuthenticationHandler
	login *Login
}

func (s sameMethodCreds) GetCredential(user string) (server.Credential, bool, error) {
	cred, found, err := s.AuthenticationHandler.GetCredential(user)
	if err != nil {
		return cred, found, err
	}
	tlsReq := s.login.TLSRequested()
	if !found || len(cred.Passwords) == 0 {
		plugin := mysql.AUTH_NATIVE_PASSWORD
		if tlsReq {
			plugin = mysql.AUTH_CACHING_SHA2_PASSWORD
		}
		cred, found = UnusableCredential(plugin), true
	}
	switch {
	case tlsReq:
		cred.AuthPluginName = mysql.AUTH_CACHING_SHA2_PASSWORD
	case slices.Contains(cred.Passwords, adminPlaceholder):
		cred = UnusableCredential(mysql.AUTH_NATIVE_PASSWORD)
	}
	s.login.offer(cred)
	return cred, found, nil
}

// Validate implements server.AuthenticationProvider.
func (a *AdminAuth) Validate(method string) bool { return a.def.Validate(method) }

// Authenticate implements server.AuthenticationProvider.
func (a *AdminAuth) Authenticate(c *server.Conn, plugin string, data []byte) error {
	l := loginOf(c)
	_, isTLS := c.Conn.Conn.(*tls.Conn)
	if l == nil || !isTLS || plugin != mysql.AUTH_CACHING_SHA2_PASSWORD {
		if l == nil && a.IsAdmin != nil && a.IsAdmin(c.GetUser()) {
			// A connection opened without a Login cannot say what its
			// credential offered: never the admin there.
			return server.ErrAccessDenied
		}
		// Without TLS: the port's own method and go-mysql's own check, for
		// every username alike.
		return a.def.Authenticate(c, plugin, data)
	}
	// Over TLS, every username: an empty answer is an empty password, refused
	// as go-mysql refuses it; any other gets the full authentication, which
	// carries the password as it is, ended by a NUL.
	if len(data) == 0 || (len(data) == 1 && data[0] == 0) {
		return server.ErrAccessDeniedNoPassword
	}
	if err := c.WritePacket([]byte{0, 0, 0, 0, mysql.MORE_DATE_HEADER, mysql.CACHE_SHA2_FULL_AUTH}); err != nil {
		return err
	}
	pkt, err := c.ReadPacket()
	if err != nil {
		return err
	}
	password := strings.TrimSuffix(string(pkt), "\x00")
	user := c.GetUser()
	if l.offeredAdmin() && a.IsAdmin != nil && a.IsAdmin(user) {
		read := a.pause(c.RemoteAddr())
		ticket, err := a.Verify(c.RemoteAddr(), user, password)
		if err != nil {
			waitFloor(read)
			return err
		}
		a.store(c.ConnectionID(), ticket, time.Now())
		return nil
	}
	if l.matches(password) {
		return nil
	}
	read := a.pause(c.RemoteAddr())
	err = server.ErrAccessDenied
	if a.Fail != nil {
		err = a.Fail(c.RemoteAddr(), user)
	}
	waitFloor(read)
	return err
}

// pause waits out Pause and returns when the answer's floor starts.
func (a *AdminAuth) pause(remote net.Addr) time.Time {
	if a.Pause != nil {
		if d := a.Pause(remote); d > 0 {
			time.Sleep(d)
		}
	}
	return time.Now()
}

// FailFloor is the least time a failed login over TLS is answered in, from
// the moment its password is read and Pause is waited out: about what the
// admin's check takes (the console's bcrypt compare and a request), so no
// username is told apart by how soon it is refused.
var FailFloor = 300 * time.Millisecond

func waitFloor(from time.Time) {
	if d := FailFloor - time.Since(from); d > 0 {
		time.Sleep(d)
	}
}

// store keeps ticket for connection id, and releases the tickets no Take
// came for.
func (a *AdminAuth) store(id uint32, ticket any, now time.Time) {
	var stale []any
	a.mu.Lock()
	if a.tickets == nil {
		a.tickets = map[uint32]adminTicket{}
	}
	for k, t := range a.tickets {
		if now.Sub(t.at) > adminTicketTTL {
			stale = append(stale, t.ticket)
			delete(a.tickets, k)
		}
	}
	a.tickets[id] = adminTicket{ticket, now}
	a.mu.Unlock()
	if a.Release != nil {
		for _, t := range stale {
			a.Release(t)
		}
	}
}

// Take returns, and forgets, the ticket of the admin login conn made: false
// when conn did not log in as the admin.
func (a *AdminAuth) Take(conn *server.Conn) (any, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	t, ok := a.tickets[conn.ConnectionID()]
	if ok {
		delete(a.tickets, conn.ConnectionID())
	}
	return t.ticket, ok
}

// NewMySQLServerWithAdmin is NewMySQLServerWithTLS with admin installed as
// the authentication provider. nil admin is NewMySQLServerWithTLS.
func NewMySQLServerWithAdmin(authMethod string, cert *tls.Config, admin *AdminAuth) (*server.Server, error) {
	if admin == nil {
		return NewMySQLServerWithTLS(authMethod, cert)
	}
	method := authMethod
	if method == "" {
		method = mysql.AUTH_NATIVE_PASSWORD
	}
	switch method {
	case mysql.AUTH_NATIVE_PASSWORD, mysql.AUTH_CACHING_SHA2_PASSWORD, mysql.AUTH_SHA256_PASSWORD:
	default:
		return NewMySQLServerWithTLS(authMethod, cert) // its refusal
	}
	if cert == nil {
		priv, tlsConfig, err := generateSelfSignedTLS()
		if err != nil {
			return nil, err
		}
		return server.NewServerWithAuth(portServerVersion, mysql.DEFAULT_COLLATION_ID, method, priv, tlsConfig, admin), nil
	}
	priv, err := rsaKey()
	if err != nil {
		return nil, err
	}
	return server.NewServerWithAuth(portServerVersion, mysql.DEFAULT_COLLATION_ID, method, priv, cert, admin), nil
}

func rsaKey() (*rsa.PrivateKey, error) { return rsa.GenerateKey(rand.Reader, 2048) }

// SysVarAnswer answers the questions a client asks about the server as it
// connects (SELECT @@version_comment and the like) the way every connection
// of the port does, for a connection with no handler bound to a server.
func SysVarAnswer(query string) (*mysql.Result, bool) { return sysVarSelect(query, nil) }

// IsHandshakeNoise: the statements clients send on their own as they
// connect (SET NAMES, SET autocommit, ...), which need only an OK.
func IsHandshakeNoise(query string) bool { return isHandshakeNoise(query) }
