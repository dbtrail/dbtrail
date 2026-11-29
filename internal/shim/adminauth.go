package shim

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"encoding/hex"
	"net"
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
// go-sql-driver/mysql). Without TLS the admin is refused, with a message that
// says to encrypt: the RSA exchange that would carry it otherwise needs the
// handshake's salt, which go-mysql does not expose, and a login that is not
// encrypted end to end is not one this port takes for its admin anyway. The
// fast path of caching_sha2 (a cached hash) is never used for the admin, so a
// password changed in the web interface is the one the next login needs.
//
// Every other user goes to go-mysql's own provider, unchanged.
type AdminAuth struct {
	// IsAdmin reports whether user is the console's login, read now. The
	// credential the port offers must say the same (AdminCredential): a user
	// is taken as the admin only when both agree, so a change of the login
	// between the two readings fails closed.
	IsAdmin func(user string) bool
	// Verify checks password for user, from remote. It returns what the
	// connection keeps for its life (a console session) or the error sent to
	// the client. password is never logged or kept here.
	Verify func(remote net.Addr, user, password string) (any, error)
	// Release ends a ticket Verify returned, for a connection that does not
	// live to use it (its handshake failed after the password was checked).
	Release func(ticket any)
	// Decoy, when set and true for user, sends a user that is not the admin
	// down the admin's own path: the same plugin, the same TLS demand, the
	// same full authentication and the same refusal, after about the time
	// the admin's check takes. The port turned off sets it for every user:
	// the admin is then the only login, and must not be told apart from a
	// username that does not exist.
	Decoy func(user string) bool
	// DecoyFail answers a decoy once its password is read (with denied, the
	// admin's own wrong-password answer, as a rule), so it can be counted
	// and limited like the admin's attempts. nil: denied after DecoyDelay.
	DecoyFail func(remote net.Addr, user string, denied error) error
	// OnRefusedTLS is told about an admin-path login refused for having no
	// TLS: the client reads the generic 1045, the operator reads why.
	OnRefusedTLS func(remote net.Addr)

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

// adminPlaceholder is the admin credential's password: go-mysql refuses a
// user with none, and this one is never compared (Authenticate takes the
// admin out of go-mysql's comparison). Random per process, and it starts with
// a NUL byte no client can send in a password.
var adminPlaceholder = func() string {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	return "\x00" + hex.EncodeToString(b)
}()

// AdminCredential is the credential the port offers for the admin's
// username: caching_sha2_password, whatever the port's own method, so
// go-mysql switches the client to the plugin whose full authentication
// carries the password.
func AdminCredential() server.Credential {
	return server.Credential{Passwords: []string{adminPlaceholder}, AuthPluginName: mysql.AUTH_CACHING_SHA2_PASSWORD}
}

// Validate implements server.AuthenticationProvider.
func (a *AdminAuth) Validate(method string) bool { return a.def.Validate(method) }

// Authenticate implements server.AuthenticationProvider.
func (a *AdminAuth) Authenticate(c *server.Conn, plugin string, data []byte) error {
	admin := plugin == mysql.AUTH_CACHING_SHA2_PASSWORD && a.IsAdmin != nil && a.IsAdmin(c.GetUser())
	decoy := !admin && plugin == mysql.AUTH_CACHING_SHA2_PASSWORD && a.Decoy != nil && a.Decoy(c.GetUser())
	if !admin && !decoy {
		return a.def.Authenticate(c, plugin, data)
	}
	denied := mysql.NewDefaultError(mysql.ER_ACCESS_DENIED_ERROR, c.GetUser(), remoteIP(c.RemoteAddr()), "YES")
	if _, ok := c.Conn.Conn.(*tls.Conn); !ok {
		if a.OnRefusedTLS != nil {
			a.OnRefusedTLS(c.RemoteAddr())
		}
		return denied
	}
	// AuthMoreData "perform full authentication": over TLS the client sends
	// its password as it is, ended by a NUL.
	if err := c.WritePacket([]byte{0, 0, 0, 0, mysql.MORE_DATE_HEADER, mysql.CACHE_SHA2_FULL_AUTH}); err != nil {
		return err
	}
	pkt, err := c.ReadPacket()
	if err != nil {
		return err
	}
	password := strings.TrimSuffix(string(pkt), "\x00")
	if decoy {
		if a.DecoyFail != nil {
			return a.DecoyFail(c.RemoteAddr(), c.GetUser(), denied)
		}
		time.Sleep(DecoyDelay)
		return denied
	}
	ticket, err := a.Verify(c.RemoteAddr(), c.GetUser(), password)
	if err != nil {
		return err
	}
	a.store(c.ConnectionID(), ticket, time.Now())
	return nil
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

// DecoyDelay is about what the admin's check takes (the console's bcrypt
// compare, about 250ms, and a request), so a decoy is not told apart by its
// time either.
var DecoyDelay = 300 * time.Millisecond

func remoteIP(a net.Addr) string {
	if a == nil {
		return ""
	}
	if h, _, err := net.SplitHostPort(a.String()); err == nil {
		return h
	}
	return a.String()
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
