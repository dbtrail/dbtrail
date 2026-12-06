package consoleapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	neturl "net/url"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgshim"
)

// The web console's login on the PostgreSQL port (#3324). The router does not
// check its password: the console keeps it as a bcrypt hash and has the
// login's rules, so the router hands the password the client sent (in clear
// text, over TLS: pgshim admin_3324.go) to POST /api/auth/login and keeps the
// session cookie that answers, for as long as the connection lives. The
// password itself is not kept, and never logged.
//
// The connection opens no server and, in this version, runs no statement:
// CREATE, ALTER and DROP SUBSCRIPTION are refused on it as not run yet.
//
// The port asks the admin's username, and no other, for a clear-text
// password, so whoever tries a username learns whether it is the admin's: a
// known limit. Failed admin logins are counted per client address (an IPv6
// one by its /64), here and at the console: the router names the client to
// the console with a proof only it has (console_login_proof.go), since every
// login reaches the console from the router's one address.

const (
	pgAdminLoginFailures = 5
	pgAdminLoginWindow   = time.Minute
	// pgAdminLoginGlobal is how many failed admin logins from every address
	// together the router lets through in a window at full speed; past it
	// each admin login waits, longer the more failures there are, before the
	// console is asked. It never refuses: a refusal there would let anyone,
	// from addresses of their own, keep the real admin out.
	pgAdminLoginGlobal   = 30
	pgAdminLoginStep     = 100 * time.Millisecond
	pgAdminLoginMaxDelay = 3 * time.Second
	// pgAdminLoginTimeout bounds one login or logout request to the console.
	pgAdminLoginTimeout = 15 * time.Second
)

// pgAdminLogin is the router's half of the console login on the PostgreSQL
// port. One per process.
type pgAdminLogin struct {
	srv  *console.Server
	base string // the console's address, no trailing slash
	hc   *http.Client
	now  func() time.Time
	// sleep waits d or until ctx ends (a test replaces it).
	sleep func(ctx context.Context, d time.Duration)
	// operatorCert: the port serves the operator's certificate (--tls-cert),
	// not one made up at start (allow).
	operatorCert bool
	// proofs names the client of each login to the console.
	proofs *routerProofs

	mu       sync.Mutex
	failures map[string][]time.Time // client address → failed admin logins in the window
	warned   string                 // the last username problem logged
}

// pgAdminSession is what an admin connection keeps: the console session its
// login opened.
type pgAdminSession struct {
	user   string
	remote string
	cookie *http.Cookie
}

// newPGAdminLogin is the admin login with the requests to the web interface
// at base sent over rt (nil: http.DefaultTransport), with the Host the router
// says (consoleTransport).
func newPGAdminLogin(srv *console.Server, base string, rt http.RoundTripper) *pgAdminLogin {
	return &pgAdminLogin{
		srv:  srv,
		base: base,
		hc: &http.Client{
			Timeout:   pgAdminLoginTimeout,
			Transport: consoleTransport(base, rt),
			// The console never redirects its API; a redirect followed would
			// send the login somewhere else.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		now:      time.Now,
		sleep:    sleepCtx,
		failures: map[string][]time.Time{},
		proofs:   &routerProofs{srv: srv, prefix: "PostgreSQL router:"},
	}
}

// checkPGConsoleURL refuses a web interface address the admin's password
// would cross a network in clear text to: http:// to anything but this
// machine's loopback (127.0.0.0/8, ::1, an IPv4 loopback written as IPv6,
// localhost). https:// is taken to any host. base is checkConsoleURL's
// answer (scheme and host alone); "" is no address.
func checkPGConsoleURL(name, base string) error {
	if base == "" {
		return nil
	}
	u, err := neturl.Parse(base)
	if err != nil {
		return fmt.Errorf("%s=%q is not the web interface's address", name, base)
	}
	if u.Scheme == "https" {
		return nil
	}
	host := strings.ToLower(u.Hostname())
	if host == "localhost" || host == "localhost." {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("%s=%q sends the web console's password over the network unencrypted: the router hands it the password the client typed. "+
		"Give an address on this machine (http://127.0.0.1:<port>, http://[::1]:<port> or http://localhost:<port>), or the web interface's https:// address", name, base)
}

func sleepCtx(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

// pgshimAdmin is the admin login as the port takes it; nil when a is.
func (a *pgAdminLogin) pgshimAdmin() *pgshim.AdminLogin {
	if a == nil {
		return nil
	}
	return &pgshim.AdminLogin{IsAdmin: a.isAdmin, Login: a.login, Allow: a.allow}
}

// allow is pgshim.AdminLogin.Allow, decided per connection: the password
// is asked for when the port serves the operator's certificate (a client
// can check it, sslmode=verify-full), or when the client is on this machine
// (its address is a loopback one). With the certificate made up at start, a
// client from the network could not have told the port from something in
// the middle holding another made-up certificate, so it is refused before
// sending its password. A client that reaches the port through Docker's
// published port arrives from the bridge's gateway, not from loopback, and
// is refused the same way.
func (a *pgAdminLogin) allow(remote net.Addr) *pgshim.Error {
	if a.operatorCert || loopbackAddr(remote) {
		return nil
	}
	return pgAdminNeedsOperatorCert
}

// pgAdminNeedsOperatorCert refuses the admin from another machine while the
// port serves a certificate made up at start.
var pgAdminNeedsOperatorCert = &pgshim.Error{Code: "28000", Message: "the web console's login connects from another machine only when this port serves a certificate the client can check, and it serves one made up at start: " +
	"set the port's certificate (--tls-cert and --tls-key, or BINTRAIL_PG_ROUTER_TLS_CERT and BINTRAIL_PG_ROUTER_TLS_KEY) and connect with sslmode=verify-full, or connect from this machine"}

// loopbackAddr says whether a connection's remote address is this machine's
// loopback: 127.0.0.0/8, ::1, or an IPv4 loopback written as IPv6.
func loopbackAddr(remote net.Addr) bool {
	var ip net.IP
	switch r := remote.(type) {
	case *net.TCPAddr:
		ip = r.IP
	case nil:
		return false
	default:
		host, _, err := net.SplitHostPort(r.String())
		if err != nil {
			return false
		}
		ip = net.ParseIP(host)
	}
	return ip != nil && ip.IsLoopback()
}

// pgAdminLoginProblem is why user cannot be the admin login on the PostgreSQL
// port ("" when it can): a username another login of this port already
// takes, which keeps working. On this port the username picks no server, so
// a server's id or name is no collision.
func pgAdminLoginProblem(srv *console.Server, user string) string {
	if user == pgPortUser {
		return "it is the username `dbtrail port connect` logs in with"
	}
	if _, ok, err := srv.MonitorPasswordFor(user); ok || err != nil {
		return "it is the port's monitor login"
	}
	if _, loginServer := srv.FlashbackPasswordsFor(user); loginServer != "" {
		return fmt.Sprintf("it is the application login of server %q", srv.PGPortServerName(loginServer))
	}
	return ""
}

// username is the console login's username when the port takes it as its
// admin login now, "" when it does not: no password login yet, or a username
// another login of the port takes, which is said once in the log.
func (a *pgAdminLogin) username() string {
	u := a.srv.ConsoleLoginUser()
	if u == "" {
		return ""
	}
	if why := pgAdminLoginProblem(a.srv, u); why != "" {
		key := u + "\x00" + why
		a.mu.Lock()
		said := a.warned == key
		a.warned = key
		a.mu.Unlock()
		if !said {
			slog.Warn("PostgreSQL router: the web console's login cannot log in to the PostgreSQL port until its username is changed: "+why,
				"username", u)
		}
		return ""
	}
	// Said again if it comes back.
	a.mu.Lock()
	a.warned = ""
	a.mu.Unlock()
	return u
}

// pgAdminStartProblem is why the web console's login cannot log in to the
// PostgreSQL port as the router starts ("" when it can): no password login
// yet, a login file this process cannot read, or a username another login
// of the port takes. All but the file are read again at every login.
func pgAdminStartProblem(srv *console.Server) string {
	u, err := srv.ConsoleLoginUserErr()
	switch {
	case err != nil:
		return "the router cannot read the web console's login file (" + err.Error() + "); run the router as the account the web interface runs as, or give it the same --auth-file"
	case u == "":
		return "the web console has no password yet; once one is set (in the web interface, or with `bintrail-console user set-password`), it can, with no restart"
	}
	if why := pgAdminLoginProblem(srv, u); why != "" {
		return fmt.Sprintf("its username %q is taken here until it is changed: %s", u, why)
	}
	return ""
}

func (a *pgAdminLogin) isAdmin(user string) bool {
	u := a.username()
	return u != "" && u == user
}

// reserve takes one login attempt for host, atomically, before the console
// is asked: logins in flight count, so a burst of parallel attempts cannot
// pass the limit between a check and its count. It refuses only when host
// itself used up its attempts in the window; failures from every address
// together only slow every admin login down (delay). done(true) keeps the
// attempt as a failure; done(false) gives it back: a login that worked, or
// one the console never answered.
func (a *pgAdminLogin) reserve(host string) (done func(failed bool), delay, wait time.Duration, refused bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.now()
	total := 0
	for h, ts := range a.failures {
		kept := ts[:0]
		for _, t := range ts {
			if now.Sub(t) < pgAdminLoginWindow {
				kept = append(kept, t)
			}
		}
		if len(kept) == 0 {
			delete(a.failures, h)
			continue
		}
		a.failures[h] = kept
		total += len(kept)
	}
	if mine := a.failures[host]; len(mine) >= pgAdminLoginFailures {
		return nil, 0, pgAdminLoginWindow - now.Sub(mine[0]), true
	}
	if over := total - pgAdminLoginGlobal + 1; over > 0 {
		delay = min(time.Duration(over)*pgAdminLoginStep, pgAdminLoginMaxDelay)
	}
	a.failures[host] = append(a.failures[host], now)
	return func(failed bool) {
		if failed {
			return
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		ts := a.failures[host]
		for i, t := range ts {
			if t.Equal(now) {
				a.failures[host] = append(ts[:i:i], ts[i+1:]...)
				break
			}
		}
	}, delay, 0, false
}

// pgAdminWrongPassword is PostgreSQL's own answer to a wrong password.
func pgAdminWrongPassword(user string) *pgshim.Error {
	return &pgshim.Error{Code: "28P01", Message: fmt.Sprintf("password authentication failed for user %q", user)}
}

// login is pgshim.AdminLogin.Login: the console's own login, from the
// router. password is never logged or kept.
func (a *pgAdminLogin) login(ctx context.Context, remote net.Addr, user, _ string, password string, drop func()) (*pgshim.Binding, *pgshim.Error) {
	key, host := consoleLoginKey(remote), remoteHost(remote)
	if !a.isAdmin(user) {
		// The login changed between the port's question and this one: the
		// port asked for a clear-text password, and nothing else is let in on
		// it.
		slog.Warn("PostgreSQL router: a login was asked for the web console's password and the web console's login changed meanwhile; it was refused as a wrong password", "user", user, "remote", host)
		return nil, pgAdminWrongPassword(user)
	}
	if password == "" {
		// Nothing for the console to check, and nothing counted.
		return nil, pgAdminWrongPassword(user)
	}
	done, delay, wait, refused := a.reserve(key)
	if refused {
		return nil, &pgshim.Error{Code: "28000", Message: fmt.Sprintf(
			"too many failed logins with the web console's login from this address or its network; try again in %ds", int(wait.Seconds())+1)}
	}
	// Kept as a failure only when the console said the password is wrong;
	// given back for any other answer, or none.
	failed := false
	defer func() { done(failed) }()
	a.sleep(ctx, delay)
	body, err := json.Marshal(map[string]string{"username": user, "password": password})
	if err != nil {
		slog.Warn("PostgreSQL router: a login with the web console's login could not be put into a request", "remote", host, "error", err.Error())
		return nil, pgAdminUncheckable
	}
	rctx, cancel := context.WithTimeout(ctx, pgAdminLoginTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, a.base+"/api/auth/login", bytes.NewReader(body))
	if err != nil {
		slog.Warn("PostgreSQL router: a login with the web console's login could not be put into a request", "console", a.base, "remote", host, "error", err.Error())
		return nil, pgAdminUncheckable
	}
	req.Header.Set("Content-Type", "application/json")
	a.proofs.set(req, key)
	resp, err := a.hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			// The client went away while its login was being checked: not the
			// web interface's doing.
			slog.Info("PostgreSQL router: a client left while its login with the web console's login was being checked", "remote", host)
			return nil, pgAdminUncheckable
		}
		slog.Warn("PostgreSQL router: the web interface did not answer a login with the web console's login; check BINTRAIL_PG_ROUTER_CONSOLE_URL", "console", a.base, "remote", host, "error", err.Error())
		return nil, pgAdminUncheckable
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		var names []string
		for _, c := range resp.Cookies() {
			// The console names its cookie after the port it answers on when
			// that is not its default one (bintrail_session_<port>), and reads
			// it back by the same name: kept as sent.
			if (c.Name == consoleSessionCookie || strings.HasPrefix(c.Name, consoleSessionCookie+"_")) && c.Value != "" {
				slog.Info("PostgreSQL router: the web console's login logged in to the PostgreSQL port", "user", user, "remote", host)
				s := &pgAdminSession{user: user, remote: host, cookie: &http.Cookie{Name: c.Name, Value: c.Value}}
				return &pgshim.Binding{Admin: true, Actor: "console:" + user, Schema: pgPortSchema, Close: func() { a.logout(s) },
					Subscriptions: func(ctx context.Context) ([]pgshim.Subscription, *pgshim.Error) { return a.subscriptions(ctx, s) }}, nil
			}
			names = append(names, c.Name)
		}
		slog.Warn("PostgreSQL router: the web interface accepted the web console's login with a session cookie the router does not know (it looks for "+consoleSessionCookie+"); the session it opened ends on its own",
			"console", a.base, "remote", host, "cookies", strings.Join(names, ","))
		return nil, pgAdminUncheckable
	case http.StatusTooManyRequests:
		// The web interface's own limit. Not counted here as well: the client
		// may be the real admin, kept out by someone else's failures.
		slog.Warn("PostgreSQL router: the web interface refused a login with the web console's login for its own limit on failed logins", "console", a.base, "remote", host, "retry_after_s", retryAfter(resp))
		return nil, &pgshim.Error{Code: "28000", Message: "too many failed logins with the web console's login; try again in " + retryAfter(resp) + "s"}
	case http.StatusUnauthorized:
		failed = true
		slog.Warn("PostgreSQL router: a login with the web console's username failed", "user", user, "remote", host)
		return nil, pgAdminWrongPassword(user)
	case http.StatusForbidden:
		// The web interface refused the request before any password was
		// checked (a Host it does not accept, no password login set up): the
		// router's setup, not the client's guess, so not counted and not
		// called a wrong password.
		slog.Warn("PostgreSQL router: the web interface refused to check a login with the web console's login, before looking at its password; fix what it says",
			"console", a.base, "status", resp.StatusCode, "said", apiErrorText(resp), "remote", host)
		return nil, pgAdminUncheckable
	default:
		slog.Warn("PostgreSQL router: the web interface refused a login with the web console's login", "console", a.base, "status", resp.StatusCode, "remote", host)
		return nil, pgAdminUncheckable
	}
}

// pgAdminUncheckable is the client's answer when the web interface could
// not check the password (it did not answer, answered an error, or opened
// no session). The client has not logged in yet, so it is told nothing of
// the web interface (its address, its answer): the router's log has that.
var pgAdminUncheckable = &pgshim.Error{Code: "08004", Message: "the admin login cannot be checked right now; see the dbtrail log"}

// logout ends the console session of an admin connection that ended. A
// session the console already ended (expired) is answered 401, which is not
// a failure: it is over either way. Any other failure is logged: that
// session stays open at the console until it expires.
func (a *pgAdminLogin) logout(s *pgAdminSession) {
	if s == nil || s.cookie == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), pgAdminLoginTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base+"/api/auth/logout", strings.NewReader("{}"))
	if err != nil {
		slog.Warn("PostgreSQL router: the console session of an ended admin connection could not be closed; it stays open until it expires", "console", a.base, "error", err.Error())
		return
	}
	// The console's CSRF belt for a cookie session: the JSON marker.
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(s.cookie)
	resp, err := a.hc.Do(req)
	if err != nil {
		slog.Warn("PostgreSQL router: the web interface did not answer the close of an ended admin connection's console session; it stays open until it expires", "console", a.base, "remote", s.remote, "error", err.Error())
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 && resp.StatusCode != http.StatusUnauthorized {
		slog.Warn("PostgreSQL router: the web interface refused to close an ended admin connection's console session; it stays open until it expires",
			"console", a.base, "status", resp.StatusCode, "said", apiErrorText(resp), "remote", s.remote)
	}
}

// pgRouterAdminLine says at startup whether the web console's login may log
// in to the PostgreSQL port: problem is pgAdminStartProblem's answer.
func pgRouterAdminLine(consoleURL string, operatorCert bool, problem string) string {
	if consoleURL == "" {
		return "PostgreSQL router: the web console's login cannot log in to this port, since the router was not told where the web interface is (BINTRAIL_PG_ROUTER_CONSOLE_URL, or --console-url).\n"
	}
	if problem != "" {
		return "PostgreSQL router: the web console's login cannot log in to this port now: " + problem + ".\n"
	}
	line := "PostgreSQL router: the web console's login may log in to this port, over TLS only, with its password checked by the web interface at " + consoleURL +
		". It opens no server and runs no statement yet. Its username is then that login's on this port: a client that uses it with the port's password is asked for the console's password instead.\n"
	if !operatorCert {
		line += pgAdminLocalOnlyLine + "\n"
	}
	return line
}

// pgAdminLocalOnlyLine says, at start and in the log, that the admin logs in
// from this machine only while the port serves a made-up certificate.
const pgAdminLocalOnlyLine = "PostgreSQL router: the web console's login logs in from this machine only, since the port serves a certificate made up at start that a client cannot check; " +
	"to let it log in from other machines, set the port's certificate (--tls-cert and --tls-key, or BINTRAIL_PG_ROUTER_TLS_CERT and BINTRAIL_PG_ROUTER_TLS_KEY) and connect with sslmode=verify-full."
