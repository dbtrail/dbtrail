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

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/shim"
)

// The web console's login on the MySQL port (#3257). The router does not
// check its password: the console keeps it as a bcrypt hash and has the
// login's rules (its rate limit, its timing-safe compare), so the router
// hands the password the client sent over TLS to POST /api/auth/login and
// keeps the session cookie that answers, for as long as the MySQL
// connection lives. The password itself is not kept, and never logged.
//
// It is the one place the router asks the capture process anything; the
// statements it will run go through the same API with that session, so the
// console decides what the login may do there, as it does in a browser.

// adminLoginTimeout bounds one login or logout request to the console.
const adminLoginTimeout = 15 * time.Second

// Failed console logins from one client address the router lets through to
// the console before it refuses that address on its own for the rest of the
// window. The console limits by address too, but every MySQL client reaches
// it from the router's one address: without this, one client guessing
// passwords would lock every admin out of the port.
const (
	adminLoginFailures = 5
	adminLoginWindow   = time.Minute
)

// adminLogin is the router's half of the console login. One per port.
type adminLogin struct {
	srv  *console.Server
	base string // the console's address, no trailing slash
	hc   *http.Client
	auth *shim.AdminAuth
	now  func() time.Time

	mu       sync.Mutex
	failures map[string][]time.Time // client address → failed logins in the window
	warned   string                 // the last username problem logged
}

// adminSession is what an admin connection keeps: the console session its
// login opened.
type adminSession struct {
	user   string
	remote string
	cookie *http.Cookie
}

// checkConsoleURL refuses a console address the router could not use, or
// that would put a credential in the router's command line.
func checkConsoleURL(name, raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	u, err := neturl.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("%s=%q is not the web interface's address: give it as http://host:port or https://host:port, e.g. http://127.0.0.1:8090", name, raw)
	}
	if u.User != nil {
		return "", fmt.Errorf("%s holds a user name or password; give the address alone: the router sends the login the client typed", name)
	}
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("%s=%q has a path or a query; give the address alone, e.g. http://127.0.0.1:8090", name, raw)
	}
	return u.Scheme + "://" + u.Host, nil
}

func newAdminLogin(srv *console.Server, base string) *adminLogin {
	a := &adminLogin{
		srv:  srv,
		base: base,
		hc: &http.Client{
			Timeout: adminLoginTimeout,
			// The console never redirects its API; a redirect followed would
			// send the login somewhere else.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		now:      time.Now,
		failures: map[string][]time.Time{},
	}
	a.auth = &shim.AdminAuth{IsAdmin: a.isAdmin, Verify: a.verify, Release: func(t any) {
		if s, ok := t.(*adminSession); ok {
			a.logout(s)
		}
	}}
	a.auth.Refuse = func(string) error {
		if srv != nil && len(srv.FlashbackPasswords()) == 0 {
			return errPortOff
		}
		return nil
	}
	return a
}

// username is the console login's username when the port takes it for its
// admin connection now, "" when it does not: no password login yet, or a
// username that also selects a server or is another login of the port,
// which is said once in the log (the client reads the 1045 a wrong password
// gets).
func (a *adminLogin) username() string {
	u := a.srv.ConsoleLoginUser()
	if u == "" {
		return ""
	}
	if why := a.srv.AdminLoginProblem(u); why != "" {
		key := u + "\x00" + why
		a.mu.Lock()
		said := a.warned == key
		a.warned = key
		a.mu.Unlock()
		if !said {
			slog.Warn("router: the web console's login cannot log in to the MySQL port, so nobody can run replication statements there, until its username is changed: "+why,
				"username", u)
		}
		return ""
	}
	return u
}

// errPortOff answers every login but the console's while the MySQL port is
// turned off: the port listens then for the console's login alone.
var errPortOff = gomysql.NewError(gomysql.ER_ACCESS_DENIED_ERROR,
	"the MySQL port is turned off: turn it on in the web interface (Settings, MySQL clients) or with bintrail-console port on. While it is off only the web console's login may log in, to run replication statements")

// ready: the console login can log in to the port now.
func (a *adminLogin) ready() bool { return a != nil && a.username() != "" }

func (a *adminLogin) isAdmin(user string) bool {
	u := a.username()
	return u != "" && u == user
}

func remoteHost(remote net.Addr) string {
	if remote == nil {
		return ""
	}
	if h, _, err := net.SplitHostPort(remote.String()); err == nil {
		return h
	}
	return remote.String()
}

// blocked reports whether host has used up its failed logins, and for how
// much longer.
func (a *adminLogin) blocked(host string) (time.Duration, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.now()
	kept := a.failures[host][:0]
	for _, t := range a.failures[host] {
		if now.Sub(t) < adminLoginWindow {
			kept = append(kept, t)
		}
	}
	if len(kept) == 0 {
		delete(a.failures, host)
		return 0, false
	}
	a.failures[host] = kept
	if len(kept) < adminLoginFailures {
		return 0, false
	}
	return adminLoginWindow - now.Sub(kept[0]), true
}

func (a *adminLogin) failed(host string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.failures[host] = append(a.failures[host], a.now())
}

// verify is shim.AdminAuth.Verify: the console's own login, from the router.
func (a *adminLogin) verify(remote net.Addr, user, password string) (any, error) {
	host := remoteHost(remote)
	denied := gomysql.NewDefaultError(gomysql.ER_ACCESS_DENIED_ERROR, user, host, "YES")
	if wait, ok := a.blocked(host); ok {
		return nil, gomysql.NewError(gomysql.ER_ACCESS_DENIED_ERROR,
			fmt.Sprintf("too many failed logins with the web console's login from this address; try again in %ds", int(wait.Seconds())+1))
	}
	body, err := json.Marshal(map[string]string{"username": user, "password": password})
	if err != nil {
		return nil, denied
	}
	ctx, cancel := context.WithTimeout(context.Background(), adminLoginTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base+"/api/auth/login", bytes.NewReader(body))
	if err != nil {
		return nil, denied
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.hc.Do(req)
	if err != nil {
		slog.Warn("router: the web console did not answer a login on the MySQL port", "console", a.base, "remote", host, "error", err.Error())
		return nil, gomysql.NewError(gomysql.ER_ACCESS_DENIED_ERROR,
			"the web console's login cannot be checked: DBTrail's web interface does not answer at "+a.base+" (BINTRAIL_ROUTER_CONSOLE_URL)")
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK:
		for _, c := range resp.Cookies() {
			// The console names its cookie after the port it answers on when that
			// is not its default one (bintrail_session_<port>), and reads it back
			// by the same name: kept as sent.
			if (c.Name == consoleSessionCookie || strings.HasPrefix(c.Name, consoleSessionCookie+"_")) && c.Value != "" {
				slog.Info("router: the web console's login logged in to the MySQL port", "user", user, "remote", host)
				return &adminSession{user: user, remote: host, cookie: &http.Cookie{Name: c.Name, Value: c.Value}}, nil
			}
		}
		slog.Warn("router: the web console accepted a login on the MySQL port and sent no session", "console", a.base)
		return nil, gomysql.NewError(gomysql.ER_ACCESS_DENIED_ERROR, "the web console accepted the login and opened no session; see the router's log")
	case resp.StatusCode == http.StatusTooManyRequests:
		return nil, gomysql.NewError(gomysql.ER_ACCESS_DENIED_ERROR,
			"too many failed logins with the web console's login; try again in "+retryAfter(resp)+"s")
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		a.failed(host)
		slog.Warn("router: a login with the web console's username on the MySQL port failed", "user", user, "remote", host)
		return nil, denied
	default:
		slog.Warn("router: the web console refused a login on the MySQL port", "console", a.base, "status", resp.StatusCode, "remote", host)
		return nil, gomysql.NewError(gomysql.ER_ACCESS_DENIED_ERROR,
			fmt.Sprintf("the web console's login cannot be checked: the web interface answered %d", resp.StatusCode))
	}
}

// consoleSessionCookie is the console's session cookie (console's
// sessionCookieName).
const consoleSessionCookie = "bintrail_session"

func retryAfter(resp *http.Response) string {
	if v := strings.TrimSpace(resp.Header.Get("Retry-After")); v != "" {
		return v
	}
	return "60"
}

// logout ends the console session of an admin connection that ended.
func (a *adminLogin) logout(s *adminSession) {
	if s == nil || s.cookie == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), adminLoginTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base+"/api/auth/logout", strings.NewReader("{}"))
	if err != nil {
		return
	}
	// The console's CSRF belt for a cookie session: the JSON marker.
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(s.cookie)
	resp, err := a.hc.Do(req)
	if err != nil {
		slog.Debug("router: the console session of an ended admin connection could not be closed; it ends on its own", "error", err.Error())
		return
	}
	resp.Body.Close()
}

// routerAdminLine says at startup who may run replication statements on the
// MySQL port, and how to change it.
func routerAdminLine(consoleURL string) string {
	if consoleURL == "" {
		return "Replication statements on the MySQL port (CHANGE REPLICATION SOURCE TO, START REPLICA, ...): no login may run them, since the router was not told where the web interface is. " +
			"To let the web console's login run them, over an encrypted connection, set BINTRAIL_ROUTER_CONSOLE_URL (or --console-url) to the web interface's address, e.g. http://127.0.0.1:8090.\n"
	}
	return "Replication statements on the MySQL port (CHANGE REPLICATION SOURCE TO, START REPLICA, ...): the web console's login may run them, over an encrypted connection, also while the port is turned off; " +
		"the router checks its password with the web interface at " + consoleURL + ". Every other login gets error 1227 for them.\n"
}
