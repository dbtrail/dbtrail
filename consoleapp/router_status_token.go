package consoleapp

import (
	"crypto/subtle"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/dbtrail/dbtrail/internal/streamrun"
)

// A token on the MySQL router's /status (#3637), the rule the PostgreSQL
// router follows (pgrouter_status_token.go). /status lists the statements
// the port answered, which name schemas, tables and columns, and in compose
// and Kubernetes it is served on a network other containers or pods reach.
// So:
//
//   - With BINTRAIL_ROUTER_STATUS_TOKEN (or _FILE, a file holding it) set,
//     /status answers only a request that carries it as a bearer token, on
//     any address.
//   - With none set, /status answers as before on an address of this machine
//     only (127.0.0.1, ::1, localhost), the packages' address. On any other
//     address it answers 403 and the router says why at start.
//
// /metrics and /readyz stay open: Prometheus and Kubernetes' probes ask them,
// and they carry counts and fixed reasons. The token is read from the
// environment or a file only, never from a flag, which other users of the
// machine can read in the process list.

// routerStatusTokenEnv and routerStatusTokenFileEnv name the router's token.
const (
	routerStatusTokenEnv     = "BINTRAIL_ROUTER_STATUS_TOKEN"
	routerStatusTokenFileEnv = "BINTRAIL_ROUTER_STATUS_TOKEN_FILE"
)

// consoleRouterTokenEnv and consoleRouterTokenFileEnv name the token the web
// interface sends to the MySQL router's /status.
const (
	consoleRouterTokenEnv     = "BINTRAIL_CONSOLE_ROUTER_TOKEN"
	consoleRouterTokenFileEnv = "BINTRAIL_CONSOLE_ROUTER_TOKEN_FILE"
)

// routerStatusGuard is how /status is guarded on one address.
type routerStatusGuard struct {
	token string
	// unreadable: refuse is a token that could not be read, not an
	// address beyond this machine.
	unreadable bool
	// refuse is why /status answers 403 to every request, "" when it does
	// not: an address beyond this machine with no token, or a token that
	// could not be read.
	refuse string
}

func newRouterStatusGuard(addr string) routerStatusGuard {
	tok, err := readStatusToken(routerStatusTokenEnv, routerStatusTokenFileEnv)
	switch {
	case err != nil:
		return routerStatusGuard{refuse: "its token could not be read: " + err.Error(), unreadable: true}
	case tok != "":
		return routerStatusGuard{token: tok}
	case !statusAddrLocal(addr):
		return routerStatusGuard{refuse: fmt.Sprintf("%s is reached from other machines and no token is set (%s or %s)", addr, routerStatusTokenEnv, routerStatusTokenFileEnv)}
	}
	return routerStatusGuard{}
}

// words is what the startup lines say of the address's password.
func (g routerStatusGuard) words() string {
	switch {
	case g.refuse != "":
		return "that address answers /status with 403, because " + g.refuse + ": set one there and the same in " + consoleRouterTokenEnv + " where the web interface runs (/metrics and /readyz stay open)"
	case g.token != "":
		return "that address asks for the token in " + routerStatusTokenEnv + " (or _FILE) as a bearer token (/metrics and /readyz ask for none)"
	}
	return "that address asks for no password, and is served on this machine only"
}

// wrap guards h.
func (g routerStatusGuard) wrap(h http.Handler) http.Handler {
	if g.refuse == "" && g.token == "" {
		return h
	}
	refuse, want := "", []byte(g.token)
	switch {
	case g.unreadable:
		// The file's path and the error stay in this process's log.
		refuse = "the MySQL router's status token could not be read: its log says why"
	case g.refuse != "":
		refuse = "the MySQL router serves its status beyond its own machine only with a token: set " + routerStatusTokenEnv + " (or _FILE) where it runs, and the same in " + consoleRouterTokenEnv + " where the web interface runs"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refuse != "" {
			http.Error(w, refuse, http.StatusForbidden)
			return
		}
		got, ok := bearerToken(r)
		if !ok || subtle.ConstantTimeCompare([]byte(got), want) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="dbtrail-router"`)
			http.Error(w, "a token is asked for, and the request carries none or another one", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
}

// guardRouterStatus returns handlers with /status guarded for addr (a new
// map; the one given is not changed), and says on out when /status is
// refused to everyone.
func guardRouterStatus(addr string, handlers map[string]http.Handler, out io.Writer) map[string]http.Handler {
	g := newRouterStatusGuard(addr)
	if g.refuse != "" {
		fmt.Fprintf(out, "WARNING: the router's /status answers 403 to every request: %s. Set %s (or %s) here, and the same token in %s where the web interface runs, then restart. The MySQL port, /metrics and /readyz are served as usual.\n", g.refuse, routerStatusTokenEnv, routerStatusTokenFileEnv, consoleRouterTokenEnv)
		slog.Warn("router: /status refuses every request", "addr", addr, "reason", g.refuse)
	}
	guarded := make(map[string]http.Handler, len(handlers))
	for pattern, h := range handlers {
		if strings.HasSuffix(pattern, " "+routerStatusPath) || pattern == routerStatusPath {
			h = g.wrap(h)
		}
		guarded[pattern] = h
	}
	return guarded
}

// startRouterMetrics opens the router's metrics address with /status
// guarded: the one place the router opens it (TestRouterOpensMetricsGuarded).
func startRouterMetrics(addr string, handlers map[string]http.Handler, out io.Writer) (stop func(), err error) {
	return streamrun.StartMetricsServerWith(addr, guardRouterStatus(addr, handlers, out))
}

// readConsoleRouterToken is the token the web interface sends to the MySQL
// router's /status: BINTRAIL_CONSOLE_ROUTER_TOKEN, or the file
// BINTRAIL_CONSOLE_ROUTER_TOKEN_FILE names.
func readConsoleRouterToken() (string, error) {
	return readStatusToken(consoleRouterTokenEnv, consoleRouterTokenFileEnv)
}
