package consoleapp

import (
	"crypto/subtle"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
)

// A token on the PostgreSQL router's /status (#3585). The web interface reads
// every router's /status; with the routers in pods of their own it reads them
// over the pod network, where an address that asks for nothing answers
// whoever reaches it. So:
//
//   - With BINTRAIL_PG_ROUTER_STATUS_TOKEN (or _FILE, a file holding it) set,
//     /status answers only a request that carries it as a bearer token, on
//     any address.
//   - With none set, /status answers as before on an address of this machine
//     only (127.0.0.1, ::1, localhost), the default everywhere but compose.
//     On any other address it answers 403 and says to set a token: it is
//     never served beyond the machine without one.
//
// /metrics and /readyz stay open: Prometheus and Kubernetes' probes ask them,
// and they carry counts and fixed reasons. The token is read from the
// environment or a file only, never from a flag, which other users of the
// machine can read in the process list.

// pgStatusTokenEnv and pgStatusTokenFileEnv name the router's token.
const (
	pgStatusTokenEnv     = "BINTRAIL_PG_ROUTER_STATUS_TOKEN"
	pgStatusTokenFileEnv = "BINTRAIL_PG_ROUTER_STATUS_TOKEN_FILE"
)

// readStatusToken reads a token from env, or from the file envFile names:
// surrounding spaces and line ends are not part of it. Both set is refused,
// as is a file that cannot be read or holds nothing: a token asked for and
// not found must not turn into none.
func readStatusToken(env, envFile string) (string, error) {
	val, file := os.Getenv(env), os.Getenv(envFile)
	switch {
	case val != "" && file != "":
		return "", fmt.Errorf("both %s and %s are set: set one", env, envFile)
	case file != "":
		data, err := os.ReadFile(file)
		if err != nil {
			return "", fmt.Errorf("%s names a file that cannot be read: %v", envFile, err)
		}
		tok := strings.TrimSpace(string(data))
		if tok == "" {
			return "", fmt.Errorf("%s names a file that holds no token", envFile)
		}
		if strings.ContainsAny(tok, "\r\n") {
			return "", fmt.Errorf("%s names a file of more than one line: a token is one line", envFile)
		}
		return tok, nil
	case val != "":
		tok := strings.TrimSpace(val)
		if tok == "" {
			return "", fmt.Errorf("%s holds only spaces", env)
		}
		if strings.ContainsAny(tok, "\r\n") {
			return "", fmt.Errorf("%s holds more than one line: a token is one line", env)
		}
		return tok, nil
	}
	return "", nil
}

// statusAddrLocal says addr (host:port) is served on this machine only. A
// name other than localhost, an empty host (":9092") and 0.0.0.0 or :: are
// not: they reach, or may reach, other machines.
func statusAddrLocal(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// pgStatusGuard is how /status is guarded on one address.
type pgStatusGuard struct {
	token string
	// unreadable: refuse is a token that could not be read, not an
	// address beyond this machine.
	unreadable bool
	// refuse is why /status answers 403 to every request, "" when it does
	// not: an address beyond this machine with no token, or a token that
	// could not be read.
	refuse string
}

func newPGStatusGuard(addr string) pgStatusGuard {
	tok, err := readStatusToken(pgStatusTokenEnv, pgStatusTokenFileEnv)
	switch {
	case err != nil:
		return pgStatusGuard{refuse: "its token could not be read: " + err.Error(), unreadable: true}
	case tok != "":
		return pgStatusGuard{token: tok}
	case !statusAddrLocal(addr):
		return pgStatusGuard{refuse: fmt.Sprintf("%s is reached from other machines and no token is set (%s or %s)", addr, pgStatusTokenEnv, pgStatusTokenFileEnv)}
	}
	return pgStatusGuard{}
}

// words is what the startup lines say of the address's password.
func (g pgStatusGuard) words() string {
	switch {
	case g.refuse != "":
		return "that address answers /status with 403, because " + g.refuse + ": set one there and the same in BINTRAIL_CONSOLE_PG_ROUTER_TOKEN where the web interface runs (/metrics and /readyz stay open)"
	case g.token != "":
		return "that address asks for the token in " + pgStatusTokenEnv + " (or _FILE) as a bearer token (/metrics and /readyz ask for none)"
	}
	return "that address asks for no password, and is served on this machine only"
}

// wrap guards h.
func (g pgStatusGuard) wrap(h http.Handler) http.Handler {
	if g.refuse == "" && g.token == "" {
		return h
	}
	refuse, want := "", []byte(g.token)
	switch {
	case g.unreadable:
		// The file's path and the error stay in this process's log.
		refuse = "the PostgreSQL router's status token could not be read: its log says why"
	case g.refuse != "":
		refuse = "the PostgreSQL router serves its status beyond its own machine only with a token: set " + pgStatusTokenEnv + " (or _FILE) where it runs, and the same in BINTRAIL_CONSOLE_PG_ROUTER_TOKEN where the web interface runs"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refuse != "" {
			http.Error(w, refuse, http.StatusForbidden)
			return
		}
		got, ok := bearerToken(r)
		if !ok || subtle.ConstantTimeCompare([]byte(got), want) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="dbtrail-pg-router"`)
			http.Error(w, "a token is asked for, and the request carries none or another one", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
}

// bearerToken is the request's "Authorization: Bearer <token>", the scheme
// without case as HTTP has it.
func bearerToken(r *http.Request) (string, bool) {
	scheme, tok, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	tok = strings.TrimSpace(tok)
	return tok, tok != ""
}

// guardPGRouterStatus returns handlers with /status guarded for addr (a new
// map; the one given is not changed), and says on out when /status is
// refused to everyone.
func guardPGRouterStatus(addr string, handlers map[string]http.Handler, out io.Writer) map[string]http.Handler {
	g := newPGStatusGuard(addr)
	if g.refuse != "" {
		fmt.Fprintf(out, "WARNING: the PostgreSQL router's /status answers 403 to every request: %s. Set %s (or %s) here, and the same token in BINTRAIL_CONSOLE_PG_ROUTER_TOKEN where the web interface runs, then restart. The PostgreSQL port, /metrics and /readyz are served as usual.\n", g.refuse, pgStatusTokenEnv, pgStatusTokenFileEnv)
		slog.Warn("PostgreSQL router: /status refuses every request", "addr", addr, "reason", g.refuse)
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

// readConsolePGRouterToken is the token the web interface sends to the
// PostgreSQL router's /status: BINTRAIL_CONSOLE_PG_ROUTER_TOKEN, or the file
// BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE names.
func readConsolePGRouterToken() (string, error) {
	return readStatusToken("BINTRAIL_CONSOLE_PG_ROUTER_TOKEN", "BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE")
}
