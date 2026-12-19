package console

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/ext"
)

// The monitoring token is a read-only credential for programs that watch
// capture (a dashboard, an alerting script, an operator plugin): they read the
// server list and each server's capture state without holding the operator's
// full-access token or a login.
//
// What it may do is fixed, not configurable:
//
//   - It is accepted only by tokenMiddleware, so only under /api. /mcp checks
//     its own tokens (mcp.go), and the MySQL and PostgreSQL ports authenticate
//     with the operator token or their own passwords; none of them knows this
//     one.
//   - Only as an Authorization: Bearer header, never from the session cookie:
//     a program has no browser, and a cookie is an ambient credential.
//   - Only GET. Every other method is refused before the route is looked up,
//     so routes that sit on servers:read but take a body (POST
//     /api/servers/test dials an address the caller sends) and the
//     permission-free auth verbs (logout, password change) stay closed to it.
//   - With a fixed policy of servers:read and status:read, enforced per route
//     by authzMiddleware like any scoped session's.
//   - Kept off two GET routes servers:read reaches: verify/explain, which
//     answers with row values, and baseline/estimate, which queries the
//     source database on every call (monitoringRefusedRoutes).
//   - It authenticates as its own kind (authKindMonitoring), never as
//     authKindToken: the first-password branch of POST /api/auth/password
//     trusts authKindToken alone, and that trust belongs to the operator.
//
// It is NOT a credential for the purposes of the bind policy: it does not make
// a non-loopback bind legal and does not close first-run setup. A console
// whose only credential were this token would have no way to administer it.

// monitoringPermissions is the whole grant of the monitoring token.
var monitoringPermissions = []ext.Permission{ext.PermServersRead, ext.PermStatusRead}

// monitoringTokenActor is the audit identity of a request let in by the
// monitoring token, apart from tokenActor: the operator's token can do
// anything, this one only reads.
const monitoringTokenActor = "monitoring-token"

// errMonitoringTokenIsAccessToken is New's refusal when the monitoring token
// equals the operator's access token. tokenMiddleware compares the access
// token first, so a request carrying the shared value would be let in with
// full access, and the operator who set it believing it read-only would not
// know.
var errMonitoringTokenIsAccessToken = errors.New("it is the same as the access token (--token / BINTRAIL_CONSOLE_TOKEN): a request carrying it would get full access, not read-only access. Set a different value")

// errMonitoringTokenIsMCPToken is the same refusal for the managed MCP token:
// /mcp would accept the value with its read tools, which serve row data, so a
// monitoring program holding it would read far more than capture status.
var errMonitoringTokenIsMCPToken = errors.New("it is the same as the managed MCP token: /mcp would accept it and serve row data, not read-only status. Set a different value")

// errMonitoringTokenIsLocalToken is the same refusal for the token New makes
// for commands on this machine (LocalAccess), which also gets full access.
var errMonitoringTokenIsLocalToken = errors.New("it is the same as the token for commands on this machine: a request carrying it would get full access, not read-only access. Set a different value")

// defaultMonitoringTokenSource names the value when the caller of New did not
// say where it came from (Config.MonitoringTokenSource).
const defaultMonitoringTokenSource = "BINTRAIL_CONSOLE_MONITORING_TOKEN"

// monitoringStartError is New's refusal to start over the monitoring token,
// naming where the value came from (the variable, the file the _FILE
// variable names, or the dbtrail.cnf key), so the operator edits the right
// place. errors.Is still finds the sentinel.
func monitoringStartError(source string, err error) error {
	if source == "" {
		source = defaultMonitoringTokenSource
	}
	return fmt.Errorf("the monitoring token from %s: %w", source, err)
}

// errMonitoringTokenSpaces refuses a value with spaces or line breaks around
// or inside it. An HTTP client trims the header value it sends, so a token
// with a trailing newline (the usual shape of a value read from a file) could
// never match, and the program would get 401 with nothing saying why. The
// command-line layer trims a value read from the environment or a file before
// it gets here; this guards every other caller of New.
var errMonitoringTokenSpaces = errors.New("it has spaces or line breaks in it: a token is one word on one line")

// monitoringNoRouteMessage is the 404 for a monitoring-token GET to a path
// that is no /api route (a typo in the program's configuration).
const monitoringNoRouteMessage = "no such route: the monitoring token reads GET /api/servers and GET /api/servers/{id}/monitor, among other servers:read and status:read routes"

// monitoringToken is the configured monitoring token: its SHA-256 digest
// (the value itself is not kept, the same as the managed MCP token) and the
// policy every request it lets in carries.
//
// Both fields are written once by New and only read afterwards, so no lock
// guards them. The policy pointer is shared by every request; nothing in the
// console writes to a policy it reads off the context (consoleSettingsContext
// copies the permission slice before handing it to a provider).
type monitoringToken struct {
	sum    [sha256.Size]byte
	policy *ext.AccessPolicy
}

// newMonitoringToken checks value and returns the token, nil when value is
// empty (the feature is off). accessToken is the operator's token, which the
// monitoring token must not equal.
func newMonitoringToken(value, accessToken string) (*monitoringToken, error) {
	if value == "" {
		return nil, nil
	}
	if strings.IndexFunc(value, func(r rune) bool {
		return r == ' ' || r == '\t' || r == '\n' || r == '\r' || r == '\v' || r == '\f'
	}) >= 0 {
		return nil, errMonitoringTokenSpaces
	}
	if accessToken != "" && subtle.ConstantTimeCompare([]byte(value), []byte(accessToken)) == 1 {
		return nil, errMonitoringTokenIsAccessToken
	}
	return &monitoringToken{
		sum:    sha256.Sum256([]byte(value)),
		policy: &ext.AccessPolicy{Permissions: slices.Clone(monitoringPermissions)},
	}, nil
}

// matches reports whether got is the monitoring token. Nil-safe (no token
// configured matches nothing). Digests are compared, so the comparison is
// constant-time over equal 32-byte inputs whatever got's length.
func (m *monitoringToken) matches(got string) bool {
	if m == nil || got == "" {
		return false
	}
	sum := sha256.Sum256([]byte(got))
	return subtle.ConstantTimeCompare(sum[:], m.sum[:]) == 1
}

// monitoringMethodAllowed is the read-only belt: GET only. HEAD is left out
// on purpose: apiRoutePerms classifies GET rows only, so a HEAD would reach
// authzMiddleware unclassified and be refused there anyway, with an error
// logged about an unclassified route.
func monitoringMethodAllowed(method string) bool {
	return method == http.MethodGet
}

// monitoringReadOnlyMessage is the 403 a monitoring token gets for any method
// but GET.
const monitoringReadOnlyMessage = "forbidden: the monitoring token only reads (GET requests)"

// monitoringRefusal is a GET route inside the token's permissions that it is
// still refused, with its own answer and audit reason. The route keeps its
// tier for every other policy that holds the same permission; only this
// credential is kept off it.
type monitoringRefusal struct {
	pattern string // apiRoutePerms syntax: "{}" is one path segment
	message string
	reason  string // audit Detail["reason"]
}

// monitoringRefusedRoutes are the routes a monitoring program has no business
// with even though servers:read reaches them:
//
//   - verify/explain answers with the rows that differ between a snapshot and
//     the index (VerifyExplanation.Diffs), and starts that work on the daemon
//     when it is not cached. Row values are not capture status.
//   - baseline/estimate reads the SOURCE's catalog on every call
//     (information_schema table counts and sizes). A dashboard polling it
//     would put that query on the production database at the dashboard's
//     rate.
var monitoringRefusedRoutes = []monitoringRefusal{
	{"/api/servers/{}/verify/explain", "forbidden: the monitoring token does not read row data", "monitoring_token_row_data"},
	{"/api/servers/{}/baseline/estimate", "forbidden: the monitoring token does not query the source database (this route reads the source's catalog on every call)", "monitoring_token_source_query"},
}

// monitoringRouteRefusal returns the refusal for the request's path, if it is
// one of monitoringRefusedRoutes, matched by segments like apiRoutePerms (a
// placeholder never spans depths).
//
// An encoded slash can be read two ways, and the router and this check must
// not disagree, so both are tried:
//   - the decoded path, where "verify%2Fexplain" is two segments and spells
//     the route;
//   - the escaped path split on real slashes, each segment then unescaped,
//     the way http.ServeMux matches: there "a%2Fb" is ONE id segment, so
//     /api/servers/a%2Fb/verify/explain reaches the explain handler with id
//     "a/b". The decoded path alone would count it as six segments and let
//     it through.
func monitoringRouteRefusal(u *url.URL) (monitoringRefusal, bool) {
	decoded, routed := pathReadings(u)
	for _, rr := range monitoringRefusedRoutes {
		if segmentsMatch(rr.pattern, decoded) || segmentsMatch(rr.pattern, routed) {
			return rr, true
		}
	}
	return monitoringRefusal{}, false
}

// pathReadings returns the two readings of a request path that
// monitoringRouteRefusal describes: the decoded path split on slashes, and
// the escaped path split on real slashes with each segment then unescaped
// (how http.ServeMux matches). Both drop leading and trailing slashes, like
// permForRoute.
func pathReadings(u *url.URL) (decoded, routed []string) {
	decoded = strings.Split(strings.Trim(u.Path, "/"), "/")
	for _, seg := range strings.Split(strings.Trim(u.EscapedPath(), "/"), "/") {
		s, err := url.PathUnescape(seg)
		if err != nil {
			s = seg
		}
		routed = append(routed, s)
	}
	return decoded, routed
}

// monitoringPermissionMessage is authzMiddleware's 403 for the monitoring
// token on a route outside its grant: it has no role, so "your role lacks"
// would send its operator looking for one.
func monitoringPermissionMessage(perm ext.Permission) string {
	return "forbidden: the monitoring token holds only servers:read and status:read; this route needs " + string(perm)
}

// digestEquals reports whether the managed MCP token's current value has the
// SHA-256 sum. New uses it to refuse a monitoring token equal to the managed
// MCP token, which /mcp would accept with its read tools over row data.
func (m *managedMCPToken) digestEquals(sum []byte) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.digest != nil && subtle.ConstantTimeCompare(m.digest, sum) == 1
}

// monitoringTokenState is what GET /api/capabilities reports about the
// monitoring token to a full-access session: "on", "off" (none set), or
// "invalid: <reason>" (one was set and cannot be used, so it is off).
func (s *Server) monitoringTokenState() string {
	switch {
	case s.monitoring != nil:
		return "on"
	case s.monitoringProblem != "":
		return "invalid: " + s.monitoringProblem
	}
	return "off"
}

// monitoringOffWarnEvery is how often, at most, noteUnmatchedBearer logs.
const monitoringOffWarnEvery = time.Minute

// warnGate lets one event through per interval. mu guards last and nothing
// else; it is taken with no other lock held, so it has no lock order. Two
// requests that race: one sets last and logs, the other sees it and does not.
type warnGate struct {
	mu   sync.Mutex
	last time.Time
}

// allow reports whether an event at now may go through: the first one, and
// then one at least every after the last that did.
func (g *warnGate) allow(now time.Time, every time.Duration) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.last.IsZero() && now.Sub(g.last) < every {
		return false
	}
	g.last = now
	return true
}

// noteUnmatchedBearer runs when tokenMiddleware refuses a Bearer token that
// matches no credential. While a monitoring token that was set is off
// (monitoringProblem), such a request may be a monitoring program sending
// the value the operator meant to configure: the startup log said why it is
// off, but that line has long scrolled away when the program's 401s are
// looked into. So it is said again, at most once a minute, at the startup
// line's level (Error, shown with --log-level error). The 401 itself is
// unchanged, and the value sent is never logged. A browser tab whose
// session expired sends one too (the web interface uses its session as a
// Bearer), which the message says. With no monitoring token
// set at all there is nothing to say: a wrong Bearer is just a wrong Bearer.
func (s *Server) noteUnmatchedBearer() {
	if s.monitoringProblem == "" {
		return
	}
	if !s.monitoringOffWarn.allow(time.Now(), monitoringOffWarnEvery) {
		return
	}
	slog.Error("console: refused a Bearer token that matches no credential while the monitoring token is off: if a monitoring program sent it, this is why it gets 401; it may also be a browser tab whose session expired, since the web interface sends its session as a Bearer token (said at most once a minute)",
		"monitoring_token_problem", s.monitoringProblem)
}
