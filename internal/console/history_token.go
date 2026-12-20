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
	"time"

	"github.com/dbtrail/dbtrail/ext"
)

// The history token is a credential for a program that shows one database's
// change history and generates the SQL that undoes a change (an operator's
// plugin, for example), without holding the operator's full-access token or a
// login. Unlike the monitoring token it reads ROW DATA: before and after
// images of every change, for every registered server. The caller picks the
// server with the X-Bintrail-Server header and is responsible for sending the
// right one; with no header the request reads the default entry.
//
// What it may do is fixed, not configurable:
//
//   - It is accepted only by tokenMiddleware, so only under /api. /mcp checks
//     its own tokens and the MySQL and PostgreSQL ports their own passwords;
//     none of them knows this one.
//   - Only as an Authorization: Bearer header, never from the session cookie.
//   - Only on the routes of historyAllowedRoutes, matched by method and path.
//     Everything else, including POST /api/recover-cascade and /api/sql, is
//     refused before the route is looked up. A list of routes, not a
//     permission and a method: a new route added later on query:execute does
//     not become reachable by this token by accident. POST
//     /api/recover-cascade is kept off by this list ONLY: it needs
//     recover:execute, which the policy holds, so the second check below
//     would let it through.
//   - With a fixed policy (historyPermissions) that authzMiddleware enforces
//     as a second check, so a route listed here by mistake on a tier the
//     token does not hold is still refused.
//   - It authenticates as its own kind (authKindHistory) and is audited as
//     historyTokenActor.
//
// Like the monitoring token it is NOT a credential for the bind policy: it
// does not make a non-loopback bind legal and does not close first-run setup.

// historyPermissions is the token's policy, the second check behind the route
// list: each route of historyAllowedRoutes sits on one of these tiers.
var historyPermissions = []ext.Permission{
	ext.PermServersRead,
	ext.PermStatusRead,
	ext.PermQueryExecute,
	ext.PermRecoverExecute,
}

// historyTokenActor is the audit identity of a request let in by the history
// token.
const historyTokenActor = "history-token"

// tokenRoute is one (method, path) a token with a route list (the history
// token, the registration token) may call. pattern uses apiRoutePerms syntax
// ("{}" is one path segment).
type tokenRoute struct {
	method  string
	pattern string
}

// historyAllowedRoutes is the whole list of what the history token may call:
//
//   - GET /api/servers: the server list, to find the id to send in
//     X-Bintrail-Server (stored passwords are masked, as for every caller);
//   - GET /api/events and /api/events/head: the change history and its
//     change probe;
//   - GET /api/schema-changes and /api/schemas: the DDL history and the
//     schema and table names, for the filters;
//   - GET /api/coverage: which time range the index holds;
//   - POST /api/recover: the SQL that undoes a set of changes. It generates
//     SQL and never runs it.
var historyAllowedRoutes = []tokenRoute{
	{http.MethodGet, "/api/servers"},
	{http.MethodGet, "/api/events"},
	{http.MethodGet, "/api/events/head"},
	{http.MethodGet, "/api/schema-changes"},
	{http.MethodGet, "/api/schemas"},
	{http.MethodGet, "/api/coverage"},
	{http.MethodPost, "/api/recover"},
}

// historyRouteAllowed reports whether the request may go through with the
// history token. The two readings of the path (pathReadings) must BOTH match
// the same row: a path whose decoded and routed readings differ (an encoded
// slash) is refused, since the check and the router could otherwise disagree
// on which handler it reaches.
func historyRouteAllowed(method string, u *url.URL) bool {
	return routeListAllowed(historyAllowedRoutes, method, u)
}

// routeListAllowed reports whether method and u match a row of routes, with
// both readings of the path matching the same row (historyRouteAllowed). A
// "{}" segment never matches "." or "..": the router would clean such a path
// to another route.
func routeListAllowed(routes []tokenRoute, method string, u *url.URL) bool {
	decoded, routed := pathReadings(u)
	for _, reading := range [][]string{decoded, routed} {
		if slices.Contains(reading, ".") || slices.Contains(reading, "..") {
			return false
		}
	}
	for _, hr := range routes {
		if hr.method == method && segmentsMatch(hr.pattern, decoded) && segmentsMatch(hr.pattern, routed) {
			return true
		}
	}
	return false
}

// historyRouteMessage is the 403 for a route outside historyAllowedRoutes.
const historyRouteMessage = "forbidden: the history token only calls GET /api/servers, /api/events, /api/events/head, /api/schema-changes, /api/schemas, /api/coverage and POST /api/recover"

// scopedToken is a configured Bearer token with a fixed policy (the history
// token, the registration token): its SHA-256 digest (the value
// itself is not kept) and the policy every request it lets in carries. Both
// fields are written once by New and only read afterwards, so no lock guards
// them.
type scopedToken struct {
	sum    [sha256.Size]byte
	policy *ext.AccessPolicy
}

// errHistoryTokenIsAccessToken, errHistoryTokenIsMCPToken and
// errHistoryTokenIsLocalToken are New's refusals to start: a request
// carrying the shared value would get more than history access, and nothing
// would say so. errHistoryTokenIsMonitoringToken is not a refusal: that value
// is let in as the monitoring token, which grants less, so New turns the
// history token off and starts (an optional token never stops capture).
var (
	errHistoryTokenIsAccessToken     = errors.New("it is the same as the access token (--token / BINTRAIL_CONSOLE_TOKEN): a request carrying it would get full access, not history access. Set a different value")
	errHistoryTokenIsMCPToken        = errors.New("it is the same as the managed MCP token: /mcp would accept it too. Set a different value")
	errHistoryTokenIsLocalToken      = errors.New("it is the same as the token for commands on this machine: a request carrying it would get full access, not history access. Set a different value")
	errHistoryTokenIsMonitoringToken = errors.New("it is the same as the monitoring token (BINTRAIL_CONSOLE_MONITORING_TOKEN): a request carrying it is let in as the monitoring token, so the history token is off. Set a different value")
)

// errHistoryTokenSpaces turns off a value with spaces or line breaks in it, for
// the same reason as errMonitoringTokenSpaces: an HTTP client trims the header
// it sends, so such a value could never match.
var errHistoryTokenSpaces = errors.New("it has spaces or line breaks in it: a token is one word on one line")

// defaultHistoryTokenSource names the value when the caller of New did not say
// where it came from (Config.HistoryTokenSource).
const defaultHistoryTokenSource = "BINTRAIL_CONSOLE_HISTORY_TOKEN"

// historyStartError is New's refusal to start over the history token, naming
// where the value came from. errors.Is still finds the sentinel.
func historyStartError(source string, err error) error {
	if source == "" {
		source = defaultHistoryTokenSource
	}
	return fmt.Errorf("the history token from %s: %w", source, err)
}

// newHistoryToken checks value and returns the token, nil when value is empty
// (the feature is off). accessToken is the operator's token, which the history
// token must not equal. The other credentials are compared in New, where they
// exist.
func newHistoryToken(value, accessToken string) (*scopedToken, error) {
	return newScopedToken(value, accessToken, historyPermissions, errHistoryTokenIsAccessToken)
}

// newScopedToken is newHistoryToken for any token with a fixed policy perms:
// nil when value is empty, errHistoryTokenSpaces for a value with spaces or
// line breaks, isAccess when it equals accessToken.
func newScopedToken(value, accessToken string, perms []ext.Permission, isAccess error) (*scopedToken, error) {
	if value == "" {
		return nil, nil
	}
	if strings.IndexFunc(value, func(r rune) bool {
		return r == ' ' || r == '\t' || r == '\n' || r == '\r' || r == '\v' || r == '\f'
	}) >= 0 {
		return nil, errHistoryTokenSpaces
	}
	if accessToken != "" && subtle.ConstantTimeCompare([]byte(value), []byte(accessToken)) == 1 {
		return nil, isAccess
	}
	return &scopedToken{
		sum:    sha256.Sum256([]byte(value)),
		policy: &ext.AccessPolicy{Permissions: slices.Clone(perms)},
	}, nil
}

// matches reports whether got is the history token. Nil-safe (no token
// configured matches nothing). Digests are compared, so the comparison is
// constant-time over equal 32-byte inputs whatever got's length.
func (h *scopedToken) matches(got string) bool {
	if h == nil || got == "" {
		return false
	}
	sum := sha256.Sum256([]byte(got))
	return subtle.ConstantTimeCompare(sum[:], h.sum[:]) == 1
}

// historyTokenState is what GET /api/capabilities reports about the history
// token to a full-access session: "on", "off" (none set), or
// "invalid: <reason>" (one was set and cannot be used, so it is off).
func (s *Server) historyTokenState() string {
	switch {
	case s.history != nil:
		return "on"
	case s.historyProblem != "":
		return "invalid: " + s.historyProblem
	}
	return "off"
}

// noteUnmatchedBearerHistory is noteUnmatchedBearer's twin for the history
// token: while a history token that was set is off, a refused Bearer may be
// the program that was meant to use it, so the reason is said again, at most
// once a minute. The value sent is never logged.
func (s *Server) noteUnmatchedBearerHistory() {
	if s.historyProblem == "" {
		return
	}
	if !s.historyOffWarn.allow(time.Now(), monitoringOffWarnEvery) {
		return
	}
	slog.Error("console: refused a Bearer token that matches no credential while the history token is off: if a program meant to read change history sent it, this is why it gets 401; it may also be a browser tab whose session expired (said at most once a minute)",
		"history_token_problem", s.historyProblem)
}

// sameAs reports whether the history token and the monitoring token hold the
// same value. Nil-safe: either one unset is never the same.
func (h *scopedToken) sameAs(m *monitoringToken) bool {
	return h != nil && m != nil && subtle.ConstantTimeCompare(h.sum[:], m.sum[:]) == 1
}
