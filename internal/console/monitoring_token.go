package console

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"slices"
	"strings"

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
//   - Kept off GET /api/servers/{id}/verify/explain, which is servers:read but
//     answers with row values (monitoringRefusedRoutes).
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
var errMonitoringTokenIsAccessToken = errors.New("the monitoring token (BINTRAIL_CONSOLE_MONITORING_TOKEN) is the same as the access token (--token / BINTRAIL_CONSOLE_TOKEN): a request carrying it would get full access, not read-only access. Set a different value")

// errMonitoringTokenIsLocalToken is the same refusal for the token New makes
// for commands on this machine (LocalAccess), which also gets full access.
var errMonitoringTokenIsLocalToken = errors.New("the monitoring token (BINTRAIL_CONSOLE_MONITORING_TOKEN) is the same as the token for commands on this machine: a request carrying it would get full access, not read-only access. Set a different value")

// errMonitoringTokenSpaces refuses a value with spaces or line breaks around
// or inside it. An HTTP client trims the header value it sends, so a token
// with a trailing newline (the usual shape of a value read from a file) could
// never match, and the program would get 401 with nothing saying why. The
// command-line layer trims a value read from the environment or a file before
// it gets here; this guards every other caller of New.
var errMonitoringTokenSpaces = errors.New("the monitoring token has spaces or line breaks in it: a token is one word on one line")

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

// monitoringRefusedRoutes are GET routes inside the token's permissions that
// it is still refused. GET /api/servers/{id}/verify/explain sits on
// servers:read but answers with the rows that differ between a snapshot and
// the index (VerifyExplanation.Diffs), and starts that work on the daemon
// when it is not cached. Row values are not capture status, so this one
// credential is kept off it without moving the route's tier, which every
// other servers:read policy shares.
var monitoringRefusedRoutes = []string{"/api/servers/{}/verify/explain"}

// monitoringRouteRefused reports whether path is one of monitoringRefusedRoutes,
// matched by segments like apiRoutePerms (a placeholder never spans depths).
func monitoringRouteRefused(path string) bool {
	segs := strings.Split(strings.Trim(path, "/"), "/")
	for _, p := range monitoringRefusedRoutes {
		if segmentsMatch(p, segs) {
			return true
		}
	}
	return false
}

// monitoringRowDataMessage is the 403 for a monitoringRefusedRoutes route.
const monitoringRowDataMessage = "forbidden: the monitoring token does not read row data"
