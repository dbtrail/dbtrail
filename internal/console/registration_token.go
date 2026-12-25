package console

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/ext"
)

// The registration token is a credential for a program that adds a database
// running in the same Kubernetes cluster to DBTrail and starts its capture
// (an operator's plugin, for example), without the operator's full-access
// token or a login. It follows the history token (history_token.go):
//
//   - accepted by tokenMiddleware only, so only under /api, and only as an
//     Authorization: Bearer header, never from the session cookie;
//   - only on the routes of registrationAllowedRoutes, matched by method and
//     path with both readings of the path (routeListAllowed). Everything
//     else is refused before the route is looked up. PUT and PATCH
//     /api/servers/{id} are kept off by this list ONLY: they need
//     servers:write, which the policy holds. So are POST
//     /api/servers/{id}/baseline/restore, /sql-export and /verify, and DELETE
//     /api/servers/{id}/route: they need baseline:create or servers:write;
//   - with a fixed policy (registrationPermissions) that authzMiddleware
//     enforces as a second check;
//   - its own auth kind (authKindRegistration), audited as
//     registrationTokenActor.
//
// On top of the route list, a request it lets in is held to two rules the
// handlers apply (registrationCreateRefusal, registrationSourceRefusal):
// POST /api/servers takes only the fields of registrationFields (a source, its
// name and its databases: no index, forwarding account, S3 store, folder or
// TLS file of this machine), and the source it registers, starts, reads into
// the copy or forwards to must be a Kubernetes service name inside the
// cluster (inClusterServiceHost), read from the address the capture itself
// parses. Both are checked before anything connects. PUT
// /api/servers/{id}/route takes from it one body only,
// {"capture_account": true} (registrationRouteBodyRefusal).
//
// Like the monitoring and history tokens it is NOT a credential for the bind
// policy and does not close first-run setup.

// registrationPermissions is the token's policy, the second check behind the
// route list.
var registrationPermissions = []ext.Permission{
	ext.PermServersRead,
	ext.PermServersWrite,
	ext.PermBaselineCreate,
}

// registrationTokenActor is the audit identity of a request let in by the
// registration token.
const registrationTokenActor = "registration-token"

// registrationAllowedRoutes is the whole list of what the registration token
// may call:
//
//   - GET /api/servers: the server list (stored passwords masked), to find
//     a server's id and whether its capture runs;
//   - POST /api/servers: add a server (registrationCreateRefusal);
//   - POST /api/servers/{id}/monitor/start: start its capture, after the
//     same checks a person's start runs.
//   - POST /api/servers/{id}/source-login: change the user and password a server
//     is captured with, after the same checks (source_login.go).
//   - POST /api/servers/{id}/baseline: start the first full read of the
//     database into the copy, with the checks a person's request runs.
//   - PUT /api/servers/{id}/route: with the body {"capture_account": true}
//     only, let the ports forward with the capture account.
var registrationAllowedRoutes = []tokenRoute{
	{http.MethodGet, "/api/servers"},
	{http.MethodPost, "/api/servers"},
	{http.MethodPost, "/api/servers/{}/monitor/start"},
	{http.MethodPost, "/api/servers/{}/source-login"},
	{http.MethodPost, "/api/servers/{}/baseline"},
	{http.MethodPut, "/api/servers/{}/route"},
}

// registrationRouteMessage is the 403 for a route outside
// registrationAllowedRoutes.
const registrationRouteMessage = "forbidden: the registration token only calls GET /api/servers, POST /api/servers, POST /api/servers/{id}/monitor/start, POST /api/servers/{id}/source-login, POST /api/servers/{id}/baseline and PUT /api/servers/{id}/route"

// Refusals to start (registration equal to a credential that grants more or
// other access) and the one value that turns the token off instead.
var (
	errRegistrationTokenIsAccessToken     = errors.New("it is the same as the access token (--token / BINTRAIL_CONSOLE_TOKEN): a request carrying it would get full access, not registration access. Set a different value")
	errRegistrationTokenIsMCPToken        = errors.New("it is the same as the managed MCP token: /mcp would accept it too. Set a different value")
	errRegistrationTokenIsLocalToken      = errors.New("it is the same as the token for commands on this machine: a request carrying it would get full access, not registration access. Set a different value")
	errRegistrationTokenIsHistoryToken    = errors.New("it is the same as the history token (BINTRAIL_CONSOLE_HISTORY_TOKEN): a request carrying it would read the change history of every server. Set a different value")
	errRegistrationTokenIsMonitoringToken = errors.New("it is the same as the monitoring token (BINTRAIL_CONSOLE_MONITORING_TOKEN): a request carrying it is let in as the monitoring token, so the registration token is off. Set a different value")
)

// defaultRegistrationTokenSource names the value when the caller of New did
// not say where it came from (Config.RegistrationTokenSource).
const defaultRegistrationTokenSource = "BINTRAIL_CONSOLE_REGISTRATION_TOKEN"

// registrationStartError is New's refusal to start over the registration
// token, naming where the value came from.
func registrationStartError(source string, err error) error {
	if source == "" {
		source = defaultRegistrationTokenSource
	}
	return fmt.Errorf("the registration token from %s: %w", source, err)
}

// sameToken reports whether two scoped tokens hold the same value. Nil-safe.
func (h *scopedToken) sameToken(o *scopedToken) bool {
	return h != nil && o != nil && subtle.ConstantTimeCompare(h.sum[:], o.sum[:]) == 1
}

// registrationTokenState is historyTokenState for the registration token.
func (s *Server) registrationTokenState() string {
	switch {
	case s.registration != nil:
		return "on"
	case s.registrationProblem != "":
		return "invalid: " + s.registrationProblem
	}
	return "off"
}

// noteUnmatchedBearerRegistration is noteUnmatchedBearerHistory for the
// registration token. The value sent is never logged.
func (s *Server) noteUnmatchedBearerRegistration() {
	if s.registrationProblem == "" {
		return
	}
	if !s.registrationOffWarn.allow(time.Now(), monitoringOffWarnEvery) {
		return
	}
	slog.Error("console: refused a Bearer token that matches no credential while the registration token is off: if a program meant to add a database sent it, this is why it gets 401; it may also be a browser tab whose session expired (said at most once a minute)",
		"registration_token_problem", s.registrationProblem)
}

// registrationFields are the JSON keys POST /api/servers takes from the
// registration token. Every other key of serverRequest is refused, which
// keeps the index derived on this daemon's own index server and keeps out
// what reads or writes this machine (baseline_dir, ssl_ca, ssl_cert,
// ssl_key), what connects elsewhere (dsn, host, route_*, s3_*, baseline_s3,
// archive_s3) and a pasted source_dsn, whose parameters (a PostgreSQL
// service file, passfile or certificate path) would read files here. Keys
// are matched exactly: encoding/json matches field names without regard to
// case, so "Source_DSN" would otherwise reach SourceDSN. source_server_id is
// out too: DBTrail picks the replication id itself, so a caller cannot pick
// one a live replica already uses.
var registrationFields = []string{
	"name", "flavor", "schemas", "no_archive", "local_copy",
	"source_host", "source_port", "source_user", "source_password",
	"source_database", "source_slot", "source_publication",
	"ssl_mode",
}

// The fixed reason codes a registration-token refusal is logged with. The
// log never carries the host or a credential: the code says which rule
// refused.
const (
	reasonRegistrationFields        = "registration_fields"
	reasonRegistrationNoSource      = "registration_no_source"
	reasonRegistrationNeedsWatch    = "registration_needs_watch"
	reasonRegistrationSourceRefused = "registration_source_refused"
	reasonRegistrationSourceTLS     = "registration_source_tls"
)

// registrationRefused answers a refusal of the registration token and logs
// it with its reason code and the server's name and id when known.
func registrationRefused(w http.ResponseWriter, r *http.Request, status int, msg, reason, name, id string) {
	level := slog.LevelWarn
	if registrationExpectedRefusal(reason) {
		level = slog.LevelInfo
	}
	slog.Log(r.Context(), level, "console: registration token refused", "actor", registrationTokenActor,
		"reason", reason, "server", name, "id", id, "status", status, "remote", r.RemoteAddr)
	writeJSONErrorCode(w, status, msg, reason)
}

// registrationCreateRefusal checks the keys of a create body sent with the
// registration token; "" lets it through.
func registrationCreateRefusal(body []byte) string {
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(body, &keys); err != nil {
		return "invalid JSON body: " + err.Error()
	}
	var bad []string
	for k := range keys {
		if !slices.Contains(registrationFields, k) {
			bad = append(bad, k)
		}
	}
	if len(bad) == 0 {
		return ""
	}
	sort.Strings(bad)
	quoted := make([]string, len(bad))
	for i, k := range bad {
		quoted[i] = strconv.Quote(k)
	}
	return "the registration token does not set " + strings.Join(quoted, ", ") +
		": it adds a source by its fields (" + strings.Join(registrationFields, ", ") +
		"), and the index is made on this DBTrail's own index server"
}

// registrationRouteBodyMessage is the 400 for a PUT /api/servers/{id}/route
// body the registration token may not send.
const registrationRouteBodyMessage = `the registration token sends PUT /api/servers/{id}/route with the body {"capture_account": true} and nothing else: it lets the ports forward with the account DBTrail captures with, and does not set, change or remove a forwarding user`

// registrationRouteBodyRefusal reports whether a PUT /api/servers/{id}/route
// body from the registration token is anything but {"capture_account": true}.
// The keys are read exactly, as registrationCreateRefusal reads them:
// encoding/json would take "Capture_Account" for capture_account. A key given
// twice counts once, its last value, as the decoder of the full-access path
// reads it. null and "true" are not true.
func registrationRouteBodyRefusal(body []byte) bool {
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(body, &keys); err != nil || len(keys) != 1 {
		return true
	}
	raw, ok := keys["capture_account"]
	if !ok {
		return true
	}
	var on *bool
	if err := json.Unmarshal(raw, &on); err != nil || on == nil || !*on {
		return true
	}
	return false
}

// errNotInCluster is inClusterServiceHost's refusal. It never repeats the
// host: for an address read back out of a DSN, a malformed one could hold
// part of the password.
var errNotInCluster = errors.New("the registration token works only with a database reached by its Kubernetes service name inside the cluster: <service>.<namespace>.svc or <service>.<namespace>.svc.cluster.local (no IP address, no port in the name, no other domain)")

// inClusterServiceHost reports whether host is a Kubernetes service name
// inside the cluster: <service>.<namespace>.svc, or
// <service>.<namespace>.svc.cluster.local with or without its final dot.
// Case does not matter. Each label is 1 to 63 lower-case letters, digits or
// '-', not starting or ending with '-'. The short form with a final dot is
// refused: "svc." is a name under the DNS root, which a resolver looks up
// outside the cluster. Other cluster domains than cluster.local are reached
// with the short form, which the pod's search list completes.
func inClusterServiceHost(host string) error {
	h := strings.ToLower(host)
	if h == "" || net.ParseIP(strings.Trim(h, "[]")) != nil {
		return errNotInCluster
	}
	full := false
	if strings.HasSuffix(h, ".") {
		h = strings.TrimSuffix(h, ".")
		full = true // only the full form may end in a dot
	}
	labels := strings.Split(h, ".")
	for _, l := range labels {
		if !dnsLabel(l) {
			return errNotInCluster
		}
	}
	switch {
	case len(labels) == 3 && labels[2] == "svc" && !full:
		return nil
	case len(labels) == 5 && labels[2] == "svc" && labels[3] == "cluster" && labels[4] == "local":
		return nil
	}
	return errNotInCluster
}

// dnsLabel reports whether l is an RFC 1123 label in lower case.
func dnsLabel(l string) bool {
	if l == "" || len(l) > 63 || l[0] == '-' || l[len(l)-1] == '-' {
		return false
	}
	for i := 0; i < len(l); i++ {
		c := l[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

// registrationNeedsWatchMessage is the 400 for a create where nothing
// captures (serve), so no index can be derived.
const registrationNeedsWatchMessage = "the registration token adds a server only where DBTrail captures (bintrail-console watch): this web interface does not start capture"

// registrationNoSourceMessage is the 400 for a create with no source.
const registrationNoSourceMessage = "the registration token adds a database to capture: give source_host, source_user and source_password"

// registrationSourceRefusal checks the source a request let in by the
// registration token adds or starts, on the address capture itself reads.
// A MySQL or MariaDB source is read with mysql.ParseDSN, the parser behind
// config.ParseSourceDSN. A PostgreSQL source is read by pgSourceHost the way
// pgconn.ParseConfig (behind pgx.Connect) reads a postgres:// URL; this
// package must not link pgx (internal/event/depguard_test.go).
func registrationSourceRefusal(flavor, dsn string) error {
	if dsn == "" {
		return errors.New(registrationNoSourceMessage)
	}
	host, _, err := registrationSourceAddr(flavor, dsn)
	if err != nil {
		return err
	}
	return inClusterServiceHost(host)
}

// registrationSourceAddr is the host and port capture reads dsn at, as
// registrationSourceRefusal reads them; dsn is not empty.
func registrationSourceAddr(flavor, dsn string) (host, port string, err error) {
	if flavor == FlavorPostgres {
		if host, port, err = pgSourceHost(dsn); err != nil {
			return "", "", err
		}
	} else {
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			return "", "", errors.New("the source address could not be read")
		}
		if cfg.Net != "tcp" {
			return "", "", errNotInCluster
		}
		if host, port, err = net.SplitHostPort(cfg.Addr); err != nil {
			return "", "", errNotInCluster
		}
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return "", "", errors.New("the source port must be a number from 1 to 65535")
	}
	return host, port, nil
}

// pgHostKeys are the URL parameters that make pgconn.ParseConfig connect
// somewhere other than the URL's host: host and port replace it, service and
// servicefile read it from a file of this machine. pgconn matches them
// exactly, as here.
var pgHostKeys = []string{"host", "port", "service", "servicefile"}

// pgSourceHost returns the one host and port a PostgreSQL source URL
// connects to, read as pgconn.ParseConfig reads it: url.Parse, the URL's
// host split on commas (empty pieces skipped), a piece that is an IP or has
// no colon taken whole, any other split into host and port. More than one
// host, a parameter of pgHostKeys or a string that is not a postgres:// URL
// is refused. No port is 5432, pgconn's default.
func pgSourceHost(dsn string) (host, port string, err error) {
	if !strings.HasPrefix(dsn, "postgres://") && !strings.HasPrefix(dsn, "postgresql://") {
		return "", "", errors.New("the source address could not be read")
	}
	u, perr := url.Parse(dsn)
	if perr != nil {
		return "", "", errors.New("the source address could not be read")
	}
	q := u.Query()
	for _, k := range pgHostKeys {
		if q.Has(k) {
			return "", "", errors.New("the registration token adds a PostgreSQL source by its host in the address, without a host, port, service or servicefile parameter")
		}
	}
	var pieces []string
	for p := range strings.SplitSeq(u.Host, ",") {
		if p != "" {
			pieces = append(pieces, p)
		}
	}
	if len(pieces) != 1 {
		if len(pieces) == 0 {
			return "", "", errNotInCluster
		}
		return "", "", errors.New("the registration token adds a PostgreSQL source with one host: give one service name in source_host")
	}
	p := pieces[0]
	if net.ParseIP(strings.Trim(p, "[]")) != nil {
		return "", "", errNotInCluster
	}
	if !strings.Contains(p, ":") {
		return p, "5432", nil
	}
	h, pt, serr := net.SplitHostPort(p)
	if serr != nil {
		return "", "", errNotInCluster
	}
	if pt == "" {
		pt = "5432"
	}
	return h, pt, nil
}

// requirePGTLS returns a PostgreSQL source URL with sslmode=require. A source
// given by its fields carries no sslmode, which pgx reads as prefer: it goes
// on in plain text when the server offers no TLS. The registration token has
// no field for the mode, and its caller often sends an administrator's
// account, so its sources are encrypted or not captured. require does not
// check the server's certificate. PGReplDSN carries it to the replication
// connection.
func requirePGTLS(dsn string) (string, error) {
	if dsn == "" {
		return "", nil // no source: registrationSourceRefusal says it
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return "", errors.New("the source address could not be read")
	}
	q := u.Query()
	q.Set("sslmode", "require")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// registrationMayUseSource holds the registration token to the sources it
// could have added, on the ones already saved: one inside the cluster, on the
// address capture reads. False: the 403 is written, logged and audited.
func registrationMayUseSource(w http.ResponseWriter, r *http.Request, e ServerEntry) bool {
	err := registrationSourceRefusal(e.SourceFlavor(), e.SourceDSN)
	if err == nil {
		return true
	}
	recordConsoleDeny(r, "authz.denied", "", map[string]string{"reason": reasonRegistrationSourceRefused})
	registrationRefused(w, r, http.StatusForbidden, err.Error(), reasonRegistrationSourceRefused, e.Name, e.ID)
	return false
}
