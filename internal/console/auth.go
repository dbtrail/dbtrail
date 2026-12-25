package console

import (
	"context"
	"crypto/subtle"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/ext"
)

// isLoopbackAddr reports whether a listen address binds only to the loopback
// interface. An empty host or a wildcard (0.0.0.0 / ::) binds to every
// interface and is NOT loopback — those require an explicit token.
// IsLoopbackAddr reports whether a bind address only accepts connections
// from the same machine. Exported for watch's startup-failure page, which
// decides what to show by the same rule the console's setup uses.
func IsLoopbackAddr(addr string) bool { return isLoopbackAddr(addr) }

func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		// No port present; treat the whole string as the host.
		host = addr
	}
	switch host {
	case "localhost":
		return true
	case "", "0.0.0.0", "::":
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// bearerToken extracts the token from an "Authorization: Bearer <token>"
// header. Returns "" when the header is missing or malformed.
func bearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return ""
	}
	return h[len(prefix):]
}

// sessionCookieName carries the login session token as an HttpOnly cookie, so
// a NEW browser tab (whose sessionStorage is empty — it is per-tab) arrives
// already authenticated. The cookie value IS the session token the login
// response also returns as JSON: same store, same expiry, same policy —
// nothing new is persisted server-side.
const sessionCookieName = "bintrail_session"

// localCLICtxKey marks a request let in by the LocalAccess token, so the
// audit trail can say a command on the machine made it (localCLIActor).
type localCLICtxKey struct{}

// sessionCookieNameFor is the cookie's name for the address the browser
// opened: the plain name with the port after it ("bintrail_session_8091"),
// the plain name when the address has no port (behind a proxy on 443).
//
// A browser keeps cookies per host and does not tell ports apart, so two web
// interfaces on one host (two installations on one machine, on 8090 and
// 8091) would share one cookie of a single name: signing in to one would
// overwrite the other's, and signing out of either would clear both (#2833).
// The port in the name gives each its own.
//
// The port is read from the request's Host, which the client writes. It
// chooses a NAME to look under, never a credential: a token found under any
// name is still looked up in this server's own session store.
func sessionCookieNameFor(r *http.Request) string {
	_, port, err := net.SplitHostPort(r.Host)
	if err != nil || port == "" || len(port) > 5 {
		return sessionCookieName
	}
	for _, c := range port {
		if c < '0' || c > '9' {
			return sessionCookieName
		}
	}
	return sessionCookieName + "_" + port
}

// sessionCookieToken returns the session token a browser sent as a cookie,
// "" when it sent none. There can be two: the one named for the port it
// opened, and the plain name, which a login made before #2833 holds (and a
// login through an installed provider whose writer hides the request).
//
// The port's cookie is the one that counts, except when it is no session of
// this server and the plain one is: a session that ended under the port's
// name must not shut out a good one the provider has just set under the
// plain name. With one cookie there is nothing to choose.
func (s *Server) sessionCookieToken(r *http.Request) string {
	port, plain := "", ""
	if name := sessionCookieNameFor(r); name != sessionCookieName {
		if c, err := r.Cookie(name); err == nil {
			port = c.Value
		}
	}
	if c, err := r.Cookie(sessionCookieName); err == nil {
		plain = c.Value
	}
	switch {
	case port == "":
		return plain
	case plain == "":
		return port
	case s.sessions != nil && !s.sessions.Validate(port) && s.sessions.Validate(plain):
		return plain
	}
	return port
}

// requestWriter is a response writer that remembers the request it answers.
// The external auth seam (ext.ConsoleSessionIssuer) hands the session issuer
// the writer and nothing else, and its signature is one other code is built
// against; the issuer needs the request to name the login cookie for the
// address the browser opened. The provider's routes are served through this
// wrapper (withRequestWriter) and the issuer finds the request in it
// (requestOf).
type requestWriter struct {
	http.ResponseWriter
	r *http.Request
}

// Unwrap lets http.ResponseController, and requestOf through another
// wrapper, reach the writer underneath.
func (w *requestWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Flush keeps a provider that streams its answer working through the wrapper.
func (w *requestWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func withRequestWriter(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(&requestWriter{ResponseWriter: w, r: r}, r)
	})
}

// requestOf is the request a response writer answers, when it was served
// through withRequestWriter (directly, or under wrappers that can be
// unwrapped); nil otherwise.
func requestOf(w http.ResponseWriter) *http.Request {
	for range 8 { // a chain of wrappers is short; this cannot spin
		switch x := w.(type) {
		case *requestWriter:
			return x.r
		case interface{ Unwrap() http.ResponseWriter }:
			w = x.Unwrap()
		default:
			return nil
		}
	}
	return nil
}

// sessionCookieTokens returns every session token the browser sent as a
// cookie for this address: the port's name and the plain one. Signing out
// ends all of them: ending only the one sessionCookieToken picks would leave
// the other session alive on the server, for whoever still holds its token.
func sessionCookieTokens(r *http.Request) []string {
	var out []string
	for _, name := range []string{sessionCookieNameFor(r), sessionCookieName} {
		if c, err := r.Cookie(name); err == nil && c.Value != "" && !slices.Contains(out, c.Value) {
			out = append(out, c.Value)
		}
	}
	return out
}

// setSessionCookie attaches the issued session token to a login response,
// under the name for the address the browser opened (sessionCookieNameFor).
// HttpOnly keeps it out of script reach; SameSite=Lax withholds it on
// cross-site POSTs (the first CSRF layer — see tokenMiddleware for the belt);
// Secure is safe for the local first-run flow because browsers treat loopback
// as a secure context, and matters behind a TLS-terminating proxy (documented
// in docs/console.md). Max-Age mirrors the session's absolute expiry; the
// idle TTL may end the session earlier, which the middleware enforces — a
// cookie outliving its session is just a refused credential.
func setSessionCookie(w http.ResponseWriter, r *http.Request, token string, expires time.Time) {
	// No request: the caller cannot say which address the browser opened
	// (extSessionIssuer), and the plain name is the one every address reads.
	name := sessionCookieName
	if r != nil {
		name = sessionCookieNameFor(r)
	}
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    token,
		Path:     "/",
		MaxAge:   int(time.Until(expires) / time.Second),
		HttpOnly: true,
		Secure:   true,
		SameSite: http.SameSiteLaxMode,
	})
}

// clearSessionCookie expires the session cookie (Max-Age=0 on the wire), so a
// logout kills every tab, not just the one that clicked it. Attributes match
// setSessionCookie — a clear that differs in Path would leave the original
// cookie standing. The cookie named for this address is always cleared. The
// plain name is cleared too only when plainToo says it held a session of
// THIS server (a login from before #2833): the plain name is shared by every
// console on the host, and clearing one that belongs to another console
// would sign the browser out of it.
func clearSessionCookie(w http.ResponseWriter, r *http.Request, plainToo bool) {
	names := []string{sessionCookieNameFor(r)}
	if plainToo && names[0] != sessionCookieName {
		names = append(names, sessionCookieName)
	}
	for _, name := range names {
		http.SetCookie(w, &http.Cookie{
			Name:     name,
			Value:    "",
			Path:     "/",
			MaxAge:   -1,
			HttpOnly: true,
			Secure:   true,
			SameSite: http.SameSiteLaxMode,
		})
	}
}

// authKind records, in the request context, which credential authenticated
// the request. The change-password first-set branch keys on it: only the
// static token (the bootstrap trust root) may claim the first password.
type authKind int

const (
	authKindNone authKind = iota
	authKindToken
	authKindSession
	// authKindMonitoring is the read-only monitoring token
	// (monitoring_token.go). Its own kind, never authKindToken: the
	// first-password branch trusts authKindToken as the operator.
	authKindMonitoring
	// authKindHistory is the history token (history_token.go): row history
	// and recover SQL on a fixed list of routes. Its own kind, never
	// authKindToken, for the same reason.
	authKindHistory
	// authKindRegistration is the registration token
	// (registration_token.go): add a server inside the cluster and start
	// its capture. Its own kind, never authKindToken.
	authKindRegistration
)

type authKindCtxKey struct{}

func authKindFrom(ctx context.Context) authKind {
	k, _ := ctx.Value(authKindCtxKey{}).(authKind)
	return k
}

// policyCtxKey carries the authenticated session's access policy (from
// sessionStore.Lookup) into the request. It is nil for the static token, the
// password login, and any OSS session — a nil policy means full access, so the
// authz middleware and capabilities report everything, preserving OSS behavior.
// Only an EE build attaches a non-nil policy via the ext session issuer.
type policyCtxKey struct{}

func policyFrom(ctx context.Context) *ext.AccessPolicy {
	p, _ := ctx.Value(policyCtxKey{}).(*ext.AccessPolicy)
	return p
}

// identityCtxKey carries the session's verified login identity ("" for the
// static token and for sessions minted with no identity). Display/audit only —
// authorization decisions key on the policy, never on this string.
type identityCtxKey struct{}

func identityFrom(ctx context.Context) string {
	s, _ := ctx.Value(identityCtxKey{}).(string)
	return s
}

// tokenMiddleware requires a valid credential on every wrapped request:
// either the static access token or a login session. Both checks run on the
// same path with no prefix branching, so response shape never reveals which
// credential kind a guess was tested against. The static compare is
// constant-time for equal-length inputs (subtle returns 0 immediately on a
// length mismatch, so credential *length* is not hidden — fine: the token is
// 32 hex chars and sessions are "bcs_"+64 hex by construction, not secrets in
// their shape).
//
// Two guards are independent and BOTH load-bearing in password-only mode,
// where s.token == "" and ConstantTimeCompare("", "") returns 1: the empty-got
// early return rejects credential-less requests up front, and the s.token != ""
// short-circuit additionally stops the static compare from ever running against
// an empty configured token. Removing either leaves the other as the last line
// of defense — keep both.
//
// The credential arrives in the Authorization header (a browser fetch() must
// opt in to sending it) or, since #1370, in the HttpOnly session cookie a
// login sets — which is how a NEW tab authenticates before the SPA has a
// token in hand. Bearer, when present, wins: a request carrying an
// Authorization: Bearer header is judged on that header alone and never falls
// back to the cookie, so scripted access is byte-identical to the pre-cookie
// behavior. A cookie is an AMBIENT credential, so cookie-authenticated
// requests pass two extra defenses: SameSite=Lax on the cookie itself, and a
// belt here — a state-changing method (anything but GET/HEAD/OPTIONS) must
// carry Content-Type: application/json, which a cross-site HTML form cannot
// send (forms are limited to urlencoded/multipart/text-plain). The SPA sends
// JSON on every write already. The belt runs AFTER the credential check on
// purpose: an invalid cookie stays a uniform 401, and the actionable 403 is
// only ever shown to a caller who is really signed in.
func (s *Server) tokenMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := bearerToken(r)
		viaCookie := false
		if got == "" {
			got = s.sessionCookieToken(r)
			viaCookie = got != ""
		}
		if got == "" {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized: missing or invalid token")
			return
		}
		// admit runs the shared post-credential steps: the cookie CSRF belt,
		// then the handler with the auth context attached. The cookie is
		// deliberately run through the SAME two credential checks as a Bearer
		// (no branching by transport — same shape property as above).
		admit := func(ctx context.Context) {
			if viaCookie && !csrfMarkerOK(r) {
				writeJSONError(w, http.StatusForbidden,
					"forbidden: cookie-authenticated write requests must send Content-Type: application/json (cross-site request protection); scripted clients should use an Authorization: Bearer header instead")
				return
			}
			next.ServeHTTP(w, r.WithContext(ctx))
		}
		if s.token != "" && subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) == 1 {
			admit(context.WithValue(r.Context(), authKindCtxKey{}, authKindToken))
			return
		}
		// The token of this run's LocalAccess file: a command on this machine.
		// A Bearer only: it has no business in a browser's cookie.
		if !viaCookie && s.localAccessPath != "" && s.localToken != "" && subtle.ConstantTimeCompare([]byte(got), []byte(s.localToken)) == 1 {
			ctx := context.WithValue(r.Context(), authKindCtxKey{}, authKindToken)
			admit(context.WithValue(ctx, localCLICtxKey{}, true))
			return
		}
		// The read-only monitoring token: a Bearer only, like the LocalAccess
		// token, and with a fixed policy so authzMiddleware enforces it. New
		// refuses a value equal to either token above, so the order of these
		// checks never decides what a request may do.
		if !viaCookie && s.monitoring.matches(got) {
			ctx := context.WithValue(r.Context(), authKindCtxKey{}, authKindMonitoring)
			ctx = context.WithValue(ctx, policyCtxKey{}, s.monitoring.policy)
			if !monitoringMethodAllowed(r.Method) {
				slog.Warn("console: monitoring token refused a non-GET request (it only reads)", "method", r.Method, "path", r.URL.Path, "actor", monitoringTokenActor)
				recordConsoleDeny(r.WithContext(ctx), "authz.denied", "", map[string]string{"reason": "monitoring_token_read_only"})
				writeJSONError(w, http.StatusForbidden, monitoringReadOnlyMessage)
				return
			}
			if rr, refused := monitoringRouteRefusal(r.URL); refused {
				slog.Warn("console: monitoring token refused a route it is kept off", "method", r.Method, "path", r.URL.Path, "reason", rr.reason, "actor", monitoringTokenActor)
				recordConsoleDeny(r.WithContext(ctx), "authz.denied", "", map[string]string{"reason": rr.reason})
				writeJSONError(w, http.StatusForbidden, rr.message)
				return
			}
			admit(ctx)
			return
		}
		// The history token: a Bearer only, and only on the routes of
		// historyAllowedRoutes, checked here before the route is looked up.
		// Its fixed policy makes authzMiddleware a second check. New refuses
		// a value equal to the access or local token and turns the history
		// token off when it equals the monitoring token, so the order of these checks
		// never decides what a request may do.
		if !viaCookie && s.history.matches(got) {
			ctx := context.WithValue(r.Context(), authKindCtxKey{}, authKindHistory)
			ctx = context.WithValue(ctx, policyCtxKey{}, s.history.policy)
			if !historyRouteAllowed(r.Method, r.URL) {
				slog.Warn("console: history token refused a route outside its list", "method", r.Method, "path", r.URL.Path, "actor", historyTokenActor)
				recordConsoleDeny(r.WithContext(ctx), "authz.denied", "", map[string]string{"reason": "history_token_route"})
				writeJSONError(w, http.StatusForbidden, historyRouteMessage)
				return
			}
			admit(ctx)
			return
		}
		// The registration token, the same way as the history token, on the
		// routes of registrationAllowedRoutes. New refuses a value equal to the
		// access, local or history token and turns it off when it equals the
		// monitoring token, so the order of these checks never decides what a
		// request may do.
		if !viaCookie && s.registration.matches(got) {
			ctx := context.WithValue(r.Context(), authKindCtxKey{}, authKindRegistration)
			ctx = context.WithValue(ctx, policyCtxKey{}, s.registration.policy)
			if !routeListAllowed(registrationAllowedRoutes, r.Method, r.URL) {
				slog.Warn("console: registration token refused a route outside its list", "method", r.Method, "path", r.URL.Path, "actor", registrationTokenActor)
				recordConsoleDeny(r.WithContext(ctx), "authz.denied", "", map[string]string{"reason": reasonRegistrationTokenRoute})
				writeJSONErrorCode(w, http.StatusForbidden, registrationRouteMessage, reasonRegistrationTokenRoute)
				return
			}
			admit(ctx)
			return
		}
		if identity, policy, ok := s.sessions.Lookup(got); ok {
			ctx := context.WithValue(r.Context(), authKindCtxKey{}, authKindSession)
			ctx = context.WithValue(ctx, policyCtxKey{}, policy)
			ctx = context.WithValue(ctx, identityCtxKey{}, identity)
			admit(ctx)
			return
		}
		if !viaCookie {
			s.noteUnmatchedBearer()
			s.noteUnmatchedBearerHistory()
			s.noteUnmatchedBearerRegistration()
		}
		writeJSONError(w, http.StatusUnauthorized, "unauthorized: missing or invalid token")
	})
}

// csrfMarkerOK is the cookie-auth CSRF belt's predicate: safe methods pass;
// state-changing ones must carry the application/json marker, which no
// cross-site HTML form can produce. Same media-type parse as requireJSONBody.
func csrfMarkerOK(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	}
	return isJSONContentType(r.Header.Get("Content-Type"))
}

// maxAPIBody caps authenticated JSON request bodies (#848). 1 MiB is far
// above any legitimate console request (the largest are recover filters and
// server CRUD payloads, well under a kilobyte) while keeping a leaked
// automation token from buffering a multi-GB JSON string in the watch
// daemon's heap — which shares the process with the capture stream. The
// pre-auth login/setup bodies have their own tighter cap (maxLoginBody).
const maxAPIBody = 1 << 20

// apiGuard runs after authentication on every /api handler. It does two
// things (#848):
//
//   - caps the request body at maxAPIBody, so json.Decode fails with
//     *http.MaxBytesError on overflow (writeBodyDecodeError maps it to 413);
//   - clears the connection read deadline armed by the server-wide
//     ReadTimeout. That timeout exists to bound unauthenticated slow-drip
//     connections; several authenticated handlers (recover, reconstruct over
//     S3 archives) legitimately run past it, and net/http's
//     background read hitting the deadline cancels the request context
//     mid-flight. Best-effort: recorders and non-deadline writers just skip
//     it.
func apiGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxAPIBody)
		_ = http.NewResponseController(w).SetReadDeadline(time.Time{})
		next.ServeHTTP(w, r)
	})
}

// securityHeaders sets four static response headers on everything:
// Referrer-Policy keeps the ?token= bootstrap URL out of Referer headers,
// nosniff hardens the embedded assets, DENY blocks framing the login
// overlay (clickjacking), and the CSP freezes the frontend's no-inline-script
// invariant structurally (#848) — app.js builds the DOM with el()/textContent
// and never innerHTML, so even a stored-XSS payload smuggled through source
// data (row images, schema/table names, source error messages) has no
// executable sink, and script-src 'self' guarantees that stays true.
//
// The CSP value matches what the embedded frontend actually needs:
// script-src 'self' (index.html loads two same-origin files, theme.js in the
// head and app.js at the end of the body, and no inline scripts, which is why
// the theme is a file at all: inline, this policy would drop it silently and
// a dark-mode viewer would get a white flash on every load; real extension views are same-origin module imports —
// ext.ConsoleViewProvider.Script names a URL under the provider's /ext/<ID>/
// StaticHandler subtree) plus blob:, because dynamically minted module URLs
// are part of the ext-view import surface (the console-e2e ext-view contract
// stubs Script() with a blob: ES module, and an embedding build may do the
// same to hand the SPA a module it assembled client-side). blob: is an
// acceptable relaxation, not a hole: a blob URL can only be minted by
// same-origin script that is ALREADY executing, so it cannot serve as an
// initial injection vector the way 'unsafe-inline' or a remote origin could;
// style-src needs 'unsafe-inline' (index.html carries a <style> block and
// inline style attributes, including on the DOMParser-built SVG icons);
// img-src needs data: (style.css embeds data:image/svg+xml select arrows);
// frame-ancestors 'none' restates X-Frame-Options DENY for CSP-first
// browsers.
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Content-Security-Policy",
			"default-src 'self'; script-src 'self' blob:; style-src 'self' 'unsafe-inline'; "+
				"img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'")
		next.ServeHTTP(w, r)
	})
}

// hostGuard rejects requests whose Host header is not in the allowlist. This
// defeats DNS-rebinding: a malicious page on attacker.example whose DNS
// rebinds to 127.0.0.1 still sends "Host: attacker.example", which is refused.
// IP-literal and localhost Hosts are accepted because a rebinding attack needs
// an attacker-controlled *domain name*, never a bare IP.
func (s *Server) hostGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.hostAllowed(r.Host) {
			writeJSONError(w, http.StatusForbidden, "forbidden: host not allowed")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// hostAllowed reports whether the request Host header is acceptable. The host
// is allowed when it is an IP literal, "localhost", or appears in the
// configured allowlist (operator-supplied hostnames). Domain-name Hosts are
// rejected.
func (s *Server) hostAllowed(host string) bool {
	if host == "" {
		return false
	}
	h, _, err := net.SplitHostPort(host)
	if err != nil {
		h = host
	}
	if h == "" {
		return false
	}
	for _, a := range s.allowedHosts {
		if strings.EqualFold(h, a) {
			return true
		}
	}
	if strings.EqualFold(h, "localhost") {
		return true
	}
	return net.ParseIP(h) != nil
}
