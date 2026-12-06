package console

import (
	"log/slog"
	"net"
	"sync"
	"time"
)

// Brute-force throttling for the two bcrypt-verifying endpoints (login and
// change-password — the latter is the privilege-escalation path for a stolen
// session token). Fixed windows counting FAILED attempts only; a successful
// login clears its IP. Throttle-only, never a lockout: locking the single
// user out would hand an attacker a trivial DoS against the operator.
const (
	ipShortWindow = time.Minute
	ipShortMax    = 5
	ipLongWindow  = 15 * time.Minute
	ipLongMax     = 20
	globalWindow  = time.Minute
	globalMax     = 30 // caps attacker-driven bcrypt CPU at ~30×250ms/min
	maxTrackedIPs = 4096
)

type failWindow struct {
	start time.Time
	count int
}

// hit returns the count within the current window, resetting it when the
// window has elapsed.
func (w *failWindow) observe(now time.Time, width time.Duration) int {
	if now.Sub(w.start) >= width {
		w.start, w.count = now, 0
	}
	return w.count
}

func (w *failWindow) retryAfter(now time.Time, width time.Duration) time.Duration {
	return w.start.Add(width).Sub(now)
}

type ipWindows struct {
	short failWindow
	long  failWindow
}

// loginLimiter tracks login failures per client IP plus one global window.
// Client identity is the host part of r.RemoteAddr ONLY — X-Forwarded-For is
// spoofable and never trusted. Behind a reverse proxy all clients therefore
// share one bucket; operators who care rate-limit at the proxy (documented).
// Nil-receiver-safe: a nil limiter denies nothing (used only by partially
// constructed test Servers, which cannot reach the login handler anyway).
type loginLimiter struct {
	mu     sync.Mutex
	perIP  map[string]*ipWindows
	global failWindow
	now    func() time.Time // injectable for tests

	// lastLogged throttles the rejection log line to once per window — a
	// sustained brute force must not flood the operator's logs at the exact
	// moment they need them readable.
	lastLogged time.Time

	// routerBucket is the routers' token bucket (reserveRouterCheck);
	// routerKnown the clients that logged in through a router lately.
	routerBucket tokenBucket
	routerKnown  map[string]time.Time
	// routerInFlight holds the known clients with a check in flight.
	routerInFlight map[string]bool
	// routerWarned throttles warnRouterName like lastLogged, per message.
	routerWarned map[string]time.Time
}

func newLoginLimiter() *loginLimiter {
	return &loginLimiter{perIP: make(map[string]*ipWindows), now: time.Now,
		routerBucket: tokenBucket{rate: routerCheckRate, burst: routerCheckBurst, maxWait: routerCheckMaxWait, tokens: routerCheckBurst},
		routerKnown:  map[string]time.Time{}, routerInFlight: map[string]bool{}}
}

// Allow reports whether ip may attempt a login now. When denied it returns
// the duration after which the binding window resets (for Retry-After).
// Checks run BEFORE any file read or bcrypt work.
//
// A nil limiter DENIES (fail closed), unlike Fail/Success which no-op: New is
// the sole constructor and always populates loginLimiter, so a nil here means
// a future construction path forgot it — failing closed surfaces that as
// "logins are throttled" rather than silently disabling brute-force defense.
func (l *loginLimiter) Allow(ip string) (bool, time.Duration) {
	src := sourceRemote
	if isLoopbackIP(ip) {
		src = sourceLocal
	}
	return l.allow(ip, src)
}

// allow is Allow for a login counted under ip, against the global gate of
// src (loginClient): the browsers' one for a remote peer, none for a loopback
// one, and the routers' own for a client a router named, so that guesses
// through a router neither escape a total cap nor close the web interface to
// remote browsers.
func (l *loginLimiter) allow(ip string, src loginSource) (bool, time.Duration) {
	if l == nil {
		return false, ipShortWindow
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()

	// The global window caps attacker-driven bcrypt CPU, but it must never
	// lock out the operator (the file's throttle-only invariant). A loopback
	// peer naming no client is the operator on the same host: src comes from
	// the real socket peer of r.RemoteAddr (never a spoofable X-Forwarded-For),
	// so it is exempt from the global gate. The per-IP gate below still applies.
	switch src {
	case sourceRemote:
		if l.global.observe(now, globalWindow) >= globalMax {
			l.logThrottledLocked(now, "global")
			return false, l.global.retryAfter(now, globalWindow)
		}
		// A client a router names is limited by the routers' token bucket
		// instead (reserveRouterCheck), apart from the browsers' gate.
	}
	if w := l.perIP[ip]; w != nil {
		if w.short.observe(now, ipShortWindow) >= ipShortMax {
			l.logThrottledLocked(now, ip)
			return false, w.short.retryAfter(now, ipShortWindow)
		}
		if w.long.observe(now, ipLongWindow) >= ipLongMax {
			l.logThrottledLocked(now, ip)
			return false, w.long.retryAfter(now, ipLongWindow)
		}
	}
	// A client a router names is counted as it begins, in the same lock as
	// the check, so attempts sent in parallel cannot pass its limit; a good
	// login clears it (Success), a refused one stays (fail does not count it
	// again).
	if src == sourceRouter {
		l.countLocked(ip, now)
	}
	return true, 0
}

// isLoopbackIP reports whether ip (the host part of r.RemoteAddr) is a
// loopback address. A non-parseable value (never a real socket peer) is not
// treated as loopback, so it stays subject to the global gate.
func isLoopbackIP(ip string) bool {
	parsed := net.ParseIP(ip)
	return parsed != nil && parsed.IsLoopback()
}

// Fail records a failed attempt from ip.
func (l *loginLimiter) Fail(ip string) { l.fail(ip, sourceRemote) }

// fail records a failed attempt counted under ip, in src's global window: a
// router's guesses fill the routers' one, never the browsers'.
func (l *loginLimiter) fail(ip string, src loginSource) {
	if l == nil {
		return
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()

	// A router's guesses never fill the browsers' global window; the routers'
	// token bucket bounds them (reserveRouterCheck). Their attempt was counted
	// as it began (allow); a failure only takes the client off the known
	// ones.
	if src == sourceRouter {
		delete(l.routerKnown, ip)
		return
	}
	l.global.observe(now, globalWindow)
	l.global.count++
	l.countLocked(ip, now)
}

// countLocked counts one attempt of ip in its windows.
func (l *loginLimiter) countLocked(ip string, now time.Time) {
	w := l.perIP[ip]
	if w == nil {
		if len(l.perIP) >= maxTrackedIPs {
			l.pruneLocked(now)
		}
		if len(l.perIP) >= maxTrackedIPs {
			// Still saturated: don't grow the map. The global window (the
			// routers' token bucket for a named client) is already absorbing
			// the flood; new IPs simply aren't tracked individually until
			// pressure drops.
			return
		}
		w = &ipWindows{}
		l.perIP[ip] = w
	}
	w.short.observe(now, ipShortWindow)
	w.short.count++
	w.long.observe(now, ipLongWindow)
	w.long.count++
}

// Success clears ip's failure counters (a legitimate operator who fat-fingered
// the password a few times starts fresh).
func (l *loginLimiter) Success(ip string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.perIP, ip)
}

// pruneLocked drops IPs whose long window has fully elapsed.
func (l *loginLimiter) pruneLocked(now time.Time) {
	for ip, w := range l.perIP {
		if now.Sub(w.long.start) >= ipLongWindow {
			delete(l.perIP, ip)
		}
	}
}

func (l *loginLimiter) logThrottledLocked(now time.Time, scope string) {
	if now.Sub(l.lastLogged) < globalWindow {
		return
	}
	l.lastLogged = now
	slog.Warn("console login throttled", "scope", scope)
}

// warnRouterName logs msg about a request from peer at most once a window:
// headers anyone can send must not flood the log before any limit applies.
func (l *loginLimiter) warnRouterName(msg, peer string) {
	if l == nil {
		return
	}
	now := l.now()
	l.mu.Lock()
	say := now.Sub(l.routerWarned[msg]) >= globalWindow
	if say {
		if l.routerWarned == nil {
			l.routerWarned = map[string]time.Time{}
		}
		l.routerWarned[msg] = now
	}
	l.mu.Unlock()
	if say {
		slog.Warn(msg+" (said once a minute)", "remote", peer)
	}
}

// The routers' token bucket: password checks of clients a router names, not
// known yet (routerKnown), at routerCheckRate a second with bursts of
// routerCheckBurst. A check with no token waits for one up to
// routerCheckMaxWait, longer is answered 429: guesses sent in parallel get no
// faster than the rate, however many connections carry them.
const (
	routerCheckRate    = 1.0
	routerCheckBurst   = 10.0
	routerCheckMaxWait = 3 * time.Second
	// routerKnownMax and routerKnownFor bound the clients that skip the
	// bucket after a good login through a router.
	routerKnownMax = 1024
	routerKnownFor = 24 * time.Hour
)

type tokenBucket struct {
	rate, burst, tokens float64
	maxWait             time.Duration
	last                time.Time
}

// reserveRouterCheck takes a token for a password check of a client a router
// named, reporting how long the check must wait for it. ok is false, and
// nothing is taken, when that wait would pass the bucket's maxWait: the
// caller answers 429, Retry-After wait (a decision: the rate stays bounded,
// and the known clients below are what keeps the admin in during an attack).
// A client that logged in through a router lately is not limited by the
// bucket for one check at a time: a second one in flight takes a token like
// any other. release ends the check (it frees that client's one place).
func (l *loginLimiter) reserveRouterCheck(key string) (release func(), wait time.Duration, ok bool) {
	release = func() {}
	if l == nil {
		return release, 0, true
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if at, known := l.routerKnown[key]; known && now.Sub(at) < routerKnownFor && !l.routerInFlight[key] {
		l.routerInFlight[key] = true
		return func() {
			l.mu.Lock()
			delete(l.routerInFlight, key)
			l.mu.Unlock()
		}, 0, true
	}
	b := &l.routerBucket
	if !b.last.IsZero() {
		b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
	}
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return release, 0, true
	}
	wait = time.Duration((1 - b.tokens) / b.rate * float64(time.Second))
	if wait > b.maxWait {
		l.logThrottledLocked(now, "router")
		return release, wait, false
	}
	b.tokens--
	return release, wait, true
}

// uncount gives back the attempt allow counted for ip when no password was
// checked (the routers' bucket said 429).
func (l *loginLimiter) uncount(ip string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if w := l.perIP[ip]; w != nil {
		w.short.count = max(0, w.short.count-1)
		w.long.count = max(0, w.long.count-1)
	}
}

// routerLoggedIn records a good login of key through a router: for
// routerKnownFor it skips the routers' bucket. The table keeps at most
// routerKnownMax clients, the oldest going first.
func (l *loginLimiter) routerLoggedIn(key string) {
	if l == nil {
		return
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.routerKnown[key]; !ok && len(l.routerKnown) >= routerKnownMax {
		oldest, at := "", now
		for k, t := range l.routerKnown {
			if now.Sub(t) >= routerKnownFor {
				delete(l.routerKnown, k)
				continue
			}
			if t.Before(at) {
				oldest, at = k, t
			}
		}
		if len(l.routerKnown) >= routerKnownMax {
			delete(l.routerKnown, oldest)
		}
	}
	l.routerKnown[key] = now
}
