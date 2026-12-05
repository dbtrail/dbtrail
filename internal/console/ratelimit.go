package console

import (
	"context"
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

	// routerGlobal is the global gate of the clients routers name
	// (sourceRouter), apart from the browsers' one.
	routerGlobal failWindow
	// routerStep and routerMax are routerDelay's step and cap (tests shorten
	// them); routerLine is the one place of enterRouterLine.
	routerStep, routerMax time.Duration
	routerLine            chan struct{}
	// routerWarned throttles warnRouterName like lastLogged, per message.
	routerWarned map[string]time.Time
}

func newLoginLimiter() *loginLimiter {
	return &loginLimiter{perIP: make(map[string]*ipWindows), now: time.Now,
		routerStep: routerDelayStep, routerMax: routerMaxDelay, routerLine: make(chan struct{}, 1)}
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
		// The routers' gate slows, it never refuses (routerDelay): a refusal there
		// would let anyone, from addresses of their own, keep the real admin out.
	}
	w := l.perIP[ip]
	if w == nil {
		return true, 0
	}
	if w.short.observe(now, ipShortWindow) >= ipShortMax {
		l.logThrottledLocked(now, ip)
		return false, w.short.retryAfter(now, ipShortWindow)
	}
	if w.long.observe(now, ipLongWindow) >= ipLongMax {
		l.logThrottledLocked(now, ip)
		return false, w.long.retryAfter(now, ipLongWindow)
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

	if src == sourceRouter {
		l.routerGlobal.observe(now, globalWindow)
		l.routerGlobal.count++
	} else {
		l.global.observe(now, globalWindow)
		l.global.count++
	}

	w := l.perIP[ip]
	if w == nil {
		if len(l.perIP) >= maxTrackedIPs {
			l.pruneLocked(now)
		}
		if len(l.perIP) >= maxTrackedIPs {
			// Still saturated: don't grow the map. The global window (the
			// routers' one for a named client) is already absorbing the flood; new IPs simply aren't tracked
			// individually until pressure drops.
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

// Past the routers' global count, each login a router passes on waits this
// much longer per failure over it, up to routerMaxDelay, before the password
// is checked: it caps the bcrypt work guesses through routers can cause
// without refusing anyone.
const (
	routerDelayStep = 100 * time.Millisecond
	routerMaxDelay  = 3 * time.Second
)

// routerDelay is how long a login from src waits before it is checked: zero
// but for a client a router named while the routers' window is past its
// count.
func (l *loginLimiter) routerDelay(src loginSource) time.Duration {
	if l == nil || src != sourceRouter {
		return 0
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	over := l.routerGlobal.observe(now, globalWindow) - globalMax + 1
	if over <= 0 {
		return 0
	}
	l.logThrottledLocked(now, "router")
	return min(time.Duration(over)*l.routerStep, l.routerMax)
}

// enterRouterLine waits for the one place in the routers' line: past the
// routers' global count, logins a router passes on are checked one at a
// time, each after its delay, so guesses sent in parallel get no faster
// than one per delay while the real admin still gets in, in turn. It gives
// up when ctx ends (the client left or timed out). release frees the place.
func (l *loginLimiter) enterRouterLine(ctx context.Context) (release func(), ok bool) {
	select {
	case l.routerLine <- struct{}{}:
		return func() { <-l.routerLine }, true
	case <-ctx.Done():
		return nil, false
	}
}
