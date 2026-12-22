package console

import (
	"fmt"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// The key a named client is counted under.
func TestRouterClientKey(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		ok       bool
	}{
		{"10.0.0.5", "10.0.0.5", true},
		{"::ffff:10.0.0.5", "10.0.0.5", true},
		{"2001:db8::7", "2001:db8::7", true},
		{"2001:db8:1:2::/64", "2001:db8:1:2::/64", true},
		{"2001:db8::/48", "", false},
		{"10.0.0.0/24", "", false},
		{"::ffff:10.0.0.0/64", "", false},
		{"10.0.0.5:3306", "", false},
		{"bintrail", "", false},
		{"", "", false},
		{" 10.0.0.5", "", false},
		{"fe80::1%eth0", "fe80::1", true},
		{"fe80::1%", "fe80::1", true},
	} {
		got, ok := routerClientKey(tc.in)
		if got != tc.want || ok != tc.ok {
			t.Errorf("routerClientKey(%q) = %q, %v; want %q, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

// A router on this machine names the client of each login it passes on,
// with the LocalAccess token: the console counts that client, not the
// router's one address. 20 failures in 4 minutes from one client keep that
// client out for the long window, and nobody else: another client named by
// the router, and a browser on this machine, log in. A name with a wrong
// proof gains nothing: it is counted by the address it came from.
func TestLoginCountsTheClientARouterNames(t *testing.T) {
	p := writeFastAuthFile(t, "admin", "right-Pass-1")
	srv, err := New(Config{Listen: "127.0.0.1:8090", Token: "secret", AuthPath: p, LocalAccessPath: filepath.Join(filepath.Dir(p), LocalAccessFileName)})
	if err != nil {
		t.Fatal(err)
	}
	if srv.localToken == "" {
		t.Fatal("no local token was made; the test proves nothing")
	}
	clock := time.Now()
	srv.loginLimiter.now = func() time.Time { return clock }
	login := func(client, proof, password string) int {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "http://127.0.0.1:8090/api/auth/login", strings.NewReader(`{"username":"admin","password":"`+password+`"}`))
		req.RemoteAddr = "127.0.0.1:40000"
		req.Header.Set("Content-Type", "application/json")
		if proof == "valid" {
			proof = RouterProofFor(srv.localToken, client)
		}
		if client != "" || proof != "" {
			req.Header.Set(RouterClientHeader, client)
			req.Header.Set(RouterProofHeader, proof)
		}
		srv.Handler().ServeHTTP(rec, req)
		return rec.Code
	}
	const tok = "valid"
	for minute := range 4 {
		for i := range ipShortMax {
			if code := login("203.0.113.66", tok, "Wr0ng"); code != 401 {
				t.Fatalf("minute %d failure %d: %d, want 401", minute, i, code)
			}
		}
		clock = clock.Add(ipShortWindow)
	}
	if code := login("203.0.113.66", tok, "right-Pass-1"); code != 429 {
		t.Errorf("the guessing client after %d failures: %d, want 429 (the long window)", ipLongMax, code)
	}
	if code := login("198.51.100.7", tok, "right-Pass-1"); code != 200 {
		t.Errorf("another client the router names: %d, want 200", code)
	}
	if code := login("2001:db8:1:2::/64", tok, "right-Pass-1"); code != 200 {
		t.Errorf("an IPv6 /64 the router names: %d, want 200", code)
	}
	if code := login("", "", "right-Pass-1"); code != 200 {
		t.Errorf("a browser on this machine: %d, want 200", code)
	}

	// A wrong proof: the name is ignored, the failures are the peer's.
	for i := range ipShortMax {
		if code := login("192.0.2.9", "forged", "Wr0ng"); code != 401 {
			t.Fatalf("forged failure %d: %d, want 401", i, code)
		}
	}
	if code := login("192.0.2.10", "forged", "right-Pass-1"); code != 429 {
		t.Errorf("a forged name after %d failures: %d, want 429, counted with its own address", ipShortMax, code)
	}
	if code := login("198.51.100.8", tok, "right-Pass-1"); code != 200 {
		t.Errorf("a client the router names, after the forged ones: %d, want 200", code)
	}
	// A real name that is no address: counted by the peer, never trusted.
	if code := login("not-an-address", tok, "right-Pass-1"); code != 429 {
		t.Errorf("a name that is no address: %d, want 429 (the peer's count)", code)
	}
}

// Without a LocalAccess file the console has no token: any name is ignored.
func TestLoginIgnoresANameWithNoLocalAccess(t *testing.T) {
	srv, _ := newPasswordServer(t, "secret", "admin", "right-Pass-1")
	if srv.localToken != "" {
		t.Fatal("a local token without a LocalAccess file")
	}
	for i := range ipShortMax {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "http://127.0.0.1:8090/api/auth/login", strings.NewReader(`{"username":"admin","password":"Wr0ng"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(RouterClientHeader, "198.51.100.7")
		req.Header.Set(RouterProofHeader, "")
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != 401 {
			t.Fatalf("failure %d: %d", i, rec.Code)
		}
	}
	if rec := postJSON(t, srv, "/api/auth/login", "", `{"username":"admin","password":"right-Pass-1"}`); rec.Code != 429 {
		t.Errorf("the named failures were not counted by the peer: %d, want 429", rec.Code)
	}
}

// routerLogin posts a login to srv from peer, naming client with proof when
// client or proof is set.
func routerLogin(t *testing.T, srv *Server, peer, client, proof, password string) int {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "http://127.0.0.1:8090/api/auth/login", strings.NewReader(`{"username":"admin","password":"`+password+`"}`))
	req.RemoteAddr = peer + ":40000"
	req.Header.Set("Content-Type", "application/json")
	if client != "" || proof != "" {
		req.Header.Set(RouterClientHeader, client)
		req.Header.Set(RouterProofHeader, proof)
	}
	srv.Handler().ServeHTTP(rec, req)
	return rec.Code
}

func routerServer(t *testing.T) *Server {
	t.Helper()
	p := writeFastAuthFile(t, "admin", "right-Pass-1")
	srv, err := New(Config{Listen: "127.0.0.1:8090", Token: "secret", AuthPath: p, LocalAccessPath: filepath.Join(filepath.Dir(p), LocalAccessFileName)})
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// A proof is bound to the client it names: the raw token, or a proof made
// for another client, names nobody, and the login is counted by its peer.
// Each kind of bad header is logged at most once a minute, apart.
func TestRouterProof_boundToTheClientAndWarnedOnce(t *testing.T) {
	var logs strings.Builder
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(prev)
	for _, tc := range []struct{ name, proof string }{
		{"the raw token", "raw"},
		{"a proof made for another client", "other"},
	} {
		srv := routerServer(t)
		p := srv.localToken
		if tc.proof == "other" {
			p = RouterProofFor(srv.localToken, "203.0.113.1")
		}
		for range ipShortMax {
			if code := routerLogin(t, srv, "127.0.0.1", "198.51.100.7", p, "Wr0ng"); code != 401 {
				t.Fatalf("%s: %d", tc.name, code)
			}
		}
		if code := routerLogin(t, srv, "127.0.0.1", "", "", "right-Pass-1"); code != 429 {
			t.Errorf("%s counted as a proof: the peer was not charged (%d, want 429)", tc.name, code)
		}
	}
	srv := routerServer(t)
	routerLogin(t, srv, "127.0.0.1", "not-an-address", RouterProofFor(srv.localToken, "not-an-address"), "Wr0ng")
	routerLogin(t, srv, "127.0.0.1", "not-an-address", RouterProofFor(srv.localToken, "not-an-address"), "Wr0ng")
	routerLogin(t, srv, "127.0.0.1", "198.51.100.7", "forged", "Wr0ng")
	if n := strings.Count(logs.String(), "without a valid router proof"); n != 3 {
		t.Errorf("the bad proof was logged %d times, want once per server (3):\n%s", n, logs.String())
	}
	if n := strings.Count(logs.String(), "is not one"); n != 1 {
		t.Errorf("the name that is no address was logged %d times, want once, apart from the bad proof's:\n%s", n, logs.String())
	}
}

// routerPost posts body as a login to srv from loopback, naming client.
func routerPost(t *testing.T, srv *Server, client, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "http://127.0.0.1:8090/api/auth/login", strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:40000"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(RouterClientHeader, client)
	req.Header.Set(RouterProofHeader, RouterProofFor(srv.localToken, client))
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

// setBucket gives srv's routers' bucket rate per second, burst and maxWait,
// full.
func setBucket(srv *Server, rate, burst float64, maxWait time.Duration) {
	srv.loginLimiter.mu.Lock()
	defer srv.loginLimiter.mu.Unlock()
	srv.loginLimiter.routerBucket = tokenBucket{rate: rate, burst: burst, tokens: burst, maxWait: maxWait}
}

// drainBucket leaves srv's routers' bucket empty, with the next token far
// past the wait it allows: every check that needs one is refused.
func drainBucket(srv *Server) {
	setBucket(srv, 0.001, 1, 10*time.Millisecond)
	srv.loginLimiter.mu.Lock()
	defer srv.loginLimiter.mu.Unlock()
	srv.loginLimiter.routerBucket.tokens = 0
}

// Guesses through routers, sent in parallel from many clients, get no faster
// than the routers' bucket; browsers are not slowed by them, and their own
// global gate is not filled.
func TestRouterBucket_paceInParallel(t *testing.T) {
	srv := routerServer(t)
	setBucket(srv, 20, 2, 5*time.Second) // a token every 50 ms
	const n = 8
	var wg sync.WaitGroup
	start := time.Now()
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := fmt.Sprintf("203.0.113.%d", i+1)
			routerLogin(t, srv, "127.0.0.1", c, RouterProofFor(srv.localToken, c), "Wr0ng")
		}()
	}
	wg.Wait()
	if elapsed, least := time.Since(start), (n-2)*50*time.Millisecond; elapsed < least*9/10 {
		t.Errorf("%d guesses in parallel took %v; the bucket allows them in no less than %v", n, elapsed, least)
	}
	for i := range globalMax + 2 {
		c := fmt.Sprintf("198.51.100.%d", i+1)
		routerLogin(t, srv, "127.0.0.1", c, RouterProofFor(srv.localToken, c), "Wr0ng")
	}
	// With the bucket empty and no token in sight, a login that went through
	// it would get 429: no clock is needed to tell.
	drainBucket(srv)
	if code := routerLogin(t, srv, "127.0.0.1", "203.0.113.200", RouterProofFor(srv.localToken, "203.0.113.200"), "right-Pass-1"); code != 429 {
		t.Fatalf("a new client through the router with the bucket empty: %d, want 429; the next check proves nothing", code)
	}
	if code := routerLogin(t, srv, "192.0.2.50", "", "", "right-Pass-1"); code != 200 {
		t.Errorf("a remote browser after the router's guesses: %d, want 200", code)
	}
}

// A body past the cap is refused before any token is taken, and one from a
// named client that does not decode counts as a failure.
func TestRouterBucket_bodyFirst(t *testing.T) {
	srv := routerServer(t)
	setBucket(srv, 0.001, 1, 10*time.Millisecond) // one token, none after
	if rec := routerPost(t, srv, "203.0.113.5", `{"username":"admin","password":"`+strings.Repeat("x", maxLoginBody)+`"}`); rec.Code != 413 {
		t.Fatalf("an oversized body: %d, want 413", rec.Code)
	}
	if rec := routerPost(t, srv, "203.0.113.6", `{"username":"admin","password":"right-Pass-1"}`); rec.Code != 200 {
		t.Errorf("the token after an oversized body: %d, want 200 (the body took none)", rec.Code)
	}
	for i := range ipShortMax {
		if rec := routerPost(t, srv, "203.0.113.7", `{"username":`); rec.Code != 400 {
			t.Fatalf("broken body %d: %d, want 400", i, rec.Code)
		}
	}
	if ok, _ := srv.loginLimiter.allow("203.0.113.7", sourceRouter); ok {
		t.Error("broken bodies from a named client were not counted as failures")
	}
}

// During an attack that empties the bucket, a client that already logged in
// through a router gets in at once; a new one waits a bounded time or gets
// 429 with Retry-After, never hangs.
func TestRouterBucket_knownAdminGetsIn(t *testing.T) {
	srv := routerServer(t)
	if rec := routerPost(t, srv, "192.0.2.77", `{"username":"admin","password":"right-Pass-1"}`); rec.Code != 200 {
		t.Fatalf("the admin's first login: %d", rec.Code)
	}
	setBucket(srv, 0.001, 1, 100*time.Millisecond)
	routerPost(t, srv, "203.0.113.1", `{"username":"admin","password":"Wr0ng"}`) // takes the one token
	// The next token is some 1,000 s away, past the bucket's 100 ms: a known
	// admin held by the bucket would get 429, not a late 200.
	if rec := routerPost(t, srv, "192.0.2.77", `{"username":"admin","password":"right-Pass-1"}`); rec.Code != 200 {
		t.Errorf("a known admin during the attack: %d, want 200", rec.Code)
	}
	start := time.Now()
	rec := routerPost(t, srv, "192.0.2.88", `{"username":"admin","password":"right-Pass-1"}`)
	if rec.Code != 429 || rec.Header().Get("Retry-After") == "" || time.Since(start) > 2*time.Second {
		t.Errorf("a new admin during the attack: %d (Retry-After %q) after %v, want 429 soon", rec.Code, rec.Header().Get("Retry-After"), time.Since(start))
	}
}

// The table of known clients keeps at most routerKnownMax, the oldest going.
func TestRouterKnown_bounded(t *testing.T) {
	l := newLoginLimiter()
	clock := time.Now()
	l.now = func() time.Time { return clock }
	const bound = 1024 // as docs/postgres.md and the pull request say
	for i := range bound + 5 {
		clock = clock.Add(time.Millisecond)
		l.routerLoggedIn(fmt.Sprintf("10.%d.%d.1", i/256, i%256))
	}
	if n := len(l.routerKnown); n != bound {
		t.Errorf("%d known clients, want %d", n, bound)
	}
	if _, ok := l.routerKnown["10.0.0.1"]; ok {
		t.Error("the oldest known client was kept")
	}
	clock = clock.Add(routerKnownFor)
	l.routerBucket = tokenBucket{rate: 0.001, burst: 0, maxWait: 0}
	if _, _, ok := l.reserveRouterCheck(fmt.Sprintf("10.%d.%d.1", (bound+4)/256, (bound+4)%256)); ok {
		t.Error("a client known more than a day ago still skips the bucket")
	}
}

// A client a router names is counted as its attempt begins: attempts sent in
// parallel reach no more password checks than its limit.
func TestRouterAttempts_countedAsTheyBegin(t *testing.T) {
	srv := routerServer(t)
	setBucket(srv, 1000, 1000, time.Second)
	const n = 12
	codes := make(chan int, n)
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes <- routerPost(t, srv, "203.0.113.9", `{"username":"admin","password":"Wr0ng"}`).Code
		}()
	}
	wg.Wait()
	close(codes)
	checked := 0
	for c := range codes {
		if c == 401 {
			checked++
		}
	}
	if checked > ipShortMax {
		t.Errorf("%d attempts in parallel reached the password check, want at most %d", checked, ipShortMax)
	}
}

// A failure of a known client takes it off the known ones.
func TestRouterKnown_failureForgets(t *testing.T) {
	srv := routerServer(t)
	if rec := routerPost(t, srv, "192.0.2.77", `{"username":"admin","password":"right-Pass-1"}`); rec.Code != 200 {
		t.Fatalf("the first login: %d", rec.Code)
	}
	if rec := routerPost(t, srv, "192.0.2.77", `{"username":"admin","password":"Wr0ng"}`); rec.Code != 401 {
		t.Fatalf("a wrong password: %d", rec.Code)
	}
	setBucket(srv, 0.001, 0, 50*time.Millisecond) // no token at all
	if rec := routerPost(t, srv, "192.0.2.77", `{"username":"admin","password":"right-Pass-1"}`); rec.Code != 429 {
		t.Errorf("a known client after a failure: %d, want 429 (no longer known, so the empty bucket applies)", rec.Code)
	}
}

// A known client skips the bucket for one check at a time.
func TestRouterKnown_oneInFlight(t *testing.T) {
	l := newLoginLimiter()
	l.routerLoggedIn("192.0.2.77")
	l.routerBucket = tokenBucket{rate: 0.001, burst: 0, maxWait: 0}
	release, _, ok := l.reserveRouterCheck("192.0.2.77")
	if !ok {
		t.Fatal("a known client was held by the empty bucket")
	}
	if _, _, ok := l.reserveRouterCheck("192.0.2.77"); ok {
		t.Error("a second check of the same known client in flight skipped the bucket")
	}
	release()
	if _, _, ok := l.reserveRouterCheck("192.0.2.77"); !ok {
		t.Error("after the first check ended, the known client was still held")
	}
}
