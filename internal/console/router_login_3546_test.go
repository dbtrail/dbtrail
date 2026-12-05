package console

import (
	"context"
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

// Clients a router names have a global gate of their own: past it each
// named login waits, never refused (6 addresses guessing must not keep the
// real admin out), while remote browsers and a browser on this machine do
// not wait, and their own gate is not filled by the router's guesses.
func TestRouterLoginsHaveTheirOwnGlobalGate(t *testing.T) {
	srv := routerServer(t)
	proof := func(c string) string { return RouterProofFor(srv.localToken, c) }
	for i := range globalMax {
		c := fmt.Sprintf("198.51.100.%d", i+1)
		if code := routerLogin(t, srv, "127.0.0.1", c, proof(c), "Wr0ng"); code != 401 {
			t.Fatalf("failure %d: %d, want 401", i, code)
		}
	}
	start := time.Now()
	if code := routerLogin(t, srv, "127.0.0.1", "203.0.113.9", proof("203.0.113.9"), "right-Pass-1"); code != 200 {
		t.Errorf("a new named client past the routers' global count: %d, want 200 (slowed, not refused)", code)
	}
	if waited := time.Since(start); waited < routerDelayStep {
		t.Errorf("past the routers' global count the login waited %v, want at least %v", waited, routerDelayStep)
	}
	start = time.Now()
	if code := routerLogin(t, srv, "192.0.2.50", "", "", "right-Pass-1"); code != 200 || time.Since(start) >= routerDelayStep {
		t.Errorf("a remote browser after the router's guesses: %d after %v, want 200 at once", code, time.Since(start))
	}
	if code := routerLogin(t, srv, "127.0.0.1", "", "", "right-Pass-1"); code != 200 {
		t.Errorf("a browser on this machine after the router's guesses: %d, want 200", code)
	}
}

// With the per-address map full, a flood of named clients is still counted
// in the routers' global window.
func TestRouterGlobalCountsWhenTheMapIsFull(t *testing.T) {
	l := newLoginLimiter()
	for i := range maxTrackedIPs {
		l.Fail(fmt.Sprintf("10.%d.%d.1", i/256, i%256))
	}
	for i := range globalMax {
		l.fail(fmt.Sprintf("172.16.%d.1", i), sourceRouter)
	}
	if d := l.routerDelay(sourceRouter); d <= 0 {
		t.Error("a full map let the routers' flood go uncounted")
	}
	if d := l.routerDelay(sourceRemote); d != 0 {
		t.Errorf("a browser waits %v for the routers' guesses", d)
	}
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

// Past the routers' global count, logins a router passes on are checked one
// at a time, each after its delay: guesses sent in parallel get no faster
// than one per delay, and the real admin, in the same line, gets in.
func TestRouterLine_paceAndTheAdminGetsIn(t *testing.T) {
	srv := routerServer(t)
	const step = 30 * time.Millisecond
	srv.loginLimiter.routerStep, srv.loginLimiter.routerMax = step, step
	proof := func(c string) string { return RouterProofFor(srv.localToken, c) }
	for i := range globalMax {
		c := fmt.Sprintf("198.51.100.%d", i+1)
		routerLogin(t, srv, "127.0.0.1", c, proof(c), "Wr0ng")
	}
	const n = 8
	var wg sync.WaitGroup
	start := time.Now()
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := fmt.Sprintf("203.0.113.%d", i+1)
			routerLogin(t, srv, "127.0.0.1", c, proof(c), "Wr0ng")
		}()
	}
	admin := make(chan int, 1)
	go func() { admin <- routerLogin(t, srv, "127.0.0.1", "192.0.2.77", proof("192.0.2.77"), "right-Pass-1") }()
	wg.Wait()
	if elapsed := time.Since(start); elapsed < (n-1)*step {
		t.Errorf("%d guesses in parallel took %v; one at a time they take at least %v", n, elapsed, (n-1)*step)
	}
	if code := <-admin; code != 200 {
		t.Errorf("the admin during the guesses: %d, want 200", code)
	}
}

// A login in the routers' line leaves it when its client goes away.
func TestRouterLine_leavesWithTheClient(t *testing.T) {
	l := newLoginLimiter()
	release, ok := l.enterRouterLine(context.Background())
	if !ok {
		t.Fatal("the empty line was not entered")
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan bool, 1)
	go func() { _, ok := l.enterRouterLine(ctx); done <- ok }()
	select {
	case ok := <-done:
		if ok {
			t.Error("a second login entered a line of one")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a login whose client left stayed in the line")
	}
}
