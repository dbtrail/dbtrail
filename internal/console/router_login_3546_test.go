package console

import (
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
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
	} {
		got, ok := routerClientKey(tc.in)
		if got != tc.want || ok != tc.ok {
			t.Errorf("routerClientKey(%q) = %q, %v; want %q, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

// The proof is given only for the address the LocalAccess file names.
func TestSameConsoleAddr(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		same bool
	}{
		{"http://127.0.0.1:8090", "http://127.0.0.1:8090", true},
		{"http://127.0.0.1:8090", "http://127.0.0.1:8090/", true},
		{"http://127.0.0.1:8090", "http://localhost:8090", true},
		{"http://127.0.0.1:8090", "http://LOCALHOST.:8090", true},
		{"http://[::1]:8090", "http://127.0.0.1:8090", true},
		{"http://127.0.0.1:8090", "http://127.0.0.1:8091", false},
		{"http://127.0.0.1:8090", "https://127.0.0.1:8090", false},
		{"http://127.0.0.1:8090", "http://10.0.0.5:8090", false},
		{"http://127.0.0.1:8090", "http://localhost.evil.com:8090", false},
		{"https://10.0.0.5:8443", "https://10.0.0.5:8443", true},
		{"https://10.0.0.5:8443", "https://console.example:8443", false},
		{"http://127.0.0.1", "http://127.0.0.1", false},
		{"", "http://127.0.0.1:8090", false},
	} {
		if got := sameConsoleAddr(tc.a, tc.b); got != tc.same {
			t.Errorf("sameConsoleAddr(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.same)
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
		if client != "" || proof != "" {
			req.Header.Set(RouterClientHeader, client)
			req.Header.Set(RouterProofHeader, proof)
		}
		srv.Handler().ServeHTTP(rec, req)
		return rec.Code
	}
	tok := srv.localToken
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

// The global gate exempts the peer on this machine, as before: logins a
// router passes on, from many clients together, do not shut the web
// interface to the next client the router names.
func TestLoginFromARouterSkipsTheGlobalGate(t *testing.T) {
	p := writeFastAuthFile(t, "admin", "right-Pass-1")
	srv, err := New(Config{Listen: "127.0.0.1:8090", Token: "secret", AuthPath: p, LocalAccessPath: filepath.Join(filepath.Dir(p), LocalAccessFileName)})
	if err != nil {
		t.Fatal(err)
	}
	login := func(client, password string) int {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "http://127.0.0.1:8090/api/auth/login", strings.NewReader(`{"username":"admin","password":"`+password+`"}`))
		req.RemoteAddr = "127.0.0.1:40000"
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(RouterClientHeader, client)
		req.Header.Set(RouterProofHeader, srv.localToken)
		srv.Handler().ServeHTTP(rec, req)
		return rec.Code
	}
	for i := range globalMax + 2 {
		if code := login(fmt.Sprintf("198.51.100.%d", i+1), "Wr0ng"); code != 401 {
			t.Fatalf("failure %d: %d, want 401", i, code)
		}
	}
	if code := login("203.0.113.9", "right-Pass-1"); code != 200 {
		t.Errorf("a new client past the global count: %d, want 200", code)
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
