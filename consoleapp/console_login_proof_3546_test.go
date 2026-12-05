package consoleapp

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
)

// #3546: the router names the client of each admin login to the console,
// with the LocalAccess token, so one client's failures throttle that client
// and nobody else.

func TestConsoleLoginKey(t *testing.T) {
	for _, tc := range []struct {
		remote net.Addr
		want   string
	}{
		{tcpAddr("10.0.0.5"), "10.0.0.5"},
		{tcpAddr("::ffff:10.0.0.5"), "10.0.0.5"},
		{tcpAddr("127.0.0.1"), "127.0.0.1"},
		{tcpAddr("2001:db8:1:2:aaaa:bbbb:cccc:dddd"), "2001:db8:1:2::/64"},
		{tcpAddr("2001:db8:1:2::1"), "2001:db8:1:2::/64"},
		{tcpAddr("2001:db8:1:3::1"), "2001:db8:1:3::/64"},
		{tcpAddr("::1"), "::/64"},
		{&net.TCPAddr{IP: net.ParseIP("fe80::1"), Zone: "eth0", Port: 1}, "fe80::/64"},
		{nil, ""},
	} {
		if got := consoleLoginKey(tc.remote); got != tc.want {
			t.Errorf("consoleLoginKey(%v) = %q, want %q", tc.remote, got, tc.want)
		}
	}
}

// proofConsole serves a real console with a password login and its
// LocalAccess file, at an address that file names.
func proofConsole(t *testing.T) (*console.Server, string, string) {
	t.Helper()
	dir := t.TempDir()
	auth := filepath.Join(dir, "auth.yaml")
	if err := console.SetAuthPassword(auth, "admin", pgAdminPassword); err != nil {
		t.Fatal(err)
	}
	reg, err := console.LoadRegistry(filepath.Join(dir, "servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: hl.Addr().String(), Registry: reg, AuthPath: auth, Token: "tok",
		LocalAccessPath: console.LocalAccessPath(auth)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx, hl); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(console.LocalAccessPath(auth)); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the console wrote no LocalAccess file")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return srv, "http://" + hl.Addr().String(), auth
}

// A client guessing the admin's password on the PostgreSQL port keeps
// itself out, and only itself: with the real console, the admin from
// another address logs in to the PostgreSQL port and to the MySQL port, and
// a browser on this machine to the web interface. Without the proof the same
// guesses keep the admin out: the test can see the lockout it guards.
func TestRouterLogin_oneClientsFailuresKeepOutOnlyThatClient(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	srv, base, _ := proofConsole(t)
	ctx := context.Background()
	pg := newPGAdminLogin(srv, base, nil)
	pg.sleep = func(context.Context, time.Duration) {}
	for i := range pgAdminLoginFailures {
		if _, perr := pg.login(ctx, tcpAddr("203.0.113.66"), "admin", "postgres", "Wr0ng-guess-77", func() {}); perr == nil || perr.Code != "28P01" {
			t.Fatalf("guess %d: %v, want 28P01", i, perr)
		}
	}
	if _, perr := pg.login(ctx, tcpAddr("203.0.113.66"), "admin", "postgres", pgAdminPassword, func() {}); perr == nil || perr.Code != "28000" {
		t.Errorf("the guessing client, with the right password: %v, want 28000", perr)
	}
	b, perr := pg.login(ctx, tcpAddr("198.51.100.7"), "admin", "postgres", pgAdminPassword, func() {})
	if perr != nil {
		t.Fatalf("the admin from another address on the PostgreSQL port: %v", perr)
	}
	b.Close()

	my := newAdminLoginOver(srv, base, nil)
	tok, err := my.verify(tcpAddr("198.51.100.8"), "admin", pgAdminPassword)
	if err != nil {
		t.Fatalf("the admin from another address on the MySQL port: %v", err)
	}
	my.logout(tok.(*adminSession))

	resp, err := http.Post(base+"/api/auth/login", "application/json", strings.NewReader(`{"username":"admin","password":"`+strings.ReplaceAll(strings.ReplaceAll(pgAdminPassword, `\`, `\\`), `"`, `\"`)+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("a browser on this machine: %d, want 200", resp.StatusCode)
	}
	if strings.Contains(logs.String(), "cannot be told which client") {
		t.Errorf("the proof was not sent:\n%s", logs.String())
	}

	// The same guesses, the router not naming the client.
	srv2, base2, _ := proofConsole(t)
	blind := newPGAdminLogin(srv2, base2, nil)
	blind.sleep = func(context.Context, time.Duration) {}
	blind.proofs = nil
	for range pgAdminLoginFailures {
		_, _ = blind.login(ctx, tcpAddr("203.0.113.66"), "admin", "postgres", "Wr0ng-guess-77", func() {})
	}
	if _, perr := blind.login(ctx, tcpAddr("198.51.100.7"), "admin", "postgres", pgAdminPassword, func() {}); perr == nil || perr.Code != "28000" {
		t.Errorf("without the proof the admin was not kept out (%v): the test cannot see the lockout", perr)
	}
	for _, secret := range []string{pgAdminPassword, "Wr0ng-guess-77"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("the log holds %q", secret)
		}
	}
}

// The proof is derived from the LocalAccess token, never the token itself;
// with no LocalAccess file the router says why once, and sends no name.
func TestRouterProofs_saysWhyOnce(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	srv, base, auth := proofConsole(t)
	acc, err := console.ReadLocalAccess(console.LocalAccessPath(auth))
	if err != nil {
		t.Fatal(err)
	}
	p := &routerProofs{srv: srv, prefix: "PostgreSQL router:"}
	req := httptest.NewRequest("POST", base+"/api/auth/login", nil)
	p.set(req, "10.0.0.5")
	if got := req.Header.Get(console.RouterProofHeader); got != console.RouterProofFor(acc.Token, "10.0.0.5") || got == acc.Token || req.Header.Get(console.RouterClientHeader) != "10.0.0.5" {
		t.Errorf("sent client %q proof %q; want the derived proof, never the token", req.Header.Get(console.RouterClientHeader), got)
	}
	// No console here at all: the file is missing.
	lone := pgAdminConsole(t, pgAdminPassword)
	q := &routerProofs{srv: lone, prefix: "router:"}
	for range 3 {
		r := httptest.NewRequest("POST", "http://127.0.0.1:8090/api/auth/login", nil)
		q.set(r, "10.0.0.5")
		if r.Header.Get(console.RouterClientHeader) != "" {
			t.Error("a name sent with no proof")
		}
	}
	if n := strings.Count(logs.String(), console.LocalAccessFileName); n != 1 || !strings.Contains(logs.String(), "up to 15 minutes") {
		t.Errorf("a missing LocalAccess file said %d times, want once:\n%s", n, logs.String())
	}
}

// The console's address in Docker is the service's name (http://bintrail:8090),
// which the LocalAccess file (127.0.0.1:<port>) cannot know: the router names
// the client all the same.
func TestRouterLogin_byTheConsolesServiceName(t *testing.T) {
	srv, base, _ := proofConsole(t)
	addr := strings.TrimPrefix(base, "http://")
	_, port, _ := net.SplitHostPort(addr)
	dial := &http.Transport{Proxy: nil, DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}}
	pg := newPGAdminLogin(srv, "http://bintrail:"+port, dial)
	pg.sleep = func(context.Context, time.Duration) {}
	ctx := context.Background()
	for range pgAdminLoginFailures {
		_, _ = pg.login(ctx, tcpAddr("203.0.113.66"), "admin", "postgres", "Wr0ng-guess-77", func() {})
	}
	b, perr := pg.login(ctx, tcpAddr("198.51.100.7"), "admin", "postgres", pgAdminPassword, func() {})
	if perr != nil {
		t.Fatalf("the admin from another address, the console named as in Docker: %v", perr)
	}
	b.Close()

	// The MySQL port, the same way.
	srv2, base2, _ := proofConsole(t)
	addr2 := strings.TrimPrefix(base2, "http://")
	_, port2, _ := net.SplitHostPort(addr2)
	dial2 := &http.Transport{Proxy: nil, DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, addr2)
	}}
	my := newAdminLoginOver(srv2, "http://bintrail:"+port2, dial2)
	for range adminLoginFailures {
		_, _ = my.verify(tcpAddr("203.0.113.66"), "admin", "Wr0ng-guess-77")
	}
	tok, err := my.verify(tcpAddr("198.51.100.7"), "admin", pgAdminPassword)
	if err != nil {
		t.Fatalf("the admin from another address on the MySQL port, the console named as in Docker: %v", err)
	}
	my.logout(tok.(*adminSession))
}

// IPv6 clients are counted by their /64 on the MySQL port too, and the PG
// port's log holds the client's own address, not the /64.
func TestAdminLogin_ipv6CountedBy64(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	fc := &fakeConsole{}
	ts := httptest.NewServer(fc.handler("pw"))
	defer ts.Close()
	my := newAdminLoginOver(nil, ts.URL, nil)
	for range adminLoginFailures {
		_, _ = my.verify(tcpAddr("2001:db8:1:2::1"), "admin", "Wr0ng")
	}
	var me *gomysql.MyError
	if _, err := my.verify(tcpAddr("2001:db8:1:2::99"), "admin", "pw"); !errors.As(err, &me) || !strings.Contains(me.Message, "too many failed logins") {
		t.Errorf("another address of the same /64 on the MySQL port: %v, want the router's refusal", err)
	}
	if _, err := my.verify(tcpAddr("2001:db8:1:3::1"), "admin", "pw"); err != nil {
		t.Errorf("another /64: %v", err)
	}
	pg := newPGAdminLogin(pgAdminConsole(t, pgAdminPassword), ts.URL, nil)
	pg.sleep = func(context.Context, time.Duration) {}
	_, _ = pg.login(context.Background(), tcpAddr("2001:db8:5:6::42"), "admin", "postgres", "Wr0ng", func() {})
	if !strings.Contains(logs.String(), "remote=2001:db8:5:6::42") || strings.Contains(logs.String(), "remote=2001:db8:5:6::/64") {
		t.Errorf("the PG port's log does not hold the client's own address:\n%s", logs.String())
	}
}

// The router's requests to the web interface never go through a proxy from
// the environment.
func TestConsoleTransport_noProxy(t *testing.T) {
	var hits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxy.Close()
	t.Setenv("HTTP_PROXY", proxy.URL)
	t.Setenv("http_proxy", proxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	// A name that does not resolve: without a proxy the request fails to
	// connect; through one it would reach the proxy.
	a := newPGAdminLogin(pgAdminConsole(t, pgAdminPassword), "http://dbtrail-console.invalid:8090", nil)
	a.sleep = func(context.Context, time.Duration) {}
	if _, perr := a.login(context.Background(), tcpAddr("10.0.0.5"), "admin", "postgres", pgAdminPassword, func() {}); perr == nil || perr.Code != "08004" {
		t.Fatalf("a web interface that does not resolve: %v, want 08004", perr)
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("the login went through the environment's proxy (%d requests): it carries the client's password", n)
	}
}

// The web interface's own limit (429) is not counted against the client on
// the MySQL port either: the client may be the real admin.
func TestAdminLogin_consoleLimitNotCounted(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)
	fc := &fakeConsole{status: http.StatusTooManyRequests}
	ts := httptest.NewServer(fc.handler("pw"))
	defer ts.Close()
	a := newAdminLoginOver(nil, ts.URL, nil)
	var me *gomysql.MyError
	for range adminLoginFailures + 1 {
		if _, err := a.verify(tcpAddr("10.0.0.4"), "admin", "pw"); !errors.As(err, &me) || !strings.Contains(me.Message, "42s") {
			t.Fatalf("the console's own limit: %v, want its Retry-After", err)
		}
	}
	if _, _, _, refused := a.reserve("10.0.0.4"); refused {
		t.Error("the console's own limit was counted against the client")
	}
	if !strings.Contains(logs.String(), "retry_after_s=42") {
		t.Errorf("the log does not say the console's limit:\n%s", logs.String())
	}
}

// What the startup line says when the admin cannot log in, and why.
func TestPGAdminStartProblem(t *testing.T) {
	dir := t.TempDir()
	reg, err := console.LoadRegistry(filepath.Join(dir, "servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	auth := filepath.Join(dir, "auth.yaml")
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Registry: reg, AuthPath: auth, Token: "tok"})
	if err != nil {
		t.Fatal(err)
	}
	if got := pgAdminStartProblem(srv); !strings.Contains(got, "no password yet") {
		t.Errorf("no login file: %q", got)
	}
	if err := os.WriteFile(auth, []byte("version: 1\nusername: admin\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := pgAdminStartProblem(srv); !strings.Contains(got, "cannot read the web console's login file") || !strings.Contains(got, auth) {
		t.Errorf("a login file that cannot be read: %q", got)
	}
	if err := os.Remove(auth); err != nil {
		t.Fatal(err)
	}
	if err := console.SetAuthPassword(auth, pgPortUser, "Adm1n-pass-long"); err != nil {
		t.Fatal(err)
	}
	if got := pgAdminStartProblem(srv); !strings.Contains(got, "`dbtrail port connect`") {
		t.Errorf("a username taken: %q", got)
	}
	if err := console.SetAuthPassword(auth, "admin", "Adm1n-pass-long"); err != nil {
		t.Fatal(err)
	}
	if got := pgAdminStartProblem(srv); got != "" {
		t.Errorf("a login that can: %q", got)
	}
	line := pgRouterAdminLine("http://127.0.0.1:8090", false, "the web console has no password yet")
	t.Logf("%s", line)
	if !strings.Contains(line, "cannot log in to this port now") || strings.Contains(line, "may log in") || strings.Contains(line, "MySQL") {
		t.Errorf("the line with a problem: %q", line)
	}
}

// Closing an ended connection's console session says when it did not
// happen; a session already over (401) is not a failure.
func TestPGAdminLogin_logoutSaysWhenItFails(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	var mu sync.Mutex
	status := http.StatusUnauthorized
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.WriteHeader(status)
	}))
	a := newPGAdminLogin(nil, ts.URL, nil)
	s := &pgAdminSession{user: "admin", remote: "10.0.0.5", cookie: &http.Cookie{Name: consoleSessionCookie, Value: "x"}}
	a.logout(s)
	if strings.Contains(logs.String(), "stays open") {
		t.Errorf("an expired session was reported:\n%s", logs.String())
	}
	mu.Lock()
	status = http.StatusInternalServerError
	mu.Unlock()
	a.logout(s)
	if !strings.Contains(logs.String(), "refused to close") || !strings.Contains(logs.String(), "status=500") {
		t.Errorf("a refused close is not said:\n%s", logs.String())
	}
	ts.Close()
	a.logout(s)
	if !strings.Contains(logs.String(), "did not answer the close") {
		t.Errorf("a close not answered is not said:\n%s", logs.String())
	}
}

// A client that leaves while its login is checked is not blamed on the web
// interface's address.
func TestPGAdminLogin_clientLeftDuringTheCheck(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer ts.Close()
	defer close(release)
	a := newPGAdminLogin(pgAdminConsole(t, pgAdminPassword), ts.URL, nil)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	if _, perr := a.login(ctx, tcpAddr("10.0.0.5"), "admin", "postgres", pgAdminPassword, func() {}); perr == nil || perr.Code != "08004" {
		t.Fatalf("a client that left: %v, want 08004", perr)
	}
	if !strings.Contains(logs.String(), "a client left") || strings.Contains(logs.String(), "BINTRAIL_PG_ROUTER_CONSOLE_URL") {
		t.Errorf("the log blames the web interface's address, or says nothing:\n%s", logs.String())
	}
	if _, _, _, refused := a.reserve("10.0.0.5"); refused {
		t.Error("a client that left was counted")
	}
}
