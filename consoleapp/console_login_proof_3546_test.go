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
		{nil, ""},
	} {
		if got := consoleLoginKey(tc.remote); got != tc.want {
			t.Errorf("consoleLoginKey(%v) = %q, want %q", tc.remote, got, tc.want)
		}
	}
}

// proofConsole serves a real console with a password login and its
// LocalAccess file, at an address that file names.
func proofConsole(t *testing.T) (*console.Server, string) {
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
	return srv, "http://" + hl.Addr().String()
}

// A client guessing the admin's password on the PostgreSQL port keeps
// itself out, and only itself: with the real console, the admin from
// another address logs in to the PostgreSQL port and to the MySQL port, and
// a browser on this machine to the web interface. Without the proof the same
// guesses keep the admin out: the test can see the lockout it guards.
func TestRouterLogin_oneClientsFailuresKeepOutOnlyThatClient(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	srv, base := proofConsole(t)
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
	srv2, base2 := proofConsole(t)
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

// When the router cannot prove which client a login comes from, it says
// why once per reason, and sends no name.
func TestRouterProofs_saysWhyOnce(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	srv, base := proofConsole(t)
	for _, tc := range []struct {
		base, why string
	}{
		{"http://127.0.0.1:1", "answers at another address"},
		{base, ""},
	} {
		p := &routerProofs{srv: srv, base: tc.base, prefix: "PostgreSQL router:"}
		for range 3 {
			req := httptest.NewRequest("POST", tc.base+"/api/auth/login", nil)
			p.set(req, "10.0.0.5")
			named := req.Header.Get(console.RouterClientHeader) != ""
			if named != (tc.why == "") {
				t.Errorf("%s: named the client %v", tc.base, named)
			}
			if named && req.Header.Get(console.RouterProofHeader) == "" {
				t.Errorf("%s: a name with no proof", tc.base)
			}
		}
		if tc.why != "" {
			if n := strings.Count(logs.String(), tc.why); n != 1 {
				t.Errorf("%s: said %d times, want once:\n%s", tc.base, n, logs.String())
			}
		}
	}
	// No console here at all: the file is missing.
	lone := pgAdminConsole(t, pgAdminPassword)
	p := &routerProofs{srv: lone, base: "http://127.0.0.1:8090", prefix: "router:"}
	p.set(httptest.NewRequest("POST", "http://127.0.0.1:8090/api/auth/login", nil), "10.0.0.5")
	if !strings.Contains(logs.String(), console.LocalAccessFileName) || !strings.Contains(logs.String(), "up to 15 minutes") {
		t.Errorf("a missing LocalAccess file is not said:\n%s", logs.String())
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
