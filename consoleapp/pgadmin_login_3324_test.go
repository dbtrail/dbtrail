package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/shim"
)

// The web console's login on the PostgreSQL port (#3324): the console
// decides, the router keeps the session, counts failed admin logins per
// address, and never logs the password.

// pgAdminPassword holds what breaks a password written into JSON, SQL or a
// connection string.
const pgAdminPassword = "Adm1n;'\"\\ñ€ -- /* x"

// pgAdminConsole is a console with the password login admin/password and the
// port turned on with the token "tok".
func pgAdminConsole(t *testing.T, password string) *console.Server {
	t.Helper()
	dir := t.TempDir()
	if err := console.SetAuthPassword(dir+"/auth.yaml", "admin", password); err != nil {
		t.Fatal(err)
	}
	reg, err := console.LoadRegistry(dir + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Registry: reg, AuthPath: dir + "/auth.yaml", Token: "tok"})
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

func TestPGAdminLogin(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	fc := &fakeConsole{}
	ts := httptest.NewServer(fc.handler(pgAdminPassword))
	defer ts.Close()
	a := newPGAdminLogin(pgAdminConsole(t, pgAdminPassword), ts.URL, nil)
	var delays []time.Duration
	a.sleep = func(_ context.Context, d time.Duration) { delays = append(delays, d) }
	ctx := context.Background()
	logins := func() int {
		fc.mu.Lock()
		defer fc.mu.Unlock()
		return fc.logins
	}

	b, perr := a.login(ctx, tcpAddr("10.0.0.1"), "admin", "postgres", pgAdminPassword, func() {})
	if perr != nil || b == nil || !b.Admin || b.Run != nil || b.Forward != nil {
		t.Fatalf("the right password: %+v, %v; want the admin's binding, which opens no server", b, perr)
	}
	b.Close()
	if len(fc.logouts) != 1 || fc.logouts[0] != "sess-1" {
		t.Errorf("logout sent %v, want the session with the JSON marker", fc.logouts)
	}

	// Refused before the console is asked: nothing to check, nothing counted.
	for _, tc := range []struct{ user, pw, why string }{
		{"admin", "", "an empty password"},
		{"nobody", pgAdminPassword, "a username that is not the admin's (changed since the port asked)"},
	} {
		before := logins()
		if _, perr := a.login(ctx, tcpAddr("10.0.0.9"), tc.user, "postgres", tc.pw, func() {}); perr == nil || perr.Code != "28P01" {
			t.Errorf("%s: %v, want 28P01", tc.why, perr)
		}
		if logins() != before {
			t.Errorf("%s reached the console", tc.why)
		}
	}

	for i := range pgAdminLoginFailures {
		if _, perr := a.login(ctx, tcpAddr("10.0.0.2"), "admin", "postgres", "Wr0ng-guess-77", func() {}); perr == nil || perr.Code != "28P01" || perr.Message != `password authentication failed for user "admin"` {
			t.Fatalf("wrong password %d: %v, want PostgreSQL's 28P01", i, perr)
		}
	}
	before := logins()
	if _, perr := a.login(ctx, tcpAddr("10.0.0.2"), "admin", "postgres", pgAdminPassword, func() {}); perr == nil || perr.Code != "28000" || !strings.Contains(perr.Message, "too many failed logins") {
		t.Errorf("after %d failures: %v, want the router's own 28000", pgAdminLoginFailures, perr)
	}
	if logins() != before {
		t.Error("a blocked address still reached the console")
	}
	if _, perr := a.login(ctx, tcpAddr("10.0.0.3"), "admin", "postgres", pgAdminPassword, func() {}); perr != nil {
		t.Errorf("another address is blocked too: %v", perr)
	}
	a.now = func() time.Time { return time.Now().Add(pgAdminLoginWindow + time.Second) }
	if _, perr := a.login(ctx, tcpAddr("10.0.0.2"), "admin", "postgres", pgAdminPassword, func() {}); perr != nil {
		t.Errorf("after the window: %v", perr)
	}
	a.now = time.Now

	for _, tc := range []struct {
		status    int
		code, has string
		counted   bool
		why       string
	}{
		// Not counted: the client may be the real admin, kept out by someone
		// else's failures at the console.
		{http.StatusTooManyRequests, "28000", "42s", false, "the console's own limit, with its Retry-After"},
		// The router's setup, not the client's guess: not a wrong password.
		{http.StatusForbidden, "08004", pgAdminUncheckable.Message, false, "the console refused before checking"},
		{http.StatusInternalServerError, "08004", pgAdminUncheckable.Message, false, "a console error"},
		{http.StatusOK, "08004", pgAdminUncheckable.Message, false, "a login with no session cookie"},
	} {
		host := fmt.Sprintf("10.1.%d.%d", tc.status/100, tc.status%100)
		fc.mu.Lock()
		fc.status = tc.status
		fc.mu.Unlock()
		for range pgAdminLoginFailures {
			if _, perr := a.login(ctx, tcpAddr(host), "admin", "postgres", pgAdminPassword, func() {}); perr == nil || perr.Code != tc.code || !strings.Contains(perr.Message, tc.has) {
				t.Fatalf("%s: %v, want %s with %q", tc.why, perr, tc.code, tc.has)
			}
		}
		if _, _, _, refused := a.reserve(host); refused != tc.counted {
			t.Errorf("%s: counted as a failure %v, want %v", tc.why, refused, tc.counted)
		}
	}
	for _, said := range []string{"retry_after_s=42", "for its own limit", "before looking at its password", "a session cookie the router does not know", "cookies="} {
		if !strings.Contains(logs.String(), said) {
			t.Errorf("the log does not say %q:\n%s", said, logs.String())
		}
	}
	fc.mu.Lock()
	fc.status = 0
	fc.mu.Unlock()

	ts.Close()
	for range pgAdminLoginFailures {
		// The client has not logged in: it is told nothing of the web
		// interface, whose address the router's log alone holds.
		if _, perr := a.login(ctx, tcpAddr("10.0.0.4"), "admin", "postgres", pgAdminPassword, func() {}); perr == nil || perr.Code != "08004" ||
			perr.Message != "the admin login cannot be checked right now; see the dbtrail log" {
			t.Fatalf("a console that does not answer: %v", perr)
		}
	}
	consoleHost := strings.TrimPrefix(ts.URL, "http://")
	if strings.Contains(pgAdminUncheckable.Message, consoleHost) {
		t.Fatal("the client's answer holds the web interface's address")
	}
	if !strings.Contains(logs.String(), "console="+ts.URL) || !strings.Contains(logs.String(), "BINTRAIL_PG_ROUTER_CONSOLE_URL") {
		t.Errorf("the router's log does not hold the web interface's address and setting:\n%s", logs.String())
	}
	if _, _, _, refused := a.reserve("10.0.0.4"); refused {
		t.Error("a console that does not answer was counted as a failure")
	}
	for _, secret := range []string{pgAdminPassword, "ñ€", "Wr0ng-guess-77"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("the log holds %q:\n%s", secret, logs.String())
		}
	}
	if len(delays) == 0 {
		t.Error("the delay was never asked for")
	}
}

// Failed admin logins from every address together slow each admin login
// down, never refuse it.
func TestPGAdminLogin_globalSlowdown(t *testing.T) {
	a := newPGAdminLogin(nil, "http://127.0.0.1:1", nil)
	for i := range pgAdminLoginGlobal {
		done, delay, _, refused := a.reserve(fmt.Sprintf("10.2.%d.%d", i/200, i%200))
		if refused || delay != 0 {
			t.Fatalf("attempt %d: refused %v, delay %v", i, refused, delay)
		}
		done(true)
	}
	_, delay, _, refused := a.reserve("10.3.0.1")
	if refused || delay != pgAdminLoginStep {
		t.Fatalf("past the global count: refused %v, delay %v; want a delay of %v", refused, delay, pgAdminLoginStep)
	}
}

// A console session that already ended is closed without trouble.
func TestPGAdminLogin_logoutOfAnEndedSession(t *testing.T) {
	var asked int
	var mu sync.Mutex
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		asked++
		mu.Unlock()
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer ts.Close()
	a := newPGAdminLogin(nil, ts.URL, nil)
	a.logout(&pgAdminSession{user: "admin", cookie: &http.Cookie{Name: consoleSessionCookie, Value: "expired"}})
	a.logout(nil)
	a.logout(&pgAdminSession{user: "admin"})
	if asked != 1 {
		t.Fatalf("the console was asked %d times, want once", asked)
	}
}

// The console login's username is not the admin's on this port when another
// login of the port already takes it: that one keeps working, and the log
// says why once.
func TestPGAdminLogin_usernameTaken(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	f := newRouterFiles(t)
	prod, err := addServedPG(t, f.owner, console.ServerEntry{Name: "prod", DSN: "u:p@tcp(127.0.0.1:1)/idx_prod"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.owner.SetPortLogin(prod.ID, "app1", "pw-one"); err != nil {
		t.Fatal(err)
	}
	body := "version: 1\nenabled: true\npassword: port-pw\nmonitor_user: monitor\nmonitor_password: monitor-pw\n"
	if err := os.WriteFile(f.portFile, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	st := f.settings("")
	srv, runner, err := newRouterConsole(st, console.SQLPool{Workers: 1, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	srv.RefreshFollowedFiles()
	a := newPGAdminLogin(srv, "http://127.0.0.1:1", nil)
	for _, tc := range []struct{ user, why string }{
		{pgPortUser, "`dbtrail port connect`"},
		{"monitor", "monitor login"},
		{"app1", `application login of server \"prod\"`},
		{"prod", ""}, // a server's name picks nothing on this port
		{"admin", ""},
	} {
		if err := console.SetAuthPassword(st.AuthFile, tc.user, "Adm1n-pass-long"); err != nil {
			t.Fatal(err)
		}
		got := a.isAdmin(tc.user)
		if got != (tc.why == "") {
			t.Errorf("console login %q: admin %v, want %v", tc.user, got, tc.why == "")
		}
		if tc.why != "" && !strings.Contains(logs.String(), tc.why) {
			t.Errorf("console login %q: the log does not say %q:\n%s", tc.user, tc.why, logs.String())
		}
	}
	n := strings.Count(logs.String(), "cannot log in to the PostgreSQL port")
	if err := console.SetAuthPassword(st.AuthFile, "monitor", "Adm1n-pass-long"); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		a.isAdmin("monitor")
	}
	if got := strings.Count(logs.String(), "cannot log in to the PostgreSQL port"); got != n+1 {
		t.Errorf("the same problem was logged %d more times, want once", got-n)
	}
}

func TestPGRouterSettings_consoleURL(t *testing.T) {
	clearPGRouterEnv(t)
	t.Setenv("BINTRAIL_PG_ROUTER_CONSOLE_URL", "")
	st, err := pgRouterSettingsFrom(pgRouterTestCmd(t))
	if err != nil || st.ConsoleURL != "" {
		t.Fatalf("unset: %q, %v", st.ConsoleURL, err)
	}
	t.Setenv("BINTRAIL_PG_ROUTER_CONSOLE_URL", " http://127.0.0.1:8090/ ")
	if st, err = pgRouterSettingsFrom(pgRouterTestCmd(t)); err != nil || st.ConsoleURL != "http://127.0.0.1:8090" {
		t.Fatalf("from the environment: %q, %v", st.ConsoleURL, err)
	}
	if st, err = pgRouterSettingsFrom(pgRouterTestCmd(t, "--console-url", "https://console.example:8443")); err != nil || st.ConsoleURL != "https://console.example:8443" {
		t.Fatalf("the flag wins: %q, %v", st.ConsoleURL, err)
	}
	for _, bad := range []string{"127.0.0.1:8090", "http://u:p@127.0.0.1:8090", "http://127.0.0.1:8090/api"} {
		_, err := pgRouterSettingsFrom(pgRouterTestCmd(t, "--console-url", bad))
		if err == nil || !strings.Contains(err.Error(), "BINTRAIL_PG_ROUTER_CONSOLE_URL") || strings.Contains(err.Error(), "u:p") {
			t.Errorf("%q: %v, want a refusal that names the setting and not the credential", bad, err)
		}
	}
}

// The web interface's address is refused at start when the admin's password
// would cross a network to it unencrypted: http:// to anything but this
// machine's loopback. The test is on the host itself, never on a prefix.
func TestPGRouterSettings_consoleURLOnlyOverLoopbackOrHTTPS(t *testing.T) {
	clearPGRouterEnv(t)
	t.Setenv("BINTRAIL_PG_ROUTER_CONSOLE_URL", "")
	for in, ok := range map[string]bool{
		"http://127.0.0.1:8090":           true,
		"http://127.10.20.30:8090":        true,
		"http://[::1]:8090":               true,
		"http://localhost:8090":           true,
		"http://LOCALHOST:8090":           true,
		"HTTP://LocalHost:8090":           true,
		"http://localhost.:8090":          true,
		"http://[::ffff:127.0.0.1]:8090":  true,
		"https://console.example:8443":    true,
		"https://10.0.0.5:8090":           true,
		"http://localhost.evil.com:8090":  false,
		"http://localhost.evil.com.:8090": false,
		"http://evil-localhost:8090":      false,
		"http://127.0.0.1.evil.com:8090":  false,
		"http://bintrail:8090":            false,
		"http://10.0.0.5:8090":            false,
		"http://0.0.0.0:8090":             false,
		"http://[::ffff:10.0.0.5]:8090":   false,
		"http://[::]:8090":                false,
		"http://console.example.com:8090": false,
	} {
		_, err := pgRouterSettingsFrom(pgRouterTestCmd(t, "--console-url", in))
		if ok && err != nil {
			t.Errorf("%s: refused, %v", in, err)
		}
		if !ok && (err == nil || !strings.Contains(err.Error(), "unencrypted") || !strings.Contains(err.Error(), "https://")) {
			t.Errorf("%s: %v, want the refusal that says why and how", in, err)
		}
	}
	_, err := pgRouterSettingsFrom(pgRouterTestCmd(t, "--console-url", "http://10.0.0.5:8090"))
	t.Logf("the refusal, as written: %v", err)
}

// The startup line, written with real values.
func TestPGRouterAdminLine(t *testing.T) {
	off := pgRouterAdminLine("", false, "")
	on := pgRouterAdminLine("http://127.0.0.1:8090", true, "")
	local := pgRouterAdminLine("http://127.0.0.1:8090", false, "")
	t.Logf("\n%s%s%s", off, on, local)
	if !strings.Contains(off, "BINTRAIL_PG_ROUTER_CONSOLE_URL") || strings.Contains(off, "MySQL") {
		t.Errorf("off: %q", off)
	}
	if !strings.Contains(on, "over TLS only") || !strings.Contains(on, "http://127.0.0.1:8090") || strings.Contains(on, "MySQL") || strings.Contains(on, "this machine only") {
		t.Errorf("on, with the operator's certificate: %q", on)
	}
	if !strings.Contains(local, "from this machine only") || !strings.Contains(local, "BINTRAIL_PG_ROUTER_TLS_CERT") || !strings.Contains(local, "verify-full") {
		t.Errorf("on, with a made-up certificate: %q", local)
	}
}

// The admin is asked for its password, per connection, when the port serves
// the operator's certificate or the client is on this machine; with the
// certificate made up at start a client from another machine is refused
// (28000) before any password is asked for. A client that reaches the port
// through a port Docker publishes arrives from the bridge's gateway, and is
// refused the same way.
func TestPGAdminLogin_allowPerConnection(t *testing.T) {
	tcp := func(ip string) net.Addr { return &net.TCPAddr{IP: net.ParseIP(ip), Port: 40000} }
	for _, tc := range []struct {
		remote       net.Addr
		operatorCert bool
		ok           bool
		why          string
	}{
		{tcp("127.0.0.1"), false, true, "loopback, made-up certificate"},
		{tcp("127.20.0.9"), false, true, "the rest of 127.0.0.0/8"},
		{tcp("::1"), false, true, "IPv6 loopback"},
		{tcp("::ffff:127.0.0.1"), false, true, "an IPv4 loopback written as IPv6"},
		{tcp("10.0.0.5"), false, false, "another machine, made-up certificate"},
		{tcp("::ffff:10.0.0.5"), false, false, "another machine written as IPv6"},
		{tcp("172.17.0.1"), false, false, "Docker's bridge gateway (a published port)"},
		{tcp("0.0.0.0"), false, false, "the unspecified address"},
		{nil, false, false, "no address"},
		{tcp("10.0.0.5"), true, true, "another machine, the operator's certificate"},
		{tcp("::ffff:10.0.0.5"), true, true, "written as IPv6, the operator's certificate"},
	} {
		a := newPGAdminLogin(nil, "http://127.0.0.1:1", nil)
		a.operatorCert = tc.operatorCert
		// Through what the port is handed, so the rule is also wired.
		adm := a.pgshimAdmin()
		if adm.Allow == nil {
			t.Fatal("the port's admin login is not handed the per-connection rule (Allow)")
		}
		got := adm.Allow(tc.remote)
		if (got == nil) != tc.ok {
			t.Errorf("%s: %v, want allowed %v", tc.why, got, tc.ok)
			continue
		}
		if got != nil && (got.Code != "28000" || !strings.Contains(got.Message, "--tls-cert") || !strings.Contains(got.Message, "BINTRAIL_PG_ROUTER_TLS_CERT") ||
			!strings.Contains(got.Message, "verify-full") || strings.Contains(got.Message, "MySQL")) {
			t.Errorf("%s: %v, want 28000 that says what to set and to use verify-full", tc.why, got)
		}
	}
	t.Logf("the refusal, as written: %s", pgAdminNeedsOperatorCert.Message)
}

// The console's real login API and the real PostgreSQL port: the admin logs
// in over TLS with the console's password and gets a connection that opens
// no server; without TLS, with a wrong password, or with the port's password,
// it does not; every other username logs in as before. With docker, psql too.
func TestPGRouter_adminLoginEndToEnd(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	srv := pgAdminConsole(t, pgAdminPassword)
	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Serve(ctx, hl) }()
	a := newPGAdminLogin(srv, "http://"+hl.Addr().String(), nil)

	madeUp, err := shim.MadeUpPortTLS()
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- servePGPortAdmin(ctx, srv, ln, 0, newPGPortResultBudget(), madeUp.Config, newPGSourceSlots(defaultPGRouterMaxSourceConns), nil, nil, nil, nil, a)
	}()
	defer func() { cancel(); <-done }()
	host, port, _ := net.SplitHostPort(ln.Addr().String())

	connect := func(user, password, params string) (*pgx.Conn, error) {
		cfg, err := pgx.ParseConfig(fmt.Sprintf("host=%s port=%s user=%s dbname=postgres connect_timeout=10 %s", host, port, user, params))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Password = password
		c, err := pgx.ConnectConfig(ctx, cfg)
		if err == nil {
			t.Cleanup(func() { _ = c.Close(context.Background()) })
		}
		return c, err
	}
	code := func(err error) string {
		var pe *pgconn.PgError
		if errors.As(err, &pe) {
			return pe.Code
		}
		return fmt.Sprint(err)
	}

	admin, err := connect("admin", pgAdminPassword, "sslmode=require")
	if err != nil {
		t.Fatalf("the admin over TLS: %v", err)
	}
	if _, err := admin.Exec(ctx, "SELECT 1", pgx.QueryExecModeSimpleProtocol); code(err) != "42501" {
		t.Errorf("a query on the admin's connection: %v, want 42501", err)
	}
	if _, err := admin.Exec(ctx, "CREATE SUBSCRIPTION s CONNECTION 'password=MARK3324' PUBLICATION p", pgx.QueryExecModeSimpleProtocol); code(err) != "0A000" {
		t.Errorf("CREATE SUBSCRIPTION on the admin's connection: %v, want 0A000", err)
	}
	if _, err := connect("admin", pgAdminPassword, "sslmode=disable"); code(err) != "28000" {
		t.Errorf("the admin without TLS: %v, want 28000", err)
	}
	if _, err := connect("admin", "Wr0ng-1", "sslmode=require"); code(err) != "28P01" {
		t.Errorf("a wrong password: %v, want 28P01", err)
	}
	if _, err := connect("admin", "tok", "sslmode=require"); code(err) != "28P01" {
		t.Errorf("the admin's username with the port's password: %v, want 28P01", err)
	}
	// Every other username: SCRAM, the password checked, then the database
	// named (nowhere is no server, so 3D000 says the password passed).
	for _, mode := range []string{"sslmode=disable", "sslmode=require"} {
		if _, err := connect("anyone", "tok", mode+" dbname=nowhere"); code(err) != "3D000" {
			t.Errorf("another username with the port's password (%s): %v, want 3D000", mode, err)
		}
		if _, err := connect("anyone", "Wr0ng-1", mode); code(err) != "28P01" {
			t.Errorf("another username with a wrong password (%s): %v, want 28P01", mode, err)
		}
	}
	// The logins above used up this address's attempts on purpose.
	a.mu.Lock()
	a.failures = map[string][]time.Time{}
	a.mu.Unlock()

	if _, err := exec.LookPath("docker"); err == nil {
		out, err := exec.Command("docker", "run", "--rm", "--network", "host", "-e", "PGPASSWORD="+pgAdminPassword, "postgres:17", "psql",
			fmt.Sprintf("host=127.0.0.1 port=%s user=admin dbname=postgres sslmode=require", port), "-X", "-At", "-c", "SHOW server_version").CombinedOutput()
		if err != nil || !strings.Contains(string(out), "14.0 (DBTrail)") {
			t.Errorf("psql over TLS: %v\n%s", err, out)
		}
	} else {
		t.Log("no docker: psql is not tried")
	}
	for _, secret := range []string{pgAdminPassword, "ñ€", "Wr0ng-1", "MARK3324"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("the log holds %q:\n%s", secret, logs.String())
		}
	}
	if !strings.Contains(logs.String(), "logged in to the PostgreSQL port") {
		t.Fatalf("nothing was logged of the admin's login; the check proves nothing:\n%s", logs.String())
	}
}
