package consoleapp

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/shim"
)

func TestCheckConsoleURL(t *testing.T) {
	for in, want := range map[string]string{
		"":                       "",
		"  ":                     "",
		"http://127.0.0.1:8090":  "http://127.0.0.1:8090",
		"http://bintrail:8090/":  "http://bintrail:8090",
		" https://console.lan ":  "https://console.lan",
		"ftp://x":                "!",
		"127.0.0.1:8090":         "!",
		"http://u:p@h:8090":      "!",
		"http://h:8090/api":      "!",
		"http://h:8090/?token=x": "!",
		"http://":                "!",
	} {
		got, err := checkConsoleURL("X", in)
		if want == "!" {
			if err == nil {
				t.Errorf("checkConsoleURL(%q) = %q, want a refusal", in, got)
			}
			if strings.Contains(fmt.Sprint(err), "u:p") {
				t.Errorf("the refusal repeats the credential: %v", err)
			}
			continue
		}
		if err != nil || got != want {
			t.Errorf("checkConsoleURL(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}

// fakeConsole answers /api/auth/login and /api/auth/logout like the console.
type fakeConsole struct {
	mu      sync.Mutex
	logins  int
	logouts []string
	status  int // forced status for /api/auth/login, 0 = check the password
}

func (f *fakeConsole) handler(password string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/auth/login", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.logins++
		status := f.status
		f.mu.Unlock()
		if r.Header.Get("Content-Type") != "application/json" {
			http.Error(w, "json only", http.StatusUnsupportedMediaType)
			return
		}
		var body struct{ Username, Password string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch {
		case status != 0:
			w.Header().Set("Retry-After", "42")
			w.WriteHeader(status)
		case body.Username == "admin" && body.Password == password:
			http.SetCookie(w, &http.Cookie{Name: consoleSessionCookie, Value: "sess-1", HttpOnly: true})
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
	})
	mux.HandleFunc("POST /api/auth/logout", func(w http.ResponseWriter, r *http.Request) {
		c, _ := r.Cookie(consoleSessionCookie)
		f.mu.Lock()
		if c != nil && r.Header.Get("Content-Type") == "application/json" {
			f.logouts = append(f.logouts, c.Value)
		}
		f.mu.Unlock()
	})
	return mux
}

func tcpAddr(ip string) net.Addr { return &net.TCPAddr{IP: net.ParseIP(ip), Port: 5555} }

// TestAdminLoginVerify (#3257): the console decides, the router keeps the
// session, limits failures per client address, and never logs the password.
func TestAdminLoginVerify(t *testing.T) {
	const pw = "s3cret-Adm1n"
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)

	fc := &fakeConsole{}
	ts := httptest.NewServer(fc.handler(pw))
	defer ts.Close()
	a := newAdminLogin(nil, ts.URL)

	tk, err := a.verify(tcpAddr("10.0.0.1"), "admin", pw)
	s, ok := tk.(*adminSession)
	if err != nil || !ok || s.cookie.Value != "sess-1" {
		t.Fatalf("right password: %v, %v", tk, err)
	}
	a.logout(s)
	if len(fc.logouts) != 1 || fc.logouts[0] != "sess-1" {
		t.Errorf("logout sent %v, want the session with the JSON marker", fc.logouts)
	}

	var me *gomysql.MyError
	for i := 0; i < adminLoginFailures; i++ {
		if _, err := a.verify(tcpAddr("10.0.0.2"), "admin", "Wr0ng-guess-77"); !errors.As(err, &me) || me.Code != gomysql.ER_ACCESS_DENIED_ERROR {
			t.Fatalf("wrong password %d: %v, want 1045", i, err)
		}
	}
	before := fc.logins
	_, err = a.verify(tcpAddr("10.0.0.2"), "admin", pw)
	if !errors.As(err, &me) || !strings.Contains(me.Message, "too many failed logins") {
		t.Errorf("after %d failures: %v, want the router's own refusal", adminLoginFailures, err)
	}
	if fc.logins != before {
		t.Error("a blocked address still reached the console")
	}
	if _, err := a.verify(tcpAddr("10.0.0.3"), "admin", pw); err != nil {
		t.Errorf("another address is blocked too: %v", err)
	}
	// The window passes.
	a.now = func() time.Time { return time.Now().Add(adminLoginWindow + time.Second) }
	if _, err := a.verify(tcpAddr("10.0.0.2"), "admin", pw); err != nil {
		t.Errorf("after the window: %v", err)
	}
	a.now = time.Now

	fc.status = http.StatusTooManyRequests
	if _, err := a.verify(tcpAddr("10.0.0.4"), "admin", pw); !errors.As(err, &me) || !strings.Contains(me.Message, "42s") {
		t.Errorf("the console's own limit: %v, want its Retry-After", err)
	}
	fc.status = http.StatusInternalServerError
	if _, err := a.verify(tcpAddr("10.0.0.4"), "admin", pw); !errors.As(err, &me) || !strings.Contains(me.Message, "500") {
		t.Errorf("a console error: %v", err)
	}
	ts.Close()
	if _, err := a.verify(tcpAddr("10.0.0.4"), "admin", pw); !errors.As(err, &me) || !strings.Contains(me.Message, "does not answer at "+ts.URL) {
		t.Errorf("a console that does not answer: %v", err)
	}
	if strings.Contains(logs.String(), pw) || strings.Contains(logs.String(), "Wr0ng-guess-77") {
		t.Errorf("the log holds a password:\n%s", logs.String())
	}
}

// TestAdminConnectionAnswers: what a connection opened with the console's
// login answers in this version.
func TestAdminConnectionAnswers(t *testing.T) {
	r := &routingHandler{admin: &adminSession{user: "admin"}}
	code := func(err error) uint16 {
		var me *gomysql.MyError
		if errors.As(err, &me) {
			return me.Code
		}
		return 0
	}
	if res, err := r.HandleQuery("select @@version_comment limit 1"); err != nil || res == nil || res.Resultset == nil {
		t.Errorf("@@version_comment: %v, %v", res, err)
	}
	for _, q := range []string{"SET NAMES utf8mb4", "SET autocommit=1", "select 1"} {
		if _, err := r.HandleQuery(q); err != nil {
			t.Errorf("%q: %v, want OK", q, err)
		}
	}
	if res, err := r.HandleQuery("SHOW WARNINGS"); err != nil || res == nil || len(res.RowDatas) != 0 {
		t.Errorf("SHOW WARNINGS with nothing before: %+v, %v; want an empty set", res, err)
	}
	for q, want := range map[string]uint16{
		// No web interface to ask here: CHANGE runs through it (#3257).
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST='h' FOR CHANNEL 'x'": gomysql.ER_SLAVE_FATAL_ERROR,
		"RESET REPLICA":     gomysql.ER_NOT_SUPPORTED_YET,
		"RESET REPLICA ALL": gomysql.ER_NOT_SUPPORTED_YET,
		"CHANGE REPLICATION SOURCE TO SOURCE_PORT='3306'": 1064,
		"START REPLICA FOR CHANNEL ' x '":                 3076,
		"SELECT * FROM orders":                            gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR,
		"select $$":                                       gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR,
		"SELECT 1; START REPLICA":                         gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR,
	} {
		_, err := r.HandleQuery(q)
		if code(err) != want {
			t.Errorf("%q: %v, want %d", q, err, want)
			continue
		}
		res, werr := r.HandleQuery("SHOW WARNINGS")
		if werr != nil || len(res.RowDatas) != 1 || !strings.Contains(string(res.RowDatas[0]), fmt.Sprint(want)) {
			t.Errorf("SHOW WARNINGS after %q: %+v, %v", q, res, werr)
		}
	}
	if _, _, _, err := r.HandleStmtPrepare("START REPLICA"); code(err) != gomysql.ER_UNSUPPORTED_PS {
		t.Errorf("a prepared replication statement: %v, want 1295", err)
	}
	if _, _, _, err := r.HandleStmtPrepare("SELECT ?"); code(err) != gomysql.ER_SPECIFIC_ACCESS_DENIED_ERROR {
		t.Errorf("a prepared SELECT: %v, want 1227", err)
	}
	if err := r.ResetConnection(); err != nil {
		t.Errorf("COM_RESET_CONNECTION: %v, want OK", err)
	}
	if err := r.ChangeUser("srv", "", nil); err == nil {
		t.Error("COM_CHANGE_USER from the admin connection was accepted")
	}
	if err := r.PingSource(); err != nil {
		t.Errorf("PING: %v", err)
	}
	if err := r.UseDB("shop"); err != nil {
		t.Errorf("USE: %v", err)
	}
}

// adminConsole is a console with a password login and one server, its auth
// file at a temp path; token "" leaves the MySQL port turned off.
func adminConsole(t *testing.T, user, password, serverName string) (*console.Server, *console.Registry) {
	t.Helper()
	dir := t.TempDir()
	authPath := dir + "/console-auth.yaml"
	if err := console.SetAuthPassword(authPath, user, password); err != nil {
		t.Fatal(err)
	}
	reg, err := console.LoadRegistry(dir + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if serverName != "" {
		if _, err := reg.Add(console.ServerEntry{Name: serverName, DSN: "root:x@tcp(127.0.0.1:1)/idx"}); err != nil {
			t.Fatal(err)
		}
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Registry: reg, AuthPath: authPath})
	if err != nil {
		t.Fatal(err)
	}
	return srv, reg
}

// TestAdminCredentialOffered: the port offers the admin credential for the
// console login's username alone, while the port is off too, and never for
// a username that also selects a server.
func TestAdminCredentialOffered(t *testing.T) {
	srv, reg := adminConsole(t, "admin", "Adm1n-pass", "shop")
	creds := flashbackCreds{srv: srv, admin: newAdminLogin(srv, "http://127.0.0.1:1")}
	cred, found, login, err := creds.credentialWithLogin("admin")
	if err != nil || !found || login != console.AdminLoginKey || cred.AuthPluginName != gomysql.AUTH_CACHING_SHA2_PASSWORD {
		t.Fatalf("admin: %+v %v %q %v", cred, found, login, err)
	}
	if _, _, login, _ := creds.credentialWithLogin("Admin"); login == console.AdminLoginKey {
		t.Error("a username in another case got the admin credential (MySQL compares usernames by case)")
	}
	if cred, found, login, _ := creds.credentialWithLogin("shop"); !found || login != "" || cred.AuthPluginName != gomysql.AUTH_CACHING_SHA2_PASSWORD {
		t.Errorf("with the port off, a server's name got %+v %v %q; want the admin's path, as a decoy", cred, found, login)
	}
	if (flashbackCreds{srv: srv}).admin.ready() {
		t.Error("no console address, and the admin login is ready")
	}
	// The registry refuses a server named like the console login.
	if _, err := reg.Add(console.ServerEntry{Name: "ADMIN", DSN: "root:x@tcp(127.0.0.1:1)/i"}); !errors.Is(err, console.ErrPortLoginConflict) {
		t.Errorf("a server named like the console login: %v, want ErrPortLoginConflict", err)
	}
}

// TestAdminCredentialCollision: a username that also names a server (a file
// edited by hand) turns the admin login off.
func TestAdminCredentialCollision(t *testing.T) {
	srv, _ := adminConsole(t, "shop", "Adm1n-pass", "shop")
	a := newAdminLogin(srv, "http://127.0.0.1:1")
	if a.ready() || a.isAdmin("shop") {
		t.Error("the console login has a server's name, and the port takes it as the admin")
	}
}

// TestAdminLoginEndToEnd (#3257): the console's real login API and the real
// port, with the MySQL port turned off. The admin logs in over TLS and gets
// this version's answers; without TLS, with a wrong password or as a server,
// nobody gets in. With docker, the mysql 8.4 and mariadb clients too.
func TestAdminLoginEndToEnd(t *testing.T) {
	const pw = "Adm1n-pass;'x"
	srv, _ := adminConsole(t, "admin", pw, "shop")
	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Serve(ctx, hl) }()
	consoleURL := "http://" + hl.Addr().String()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := flashbackConfig{Admin: newAdminLogin(srv, consoleURL)}
	done := make(chan error, 1)
	go func() { done <- serveFlashback(ctx, srv, ln, cfg) }()
	defer func() { cancel(); <-done }()
	addr := ln.Addr().String()

	open := func(user, pass, tlsParam string) *sql.DB {
		db, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s)/?tls=%s&timeout=5s", user, pass, addr, tlsParam))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	admin := open("admin", pw, "skip-verify")
	admin.SetMaxOpenConns(1)
	var comment string
	if err := admin.QueryRow("SELECT @@version_comment").Scan(&comment); err != nil {
		t.Fatalf("the admin over TLS, with the port off: %v", err)
	}
	var me *drivermysql.MySQLError
	if _, err := admin.Exec("RESET REPLICA"); !errors.As(err, &me) || me.Number != 1235 {
		t.Errorf("RESET REPLICA on the admin connection: %v, want 1235 (not yet)", err)
	}
	if _, err := admin.Exec("SELECT * FROM orders"); !errors.As(err, &me) || me.Number != 1227 {
		t.Errorf("a query on the admin connection: %v, want 1227", err)
	}
	if err := open("admin", pw, "false").Ping(); !errors.As(err, &me) || me.Number != 1045 || !strings.Contains(me.Message, "Access denied for user 'admin'") {
		t.Errorf("the admin without TLS: %v, want the generic 1045", err)
	}
	if err := open("admin", "wrong", "skip-verify").Ping(); !errors.As(err, &me) || me.Number != 1045 {
		t.Errorf("a wrong password: %v, want 1045", err)
	}
	// With the port off the admin is the only login and cannot be told apart:
	// an unknown user and a server's name get the admin's wrong-password
	// answer, word for word but the username, with TLS and without it.
	norm := func(user string, err error) string {
		if !errors.As(err, &me) {
			return fmt.Sprintf("not a MySQL error: %v", err)
		}
		return fmt.Sprintf("%d %s", me.Number, regexp.MustCompile(`@'[^']*'`).ReplaceAllString(strings.ReplaceAll(me.Message, "'"+user+"'", "'U'"), "@'H'"))
	}
	for _, tlsParam := range []string{"skip-verify", "false"} {
		bad := norm("admin", open("admin", "Wr0ng-1", tlsParam).Ping())
		for _, u := range []string{"shop", "nobody"} {
			if got := norm(u, open(u, "Wr0ng-1", tlsParam).Ping()); got != bad {
				t.Errorf("tls=%s, port off: %s answers %q, the admin with a wrong password %q", tlsParam, u, got, bad)
			}
		}
	}

	// The logins above used up this address's attempts on purpose.
	cfg.Admin.mu.Lock()
	cfg.Admin.failures = map[string][]time.Time{}
	cfg.Admin.mu.Unlock()
	if _, err := exec.LookPath("docker"); err != nil {
		t.Log("no docker: the mysql and mariadb clients are not tried")
		return
	}
	_, port, _ := net.SplitHostPort(addr)
	for _, c := range []struct {
		name string
		args []string
		want string
	}{
		{"mysql 8.4", []string{"mysql:8.4", "mysql", "-h127.0.0.1", "-P" + port, "-uadmin", "-p" + pw, "-e", "RESET REPLICA"}, "1235"},
		{"mysql 8.4 no TLS", []string{"mysql:8.4", "mysql", "-h127.0.0.1", "-P" + port, "-uadmin", "-p" + pw, "--ssl-mode=DISABLED", "-e", "SELECT 1"}, "Access denied"},
		{"mariadb 11.4", []string{"mariadb:11.4", "mariadb", "-h127.0.0.1", "-P" + port, "-uadmin", "-p" + pw, "--ssl", "--skip-ssl-verify-server-cert", "-e", "RESET SLAVE"}, "1235"},
	} {
		out, _ := exec.Command("docker", append([]string{"run", "--rm", "--network", "host"}, c.args...)...).CombinedOutput()
		if !strings.Contains(string(out), c.want) {
			t.Errorf("%s: %s, want %q", c.name, out, c.want)
		}
	}
}

// TestAdminNotByChangeUser: a connection cannot change its user to the
// console's login: that login is checked by the console on a new connection
// only.
func TestAdminNotByChangeUser(t *testing.T) {
	srv, _ := adminConsole(t, "admin", "Adm1n-pass", "shop")
	creds := flashbackCreds{srv: srv, admin: newAdminLogin(srv, "http://127.0.0.1:1")}
	if _, found, _ := changeUserCredential(creds, 0, "admin"); found {
		t.Error("COM_CHANGE_USER to the console's login was offered a credential")
	}
}

// TestRouterPortOpensForTheAdmin: with the MySQL port turned off, the router
// listens only when the console's login can log in (#3257).
func TestRouterPortOpensForTheAdmin(t *testing.T) {
	srv, _ := adminConsole(t, "admin", "Adm1n-pass", "shop")
	if (&routerPort{srv: srv}).open() {
		t.Error("the port is off and no admin login, and the router listens")
	}
	if !(&routerPort{srv: srv, cfg: flashbackConfig{Admin: newAdminLogin(srv, "http://127.0.0.1:1")}}).open() {
		t.Error("the port is off with the admin login ready, and the router does not listen")
	}
	none, _ := adminConsole(t, "shop", "Adm1n-pass", "shop") // a colliding login is not ready
	if (&routerPort{srv: none, cfg: flashbackConfig{Admin: newAdminLogin(none, "http://127.0.0.1:1")}}).open() {
		t.Error("the console login cannot log in, and the router listens")
	}
}

// TestAdminLoginLimitParallel: attempts are reserved before the console is
// asked, so handshakes in parallel cannot pass the limit; and every address
// together is capped too.
func TestAdminLoginLimitParallel(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer ts.Close()
	run := func(n int, host func(i int) string) int {
		mu.Lock()
		calls = 0
		mu.Unlock()
		a := newAdminLogin(nil, ts.URL)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, _ = a.verify(tcpAddr(host(i)), "admin", "Wr0ng-guess-77")
			}(i)
		}
		wg.Wait()
		mu.Lock()
		defer mu.Unlock()
		return calls
	}
	if got := run(40, func(int) string { return "10.1.0.1" }); got != adminLoginFailures {
		t.Errorf("40 parallel logins from one address reached the console %d times, want %d", got, adminLoginFailures)
	}
	// From many addresses nothing is refused before the console: the router
	// only slows them down, so nobody can keep the real admin out this way.
	if got := run(100, func(i int) string { return fmt.Sprintf("10.2.%d.%d", i/250, i%250+1) }); got != 100 {
		t.Errorf("100 parallel logins from 100 addresses reached the console %d times, want every one", got)
	}
}

// TestAdminNotLockedOut (security review of #3257): good logins give their
// attempt back, and failures from other addresses (decoys, wrong passwords)
// slow the admin down without keeping them out.
func TestAdminNotLockedOut(t *testing.T) {
	const pw = "s3cret-Adm1n"
	fc := &fakeConsole{}
	ts := httptest.NewServer(fc.handler(pw))
	defer ts.Close()
	a := newAdminLogin(nil, ts.URL)
	for i := 0; i < 20; i++ {
		if _, err := a.verify(tcpAddr("10.9.0.1"), "admin", pw); err != nil {
			t.Fatalf("good login %d in a row: %v", i+1, err)
		}
	}
	prev := shim.DecoyDelay
	shim.DecoyDelay = 0
	defer func() { shim.DecoyDelay = prev }()
	denied := gomysql.NewDefaultError(gomysql.ER_ACCESS_DENIED_ERROR, "x", "h", "YES")
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_ = a.decoyFail(tcpAddr(fmt.Sprintf("10.8.%d.%d", i/200, i%200+1)), "ghost", denied)
		}(i)
	}
	wg.Wait()
	start := time.Now()
	if _, err := a.verify(tcpAddr("10.9.0.1"), "admin", pw); err != nil {
		t.Fatalf("after 1000 decoys from other addresses the admin cannot log in: %v", err)
	}
	if d := time.Since(start); d > adminLoginMaxDelay+2*time.Second {
		t.Errorf("the admin waited %s, past the router's longest delay %s", d, adminLoginMaxDelay)
	}
	// The console not answering is not a failure of the admin's.
	ts.Close()
	for i := 0; i < adminLoginFailures+2; i++ {
		_, _ = a.verify(tcpAddr("10.9.0.2"), "admin", pw)
	}
	if _, _, _, refused := a.reserve("10.9.0.2"); refused {
		t.Error("logins the console never answered were counted as failures")
	}
}

// adminConsoleOn is adminConsole with the MySQL port turned on (a token).
func adminConsoleOn(t *testing.T) *console.Server {
	t.Helper()
	dir := t.TempDir()
	if err := console.SetAuthPassword(dir+"/auth.yaml", "admin", "Adm1n-pass"); err != nil {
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

// TestAdminCredentialPortOn: with the port on, the console login's username
// still gets the admin credential, and the decoy is off (every other
// username logs in as it always has).
func TestAdminCredentialPortOn(t *testing.T) {
	srv := adminConsoleOn(t)
	a := newAdminLogin(srv, "http://127.0.0.1:1")
	creds := flashbackCreds{srv: srv, admin: a}
	if cred, found, login, _ := creds.credentialWithLogin("admin"); !found || login != console.AdminLoginKey || cred.AuthPluginName != gomysql.AUTH_CACHING_SHA2_PASSWORD {
		t.Errorf("port on, the admin: %+v %v %q", cred, found, login)
	}
	if cred, _, _, _ := creds.credentialWithLogin("shop"); cred.AuthPluginName != gomysql.AUTH_NATIVE_PASSWORD {
		t.Errorf("port on, another username got %q, want mysql_native_password as before", cred.AuthPluginName)
	}
	if a.auth.Decoy("anyone") {
		t.Error("port on, and every username is sent down the admin's path")
	}
	off, _ := adminConsole(t, "admin", "Adm1n-pass", "")
	if !newAdminLogin(off, "http://127.0.0.1:1").auth.Decoy("anyone") {
		t.Error("port off, and the decoy is not on")
	}
}

// TestDecoysCountForTheirAddress: a decoy's failure counts against its own
// address, as a wrong admin password does.
func TestDecoysCountForTheirAddress(t *testing.T) {
	prev := shim.DecoyDelay
	shim.DecoyDelay = 0
	defer func() { shim.DecoyDelay = prev }()
	a := newAdminLogin(nil, "http://127.0.0.1:1")
	denied := gomysql.NewDefaultError(gomysql.ER_ACCESS_DENIED_ERROR, "x", "h", "YES")
	for i := 0; i < adminLoginFailures; i++ {
		_ = a.decoyFail(tcpAddr("10.7.0.1"), "ghost", denied)
	}
	if _, _, _, refused := a.reserve("10.7.0.1"); !refused {
		t.Error("five decoys from one address did not use up its attempts")
	}
	if _, _, _, refused := a.reserve("10.7.0.2"); refused {
		t.Error("another address is refused for them")
	}
}
