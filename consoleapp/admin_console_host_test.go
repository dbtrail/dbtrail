package consoleapp

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
)

// TestConsoleRequestHost: the Host the router says to the web interface. A
// name on plain http becomes localhost, its port kept; an IP address,
// localhost itself and https keep the address's own.
func TestConsoleRequestHost(t *testing.T) {
	for base, want := range map[string]string{
		"http://bintrail:8090":    "localhost:8090",
		"http://BINTRAIL:8090":    "localhost:8090",
		"http://console.lan":      "localhost",
		"http://console.lan:80":   "localhost:80",
		"http://localhost.:8090":  "localhost:8090", // the console refuses "localhost." as a name
		"http://localhost:8090":   "",
		"http://LocalHost:8090":   "",
		"http://127.0.0.1:8090":   "",
		"http://[::1]:8090":       "",
		"http://10.0.0.7:8090":    "",
		"https://bintrail:8090":   "",
		"https://console.example": "",
		"":                        "",
	} {
		if got := consoleRequestHost(base); got != want {
			t.Errorf("consoleRequestHost(%q) = %q, want %q", base, got, want)
		}
	}
}

// dialTo is a transport that connects to addr whatever address a request
// names, as Docker's network resolves "bintrail" to the capture service.
func dialTo(addr string) *http.Transport {
	return &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	}}
}

// TestAdminLoginConsoleByName: the router reaches the web interface by a
// name it was given and the web interface does not list (the Docker stack's
// http://bintrail:8090), and the web console's login works: the login, and
// the requests made with its session over both of the router's clients.
// Before, the web interface refused every one with 403 "host not allowed".
func TestAdminLoginConsoleByName(t *testing.T) {
	const pw = "Adm1n-by-name"
	srv, _ := adminConsole(t, "admin", pw, "shop")
	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Serve(ctx, hl) }()
	_, port, _ := net.SplitHostPort(hl.Addr().String())
	rt := dialTo(hl.Addr().String())
	defer rt.CloseIdleConnections()

	a := newAdminLoginOver(srv, "http://bintrail:"+port, rt)
	tk, err := a.verify(tcpAddr("10.0.0.1"), "admin", pw)
	if err != nil {
		t.Fatalf("the web console's login, the web interface named bintrail: %v", err)
	}
	s := tk.(*adminSession)
	var list struct {
		Servers []apiServer `json:"servers"`
	}
	if err := a.apiGet(ctx, s, "/api/servers", &list); err != nil {
		t.Errorf("a request with the session (the router's short client): %v", err)
	}
	if len(list.Servers) == 0 {
		t.Error("GET /api/servers answered no server")
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, a.base+"/api/servers", nil)
	req.AddCookie(s.cookie)
	resp, err := a.slow.Do(req)
	if err != nil {
		t.Fatalf("the router's long client: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("the router's long client (START, STOP, CHANGE): status %d, want 200", resp.StatusCode)
	}
	a.logout(s)

	// The same web interface by an https address keeps its Host: there the
	// name is the operator's to list.
	if _, ok := newAdminLoginOver(srv, "https://bintrail:"+port, rt).hc.Transport.(consoleHostTransport); ok {
		t.Error("an https address had its Host changed")
	}
}

// TestAdminLoginConsoleRefusal: a 403 from the web interface is not a wrong
// password. The client gets exactly the 1045 a wrong password gets, counted
// the same (any difference would tell the console's username apart), and
// the router's log says what the web interface said, never the password.
func TestAdminLoginConsoleRefusal(t *testing.T) {
	const pw = "s3cret-Adm1n-403"
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(prev)

	said := `{"error":"forbidden: host not allowed"}`
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if said == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(said))
	}))
	defer ts.Close()
	a := newAdminLogin(nil, ts.URL)

	_, refused := a.verify(tcpAddr("10.0.0.5"), "admin", pw)
	said = ""
	_, wrong := a.verify(tcpAddr("10.0.0.6"), "admin", "Wr0ng-1")
	var r, w *gomysql.MyError
	if !errors.As(refused, &r) || !errors.As(wrong, &w) {
		t.Fatalf("refused %v, wrong %v: want MySQL errors", refused, wrong)
	}
	if r.Code != gomysql.ER_ACCESS_DENIED_ERROR || r.Code != w.Code || r.State != w.State ||
		strings.ReplaceAll(r.Message, "10.0.0.5", "H") != strings.ReplaceAll(w.Message, "10.0.0.6", "H") {
		t.Errorf("the client tells a refusal from a wrong password:\n  refused %d %s %q\n  wrong   %d %s %q", r.Code, r.State, r.Message, w.Code, w.State, w.Message)
	}

	out := logs.String()
	if !strings.Contains(out, "forbidden: host not allowed") || !strings.Contains(out, "status=403") || !strings.Contains(out, "the password may be right") {
		t.Errorf("the log does not say why the login was refused:\n%s", out)
	}
	if strings.Contains(out, pw) {
		t.Errorf("the log holds the password:\n%s", out)
	}
	if strings.Count(out, "a login with the web console's username on the MySQL port failed") != 1 {
		t.Errorf("the refusal was logged as a wrong password, or the wrong password was not:\n%s", out)
	}

	// Counted like a wrong password: the address is refused after as many.
	said = `{"error":"password login is not enabled"}`
	for range adminLoginFailures - 1 {
		_, _ = a.verify(tcpAddr("10.0.0.5"), "admin", pw)
	}
	var me *gomysql.MyError
	if _, err := a.verify(tcpAddr("10.0.0.5"), "admin", pw); !errors.As(err, &me) || !strings.Contains(me.Message, "too many failed logins") {
		t.Errorf("after %d refusals: %v, want the address refused as after as many wrong passwords", adminLoginFailures, err)
	}
	if !strings.Contains(logs.String(), "password login is not enabled") {
		t.Errorf("the log does not say the web interface's other refusal:\n%s", logs.String())
	}
}
