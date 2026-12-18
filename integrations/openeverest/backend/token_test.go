package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestMonitoringToken(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		ok       bool
	}{
		{"", "", false},
		{"   ", "", false},
		{"\n", "", false},
		// A value read from a file ends in a line break: trimmed, as DBTrail
		// trims its own copy.
		{"AbC123xyz\n", "AbC123xyz", true},
		{"  AbC123xyz \r\n", "AbC123xyz", true},
		// Case is kept: the token is compared byte for byte.
		{"abcXYZ", "abcXYZ", true},
		// Inside the token: never sent as a header, or never matching.
		{"a b", "", false},
		{"a\tb", "", false},
		{"a\nb", "", false},
		{"tök", "", false},
		{"a\x7fb", "", false},
		{"a\x00b", "", false},
	} {
		got, err := monitoringToken(tc.in)
		if (err == nil) != tc.ok || got != tc.want {
			t.Errorf("monitoringToken(%q) = %q, %v", tc.in, got, err)
		}
		if err != nil && tc.in != "" && strings.TrimSpace(tc.in) != "" && strings.Contains(err.Error(), strings.TrimSpace(tc.in)) {
			t.Errorf("the refusal repeats the value: %v", err)
		}
	}
}

func TestConfigTokenTrimmed(t *testing.T) {
	t.Setenv("DBTRAIL_URL", "http://dbtrail.dbtrail.svc:8090")
	t.Setenv("DBTRAIL_TOKEN", "AbC123xyz\n")
	s, err := config()
	if err != nil || s.dbtrail.token != "AbC123xyz" {
		t.Fatalf("config: %v %+v", err, s)
	}
	t.Setenv("DBTRAIL_TOKEN", "Ab C123")
	if _, err := config(); err == nil {
		t.Error("a token with a space inside was accepted")
	}
	t.Setenv("DBTRAIL_TOKEN", " \n")
	if _, err := config(); err == nil {
		t.Error("a token of spaces was accepted")
	}
}

// tokenServer answers every path with status and body, counting requests
// and recording the Authorization header of the last one.
type tokenServer struct {
	status   map[string]int
	body     map[string]string
	requests atomic.Int32
	auth     atomic.Value
}

func (f *tokenServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.requests.Add(1)
		f.auth.Store(r.Header.Get("Authorization"))
		code := f.status[r.URL.Path]
		if code == 0 {
			code = http.StatusOK
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write([]byte(f.body[r.URL.Path]))
	})
}

func TestDBTrailClientAnswers(t *testing.T) {
	const tok = "AbC123xyz"
	cases := []struct {
		name     string
		path     string
		status   int
		body     string
		call     func(*dbtrailClient) error
		want     []string
		wantNot  []string
		isToken  bool
		requests int32
	}{
		{
			name: "401 on the servers", path: "/api/servers", status: 401,
			body: `{"error":"unauthorized: missing or invalid token"}`,
			call: func(c *dbtrailClient) error { _, err := c.servers(context.Background()); return err },
			want: []string{
				"refused the plugin's monitoring token (HTTP 401)",
				"not DBTrail's",
				"0.171.0 and earlier do not",
				"kubectl -n '<namespace>' get secret '<release>' -o jsonpath='{.data.monitoring-token}' | base64 -d",
				"restart the plugin",
			},
			isToken: true, requests: 1,
		},
		{
			name: "401 on the monitor", path: "/api/servers/a/monitor", status: 401,
			call:    func(c *dbtrailClient) error { _, err := c.monitor(context.Background(), "a"); return err },
			want:    []string{"(HTTP 401)"},
			isToken: true, requests: 1,
		},
		{
			name: "403 says the console's words", path: "/api/servers", status: 403,
			body:    `{"error":"forbidden: the monitoring token holds only servers:read and status:read; this route needs settings:read"}`,
			call:    func(c *dbtrailClient) error { _, err := c.servers(context.Background()); return err },
			want:    []string{"answered 403 to GET /api/servers: forbidden: the monitoring token holds only servers:read"},
			wantNot: []string{"0.171.0", "dbtrail.url"}, requests: 1,
		},
		{
			name: "404 on the servers points at the URL", path: "/api/servers", status: 404,
			body:     "404 page not found",
			call:     func(c *dbtrailClient) error { _, err := c.servers(context.Background()); return err },
			want:     []string{"answered 404 to GET /api/servers", "Check that dbtrail.url names DBTrail's web interface"},
			requests: 1,
		},
		{
			name: "404 on a monitor is the server's, not the URL's", path: "/api/servers/gone/monitor", status: 404,
			body:     `{"error":"server not found"}`,
			call:     func(c *dbtrailClient) error { _, err := c.monitor(context.Background(), "gone"); return err },
			want:     []string{"answered 404 to GET /api/servers/gone/monitor: server not found"},
			wantNot:  []string{"dbtrail.url"},
			requests: 1,
		},
		{
			name: "500 with no body", path: "/api/servers", status: 500,
			call:     func(c *dbtrailClient) error { _, err := c.servers(context.Background()); return err },
			want:     []string{"answered 500 to GET /api/servers"},
			wantNot:  []string{": "},
			requests: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &tokenServer{status: map[string]int{tc.path: tc.status}, body: map[string]string{tc.path: tc.body}}
			s := httptest.NewServer(f.handler())
			defer s.Close()
			c := newDBTrailClient(s.URL, tok)
			err := tc.call(c)
			if err == nil {
				t.Fatal("no error")
			}
			if errors.Is(err, errDBTrailToken) != tc.isToken {
				t.Errorf("errors.Is(errDBTrailToken) = %v", !tc.isToken)
			}
			msg := err.Error()
			for _, w := range tc.want {
				if !strings.Contains(msg, w) {
					t.Errorf("lacks %q: %s", w, msg)
				}
			}
			for _, w := range tc.wantNot {
				if strings.Contains(strings.TrimPrefix(msg, "DBTrail's web interface answered "+fmt.Sprint(tc.status)+" to GET "+tc.path), w) {
					t.Errorf("has %q: %s", w, msg)
				}
			}
			if strings.Contains(msg, tok) {
				t.Errorf("the error carries the token: %s", msg)
			}
			if n := f.requests.Load(); n != tc.requests {
				t.Errorf("requests = %d, want %d", n, tc.requests)
			}
			if a, _ := f.auth.Load().(string); a != "Bearer "+tok {
				t.Errorf("Authorization = %q", a)
			}
			t.Logf("tab text: %s", msg)
		})
	}
}

func TestDBTrailClientReads(t *testing.T) {
	f := &tokenServer{body: map[string]string{
		"/api/servers":           `{"servers":[{"id":"1","name":"shop","has_source":true,"source_host":"db.ns.svc"}]}`,
		"/api/servers/1/monitor": `{"monitor":{"state":"running"}}`,
	}}
	s := httptest.NewServer(f.handler())
	defer s.Close()
	c := newDBTrailClient(s.URL+"/", "AbC123xyz")
	got, err := c.servers(context.Background())
	if err != nil || len(got) != 1 || got[0].Name != "shop" {
		t.Fatalf("servers: %v %+v", err, got)
	}
	st, err := c.monitor(context.Background(), "1")
	if err != nil || st.State != "running" {
		t.Fatalf("monitor: %v %+v", err, st)
	}
}

// A long or multi-line console message is cut to one line.
func TestConsoleMessage(t *testing.T) {
	long := strings.Repeat("x", 400)
	if got := consoleMessage(strings.NewReader(`{"error":"` + long + `"}`)); len(got) != 303 || !strings.HasSuffix(got, "...") {
		t.Errorf("long: %d %q", len(got), got[len(got)-5:])
	}
	if got := consoleMessage(strings.NewReader(`{"error":"one\ntwo   three"}`)); got != "one two three" {
		t.Errorf("lines: %q", got)
	}
	if got := consoleMessage(strings.NewReader(`<html>`)); got != "" {
		t.Errorf("not JSON: %q", got)
	}
}

// An https DBTrail whose certificate the plugin does not trust: said as
// such, and the token is never sent (the handshake fails first).
func TestDBTrailClientUntrustedCertificate(t *testing.T) {
	f := &tokenServer{}
	s := httptest.NewTLSServer(f.handler())
	defer s.Close()
	c := newDBTrailClient(s.URL, "AbC123xyz")
	_, err := c.servers(context.Background())
	if err == nil || !strings.Contains(err.Error(), "presents a certificate the plugin does not trust") {
		t.Fatalf("got %v", err)
	}
	if n := f.requests.Load(); n != 0 {
		t.Errorf("requests = %d, want 0", n)
	}
}

func TestDBTrailClientUnreachable(t *testing.T) {
	s := httptest.NewServer(http.NotFoundHandler())
	url := s.URL
	s.Close()
	_, err := newDBTrailClient(url, "AbC123xyz").servers(context.Background())
	if err == nil || !strings.Contains(err.Error(), "does not answer at "+url) {
		t.Fatalf("got %v", err)
	}
}

// The tab's TLS warning leads with a plain sentence; the x509 text is apart,
// in Detail, and keeps the database's password out like the rest.
func TestProbeFailureDetailCertificate(t *testing.T) {
	cert := fmt.Errorf("connect as root with password hunter2-long-pw: %w", &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}})
	reason, detail := probeFailureDetail(cert, true, "hunter2-long-pw")
	if !strings.HasPrefix(reason, "the plugin could not confirm this database's identity") || !strings.Contains(reason, "databaseTLS: encrypt") {
		t.Errorf("reason: %q", reason)
	}
	if strings.Contains(reason, "x509") || strings.Contains(reason, "certificate signed by unknown authority") {
		t.Errorf("the raw TLS error is in the sentence: %q", reason)
	}
	if !strings.Contains(detail, "x509") || !strings.Contains(detail, "[password]") || strings.Contains(detail, "hunter2-long-pw") {
		t.Errorf("detail: %q", detail)
	}
	// On one line (the logins button), the sentence comes first.
	if one := probeFailure(cert, true, "hunter2-long-pw"); !strings.HasPrefix(one, reason+" (") || strings.Contains(one, "hunter2") {
		t.Errorf("one line: %q", one)
	}
	// Other failures have no detail.
	if _, d := probeFailureDetail(errors.New("dial tcp: i/o timeout"), true, ""); d != "" {
		t.Errorf("a timeout has a detail: %q", d)
	}
	t.Logf("tab text: %s | detail: %s", reason, detail)
}

// Through the handler: the status answer carries the sentence and the
// detail apart.
func TestStatusCertificateDetail(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.srv.probeMySQL = func(context.Context, *connection, bool) (map[string]string, error) {
		return nil, fmt.Errorf("tls: %w", &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}})
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	c := resp.Capture
	if c.Checked || !strings.HasPrefix(c.Reason, "the plugin could not confirm") || !strings.Contains(c.Detail, "x509") || strings.Contains(c.Reason, "x509") {
		t.Fatalf("capture: %+v", c)
	}
}
