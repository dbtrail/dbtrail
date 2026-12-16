package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// fakeEverest answers the two Everest API calls for instance db in ns.
type fakeEverest struct {
	provider   string
	connStatus int
	conn       map[string]string
	token      string
}

func (f *fakeEverest) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/clusters/main/namespaces/ns/instances/db", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+f.token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"spec": map[string]any{"providerRef": map[string]any{"name": f.provider}}})
	})
	mux.HandleFunc("GET /v1/clusters/main/namespaces/ns/instances/db/connection", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+f.token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if f.connStatus != 0 {
			w.WriteHeader(f.connStatus)
			return
		}
		_ = json.NewEncoder(w).Encode(f.conn)
	})
	return mux
}

// fakeDBTrail is DBTrail's web interface: a login, the servers and a monitor.
type fakeDBTrail struct {
	password string
	servers  []dbtrailServer
	logins   atomic.Int32
	expire   atomic.Bool // the next servers call finds the session expired
}

func (f *fakeDBTrail) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/auth/login", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["username"] != "admin" || body["password"] != f.password {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		f.logins.Add(1)
		http.SetCookie(w, &http.Cookie{Name: "bintrail_session", Value: "s1"})
		w.WriteHeader(http.StatusOK)
	})
	authed := func(r *http.Request) bool {
		c, err := r.Cookie("bintrail_session")
		return err == nil && c.Value == "s1"
	}
	mux.HandleFunc("GET /api/servers", func(w http.ResponseWriter, r *http.Request) {
		if !authed(r) || f.expire.Swap(false) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"servers": f.servers})
	})
	mux.HandleFunc("GET /api/servers/{id}/monitor", func(w http.ResponseWriter, r *http.Request) {
		if !authed(r) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"monitor": map[string]string{"state": "running", "since": "2026-12-16T10:00:00Z"}})
	})
	return mux
}

type harness struct {
	ev  *fakeEverest
	dt  *fakeDBTrail
	srv *server
}

func newHarness(t *testing.T, provider string) *harness {
	t.Helper()
	h := &harness{
		ev: &fakeEverest{provider: provider, token: "tok", conn: map[string]string{
			"host": "db-haproxy.ns.svc.cluster.local", "port": "3306", "username": "root", "password": "secret-pw",
		}},
		dt: &fakeDBTrail{password: "web-pw", servers: []dbtrailServer{
			{ID: "id1", Name: "shop", HasSource: true, SourceHost: "db-haproxy.ns.svc"},
		}},
	}
	es := httptest.NewServer(h.ev.handler())
	t.Cleanup(es.Close)
	ds := httptest.NewServer(h.dt.handler())
	t.Cleanup(ds.Close)
	h.srv = &server{
		everest:     newEverestClient(es.URL),
		dbtrail:     newDBTrailClient(ds.URL, "admin", "web-pw"),
		family:      familyMySQL,
		namespace:   "dbtrail",
		portHost:    "dbtrail-mysql",
		publication: "bintrail_pub",
		probeMySQL: func(context.Context, *connection) (map[string]string, error) {
			return goodMySQL(), nil
		},
		probePostgres: func(context.Context, *connection, string) (map[string]string, bool, []string, error) {
			return goodPG(), true, nil, nil
		},
	}
	return h
}

func (h *harness) status(t *testing.T, query, token string) (int, statusResponse, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/status?"+query, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	var resp statusResponse
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v: %s", err, rec.Body)
		}
	}
	return rec.Code, resp, rec.Body.String()
}

func TestStatusRegisteredAndReady(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	code, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	if !resp.Supported || resp.Family != familyMySQL || !resp.Capture.Checked || !resp.Capture.Ready {
		t.Fatalf("capture: %+v", resp)
	}
	d := resp.DBTrail
	if !d.Configured || !d.Registered || d.Server == nil || d.Server.Name != "shop" || d.Server.State != "running" {
		t.Fatalf("dbtrail: %+v", d)
	}
	if d.PortLine != "kubectl -n dbtrail run client --rm -it --image=mysql:8.4.9 -- mysql -h dbtrail-mysql -P 3309 -u shop -p" {
		t.Errorf("port line: %s", d.PortLine)
	}
	for _, secret := range []string{"secret-pw", "web-pw"} {
		if strings.Contains(body, secret) {
			t.Errorf("the answer carries a password: %s", body)
		}
	}
}

func TestStatusSessionReused(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	for i := 0; i < 3; i++ {
		if code, _, body := h.status(t, "namespace=ns&instance=db", "tok"); code != http.StatusOK {
			t.Fatalf("code %d: %s", code, body)
		}
	}
	if n := h.dt.logins.Load(); n != 1 {
		t.Errorf("logins = %d, want 1", n)
	}
	h.dt.expire.Store(true)
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if !resp.DBTrail.Registered {
		t.Fatalf("after the session expired: %+v", resp.DBTrail)
	}
	if n := h.dt.logins.Load(); n != 2 {
		t.Errorf("logins = %d, want 2", n)
	}
}

func TestStatusNotRegistered(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.servers = []dbtrailServer{{ID: "x", Name: "elsewhere", HasSource: true, SourceHost: "other-haproxy.ns"}}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if resp.DBTrail.Registered || resp.DBTrail.Server != nil || resp.DBTrail.PortLine != "" || resp.DBTrail.Error != "" {
		t.Fatalf("dbtrail: %+v", resp.DBTrail)
	}
}

func TestStatusUnsupportedProvider(t *testing.T) {
	h := newHarness(t, "valkey")
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if resp.Supported || resp.Family != "" || resp.Capture.Checked || resp.DBTrail.Configured {
		t.Fatalf("valkey: %+v", resp)
	}
	if resp.Capture.Checks == nil {
		t.Error("checks is null, want []")
	}
}

func TestStatusOtherFamily(t *testing.T) {
	h := newHarness(t, "provider-cloudnative-pg")
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if !resp.Capture.Checked || !resp.DBTrail.OtherFamily || resp.DBTrail.Registered {
		t.Fatalf("postgres against a MySQL DBTrail: %+v", resp)
	}
}

func TestStatusNoConnectionPermission(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.ev.connStatus = http.StatusForbidden
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if resp.Capture.Checked || !strings.Contains(resp.Capture.Reason, "may not read") {
		t.Fatalf("capture: %+v", resp.Capture)
	}
	if resp.DBTrail.Registered || resp.DBTrail.Error == "" {
		t.Fatalf("dbtrail: %+v", resp.DBTrail)
	}
}

func TestStatusProbeFails(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.srv.probeMySQL = func(context.Context, *connection) (map[string]string, error) {
		return nil, errors.New("dial tcp: i/o timeout")
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if resp.Capture.Checked || resp.Capture.Ready || !strings.Contains(resp.Capture.Reason, "i/o timeout") {
		t.Fatalf("capture: %+v", resp.Capture)
	}
}

func TestStatusDBTrailLoginRefused(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.password = "changed"
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if resp.DBTrail.Registered || !strings.Contains(resp.DBTrail.Error, "refused") {
		t.Fatalf("dbtrail: %+v", resp.DBTrail)
	}
}

func TestStatusNoDBTrailConfigured(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.srv.dbtrail = nil
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if resp.DBTrail.Configured || resp.DBTrail.Registered || !resp.Capture.Checked {
		t.Fatalf("no DBTrail: %+v", resp)
	}
}

func TestStatusRefusals(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	cases := []struct {
		query, token string
		code         int
	}{
		{"namespace=ns&instance=db", "", http.StatusUnauthorized},
		{"namespace=ns&instance=db", "wrong", http.StatusUnauthorized},
		{"namespace=NS&instance=db", "tok", http.StatusBadRequest},
		{"namespace=ns&instance=", "tok", http.StatusBadRequest},
		{"namespace=ns&instance=db/../x", "tok", http.StatusBadRequest},
		{"k8sCluster=a_b&namespace=ns&instance=db", "tok", http.StatusBadRequest},
		{"namespace=ns&instance=gone", "tok", http.StatusNotFound},
	}
	for _, tc := range cases {
		if code, _, body := h.status(t, tc.query, tc.token); code != tc.code {
			t.Errorf("%s (token %q): code %d, want %d: %s", tc.query, tc.token, code, tc.code, body)
		}
	}
}

func TestStatusPostgres(t *testing.T) {
	h := newHarness(t, "provider-percona-postgresql")
	h.srv.family = familyPostgres
	h.srv.portHost = "dbtrail-postgres"
	h.ev.conn = map[string]string{"host": "pg-primary.ns.svc", "port": "5432", "username": "postgres", "password": "pw", "database": "shop"}
	h.dt.servers = []dbtrailServer{{ID: "p1", Name: "shop", HasSource: true, SourceHost: "pg-primary.ns.svc.cluster.local", SourcePort: "5432"}}
	var gotPub string
	h.srv.probePostgres = func(_ context.Context, _ *connection, pub string) (map[string]string, bool, []string, error) {
		gotPub = pub
		v := goodPG()
		v["wal_level"] = "replica"
		return v, true, []string{"public.orders"}, nil
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if gotPub != "bintrail_pub" || resp.Capture.Database != "shop" || resp.Capture.Ready {
		t.Fatalf("capture: pub %q %+v", gotPub, resp.Capture)
	}
	if !strings.Contains(resp.DBTrail.PortLine, "dbname=shop user=dbtrail_connect") {
		t.Errorf("port line: %s", resp.DBTrail.PortLine)
	}
}

func TestBundleNotBuilt(t *testing.T) {
	rec := httptest.NewRecorder()
	newMux(&server{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/main.js", nil))
	if rec.Code != http.StatusOK && rec.Code != http.StatusNotFound {
		t.Fatalf("code %d", rec.Code)
	}
}

func TestConfig(t *testing.T) {
	t.Setenv("DBTRAIL_URL", "http://dbtrail.dbtrail.svc:8090")
	t.Setenv("DBTRAIL_PASSWORD", "")
	if _, err := config(); err == nil {
		t.Error("a DBTrail URL with no password was accepted")
	}
	t.Setenv("DBTRAIL_PASSWORD", "pw")
	t.Setenv("DBTRAIL_FAMILY", "oracle")
	if _, err := config(); err == nil {
		t.Error("family oracle accepted")
	}
	t.Setenv("DBTRAIL_FAMILY", "postgres")
	t.Setenv("DBTRAIL_PUBLICATION", "pub; drop")
	if _, err := config(); err == nil {
		t.Error("a publication name with a semicolon accepted")
	}
	t.Setenv("DBTRAIL_PUBLICATION", "")
	s, err := config()
	if err != nil || s.publication != "bintrail_pub" || s.dbtrail == nil || s.dbtrail.user != "admin" {
		t.Fatalf("config: %v %+v", err, s)
	}
}

func TestStatusCAThatDoesNotVerify(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.ev.conn["ca.crt"] = "-----BEGIN CERTIFICATE-----"
	var gotCA string
	h.srv.probeMySQL = func(_ context.Context, c *connection) (map[string]string, error) {
		gotCA = c.CA
		if c.CA != "" {
			return nil, errors.New("tls: failed to verify certificate: x509: certificate signed by unknown authority (possibly because of \"crypto/rsa: verification error\")")
		}
		return goodMySQL(), nil
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if gotCA == "" || resp.Capture.Checked || !strings.Contains(resp.Capture.Reason, "does not verify") || !strings.Contains(resp.Capture.Reason, "databaseTLS: encrypt") {
		t.Fatalf("verify: CA %q, capture %+v", gotCA, resp.Capture)
	}

	h.srv.skipCAVerify = true
	_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
	if gotCA != "" || !resp.Capture.Checked || !resp.Capture.Ready {
		t.Fatalf("encrypt: CA %q, capture %+v", gotCA, resp.Capture)
	}
}

func TestProbeFailureWords(t *testing.T) {
	timeout := errors.New("dial tcp 10.0.0.1:3306: i/o timeout")
	if got := probeFailure(timeout, true); !strings.HasPrefix(got, "its settings could not be read: ") {
		t.Errorf("timeout with a CA: %q", got)
	}
	cert := errors.New("x509: certificate signed by unknown authority")
	if got := probeFailure(cert, false); !strings.HasPrefix(got, "its settings could not be read: ") {
		t.Errorf("cert error with no CA given: %q", got)
	}
	if got := probeFailure(cert, true); !strings.Contains(got, "does not verify") {
		t.Errorf("cert error with a CA: %q", got)
	}
}

func TestConfigDatabaseTLS(t *testing.T) {
	for _, tc := range []struct {
		v    string
		skip bool
		ok   bool
	}{{"", false, true}, {"verify", false, true}, {"encrypt", true, true}, {"off", false, false}} {
		t.Setenv("DBTRAIL_DB_TLS", tc.v)
		s, err := config()
		if (err == nil) != tc.ok {
			t.Errorf("%q: err %v", tc.v, err)
			continue
		}
		if err == nil && s.skipCAVerify != tc.skip {
			t.Errorf("%q: skip %v", tc.v, s.skipCAVerify)
		}
	}
}
