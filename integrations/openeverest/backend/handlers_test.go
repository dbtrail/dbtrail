package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

// probeFailure is probeFailureDetail on one line, as the log has it.
func probeFailure(err error, verifying bool, password string) string {
	return probeFailureJoin(probeFailureDetail(err, verifying, password))
}

// fakeEverest answers the two Everest API calls for instance db in ns, in
// cluster ("main" when empty).
type fakeEverest struct {
	provider   string
	connStatus int
	conn       map[string]string
	token      string
	cluster    string
	// components, when set, is sent as the instance's spec.components.
	components any
	// instStatus, when set, is the instance's answer.
	instStatus int
	// perms is the whole answer to GET /v1/permissions (every action on every
	// instance when empty), permStatus its status when set.
	perms      string
	permStatus int
	// review is the whole answer to POST /v1/self-access-reviews and
	// reviewStatus its status when set. With neither the route does not
	// exist, as on OpenEverest 2.0.0-alpha.1, and permsAsked counts the
	// requests for the list of permissions.
	review       string
	reviewStatus int
	reviewAsked  atomic.Value
	permsAsked   atomic.Int32
	// seen is the token of the last request that reached it.
	seen atomic.Value
}

func (f *fakeEverest) handler() http.Handler {
	mux := http.NewServeMux()
	ok := func(w http.ResponseWriter, r *http.Request) bool {
		cluster := f.cluster
		if cluster == "" {
			cluster = "main"
		}
		if r.PathValue("cluster") != cluster {
			w.WriteHeader(http.StatusNotFound)
			return false
		}
		f.seen.Store(r.Header.Get("Authorization"))
		if r.Header.Get("Authorization") != "Bearer "+f.token {
			w.WriteHeader(http.StatusUnauthorized)
			return false
		}
		return true
	}
	mux.HandleFunc("POST /v1/self-access-reviews", func(w http.ResponseWriter, r *http.Request) {
		if f.review == "" && f.reviewStatus == 0 {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"no matching operation was found"}`))
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+f.token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		asked, _ := io.ReadAll(r.Body)
		f.reviewAsked.Store(string(asked))
		if f.reviewStatus != 0 {
			w.WriteHeader(f.reviewStatus)
		}
		_, _ = w.Write([]byte(f.review))
	})
	mux.HandleFunc("GET /v1/permissions", func(w http.ResponseWriter, r *http.Request) {
		f.permsAsked.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+f.token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if f.permStatus != 0 {
			w.WriteHeader(f.permStatus)
		}
		if f.perms == "" {
			_, _ = w.Write([]byte(`{"enabled":true,"permissions":[["alice","instances","*","*/*/*"]]}`))
			return
		}
		_, _ = w.Write([]byte(f.perms))
	})
	mux.HandleFunc("GET /v1/clusters/{cluster}/namespaces/ns/instances/db", func(w http.ResponseWriter, r *http.Request) {
		if !ok(w, r) {
			return
		}
		if f.instStatus != 0 {
			w.WriteHeader(f.instStatus)
			return
		}
		spec := map[string]any{"providerRef": map[string]any{"name": f.provider}}
		if f.components != nil {
			spec["components"] = f.components
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"spec": spec})
	})
	mux.HandleFunc("GET /v1/clusters/{cluster}/namespaces/ns/instances/db/connection", func(w http.ResponseWriter, r *http.Request) {
		if !ok(w, r) {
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

// fakeDBTrail is DBTrail's web interface as its two tokens see it: the
// monitoring token may GET the servers and a monitor, the history token the
// servers, the events and POST /api/recover (DBTrail's own lists are longer;
// these are what the plugin may send with each). Anything else is misuse.
type fakeDBTrail struct {
	token string
	// historyToken is DBTrail's history token ("" when it has none).
	historyToken string
	servers      []dbtrailServer
	requests     atomic.Int32
	monitorDown  bool
	// sqlPortOn, when set, is the answer's sql_port_on: any JSON value.
	sqlPortOn any
	// baselineRaw and firstRunRaw, when set, are the whole answers to GET
	// /api/servers/{id}/baseline and /first-run; baselineStatus and
	// firstRunStatus, when set, the status they answer with instead. With
	// none set, the baseline answers a read that succeeded.
	baselineRaw, firstRunRaw, copyJobsRaw          string
	baselineStatus, firstRunStatus, copyJobsStatus int
	baselineCalls, firstRunCalls, copyJobsCalls    atomic.Int32
	// baselineHang, firstRunHang and copyJobsHang: the route never answers
	// (until the plugin gives up on it). baselineDelay: the baseline route
	// answers after that long.
	baselineHang, firstRunHang, copyJobsHang bool
	baselineDelay                            time.Duration
	// misuse records a request the plugin must never send: a cookie, a
	// login, a token on a route it may not call.
	misuse atomic.Value
	history
}

// history is the fake's change history, and what the plugin asked of it.
type history struct {
	mu sync.Mutex
	// events by server id; the key "" is what DBTrail answers without
	// X-Bintrail-Server (its default server).
	events map[string][]map[string]any
	// eventsRaw, when set, is the whole answer to GET /api/events.
	eventsRaw string
	// status, when set, is the answer to every history request, with msg.
	status int
	msg    string
	// recoverFail is an event whose recover answers 500, recoverEmpty one
	// DBTrail no longer finds, recoverCascade one that cascaded.
	recoverFail, recoverEmpty, recoverCascade string
	// recoverRaw is the whole answer to the recover of an event.
	recoverRaw map[string]string

	calls []historyCall
}

// historyCall is one history request the plugin sent.
type historyCall struct {
	method, path, server string
	hasServer            bool
	query                url.Values
	body                 map[string]any
}

func (h *history) record(r *http.Request) historyCall {
	c := historyCall{method: r.Method, path: r.URL.Path, query: r.URL.Query()}
	c.server = r.Header.Get("X-Bintrail-Server")
	_, c.hasServer = r.Header["X-Bintrail-Server"]
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&c.body)
	}
	h.mu.Lock()
	h.calls = append(h.calls, c)
	h.mu.Unlock()
	return c
}

func (h *history) seen() []historyCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.calls)
}

func (f *fakeDBTrail) handler() http.Handler {
	mux := http.NewServeMux()
	monitoringRoutes := []string{"GET /api/servers", "GET /api/servers/{}/monitor", "GET /api/servers/{}/baseline", "GET /api/servers/{}/first-run", "GET /api/servers/{}/copy-jobs"}
	historyRoutes := []string{"GET /api/servers", "GET /api/events", "POST /api/recover"}
	routeOf := func(r *http.Request) string {
		p := r.URL.Path
		for _, tail := range []string{"/monitor", "/baseline", "/first-run", "/copy-jobs"} {
			if strings.HasPrefix(p, "/api/servers/") && strings.HasSuffix(p, tail) {
				p = "/api/servers/{}" + tail
			}
		}
		return r.Method + " " + p
	}
	authed := func(w http.ResponseWriter, r *http.Request) bool {
		f.requests.Add(1)
		if len(r.Cookies()) > 0 {
			f.misuse.Store(r.Method + " " + r.URL.Path + " cookies=" + fmt.Sprint(len(r.Cookies())))
		}
		auth := r.Header.Get("Authorization")
		var allowed []string
		switch {
		case auth == "Bearer "+f.token:
			allowed = monitoringRoutes
		case f.historyToken != "" && auth == "Bearer "+f.historyToken:
			allowed = historyRoutes
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized: missing or invalid token"}`))
			return false
		}
		if !slices.Contains(allowed, routeOf(r)) {
			f.misuse.Store("a token on " + routeOf(r))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"forbidden"}`))
			return false
		}
		return true
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		f.misuse.Store("unknown route " + r.Method + " " + r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	})
	mux.HandleFunc("/api/auth/login", func(w http.ResponseWriter, r *http.Request) {
		f.misuse.Store("login " + r.Method)
		w.WriteHeader(http.StatusForbidden)
	})
	historyAnswer := func(w http.ResponseWriter, r *http.Request) (historyCall, bool) {
		if !authed(w, r) {
			return historyCall{}, false
		}
		c := f.history.record(r)
		f.history.mu.Lock()
		status, msg := f.history.status, f.history.msg
		_, known := f.history.events[c.server]
		f.history.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if status != 0 {
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
			return c, false
		}
		if c.server != "" && !known {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"unknown server"}`))
			return c, false
		}
		return c, true
	}
	mux.HandleFunc("/api/events", func(w http.ResponseWriter, r *http.Request) {
		c, ok := historyAnswer(w, r)
		if !ok {
			return
		}
		f.history.mu.Lock()
		raw, rows := f.history.eventsRaw, f.history.events[c.server]
		f.history.mu.Unlock()
		if raw != "" {
			_, _ = w.Write([]byte(raw))
			return
		}
		if rows == nil {
			rows = []map[string]any{}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"events": rows, "has_more": false, "warnings": []string{"a warning from DBTrail"}})
	})
	mux.HandleFunc("/api/recover", func(w http.ResponseWriter, r *http.Request) {
		c, ok := historyAnswer(w, r)
		if !ok {
			return
		}
		ev, _ := c.body["event"].(string)
		f.history.mu.Lock()
		fail, empty, cascade := f.history.recoverFail, f.history.recoverEmpty, f.history.recoverCascade
		raw, rawSet := f.history.recoverRaw[ev]
		f.history.mu.Unlock()
		if rawSet {
			_, _ = w.Write([]byte(raw))
			return
		}
		if ev != "" && ev == fail {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"the index is down"}`))
			return
		}
		if ev != "" && ev == empty {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sql": "-- No events matched the specified criteria.\n", "statement_count": 0, "row_count": 0,
				"warnings": []string{"The selected event was not found."},
			})
			return
		}
		if ev != "" && ev == cascade {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sql": "BEGIN;\nCOMMIT;\n", "statement_count": 4, "row_count": 1,
				"cascade_detected": true, "victim_count": 2, "set_null_count": 1, "key_restore_count": 0,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"sql":             "BEGIN;\n-- undo of " + ev + " on server " + c.server + "\nCOMMIT;\n",
			"statement_count": 1, "row_count": 1, "warnings": []string{"check it"},
		})
	})
	mux.HandleFunc("/api/servers", func(w http.ResponseWriter, r *http.Request) {
		if !authed(w, r) {
			return
		}
		out := map[string]any{"servers": f.servers}
		if f.sqlPortOn != nil {
			out["sql_port_on"] = f.sqlPortOn
		}
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("/api/servers/{id}/monitor", func(w http.ResponseWriter, r *http.Request) {
		if !authed(w, r) {
			return
		}
		if f.monitorDown {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"monitor": map[string]string{"state": "running", "since": "2026-12-16T10:00:00Z"}})
	})
	answer := func(w http.ResponseWriter, status int, raw, def string) {
		w.Header().Set("Content-Type", "application/json")
		if status != 0 {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"error":"refused by the fake"}`))
			return
		}
		if raw == "" {
			raw = def
		}
		_, _ = w.Write([]byte(raw))
	}
	mux.HandleFunc("/api/servers/{id}/baseline", func(w http.ResponseWriter, r *http.Request) {
		if !authed(w, r) {
			return
		}
		f.baselineCalls.Add(1)
		if f.baselineDelay > 0 {
			time.Sleep(f.baselineDelay)
		}
		if f.baselineHang {
			<-r.Context().Done()
			return
		}
		answer(w, f.baselineStatus, f.baselineRaw, baselineSucceeded)
	})
	mux.HandleFunc("/api/servers/{id}/first-run", func(w http.ResponseWriter, r *http.Request) {
		if !authed(w, r) {
			return
		}
		f.firstRunCalls.Add(1)
		if f.firstRunHang {
			<-r.Context().Done()
			return
		}
		answer(w, f.firstRunStatus, f.firstRunRaw, firstRunWaiting)
	})
	mux.HandleFunc("/api/servers/{id}/copy-jobs", func(w http.ResponseWriter, r *http.Request) {
		if !authed(w, r) {
			return
		}
		f.copyJobsCalls.Add(1)
		if f.copyJobsHang {
			<-r.Context().Done()
			return
		}
		answer(w, f.copyJobsStatus, f.copyJobsRaw, `{"jobs":[],"cap":40}`)
	})
	return mux
}

// checkNoMisuse fails t when the plugin sent DBTrail anything but a GET
// with its token.
func (f *fakeDBTrail) checkNoMisuse(t *testing.T) {
	t.Helper()
	if m := f.misuse.Load(); m != nil {
		t.Errorf("the plugin sent DBTrail %v", m)
	}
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
			"host": "db-haproxy.ns.svc.cluster.local", "port": "3306", "username": "root", "password": "secret-pw", "ca.crt": "published-ca",
		}},
		dt: &fakeDBTrail{token: "mon-tok-1234", historyToken: "hist-tok-5678", servers: []dbtrailServer{
			{ID: "id1", Name: "shop", HasSource: true, SourceHost: "db-haproxy.ns.svc"},
		}},
	}
	h.dt.history.events = map[string][]map[string]any{
		"id1": {},
		// DBTrail's default server: what it answers without the header.
		"": {{"event_id": 9, "schema_name": "default_server", "table_name": "t", "event_type": "INSERT", "anchor": "2026-12-19T10:00:00Z|9"}},
	}
	t.Cleanup(func() { h.dt.checkNoMisuse(t) })
	es := httptest.NewServer(h.ev.handler())
	t.Cleanup(es.Close)
	ds := httptest.NewServer(h.dt.handler())
	t.Cleanup(ds.Close)
	h.srv = &server{
		everest:     newEverestClient(es.URL),
		dbtrail:     newDBTrailClient(ds.URL, "mon-tok-1234"),
		history:     newHistoryClient(ds.URL, "hist-tok-5678"),
		family:      familyMySQL,
		namespace:   "dbtrail",
		portHost:    "dbtrail-mysql",
		publication: "bintrail_pub",
		k8sCluster:  "main",
		probeMySQL: func(context.Context, *connection, bool) (map[string]string, error) {
			return goodMySQL(), nil
		},
		probePostgres: func(context.Context, *connection, string, bool) (pgProbe, error) {
			return pgProbe{vars: goodPG(), pubExists: true, pubTables: 1}, nil
		},
		listDatabases: func(context.Context, *connection, bool, string) ([]string, error) {
			return []string{"shop"}, nil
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
	if d.PortLine != "kubectl -n dbtrail run client --rm -it --quiet --image=mysql:8.4.9 -- mysql -h dbtrail-mysql -P 3309 -u shop -p" {
		t.Errorf("port line: %s", d.PortLine)
	}
	for _, secret := range []string{"secret-pw", "mon-tok-1234"} {
		if strings.Contains(body, secret) {
			t.Errorf("the answer carries a password: %s", body)
		}
	}
}

// Each answer costs DBTrail GETs with the token only (the servers, the
// matched one's monitor and its copy), and nothing else: no login, no cookie.
func TestStatusTokenOnly(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	for i := 0; i < 3; i++ {
		if code, _, body := h.status(t, "namespace=ns&instance=db", "tok"); code != http.StatusOK {
			t.Fatalf("code %d: %s", code, body)
		}
	}
	// Three per answer: the servers, the matched one's monitor and the state
	// of its copy, which settles it here, so first-run is not asked.
	if n := h.dt.requests.Load(); n != 9 {
		t.Errorf("requests to DBTrail = %d, want 9", n)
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
	h.srv.probeMySQL = func(context.Context, *connection, bool) (map[string]string, error) {
		return nil, errors.New("dial tcp: i/o timeout")
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if resp.Capture.Checked || resp.Capture.Ready || !strings.Contains(resp.Capture.Reason, "i/o timeout") {
		t.Fatalf("capture: %+v", resp.Capture)
	}
}

// A token DBTrail refuses reaches the tab as the 401 advice, after one
// request: asking again with the same token cannot help.
func TestStatusDBTrailTokenRefused(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.token = "rotated"
	h.srv.dbtrail.namespace, h.srv.dbtrail.release = "dbtrail", "dbtrail"
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	d := resp.DBTrail
	if d.Registered || !strings.Contains(d.Error, "refused the plugin's monitoring token") {
		t.Fatalf("dbtrail: %+v", d)
	}
	for _, want := range []string{
		"kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.monitoring-token}' | base64 -d",
		"0.171.0 and earlier do not",
		"dbtrail.tokenSecret",
	} {
		if !strings.Contains(d.Error, want) {
			t.Errorf("the 401 advice lacks %q: %s", want, d.Error)
		}
	}
	if strings.Contains(body, "mon-tok-1234") {
		t.Errorf("the answer carries the token: %s", body)
	}
	if n := h.dt.requests.Load(); n != 1 {
		t.Errorf("requests to DBTrail = %d, want 1", n)
	}
	t.Logf("tab text: %s", d.Error)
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
	h.ev.conn = map[string]string{"host": "pg-primary.ns.svc", "port": "5432", "username": "postgres", "password": "pw", "database": "shop", "ca.crt": "published-ca"}
	h.dt.servers = []dbtrailServer{{ID: "p1", Name: "shop", HasSource: true, SourceHost: "pg-primary.ns.svc.cluster.local", SourcePort: "5432"}}
	var gotPub string
	h.srv.probePostgres = func(_ context.Context, _ *connection, pub string, _ bool) (pgProbe, error) {
		gotPub = pub
		v := goodPG()
		v["wal_level"] = "replica"
		return pgProbe{vars: v, pubExists: true, pubTables: 1, notFull: []string{"public.orders"}}, nil
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if gotPub != "bintrail_pub" || resp.Capture.Database != "shop" || resp.Capture.Ready {
		t.Fatalf("capture: pub %q %+v", gotPub, resp.Capture)
	}
	if !strings.Contains(resp.DBTrail.PortLine, "dbname=shop user=dbtrail_connect") {
		t.Errorf("port line: %s", resp.DBTrail.PortLine)
	}
}

// The bundle is served when the build put it in dist/, and 404 otherwise:
// exactly one of the two, by what is embedded.
func TestBundle(t *testing.T) {
	_, err := distFS.ReadFile("dist/main.js")
	want := http.StatusOK
	if err != nil {
		want = http.StatusNotFound
	}
	rec := httptest.NewRecorder()
	newMux(&server{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/main.js", nil))
	if rec.Code != want {
		t.Fatalf("code %d, want %d", rec.Code, want)
	}
}

func TestStatusAmbiguous(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.servers = []dbtrailServer{
		{ID: "a", Name: "shop", HasSource: true, SourceHost: "db-haproxy.ns.svc"},
		{ID: "b", Name: "shop-copy", HasSource: true, SourceHost: "db-haproxy.ns.svc.cluster.local", SourcePort: "3306"},
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	d := resp.DBTrail
	if !d.Registered || !d.Ambiguous || d.Server != nil || d.PortLine != "" || strings.Join(d.Candidates, ",") != "shop,shop-copy" {
		t.Fatalf("two servers: %+v", d)
	}
}

func TestStatusPostgresNarrowsByDatabase(t *testing.T) {
	h := newHarness(t, "provider-percona-postgresql")
	h.srv.family = familyPostgres
	h.ev.conn = map[string]string{"host": "pg-primary.ns.svc", "username": "postgres", "password": "pw", "database": "shop", "ca.crt": "published-ca"}
	h.dt.servers = []dbtrailServer{
		{ID: "o", Name: "other-db", HasSource: true, SourceHost: "pg-primary.ns.svc", SourceDatabase: "billing"},
		{ID: "s", Name: "shop", HasSource: true, SourceHost: "pg-primary.ns.svc", SourceDatabase: "shop"},
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; d.Ambiguous || d.Server == nil || d.Server.Name != "shop" {
		t.Fatalf("narrowed by database: %+v", d)
	}
}

func TestStatusUnqualifiedSavedHost(t *testing.T) {
	// DBTrail resolves a saved name with no namespace in its own namespace.
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.servers = []dbtrailServer{{ID: "x", Name: "dbtrail-local", HasSource: true, SourceHost: "db-haproxy"}}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if resp.DBTrail.Registered {
		t.Fatalf("a host in DBTrail's namespace matched the instance's: %+v", resp.DBTrail)
	}
	h.srv.namespace = "ns"
	_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; !d.Registered || d.Ambiguous || d.Server == nil {
		t.Fatalf("DBTrail in the instance's namespace: %+v", d)
	}
	h.srv.namespace = ""
	_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; !d.Registered || !d.Ambiguous || d.Server != nil {
		t.Fatalf("DBTrail's namespace unknown: %+v", d)
	}
}

func TestStatusOtherCluster(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.ev.cluster = "east"
	code, resp, body := h.status(t, "k8sCluster=east&namespace=ns&instance=db", "tok")
	if code != http.StatusOK {
		t.Fatalf("code %d: %s", code, body)
	}
	if d := resp.DBTrail; !d.OtherCluster || d.Registered || d.Server != nil || d.PortLine != "" {
		t.Fatalf("another cluster: %+v", d)
	}
	if !resp.Capture.Checked {
		t.Fatalf("the settings are still checked: %+v", resp.Capture)
	}
}

func TestStatusConcurrent(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	done := make(chan int, 8)
	for i := 0; i < 8; i++ {
		go func() {
			// The code is sent even if the request fails; h.status is not
			// used here, since a t.Fatalf in this goroutine would end it
			// before the send and leave the loop below waiting forever.
			code := -1
			defer func() { done <- code }()
			req := httptest.NewRequest(http.MethodGet, "/api/status?namespace=ns&instance=db", nil)
			req.Header.Set("Authorization", "Bearer tok")
			rec := httptest.NewRecorder()
			newMux(h.srv).ServeHTTP(rec, req)
			code = rec.Code
		}()
	}
	for i := 0; i < 8; i++ {
		if code := <-done; code != http.StatusOK {
			t.Errorf("code %d", code)
		}
	}
}

func TestStatusMonitorFails(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.monitorDown = true
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	d := resp.DBTrail
	if !d.Registered || d.Server == nil || d.Server.State != "unknown" || d.Error == "" {
		t.Fatalf("monitor down: %+v", d)
	}
}

// A driver error that carries the password must not reach the answer.
func TestStatusErrorKeepsPasswordOut(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.srv.probeMySQL = func(context.Context, *connection, bool) (map[string]string, error) {
		return nil, errors.New("Error 1045: Access denied for user 'root' using password secret-pw")
	}
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	if strings.Contains(body, "secret-pw") || !strings.Contains(resp.Capture.Reason, "[password]") {
		t.Fatalf("answer: %s", body)
	}
}

func TestStatusEmptyPublication(t *testing.T) {
	h := newHarness(t, "provider-percona-postgresql")
	h.srv.family = familyPostgres
	h.srv.probePostgres = func(context.Context, *connection, string, bool) (pgProbe, error) {
		return pgProbe{vars: goodPG(), pubExists: true, pubTables: 0}, nil
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if resp.Capture.Ready || !resp.Capture.Checked {
		t.Fatalf("empty publication: %+v", resp.Capture)
	}
}

func TestProbeFailureBadCA(t *testing.T) {
	for _, e := range []error{errBadCA, errNoCA} {
		// Said as is: no advice, no "could not be read" prefix.
		if got := probeFailure(fmt.Errorf("probe: %w", e), true, ""); got != "probe: "+e.Error() {
			t.Errorf("%v: %q", e, got)
		}
	}
}

func TestConfig(t *testing.T) {
	t.Setenv("DBTRAIL_URL", "http://dbtrail.dbtrail.svc:8090")
	t.Setenv("DBTRAIL_TOKEN", "")
	// The admin password of an older chart is no way in.
	t.Setenv("DBTRAIL_PASSWORD", "pw")
	if _, err := config(); err == nil || !strings.Contains(err.Error(), "DBTRAIL_TOKEN is empty") {
		t.Errorf("a DBTrail URL with no token: %v", err)
	}
	t.Setenv("DBTRAIL_TOKEN", "tok")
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
	if err != nil || s.publication != "bintrail_pub" || s.dbtrail == nil || s.dbtrail.token != "tok" || s.k8sCluster != "main" {
		t.Fatalf("config: %v %+v", err, s)
	}
	// The 401 advice names DBTrail's namespace and release, read from the URL.
	if s.dbtrail.namespace != "dbtrail" || s.dbtrail.release != "dbtrail" {
		t.Errorf("namespace %q release %q", s.dbtrail.namespace, s.dbtrail.release)
	}
	t.Setenv("DBTRAIL_K8S_CLUSTER", "east")
	if s, err := config(); err != nil || s.k8sCluster != "east" {
		t.Fatalf("cluster: %v %+v", err, s)
	}
	for _, bad := range []string{"http://admin:pw@dbtrail.dbtrail.svc:8090", "dbtrail.dbtrail.svc:8090", "ftp://dbtrail"} {
		t.Setenv("DBTRAIL_URL", bad)
		if _, err := config(); err == nil {
			t.Errorf("DBTRAIL_URL %q accepted", bad)
		} else if strings.Contains(err.Error(), "pw@") {
			t.Errorf("the error repeats the URL's login: %v", err)
		}
	}
}

func TestStatusCAThatDoesNotVerify(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	var gotEncrypt bool
	h.srv.probeMySQL = func(_ context.Context, _ *connection, encrypt bool) (map[string]string, error) {
		gotEncrypt = encrypt
		if !encrypt {
			return nil, &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}
		}
		return goodMySQL(), nil
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if gotEncrypt || resp.Capture.Checked || !strings.Contains(resp.Capture.Reason, "does not verify") || !strings.Contains(resp.Capture.Reason, "databaseTLS: encrypt") {
		t.Fatalf("verify: encrypt %v, capture %+v", gotEncrypt, resp.Capture)
	}

	h.srv.skipCAVerify = true
	_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
	if !gotEncrypt || !resp.Capture.Checked || !resp.Capture.Ready {
		t.Fatalf("encrypt: encrypt %v, capture %+v", gotEncrypt, resp.Capture)
	}
}

// With no CA published and no encrypt, the checks do not connect at all.
func TestStatusNoCADoesNotConnect(t *testing.T) {
	for _, family := range []string{"percona-xtradb-cluster", "provider-cloudnative-pg"} {
		h := newHarness(t, family)
		delete(h.ev.conn, "ca.crt")
		called := false
		h.srv.probeMySQL = func(context.Context, *connection, bool) (map[string]string, error) {
			called = true
			return goodMySQL(), nil
		}
		h.srv.probePostgres = func(context.Context, *connection, string, bool) (pgProbe, error) {
			called = true
			return pgProbe{vars: goodPG(), pubExists: true, pubTables: 1}, nil
		}
		_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
		if called || resp.Capture.Checked || !strings.Contains(resp.Capture.Reason, "no CA certificate") || !strings.Contains(resp.Capture.Reason, "databaseTLS: encrypt") {
			t.Fatalf("%s: called %v, capture %+v", family, called, resp.Capture)
		}
		h.srv.skipCAVerify = true
		_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
		if !called || !resp.Capture.Checked {
			t.Fatalf("%s encrypt: called %v, capture %+v", family, called, resp.Capture)
		}
	}
}

func TestProbeFailureWords(t *testing.T) {
	timeout := errors.New("dial tcp 10.0.0.1:3306: i/o timeout")
	if got := probeFailure(timeout, true, ""); !strings.HasPrefix(got, "its settings could not be read: ") {
		t.Errorf("timeout with a CA: %q", got)
	}
	cert := fmt.Errorf("connect: %w", &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}})
	if got := probeFailure(cert, false, ""); !strings.HasPrefix(got, "its settings could not be read: ") {
		t.Errorf("cert error with no CA given: %q", got)
	}
	if got := probeFailure(cert, true, ""); !strings.Contains(got, "does not verify") {
		t.Errorf("cert error with a CA: %q", got)
	}
	host := fmt.Errorf("connect: %w", x509.HostnameError{Host: "db"})
	if got := probeFailure(host, true, ""); !strings.Contains(got, "does not verify") {
		t.Errorf("hostname error: %q", got)
	}
	// A server that asks for a client certificate: no advice to turn
	// verification off, which would not help.
	clientCert := fmt.Errorf("remote error: %w", tls.AlertError(116))
	if got := probeFailure(clientCert, true, ""); strings.Contains(got, "databaseTLS") {
		t.Errorf("client certificate required: %q", got)
	}
	// A message that only mentions certificates is not a verification failure.
	if got := probeFailure(errors.New("certificate required by server"), true, ""); strings.Contains(got, "databaseTLS") {
		t.Errorf("the word certificate: %q", got)
	}
	if got := probeFailure(fmt.Errorf("query: %w", context.DeadlineExceeded), true, ""); !strings.Contains(got, "did not answer within 5s") {
		t.Errorf("deadline: %q", got)
	}
}

func TestRedact(t *testing.T) {
	if got := redact(errors.New("denied for secret-pw here"), "secret-pw"); got != "denied for [password] here" {
		t.Errorf("long: %q", got)
	}
	short := redact(errors.New("Access denied for user 'root' (using password: YES) a"), "a")
	if strings.Contains(short, "Access denied") || !strings.Contains(short, "withheld because it could contain the password") {
		t.Errorf("short password: %q", short)
	}
	if got := redact(errors.New("no password in here"), "abc"); got != "no password in here" {
		t.Errorf("absent: %q", got)
	}
	if got := redact(errors.New("x"), ""); got != "x" {
		t.Errorf("empty: %q", got)
	}
}

// With a short password, only fields that cannot carry it are kept.
func TestSafeDetail(t *testing.T) {
	addr := &net.TCPAddr{IP: net.ParseIP("10.0.0.9"), Port: 3306}
	cases := []struct {
		err  error
		want string
	}{
		{&mysql.MySQLError{Number: 1045, Message: "denied with ab1"}, "server error 1045"},
		{fmt.Errorf("connect: %w", &pgconn.PgError{Code: "28P01", Message: "ab1"}), "SQLSTATE 28P01"},
		{fmt.Errorf("handshake for ab1: %w", tls.AlertError(116)), "TLS alert: "},
		{&net.OpError{Op: "dial", Net: "tcp", Addr: addr, Err: errors.New("ab1 refused")}, "could not reach 10.0.0.9:3306"},
		{errors.New("plain ab1"), ""},
	}
	for _, tc := range cases {
		got := redact(tc.err, "ab1")
		if strings.Contains(got, "ab1") {
			t.Errorf("%v: the password got through: %q", tc.err, got)
		}
		if tc.want != "" && !strings.Contains(got, "("+tc.want) {
			t.Errorf("%v: %q, want detail %q", tc.err, got, tc.want)
		}
	}
}

func TestStatusShortPasswordOut(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.ev.conn["password"] = "pw1"
	h.srv.probeMySQL = func(context.Context, *connection, bool) (map[string]string, error) {
		return nil, &mysql.MySQLError{Number: 1045, Message: "Access denied, pw1"}
	}
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	if strings.Contains(body, "pw1") || !strings.Contains(resp.Capture.Reason, "server error 1045") || !strings.Contains(resp.Capture.Reason, "withheld") {
		t.Fatalf("answer: %s", body)
	}
}

// pgx's refusals in encrypt mode get a message of their own, with what to do.
func TestProbeFailureEncryptRefusals(t *testing.T) {
	md5 := errors.New(`failed to connect: authentication method requirement "!password,!md5" failed: server requested md5 authentication`)
	if got := probeFailure(md5, false, ""); !strings.Contains(got, "move the role to SCRAM") || !strings.Contains(got, "databaseTLS: verify") {
		t.Errorf("md5: %q", got)
	}
	cb := errors.New("failed to connect: channel binding check failed: channel binding required but server did not authenticate using channel binding")
	if got := probeFailure(cb, false, ""); !strings.Contains(got, "pgBouncer") || !strings.Contains(got, "databaseTLS: verify") {
		t.Errorf("channel binding: %q", got)
	}
	// Verified, the same words are not taken for these refusals.
	if got := probeFailure(md5, true, ""); strings.Contains(got, "SCRAM") {
		t.Errorf("md5 under verify: %q", got)
	}
}

func TestStatusPluginOutOfTime(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.srv.probeMySQL = func(ctx context.Context, _ *connection, _ bool) (map[string]string, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	conn := &connection{Host: "db", CA: "x", Password: "longer-password"}
	v := h.srv.capture(ctx, instanceRef{k8sCluster: "main", namespace: "ns", name: "db"}, familyMySQL, "percona-xtradb-cluster", conn, false)
	if !strings.Contains(v.Reason, "plugin ran out") || strings.Contains(v.Reason, "database did not answer") {
		t.Fatalf("reason: %q", v.Reason)
	}

	// The Everest API, with the answer's own time already gone.
	done, cancel2 := context.WithCancel(context.Background())
	cancel2()
	_, err := h.srv.everest.getInstance(done, "tok", instanceRef{k8sCluster: "main", namespace: "ns", name: "db"})
	if err == nil || !strings.Contains(err.Error(), "plugin ran out") {
		t.Fatalf("everest: %v", err)
	}
}

func TestStatusPostgresOtherDatabases(t *testing.T) {
	for _, servers := range [][]dbtrailServer{
		{{ID: "o", Name: "billing", HasSource: true, SourceHost: "pg-primary.ns.svc", SourceDatabase: "billing"}},
		{
			{ID: "o", Name: "billing", HasSource: true, SourceHost: "pg-primary.ns.svc", SourceDatabase: "billing"},
			{ID: "p", Name: "audit", HasSource: true, SourceHost: "pg-primary.ns.svc", SourceDatabase: "audit"},
		},
	} {
		h := newHarness(t, "provider-percona-postgresql")
		h.srv.family = familyPostgres
		h.ev.conn = map[string]string{"host": "pg-primary.ns.svc", "username": "postgres", "password": "pw-long-enough", "database": "shop", "ca.crt": "published-ca"}
		h.dt.servers = servers
		_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
		if d := resp.DBTrail; d.Registered || d.Ambiguous || d.Server != nil {
			t.Fatalf("%d server(s) of other databases: %+v", len(servers), d)
		}

		// The control: the same servers plus one of this database match it.
		h.dt.servers = append(servers, dbtrailServer{ID: "s", Name: "shop", HasSource: true, SourceHost: "pg-primary.ns.svc", SourceDatabase: "shop"})
		_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
		if d := resp.DBTrail; !d.Registered || d.Ambiguous || d.Server == nil || d.Server.Name != "shop" {
			t.Fatalf("with a server of this database: %+v", d)
		}
	}
}

// With no database published, the checks ran in postgres, and the match
// uses the same database.
func TestStatusPostgresDefaultDatabase(t *testing.T) {
	h := newHarness(t, "provider-percona-postgresql")
	h.srv.family = familyPostgres
	h.ev.conn = map[string]string{"host": "pg-primary.ns.svc", "username": "postgres", "password": "pw-long-enough", "ca.crt": "published-ca"}
	h.dt.servers = []dbtrailServer{
		{ID: "o", Name: "billing", HasSource: true, SourceHost: "pg-primary.ns.svc", SourceDatabase: "billing"},
		{ID: "p", Name: "main-db", HasSource: true, SourceHost: "pg-primary.ns.svc", SourceDatabase: "postgres"},
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; d.Server == nil || d.Server.Name != "main-db" || resp.Capture.Database != "postgres" {
		t.Fatalf("default database: %+v / %+v", d, resp.Capture)
	}
}

func TestStatusEverestTimeout(t *testing.T) {
	old := everestRequestTimeout
	everestRequestTimeout = 100 * time.Millisecond
	t.Cleanup(func() { everestRequestTimeout = old })
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/connection") {
			time.Sleep(500 * time.Millisecond)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"spec": map[string]any{"providerRef": map[string]any{"name": "percona-xtradb-cluster"}}})
	}))
	t.Cleanup(slow.Close)
	h := newHarness(t, "percona-xtradb-cluster")
	h.srv.everest = newEverestClient(slow.URL)
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if !strings.Contains(resp.Capture.Reason, "did not answer within 100ms while reading its connection details") {
		t.Fatalf("reason: %q", resp.Capture.Reason)
	}
}

func TestServiceNamespace(t *testing.T) {
	cases := map[string]string{
		"dbtrail.dbtrail.svc.cluster.local": "dbtrail",
		"dbtrail.tools.svc":                 "tools",
		"dbtrail.tools":                     "tools",
		"DBTrail.Tools.svc.cluster.local.":  "tools",
		"dbtrail":                           "",
		"10.0.0.1":                          "",
		"dbtrail.example.com":               "",
		"a.b.c.d":                           "",
	}
	for host, want := range cases {
		if got := serviceNamespace(host); got != want {
			t.Errorf("serviceNamespace(%q) = %q, want %q", host, got, want)
		}
	}
	t.Setenv("DBTRAIL_URL", "http://dbtrail.tools.svc.cluster.local:8090")
	t.Setenv("DBTRAIL_TOKEN", "tok")
	t.Setenv("DBTRAIL_NAMESPACE", "")
	if s, err := config(); err != nil || s.namespace != "tools" {
		t.Fatalf("from the URL: %v %+v", err, s)
	}
	t.Setenv("DBTRAIL_NAMESPACE", "set")
	if s, err := config(); err != nil || s.namespace != "set" {
		t.Fatalf("explicit: %v %+v", err, s)
	}
	t.Setenv("DBTRAIL_NAMESPACE", "")
	t.Setenv("DBTRAIL_URL", "http://10.43.0.5:8090")
	t.Setenv("POD_NAMESPACE", "everest-system")
	if s, err := config(); err != nil || s.namespace != "" || s.release != "" {
		t.Fatalf("an IP: %v %+v", err, s)
	} else if cmd := s.dbtrail.readTokenCommand(); !strings.Contains(cmd, "get secret '<release>'") {
		// Not "10", the first part of the address.
		t.Errorf("the 401 command: %s", cmd)
	}
	// A bare Service name resolves in the plugin's own namespace.
	t.Setenv("DBTRAIL_URL", "http://dbtrail:8090")
	if s, err := config(); err != nil || s.namespace != "everest-system" {
		t.Fatalf("a bare Service name: %v %+v", err, s)
	}
	t.Setenv("DBTRAIL_URL", "http://dbtrail.example.com:8090")
	if s, err := config(); err != nil || s.namespace != "" {
		t.Fatalf("another domain: %v %+v", err, s)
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
