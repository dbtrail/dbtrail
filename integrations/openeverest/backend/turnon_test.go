package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// The Service name DBTrail takes, from every form a provider may publish.
func TestClusterServiceHost(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"db-haproxy", "db-haproxy.ns.svc"},
		{"db-haproxy.", "db-haproxy.ns.svc"},
		{"db-haproxy.ns", "db-haproxy.ns.svc"},
		{"db-haproxy.ns.", "db-haproxy.ns.svc"},
		{"db-haproxy.ns.svc", "db-haproxy.ns.svc"},
		{"db-haproxy.ns.svc.", "db-haproxy.ns.svc"},
		{"db-haproxy.ns.svc.cluster.local", "db-haproxy.ns.svc"},
		{"db-haproxy.ns.svc.cluster.local.", "db-haproxy.ns.svc"},
		{"  DB-HAProxy.NS.SVC.Cluster.Local. ", "db-haproxy.ns.svc"},
		// A Service that names another namespace itself keeps it.
		{"db-haproxy.other.svc", "db-haproxy.other.svc"},
	} {
		got, err := clusterServiceHost(c.in, "ns")
		if err != nil || got != c.want {
			t.Errorf("%q: %q %v, want %q", c.in, got, err, c.want)
		}
		// The status card compares the same way: what is registered matches
		// what is published.
		if normHost(got, "dbtrail") != normHost(c.in, "ns") {
			t.Errorf("%q: registered as %q, which the matching does not find", c.in, got)
		}
	}
	for _, in := range []string{
		"", "   ", ".", "10.0.0.7", "::1", "[::1]", "127.0.0.1", "db.example.com", "example.com", "a.b.svc.example.com",
		"db-haproxy.ns.svc:3306", "db haproxy", "-db.ns.svc", "db-.ns.svc", "a..svc", "db_x.ns.svc", "a.ns.svc,b.ns.svc",
		"a.b.ns.svc", "/var/run/mysqld.sock", "db.ns.svc..", strings.Repeat("a", 64) + ".ns.svc", "db@evil.ns.svc", "localhost.localdomain",
		"db.ns.svc.cluster", "db\n.ns.svc",
	} {
		if got, err := clusterServiceHost(in, "ns"); err == nil {
			t.Errorf("%q accepted as %q", in, got)
		}
	}
	// A bare name with no namespace to complete it names no Service.
	if got, err := clusterServiceHost("db", ""); err == nil {
		t.Errorf("a bare name with no namespace: %q", got)
	}
}

// The same names dbtrail server add gives a slot.
func TestSlotName(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"shop", "bintrail_shop"},
		{"My-Shop db", "bintrail_my_shop_db"},
		{"caf\u00e9", "bintrail_caf_"},
		{strings.Repeat("a", 100), "bintrail_" + strings.Repeat("a", 54)},
	} {
		if got := slotName(c.in); got != c.want || len(got) > 63 {
			t.Errorf("%q: %q, want %q", c.in, got, c.want)
		}
	}
}

func TestRegistrationToken(t *testing.T) {
	for _, c := range []struct {
		name, value string
		present     bool
		want, says  string
	}{
		{"not set", "", false, "", ""},
		{"set and empty", "", true, "", "is empty"},
		{"only spaces", " \n", true, "", "is empty"},
		{"trimmed", " reg-1\n", true, "reg-1", ""},
		{"a space inside", "re g", true, "", "one word"},
		{"not ASCII", "r\u00e9g", true, "", "one word"},
		{"the monitoring token", "mon", true, "", "same as the monitoring token"},
		{"the history token", "hist\n", true, "", "same as the history token"},
	} {
		got, problem := registrationToken(c.value, c.present, "mon", "hist")
		if got != c.want || (c.says == "") != (problem == "") || !strings.Contains(problem, c.says) {
			t.Errorf("%s: %q, %q", c.name, got, problem)
		}
	}
	// No history token set is not "the same" as an empty registration token.
	if _, problem := registrationToken("reg", true, "mon", ""); problem != "" {
		t.Errorf("no history token: %q", problem)
	}
}

// A registration token that cannot be used turns the button off and leaves
// the plugin running.
func TestConfigRegistrationToken(t *testing.T) {
	t.Setenv("DBTRAIL_URL", "http://dbtrail.dbns.svc:8090")
	t.Setenv("DBTRAIL_TOKEN", "mon")
	t.Setenv("DBTRAIL_FAMILY", "mysql")
	for _, c := range []struct {
		name, history, value string
		on                   bool
		says                 string
	}{
		{"good", "hist", "reg\n", true, ""},
		{"empty", "hist", "", false, "is empty"},
		{"same as history", "hist", "hist", false, "same as the history token"},
		// The history token itself is refused, and still counts.
		{"same as an unusable history token", "mon", "mon", false, "same as the monitoring token"},
	} {
		t.Setenv("DBTRAIL_HISTORY_TOKEN", c.history)
		t.Setenv("DBTRAIL_REGISTRATION_TOKEN", c.value)
		s, err := config()
		if err != nil {
			t.Fatalf("%s: the plugin did not start: %v", c.name, err)
		}
		if (s.registration != nil) != c.on || !strings.Contains(s.registrationProblem, c.says) || (c.says == "") != (s.registrationProblem == "") {
			t.Errorf("%s: on %v, problem %q", c.name, s.registration != nil, s.registrationProblem)
		}
		if s.registration != nil && (s.registration.namespace != "dbns" || s.registration.release != "dbtrail") {
			t.Errorf("%s: names %q %q", c.name, s.registration.namespace, s.registration.release)
		}
	}
	os.Unsetenv("DBTRAIL_REGISTRATION_TOKEN")
	if s, err := config(); err != nil || s.registration != nil || s.registrationProblem != "" {
		t.Errorf("not set: %v", err)
	}
	t.Setenv("DBTRAIL_REGISTRATION_TOKEN", "reg")
	t.Setenv("DBTRAIL_URL", "")
	if s, err := config(); err != nil || s.registration != nil || !strings.Contains(s.registrationProblem, "dbtrail.url") {
		t.Errorf("no url: %v", err)
	}
}

// registrationCore answers as DBTrail does to the monitoring and the
// registration token on the routes the plugin uses: the rules are those of
// internal/console/registration_token.go and servers_api.go, and the JSON is
// what a real daemon sent (see the raw fixtures below).
type registrationCore struct {
	mu      sync.Mutex
	servers []map[string]any
	states  map[string]map[string]any
	bodies  []map[string]any
	starts  []string
	misuse  []string
	lists   int

	// createStatus and createError, when set, answer every create.
	createStatus int
	createError  string
	// createDelay holds a create before it saves; createSaves makes one that
	// fails save the server first (an answer lost on the way).
	createDelay time.Duration
	createLost  bool
	// startRaw is the whole answer to a start, startStatus its status.
	startRaw    string
	startStatus int
	startDelay  time.Duration

	// reads are the servers a full read was started for, and routes the
	// bodies of PUT /api/servers/{id}/route, each "<id> <body>".
	reads  []string
	routes []string
	// readStatus and readError, when set, answer every start of a full read;
	// routeStatus and routeError every PUT of the route. readRunning: the
	// read DBTrail refuses with 409 is one that runs.
	readStatus int
	readError  string
	// readCode, routeOff: the "code" beside readError, and a saved yes
	// DBTrail's port still does not forward with.
	readCode    string
	routeOff    bool
	readRunning bool
	routeStatus int
	routeError  string
	// routeWarning is the capture_account_warning of a saved yes.
	routeWarning string
	// firstRun, when set, is the answer to every GET first-run, and
	// baselineGet the status of every GET baseline (403: full reads are off).
	firstRun    string
	baselineGet int
	// readRace: a start refused with 409 is of a read that began since the
	// plugin read the copy's state, so DBTrail says running from then on.
	readRace bool
}

const goodStart = `{"doctor":{"checks":[{"name":"Source MySQL connection","status":"pass"}],"passed":1,"failed":0,"warnings":0,"skipped":0,"optional":0},"started":true,"monitor":{"state":"pending"}}`

var registrationKeys = []string{"name", "flavor", "schemas", "no_archive", "local_copy", "source_host", "source_port",
	"source_user", "source_password", "source_database", "source_slot", "source_publication", "ssl_mode"}

func (c *registrationCore) handler() http.Handler {
	fail := func(w http.ResponseWriter, status int, msg string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
	}
	mux := http.NewServeMux()
	auth := func(token string, h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+token {
				fail(w, http.StatusUnauthorized, "unauthorized: missing or invalid token")
				return
			}
			h(w, r)
		}
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		c.misuse = append(c.misuse, r.Method+" "+r.URL.Path)
		c.mu.Unlock()
		fail(w, http.StatusForbidden, "forbidden")
	})
	mux.HandleFunc("GET /api/servers", auth("mon-tok-1234", func(w http.ResponseWriter, _ *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.lists++
		_ = json.NewEncoder(w).Encode(map[string]any{"servers": c.servers, "default_id": ""})
	}))
	mux.HandleFunc("GET /api/servers/{id}/monitor", auth("mon-tok-1234", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		st := c.states[r.PathValue("id")]
		if st == nil {
			st = map[string]any{"state": "stopped"}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"monitor": st})
	}))
	// A server added through the API has run no full read and has no copy.
	mux.HandleFunc("GET /api/servers/{id}/baseline", auth("mon-tok-1234", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.baselineGet != 0 {
			fail(w, c.baselineGet, "snapshot creation from the web interface is not enabled")
			return
		}
		if slices.Contains(c.reads, r.PathValue("id")) || c.readRunning {
			_, _ = w.Write([]byte(`{"baseline":{"state":"running"}}`))
			return
		}
		_, _ = w.Write([]byte(baselineIdle))
	}))
	mux.HandleFunc("GET /api/servers/{id}/first-run", auth("mon-tok-1234", func(w http.ResponseWriter, _ *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.firstRun != "" {
			_, _ = w.Write([]byte(c.firstRun))
			return
		}
		_, _ = w.Write([]byte(firstRunWaiting))
	}))
	mux.HandleFunc("GET /api/servers/{id}/copy-jobs", auth("mon-tok-1234", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"jobs":[]}`))
	}))
	// The two routes of internal/console that leave reports working: the
	// answers are those of handleBaselineTrigger and registrationCaptureAnswer.
	mux.HandleFunc("POST /api/servers/{id}/baseline", auth("reg-tok-9999", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.readStatus != 0 {
			c.readRunning = c.readRunning || c.readRace
			if c.readCode != "" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(c.readStatus)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": c.readError, "code": c.readCode})
				return
			}
			fail(w, c.readStatus, c.readError)
			return
		}
		if slices.Contains(c.reads, r.PathValue("id")) {
			fail(w, http.StatusConflict, "a baseline is already running for this server")
			return
		}
		c.reads = append(c.reads, r.PathValue("id"))
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"baseline":{"state":"running"}}`))
	}))
	mux.HandleFunc("PUT /api/servers/{id}/route", auth("reg-tok-9999", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		id := r.PathValue("id")
		c.mu.Lock()
		defer c.mu.Unlock()
		c.routes = append(c.routes, id+" "+string(raw))
		if string(raw) != `{"capture_account":true}` {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "the registration token sends PUT /api/servers/{id}/route with the body {\"capture_account\": true} and nothing else", "code": "registration_fields"})
			return
		}
		if c.routeStatus != 0 {
			fail(w, c.routeStatus, c.routeError)
			return
		}
		for _, s := range c.servers {
			if s["id"] == id {
				out := map[string]any{"id": id, "name": s["name"], "flavor": s["flavor"], "has_source": true, "forwarding": "capture_account"}
				if c.routeOff {
					out["forwarding"], out["forwarding_note"] = "off", "the source address is not one the port can forward with as the capture account"
				} else {
					delete(s, "pg_port_refused")
				}
				if c.routeWarning != "" {
					out["capture_account_warning"] = c.routeWarning
				}
				_ = json.NewEncoder(w).Encode(out)
				return
			}
		}
		fail(w, http.StatusNotFound, "unknown server")
	}))
	mux.HandleFunc("POST /api/servers", auth("reg-tok-9999", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			fail(w, http.StatusBadRequest, err.Error())
			return
		}
		c.mu.Lock()
		c.bodies = append(c.bodies, body)
		status, msg, delay, lost := c.createStatus, c.createError, c.createDelay, c.createLost
		c.mu.Unlock()
		for k := range body {
			if !slices.Contains(registrationKeys, k) {
				fail(w, http.StatusBadRequest, "the registration token does not set "+k)
				return
			}
		}
		if status != 0 {
			fail(w, status, msg)
			return
		}
		time.Sleep(delay)
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, s := range c.servers {
			if s["name"] == body["name"] {
				fail(w, http.StatusConflict, "a server with this name already exists")
				return
			}
		}
		s := map[string]any{"id": fmt.Sprintf("srv%d", len(c.servers)+1), "name": body["name"], "flavor": body["flavor"], "has_source": true,
			"source_host": body["source_host"], "source_port": body["source_port"], "monitor_state": "stopped"}
		if d, ok := body["source_database"]; ok {
			s["source_database"] = d
		}
		c.servers = append(c.servers, s)
		if lost {
			panic(http.ErrAbortHandler)
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(s)
	}))
	mux.HandleFunc("POST /api/servers/{id}/monitor/start", auth("reg-tok-9999", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		c.mu.Lock()
		c.starts = append(c.starts, id)
		raw, status, delay := c.startRaw, c.startStatus, c.startDelay
		if raw == "" {
			raw = goodStart
			c.states[id] = map[string]any{"state": "pending"}
		}
		c.mu.Unlock()
		time.Sleep(delay)
		if status != 0 {
			w.WriteHeader(status)
		}
		_, _ = w.Write([]byte(raw))
	}))
	return mux
}

func (c *registrationCore) counts() (servers, creates, starts int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.servers), len(c.bodies), len(c.starts)
}

// turnOnHarness is the plugin with a registration token, on a DBTrail with
// no server.
func turnOnHarness(t *testing.T, provider string) (*harness, *registrationCore) {
	t.Helper()
	h := newHarness(t, provider)
	c := &registrationCore{states: map[string]map[string]any{}}
	ts := httptest.NewServer(c.handler())
	t.Cleanup(ts.Close)
	t.Cleanup(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if len(c.misuse) > 0 {
			t.Errorf("the plugin sent DBTrail %v", c.misuse)
		}
	})
	h.srv.dbtrail = newDBTrailClient(ts.URL, "mon-tok-1234")
	h.srv.dbtrail.namespace, h.srv.dbtrail.release = "dbtrail", "dbtrail"
	h.srv.registration = newRegistrationClient(ts.URL, "reg-tok-9999")
	h.srv.registration.namespace, h.srv.registration.release = "dbtrail", "dbtrail"
	if providerFamily(provider) == familyPostgres {
		h.srv.family = familyPostgres
		h.ev.conn = map[string]string{"host": "db-primary.ns.svc", "port": "5432", "username": "postgres", "password": "pg-secret-pw", "database": "shop", "ca.crt": "published-ca"}
	}
	return h, c
}

func (h *harness) turnOn(t *testing.T, query, token, body string) (int, turnOnResponse, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/turn-on?"+query, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	var resp turnOnResponse
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v: %s", err, rec.Body)
		}
	}
	return rec.Code, resp, rec.Body.String()
}

// The body to DBTrail is built from the published connection and nothing
// the browser sends.
func TestTurnOnMySQL(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	code, resp, body := h.turnOn(t, instanceQuery+"&source_host=evil.ns.svc&name=evil", "tok", `{"source_host":"evil.ns.svc","dsn":"x","databases":["shop"]}`)
	if code != http.StatusOK || !resp.Started || !resp.Added || resp.AlreadyOn || resp.Server != "db.ns" || resp.State != "pending" {
		t.Fatalf("%d %s", code, body)
	}
	want := map[string]any{"name": "db.ns", "flavor": "mysql", "source_host": "db-haproxy.ns.svc", "source_port": "3306",
		"source_user": "root", "source_password": "secret-pw", "ssl_mode": "required", "schemas": "shop"}
	if len(c.bodies) != 1 || fmt.Sprint(c.bodies[0]) != fmt.Sprint(want) {
		t.Fatalf("sent %v, want %v", c.bodies, want)
	}
	if strings.Contains(body, "secret-pw") || strings.Contains(body, "reg-tok") {
		t.Errorf("a secret in the answer: %s", body)
	}
	// Pressed again: nothing is added or started.
	code, resp, body = h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != http.StatusOK || resp.Started || resp.Added || !resp.AlreadyOn || resp.State != "pending" {
		t.Fatalf("again: %d %s", code, body)
	}
	if servers, creates, starts := c.counts(); servers != 1 || creates != 1 || starts != 1 {
		t.Errorf("servers %d, creates %d, starts %d", servers, creates, starts)
	}
	// And the status card finds it.
	_, st, _ := h.status(t, instanceQuery, "tok")
	if !st.DBTrail.Registered || st.DBTrail.Server == nil || st.DBTrail.Server.Name != "db.ns" || st.DBTrail.Ambiguous {
		t.Errorf("status: %+v", st.DBTrail)
	}
}

func TestTurnOnMariaDBFlavor(t *testing.T) {
	h, c := turnOnHarness(t, "mariadb")
	h.ev.conn["host"] = "DB."
	delete(h.ev.conn, "port")
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != http.StatusOK {
		t.Fatalf("%d %s", code, body)
	}
	b := c.bodies[0]
	if b["flavor"] != "mariadb" || b["source_host"] != "db.ns.svc" || b["source_port"] != "3306" || b["ssl_mode"] != "required" {
		t.Errorf("sent %v", b)
	}
}

func TestTurnOnPostgres(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	h.ev.conn["host"] = "db-rw"
	h.ev.conn["database"] = "My-Shop"
	h.srv.publication = "shop_pub"
	code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != http.StatusOK || !resp.Started {
		t.Fatalf("%d %s", code, body)
	}
	want := map[string]any{"name": "db.ns", "flavor": "postgres", "source_host": "db-rw.ns.svc", "source_port": "5432", "source_user": "postgres",
		"source_password": "pg-secret-pw", "source_database": "My-Shop", "source_slot": "bintrail_my_shop", "source_publication": "shop_pub"}
	// ssl_mode is refused by DBTrail for PostgreSQL, so it must be absent.
	if fmt.Sprint(c.bodies[0]) != fmt.Sprint(want) {
		t.Fatalf("sent %v, want %v", c.bodies[0], want)
	}
	if _, resp, _ := h.turnOn(t, instanceQuery, "tok", pickShop); !resp.AlreadyOn {
		t.Error("the second press did not find the server")
	}
	if n, _, _ := c.counts(); n != 1 {
		t.Errorf("%d servers", n)
	}
}

// Behind pgBouncer the primary is registered, never the pooler.
func TestTurnOnPgBouncer(t *testing.T) {
	proxy := func(typ string, replicas any) map[string]any {
		return map[string]any{"proxy": map[string]any{"type": typ, "replicas": replicas}}
	}
	h, c := turnOnHarness(t, "provider-percona-postgresql")
	h.ev.conn["host"] = "db-pgbouncer.ns.svc"
	h.ev.components = proxy("pgbouncer", 1)
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != http.StatusOK {
		t.Fatalf("%d %s", code, body)
	}
	if got := c.bodies[0]["source_host"]; got != "db-primary.ns.svc" {
		t.Fatalf("registered %v", got)
	}
	if _, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop); !resp.AlreadyOn {
		t.Errorf("the second press did not find the primary: %s", body)
	}

	for _, tc := range []struct {
		name, provider, host string
		components           any
	}{
		{"components not readable", "provider-percona-postgresql", "db-pgbouncer.ns.svc", "text"},
		{"another proxy", "provider-percona-postgresql", "db-x.ns.svc", proxy("pgcat", 1)},
		{"replicas not readable", "provider-percona-postgresql", "db-pgbouncer.ns.svc", proxy("pgbouncer", "two")},
		{"says no proxy and publishes one", "provider-percona-postgresql", "db-pgbouncer.ns.svc", proxy("pgbouncer", 0)},
		{"CloudNativePG with a pooler", "provider-cloudnative-pg", "db-pooler.ns.svc", proxy("pgbouncer", 1)},
	} {
		h, c := turnOnHarness(t, tc.provider)
		h.ev.conn["host"] = tc.host
		h.ev.components = tc.components
		code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		if code != http.StatusUnprocessableEntity || !strings.Contains(body, "pooler") {
			t.Errorf("%s: %d %s", tc.name, code, body)
		}
		if _, creates, starts := c.counts(); creates+starts != 0 {
			t.Errorf("%s: DBTrail was asked", tc.name)
		}
		// The tab says it before the click, with the same words.
		_, st, _ := h.status(t, instanceQuery, "tok")
		if st.TurnOn.Refusal != errorOf(t, body) || st.TurnOn.Account != "" {
			t.Errorf("%s: status %+v, answer %s", tc.name, st.TurnOn, body)
		}
	}
	// A pooler with a name too long to have a Service for its primary.
	in := &instance{}
	in.Spec.Components = json.RawMessage(`{"proxy":{"type":"pgbouncer","replicas":1}}`)
	ref := instanceRef{k8sCluster: "main", namespace: "ns", name: strings.Repeat("a", 60)}
	if _, refusal := h.srv.registrationFor(ref, "provider-percona-postgresql", familyPostgres, in,
		&connection{Host: "x-pgbouncer.ns.svc", Username: "u", Password: "p", Database: "d"}); !strings.Contains(refusal, "primary") {
		t.Errorf("long name: %q", refusal)
	}
}

// HAProxy in front of MySQL is what DBTrail's docs register; another proxy
// is refused before DBTrail saves a server that may never record.
func TestTurnOnMySQLProxies(t *testing.T) {
	for _, tc := range []struct {
		name, host string
		components any
		ok         bool
	}{
		{"haproxy by name", "db-haproxy.ns.svc", nil, true},
		{"haproxy by name, components unreadable", "db-haproxy.ns.svc", "text", true},
		{"haproxy by type", "db.ns.svc", map[string]any{"proxy": map[string]any{"type": "HAProxy"}}, true},
		{"no proxy", "db-pxc.ns.svc", map[string]any{"engine": map[string]any{"replicas": 3}}, true},
		{"proxysql by name", "db-proxysql.ns.svc", nil, false},
		{"proxysql by type", "db.ns.svc", map[string]any{"proxy": map[string]any{"type": "proxysql", "replicas": 2}}, false},
		{"router by name", "db-router.ns.svc", nil, false},
		{"unknown type", "db.ns.svc", map[string]any{"proxy": map[string]any{"replicas": 2}}, false},
		{"unreadable", "db.ns.svc", []string{"x"}, false},
	} {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		h.ev.conn["host"] = tc.host
		h.ev.components = tc.components
		code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		_, creates, _ := c.counts()
		if tc.ok != (code == http.StatusOK) || tc.ok != (creates == 1) {
			t.Errorf("%s: %d %s (creates %d)", tc.name, code, body, creates)
		}
		if !tc.ok && !strings.Contains(body, "HAProxy") {
			t.Errorf("%s: %s", tc.name, body)
		}
	}
}

// What stops a click before DBTrail is asked to add anything.
func TestTurnOnRefusals(t *testing.T) {
	for _, tc := range []struct {
		name, provider, token, query string
		change                       func(h *harness)
		code                         int
		says                         string
	}{
		{"no session", "", "", "", nil, 401, "missing auth token"},
		{"bad session", "", "other", "", nil, 401, "sign in to OpenEverest again"},
		{"bad reference", "", "tok", "namespace=NS&instance=db", nil, 400, "invalid namespace"},
		{"may not read the connection", "", "tok", "", func(h *harness) { h.ev.connStatus = 403 }, 403, "you may not read this database's connection details"},
		{"unsupported kind", "valkey", "tok", "", nil, 404, "does not record this kind"},
		{"other family", "provider-cloudnative-pg", "tok", "", func(h *harness) { h.srv.family = familyMySQL }, 404, "different kind"},
		{"family not set", "", "tok", "", func(h *harness) { h.srv.family = "" }, 422, "dbtrail.family"},
		{"other cluster", "", "tok", "", func(h *harness) { h.srv.k8sCluster = "east" }, 404, "east"},
		{"no host", "", "tok", "", func(h *harness) { h.ev.conn["host"] = " " }, 422, "publishes no address"},
		{"no connection details yet", "", "tok", "", func(h *harness) { h.ev.connStatus = http.StatusNotFound }, 404, "found no connection details"},
		{"an IP", "", "tok", "", func(h *harness) { h.ev.conn["host"] = "10.1.2.3" }, 422, "service name inside the cluster"},
		{"another domain", "", "tok", "", func(h *harness) { h.ev.conn["host"] = "db.example.com" }, 422, "service name inside the cluster"},
		{"bad port", "", "tok", "", func(h *harness) { h.ev.conn["port"] = "33x" }, 422, "port"},
		{"port 0", "", "tok", "", func(h *harness) { h.ev.conn["port"] = "0" }, 422, "port"},
		{"no user", "", "tok", "", func(h *harness) { delete(h.ev.conn, "username") }, 422, "no user"},
		{"no password", "", "tok", "", func(h *harness) { delete(h.ev.conn, "password") }, 422, "no password"},
		{"no token", "", "tok", "", func(h *harness) { h.srv.registration = nil }, 503, "dbtrail.registrationTokenSecret"},
		{"no DBTrail", "", "tok", "", func(h *harness) { h.srv.dbtrail = nil }, 503, "dbtrail.url"},
	} {
		provider := tc.provider
		if provider == "" {
			provider = "percona-xtradb-cluster"
		}
		h, c := turnOnHarness(t, provider)
		if tc.change != nil {
			tc.change(h)
		}
		query := tc.query
		if query == "" {
			query = instanceQuery
		}
		code, _, body := h.turnOn(t, query, tc.token, pickShop)
		if code != tc.code || !strings.Contains(body, tc.says) {
			t.Errorf("%s: %d %s", tc.name, code, body)
		}
		c.mu.Lock()
		if len(c.bodies)+len(c.starts) != 0 || (tc.code == 403 && c.lists != 0) {
			t.Errorf("%s: DBTrail was called", tc.name)
		}
		c.mu.Unlock()
		if strings.Contains(body, "MySQL") && providerFamily(provider) == familyPostgres {
			t.Errorf("%s: a PostgreSQL user reads MySQL: %s", tc.name, body)
		}
	}
	// Never a GET.
	h, _ := turnOnHarness(t, "percona-xtradb-cluster")
	req := httptest.NewRequest(http.MethodGet, "/api/turn-on?"+instanceQuery, nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET: %d", rec.Code)
	}
}

// A server that is already saved is never added again; it is started only
// when nothing runs it.
func TestTurnOnExisting(t *testing.T) {
	saved := func(id, name, host string) map[string]any {
		return map[string]any{"id": id, "name": name, "flavor": "mysql", "has_source": true, "source_host": host, "source_port": "3306"}
	}
	for _, tc := range []struct {
		name  string
		state map[string]any
		start bool
		code  int
	}{
		{"running", map[string]any{"state": "running"}, false, 200},
		{"pending", map[string]any{"state": "pending"}, false, 200},
		{"stalled", map[string]any{"state": "stalled"}, false, 200},
		{"lost position", map[string]any{"state": "lost_position"}, false, 200},
		{"failed, retried by DBTrail", map[string]any{"state": "failed", "retrying": true}, false, 200},
		{"failed, given up", map[string]any{"state": "failed"}, true, 200},
		{"stopped", map[string]any{"state": "stopped"}, true, 200},
		{"a state it does not know", map[string]any{"state": "paused"}, false, 502},
	} {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		// Saved by hand under another name; the published proxy would be
		// refused for an add, and a saved server is started all the same.
		h.ev.conn["host"] = "db-proxysql.ns.svc"
		c.servers = []map[string]any{saved("a/b", "shop", "db-proxysql.ns.svc.cluster.local")}
		c.states["a/b"] = tc.state
		code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		_, creates, starts := c.counts()
		if code != tc.code || creates != 0 || (starts == 1) != tc.start || resp.Added || (code == 200 && resp.AlreadyOn == tc.start) {
			t.Errorf("%s: %d %s (creates %d, starts %d)", tc.name, code, body, creates, starts)
		}
		if tc.start && c.starts[0] != "a/b" {
			t.Errorf("%s: started %q", tc.name, c.starts[0])
		}
	}
	// More than one, or one that is a guess: refused, naming them.
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.servers = []map[string]any{saved("1", "one", "db-haproxy.ns.svc"), saved("2", "two", "db-haproxy.ns")}
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != 409 || !strings.Contains(body, "one, two") {
		t.Errorf("two: %d %s", code, body)
	}
	h.srv.namespace = ""
	c.servers = []map[string]any{saved("1", "one", "db-haproxy")}
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != 409 || !strings.Contains(body, "one") {
		t.Errorf("unsure: %d %s", code, body)
	}
	c.servers = []map[string]any{saved("", "one", "db-haproxy.ns.svc")}
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != 502 {
		t.Errorf("no id: %d %s", code, body)
	}
	if _, creates, starts := c.counts(); creates+starts != 0 {
		t.Error("an ambiguous match was acted on")
	}
}

// The same instance name in another namespace is another database.
func TestTurnOnOtherNamespace(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	h.ev.conn["host"] = "db-haproxy"
	c.servers = []map[string]any{{"id": "1", "name": "db.other", "has_source": true, "source_host": "db-haproxy.other.svc", "source_port": "3306"}}
	c.states["1"] = map[string]any{"state": "running"}
	if code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != 200 || !resp.Added || resp.Server != "db.ns" {
		t.Fatalf("%d %s", code, body)
	}
}

// Two clicks at once make one server: the second is told to wait.
func TestTurnOnConcurrent(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.createDelay = 200 * time.Millisecond
	var wg sync.WaitGroup
	codes := make([]int, 6)
	for i := range codes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i], _, _ = h.turnOn(t, instanceQuery, "tok", pickShop)
		}()
	}
	wg.Wait()
	slices.Sort(codes)
	if servers, creates, starts := c.counts(); servers != 1 || creates != 1 || starts != 1 {
		t.Errorf("servers %d, creates %d, starts %d (codes %v)", servers, creates, starts, codes)
	}
	if codes[0] != 200 || codes[len(codes)-1] != 409 {
		t.Errorf("codes %v", codes)
	}
	// Released afterwards.
	if code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != 200 || !resp.AlreadyOn {
		t.Errorf("afterwards: %d %s", code, body)
	}
}

// Two plugin pods (a rolling update) share no lock: the fixed name makes
// DBTrail refuse the second add, and the plugin finds the first one's.
func TestTurnOnTwoPlugins(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.createDelay = 150 * time.Millisecond
	other := &server{everest: h.srv.everest, dbtrail: h.srv.dbtrail, registration: h.srv.registration, family: h.srv.family,
		namespace: h.srv.namespace, k8sCluster: h.srv.k8sCluster, publication: h.srv.publication, listDatabases: h.srv.listDatabases}
	h2 := &harness{ev: h.ev, srv: other}
	var wg sync.WaitGroup
	codes := [2]int{}
	bodies := [2]string{}
	for i, x := range []*harness{h, h2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i], _, bodies[i] = x.turnOn(t, instanceQuery, "tok", pickShop)
		}()
	}
	wg.Wait()
	if n, creates, _ := c.counts(); n != 1 || creates != 2 {
		t.Errorf("%d servers after %d creates", n, creates)
	}
	if codes != [2]int{200, 200} {
		t.Errorf("codes %v: %v", codes, bodies)
	}
}

// The name is taken by a server of another address: said, nothing started.
func TestTurnOnNameTaken(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.servers = []map[string]any{{"id": "1", "name": "db.ns", "has_source": true, "source_host": "elsewhere.ns.svc", "source_port": "3306"}}
	code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != 409 || !strings.Contains(body, "a server with this name already exists") || !strings.Contains(body, "db.ns") {
		t.Errorf("%d %s", code, body)
	}
	if _, _, starts := c.counts(); starts != 0 {
		t.Error("another database's capture was started")
	}
}

// An answer lost after DBTrail saved the server: the next press finds it.
func TestTurnOnLostAnswer(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.createLost = true
	code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != 502 || !strings.Contains(body, "may have been added") || !strings.Contains(body, "press Turn on DBTrail again") {
		t.Fatalf("%d %s", code, body)
	}
	if code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != 200 || !resp.Started || resp.Added {
		t.Fatalf("retry: %d %s", code, body)
	}
	if servers, creates, starts := c.counts(); servers != 1 || creates != 1 || starts != 1 {
		t.Errorf("servers %d, creates %d, starts %d", servers, creates, starts)
	}
}

func shortTurnOn(t *testing.T, d time.Duration) {
	t.Helper()
	old := turnOnDeadline
	turnOnDeadline = d
	t.Cleanup(func() { turnOnDeadline = old })
}

func TestTurnOnTimeouts(t *testing.T) {
	shortTurnOn(t, 300*time.Millisecond)
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.createDelay = 600 * time.Millisecond
	code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != 504 || !strings.Contains(body, "may have been added") || !strings.Contains(body, "safe") || !strings.Contains(body, "dbtrail server add") {
		t.Errorf("add: %d %s", code, body)
	}
	h, c = turnOnHarness(t, "percona-xtradb-cluster")
	c.startDelay = 600 * time.Millisecond
	code, _, body = h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != 504 || !strings.Contains(body, "was added to DBTrail as db.ns") || !strings.Contains(body, "may or may not have started") || !strings.Contains(body, "dbtrail server start db.ns") {
		t.Errorf("start: %d %s", code, body)
	}
	t.Logf("tab text: %s", body)
}

// A closed browser tab does not stop the work halfway.
func TestTurnOnBrowserGone(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.createDelay = 200 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/api/turn-on?"+instanceQuery, strings.NewReader(pickShop)).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer tok")
	time.AfterFunc(100*time.Millisecond, cancel)
	newMux(h.srv).ServeHTTP(httptest.NewRecorder(), req)
	if servers, _, starts := c.counts(); servers != 1 || starts != 1 {
		t.Errorf("servers %d, starts %d", servers, starts)
	}
}

// started:false is not success: the failed checks come back, and only them,
// with the statements to run and without the password.
func TestTurnOnChecksFail(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	h.ev.conn["password"] = "p@ss/w%rd long"
	c.startRaw = `{"doctor":{"checks":[
	 {"name":"Source PostgreSQL connection","status":"pass","detail":"fine"},
	 {"name":"Publication coverage","status":"fail","detail":"publication \"bintrail_pub\" does not exist (p@ss/w%rd long, p%40ss%2Fw%25rd%20long, p%40ss%2Fw%25rd+long)","remediation":"CREATE PUBLICATION bintrail_pub\n  FOR ALL TABLES;"},
	 {"name":"max_slot_wal_keep_size","status":"warn","detail":"-1"}],
	 "passed":1,"failed":1,"warnings":1,"skipped":0,"optional":0,"fix_block":"psql <<'SQL'\nCREATE PUBLICATION bintrail_pub;\nSQL\n","fix_notes":["a note"]},
	 "started":false,"monitor":{"state":"stopped"}}`
	code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != 200 || resp.Started || !resp.Added || resp.AlreadyOn || resp.Server != "db.ns" || resp.State != "stopped" {
		t.Fatalf("%d %s", code, body)
	}
	if len(resp.Checks) != 1 || resp.Checks[0].Name != "Publication coverage" || !strings.Contains(resp.Checks[0].Remediation, "\n  FOR ALL TABLES;") {
		t.Fatalf("checks %+v", resp.Checks)
	}
	if !strings.HasPrefix(resp.FixBlock, "psql <<'SQL'\n") || len(resp.FixNotes) != 1 {
		t.Errorf("fix %q %v", resp.FixBlock, resp.FixNotes)
	}
	for _, leak := range []string{"p@ss", "p%40ss", "%2Fw"} {
		if strings.Contains(body, leak) {
			t.Errorf("the password is in the answer (%s): %s", leak, body)
		}
	}
	// Pressed again: the server is there, and only started.
	if _, resp, _ = h.turnOn(t, instanceQuery, "tok", pickShop); resp.Added || resp.Started {
		t.Errorf("again: %+v", resp)
	}
	if servers, creates, starts := c.counts(); servers != 1 || creates != 1 || starts != 2 {
		t.Errorf("servers %d, creates %d, starts %d", servers, creates, starts)
	}
}

// A block of commands that holds the password is left out whole, and said.
func TestTurnOnFixBlockWithPassword(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	h.ev.conn["password"] = "bintrail_pub"
	c.startRaw = `{"doctor":{"checks":[{"name":"Publication coverage","status":"fail","detail":"x"}],"failed":1,` +
		`"fix_block":"CREATE PUBLICATION bintrail_pub;"},"started":false,"monitor":{"state":"stopped"}}`
	code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != 200 || resp.FixBlock != "" || len(resp.FixNotes) != 1 || !strings.Contains(resp.FixNotes[0], "not shown") {
		t.Errorf("%d %s", code, body)
	}
}

// What DBTrail answers with an error, and what is not its API.
func TestTurnOnDBTrailErrors(t *testing.T) {
	long := strings.Repeat("grant ", 500)
	for _, tc := range []struct {
		name   string
		set    func(c *registrationCore)
		token  string
		code   int
		says   []string
		avoids string
	}{
		{"400 on the add", func(c *registrationCore) {
			c.createStatus, c.createError = 400, "root can read no database. GRANT SELECT"
		}, "", 400, []string{"root can read no database. GRANT SELECT"}, "was added"},
		{"403 on the add", func(c *registrationCore) { c.createStatus, c.createError = 403, "read-only DBTrail" }, "", 502, []string{"HTTP 403", "read-only DBTrail"}, "was added"},
		{"409 of the other family", func(c *registrationCore) {
			c.createStatus, c.createError = 409, "this DBTrail records another family"
		}, "", 409, []string{"another family"}, "was added"},
		{"502 on the add, with the password", func(c *registrationCore) {
			c.createStatus, c.createError = 502, "access denied using secret-pw at once"
		}, "", 502, []string{"[password]"}, "secret-pw"},
		{"a long one is cut", func(c *registrationCore) { c.createStatus, c.createError = 400, long }, "", 400, []string{"..."}, long},
		{"401", nil, "zzz-wrong", 502, []string{"registration-token", "0.173.0 and earlier", "dbtrail.registrationTokenSecret"}, "zzz-wrong"},
		{"500 on the start", func(c *registrationCore) { c.startStatus, c.startRaw = 500, `{"error":"doctor: no index"}` }, "", 502, []string{"was added to DBTrail as db.ns", "not being recorded", "doctor: no index", "again"}, ""},
		{"403 on the start", func(c *registrationCore) { c.startStatus, c.startRaw = 403, `{"error":"only a service name"}` }, "", 502, []string{"was added", "only a service name"}, ""},
		{"not started and no failed check", func(c *registrationCore) {
			c.startRaw = `{"doctor":{"checks":[]},"started":false,"monitor":{"state":"stopped"}}`
		}, "", 502, []string{"did not say why"}, ""},
	} {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		if tc.set != nil {
			tc.set(c)
		}
		if tc.token != "" {
			h.srv.registration.token = tc.token
		}
		code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		if code != tc.code {
			t.Errorf("%s: %d %s", tc.name, code, body)
			continue
		}
		msg := errorOf(t, body)
		for _, s := range tc.says {
			if !strings.Contains(msg, s) {
				t.Errorf("%s: %q not in %s", tc.name, s, msg)
			}
		}
		if tc.avoids != "" && strings.Contains(msg, tc.avoids) {
			t.Errorf("%s: %q in %s", tc.name, tc.avoids, msg)
		}
		t.Logf("%s: %s", tc.name, msg)
	}
}

// What DBTrail saved is matched before it is started: an answer for another
// address is not started.
func TestTurnOnChecksWhatWasSaved(t *testing.T) {
	h, _ := turnOnHarness(t, "percona-xtradb-cluster")
	var starts int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`{"servers":[]}`))
		case r.URL.Path == "/api/servers":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"x","name":"db.ns","flavor":"mysql","has_source":true,"source_host":"elsewhere.ns.svc","source_port":"3306"}`))
		default:
			starts++
			_, _ = w.Write([]byte(goodStart))
		}
	}))
	defer ts.Close()
	h.srv.dbtrail, h.srv.registration = newDBTrailClient(ts.URL, "mon"), newRegistrationClient(ts.URL, "reg")
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != 502 || !strings.Contains(body, "another address") || starts != 0 {
		t.Errorf("%d %s (starts %d)", code, body, starts)
	}
}

// The registration client sends its five routes and no other, and follows no
// redirect with the token and the password.
func TestRegistrationClientRoutes(t *testing.T) {
	var got []string
	elsewhere := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = append(got, "elsewhere") }))
	defer elsewhere.Close()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Method+" "+r.URL.EscapedPath())
		http.Redirect(w, r, elsewhere.URL, http.StatusTemporaryRedirect)
	}))
	defer ts.Close()
	c := newRegistrationClient(ts.URL+"/", "reg")
	_, err := c.add(context.Background(), registration{Name: "x", Password: "pw-long-enough"})
	if err == nil || !strings.Contains(err.Error(), "redirect") {
		t.Errorf("redirect: %v", err)
	}
	_, _ = c.start(context.Background(), "../a b/c", "")
	_, _ = c.sourceLogin(context.Background(), "../a b/c", "u", "pw-long-enough")
	_ = c.firstRead(context.Background(), "../a b/c", "")
	_, _ = c.captureAccount(context.Background(), "../a b/c", "")
	if want := []string{"POST /api/servers", "POST /api/servers/..%2Fa%20b%2Fc/monitor/start", "POST /api/servers/..%2Fa%20b%2Fc/source-login",
		"POST /api/servers/..%2Fa%20b%2Fc/baseline", "PUT /api/servers/..%2Fa%20b%2Fc/route"}; !slices.Equal(got, want) {
		t.Errorf("sent %v, want %v", got, want)
	}
	if _, err := c.start(context.Background(), "", ""); err == nil || len(got) != 5 {
		t.Errorf("an empty id was sent: %v", got)
	}
	if _, err := c.sourceLogin(context.Background(), "", "u", "pw-long-enough"); err == nil || len(got) != 5 {
		t.Errorf("an empty id was sent: %v", got)
	}
	if err := c.firstRead(context.Background(), "", ""); err == nil || len(got) != 5 {
		t.Errorf("an empty id was sent: %v", got)
	}
	if _, err := c.captureAccount(context.Background(), "", ""); err == nil || len(got) != 5 {
		t.Errorf("an empty id was sent: %v", got)
	}
}

// Nothing secret reaches the log, whatever fails.
func TestTurnOnLogs(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.createStatus, c.createError = 502, "Access denied, password secret-pw"
	h.turnOn(t, instanceQuery, "tok", pickShop)
	c.createStatus = 0
	c.createLost = true
	h.turnOn(t, instanceQuery, "tok", pickShop)
	h.turnOn(t, instanceQuery, "tok", pickShop)
	if !strings.Contains(buf.String(), "turn on: main/ns/db") {
		t.Errorf("the click is not in the log: %s", buf.String())
	}
	for _, s := range []string{"secret-pw", "reg-tok-9999", "mon-tok-1234", "Bearer"} {
		if strings.Contains(buf.String(), s) {
			t.Errorf("%q is in the log: %s", s, buf.String())
		}
	}
}

func TestRedactText(t *testing.T) {
	for _, c := range []struct{ msg, password, want string }{
		{"no secret here", "pw-long-enough", "no secret here"},
		{"x pw-long-enough y", "pw-long-enough", "x [password] y"},
		{"nothing", "", "nothing"},
		{"root:abc@host", "abc", withheldText},
		{"all  good", "abc", "all  good"},
	} {
		if got := redactText(c.msg, c.password); got != c.want {
			t.Errorf("%q with %q: %q", c.msg, c.password, got)
		}
	}
}

// What the status says about the button, before any click.
func TestStatusTurnOn(t *testing.T) {
	h, _ := turnOnHarness(t, "percona-xtradb-cluster")
	_, st, body := h.status(t, instanceQuery, "tok")
	if v := st.TurnOn; !v.Configured || v.Problem != "" || v.Refusal != "" || v.Account != "root" || v.Address != "db-haproxy.ns.svc:3306" || v.Slot != "" {
		t.Errorf("mysql: %+v", v)
	}
	if strings.Contains(body, "secret-pw") {
		t.Errorf("the password is in the status: %s", body)
	}
	h.ev.connStatus = 403
	if _, st, _ = h.status(t, instanceQuery, "tok"); st.TurnOn.Account != "" || !st.TurnOn.Configured {
		t.Errorf("may not read: %+v", st.TurnOn)
	}
	h, _ = turnOnHarness(t, "provider-percona-postgresql")
	h.ev.components = map[string]any{"proxy": map[string]any{"type": "pgbouncer", "replicas": 2}}
	h.ev.conn["host"] = "db-pgbouncer.ns.svc"
	_, st, _ = h.status(t, instanceQuery, "tok")
	if v := st.TurnOn; v.Account != "postgres" || v.Address != "db-primary.ns.svc:5432" || v.Slot != "bintrail_shop" || v.Publication != "bintrail_pub" {
		t.Errorf("postgres: %+v", v)
	}
	h.srv.registration, h.srv.registrationProblem = nil, "it is empty"
	if _, st, _ = h.status(t, instanceQuery, "tok"); st.TurnOn.Configured || st.TurnOn.Problem != "it is empty" || st.TurnOn.Account != "" {
		t.Errorf("off: %+v", st.TurnOn)
	}
	// Another family or cluster: nothing about an account.
	h, _ = turnOnHarness(t, "percona-xtradb-cluster")
	h.srv.family = familyPostgres
	if _, st, _ = h.status(t, instanceQuery, "tok"); st.TurnOn.Account != "" || st.TurnOn.Refusal != "" {
		t.Errorf("other family: %+v", st.TurnOn)
	}
	h.srv.family, h.srv.k8sCluster = familyMySQL, "east"
	if _, st, _ = h.status(t, instanceQuery, "tok"); st.TurnOn.Account != "" || st.TurnOn.Refusal != "" {
		t.Errorf("other cluster: %+v", st.TurnOn)
	}
}

// DBTrail's PostgreSQL port refuses a server it may not forward for, which
// is how one added with the registration token starts: the status carries
// the reason instead of a connection line that would fail.
func TestStatusPortRefused(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	c.servers = []map[string]any{{"id": "1", "name": "db.ns", "has_source": true, "source_host": "db-primary.ns.svc", "source_port": "5432",
		"source_database": "shop", "pg_port_refused": "the PostgreSQL port does not serve server \"db.ns\""}}
	_, st, _ := h.status(t, instanceQuery, "tok")
	if st.DBTrail.PortLine != "" || !strings.Contains(st.DBTrail.PortRefused, "does not serve server") {
		t.Errorf("%+v", st.DBTrail)
	}
}

// The deadline fits the server's WriteTimeout.
func TestTurnOnDeadlineFits(t *testing.T) {
	if turnOnDeadline >= writeTimeout {
		t.Errorf("deadline %s, write timeout %s", turnOnDeadline, writeTimeout)
	}
}

// The shutdown grace covers the longest click, and the chart's
// terminationGracePeriodSeconds covers the shutdown grace.
func TestShutdownGraceFits(t *testing.T) {
	if shutdownGrace <= turnOnDeadline || shutdownGrace <= ownLoginDeadline {
		t.Errorf("shutdown grace %s, turn on %s, own login %s", shutdownGrace, turnOnDeadline, ownLoginDeadline)
	}
	b, err := os.ReadFile("../chart/plugin-dbtrail/templates/deployment.yaml")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^\s*terminationGracePeriodSeconds:\s*(\d+)\s*$`).FindAllSubmatch(b, -1)
	if len(m) != 1 {
		t.Fatalf("terminationGracePeriodSeconds set %d times in the chart", len(m))
	}
	n, _ := strconv.Atoi(string(m[0][1]))
	if time.Duration(n)*time.Second <= shutdownGrace {
		t.Errorf("terminationGracePeriodSeconds %d does not outlast the shutdown grace %s", n, shutdownGrace)
	}
}

// brokenAnswers are answers of DBTrail's, or of something in front of it,
// that do not say whether it did what it was asked. ok is the status of its
// own good answer.
func brokenAnswers(ok int) map[string]func(w http.ResponseWriter) {
	raw := func(status int, body string) func(w http.ResponseWriter) {
		return func(w http.ResponseWriter) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}
	}
	return map[string]func(w http.ResponseWriter){
		"not JSON":             raw(ok, "<html>"),
		"empty":                raw(ok, ""),
		"null":                 raw(ok, "null"),
		"without what matters": raw(ok, `{"ok":true}`),
		"too large":            raw(ok, `{"id":"srv1","started":true,"x":"`+strings.Repeat("a", turnOnMaxAnswer)+`"}`),
		"another 2xx":          raw(http.StatusAccepted, `{"id":"srv1","started":true}`),
		"502 of a proxy":       raw(http.StatusBadGateway, "<html>bad gateway</html>"),
		"500, no error field":  raw(http.StatusInternalServerError, `{"message":"x"}`),
		"503, an empty error":  raw(http.StatusServiceUnavailable, `{"error":" "}`),
		"cut in the middle": func(w http.ResponseWriter) {
			w.Header().Set("Content-Length", "400")
			w.WriteHeader(ok)
			_, _ = w.Write([]byte(`{"id":"srv1",`))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		},
	}
}

// intercept answers one of DBTrail's routes with f, after DBTrail did it.
func intercept(t *testing.T, h *harness, c *registrationCore, suffix string, f func(w http.ResponseWriter)) {
	t.Helper()
	core := c.handler()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, suffix) {
			core.ServeHTTP(httptest.NewRecorder(), r)
			f(w)
			return
		}
		core.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	h.srv.dbtrail.base, h.srv.registration.base = ts.URL, ts.URL
}

// DBTrail did it and its answer cannot be read: the tab must not say it was
// not done, and pressing again finds what was done.
func TestTurnOnUnreadableAnswer(t *testing.T) {
	for name, f := range brokenAnswers(http.StatusCreated) {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		intercept(t, h, c, "/api/servers", f)
		code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		if code != http.StatusBadGateway || !strings.Contains(body, "may have been added to DBTrail") || !strings.Contains(body, "safe to press") {
			t.Errorf("add, %s: %d %s", name, code, body)
		}
		t.Logf("add, %s: %s", name, body)
		if code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != 200 || !resp.Started || resp.Added {
			t.Errorf("add, %s, pressed again: %d %s", name, code, body)
		}
		if servers, creates, _ := c.counts(); servers != 1 || creates != 1 {
			t.Errorf("add, %s: %d servers, %d creates", name, servers, creates)
		}
	}
	for name, f := range brokenAnswers(http.StatusOK) {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		intercept(t, h, c, "/monitor/start", f)
		code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		if code != http.StatusBadGateway || !strings.Contains(body, "was added to DBTrail as db.ns") || !strings.Contains(body, "may or may not have started") || strings.Contains(body, "not being recorded") {
			t.Errorf("start, %s: %d %s", name, code, body)
		}
		t.Logf("start, %s: %s", name, body)
		if code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != 200 || !resp.AlreadyOn {
			t.Errorf("start, %s, pressed again: %d %s", name, code, body)
		}
	}
}

// A start answer over 1 MiB (a server with very many tables) is read.
func TestTurnOnLargeAnswer(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.startRaw = `{"doctor":{"checks":[{"name":"n","status":"warn","detail":"` + strings.Repeat("shop.t, ", 400_000) + `"}]},"started":true,"monitor":{"state":"pending"}}`
	code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != 200 || !resp.Started || len(resp.Warnings) != 1 || len(body) > 3*turnOnMaxCheck {
		t.Errorf("%d, %d bytes: %.300s", code, len(body), body)
	}
}

// Nothing went out: the message does not say the database may be there.
func TestTurnOnNeverConnected(t *testing.T) {
	h, _ := turnOnHarness(t, "percona-xtradb-cluster")
	ts := httptest.NewServer(http.NotFoundHandler())
	h.srv.registration.base = ts.URL
	ts.Close()
	code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != http.StatusBadGateway || !strings.Contains(body, "nothing was sent") || strings.Contains(body, "may have been added") {
		t.Errorf("%d %s", code, body)
	}
	t.Log(body)
}

// The warnings of DBTrail's checks reach the tab with a capture that starts
// and with one that does not; the optional ones do not.
func TestTurnOnWarnings(t *testing.T) {
	const checks = `{"name":"Source MySQL connection","status":"pass","detail":"ok"},` +
		`{"name":"Primary keys","status":"warn","detail":"shop.log has none, using secret-pw","remediation":"ALTER TABLE shop.log secret-pw"},` +
		`{"name":"Statement text","status":"warn","optional":true,"detail":"off"},{"name":"Skipped","status":"skip"}`
	for _, tc := range []struct{ name, raw string }{
		{"started", `{"doctor":{"checks":[` + checks + `]},"started":true,"monitor":{"state":"pending"}}`},
		{"not started", `{"doctor":{"checks":[` + checks + `,{"name":"Grants","status":"fail"}]},"started":false,"monitor":{"state":"stopped"}}`},
	} {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		c.startRaw = tc.raw
		code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		want := []failedCheck{{Name: "Primary keys", Detail: "shop.log has none, using [password]", Remediation: "ALTER TABLE shop.log [password]"}}
		if code != 200 || !slices.Equal(resp.Warnings, want) || resp.Started != (tc.name == "started") || len(resp.Checks) != map[bool]int{true: 0, false: 1}[resp.Started] {
			t.Errorf("%s: %d %s", tc.name, code, body)
		}
	}
	h, _ := turnOnHarness(t, "percona-xtradb-cluster")
	if _, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop); !resp.Started || resp.Warnings != nil || strings.Contains(body, "warnings") {
		t.Errorf("no warnings: %s", body)
	}
}

// The password goes before anything is cut or its spaces are collapsed, so
// no part of it is left, wherever it falls.
func TestTurnOnRedactsBeforeCutting(t *testing.T) {
	const password = "Zq7Kv  w9Xt2Lm"
	leak := func(what, body string) {
		t.Helper()
		// JSON may write the message with escapes: the prefix has none.
		if strings.Contains(body, password[:3]) {
			t.Errorf("%s: a part of the password in %.200s ... %s", what, body, body[max(0, len(body)-200):])
		}
	}
	for off := 1; off < len(password); off++ {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		h.ev.conn["password"] = password
		c.createStatus, c.createError = 400, strings.Repeat("a", turnOnMaxMessage-off)+password+strings.Repeat("b", 100)
		code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		if code != 400 || !strings.Contains(body, "aaa") {
			t.Fatalf("%d %s", code, body)
		}
		leak(fmt.Sprintf("add error, %d bytes before the cut", off), body)

		text, _ := json.Marshal(strings.Repeat("a", turnOnMaxCheck-off) + password + strings.Repeat("b", 100))
		check := fmt.Sprintf(`"name":%[1]s,"detail":%[1]s,"remediation":%[1]s`, text)
		h, c = turnOnHarness(t, "percona-xtradb-cluster")
		h.ev.conn["password"] = password
		c.startRaw = `{"doctor":{"checks":[{"status":"fail",` + check + `},{"status":"warn",` + check + `}],"fix_notes":[` + string(text) + `]},"started":false,"monitor":{"state":"stopped"}}`
		code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		if code != 200 || len(resp.Checks) != 1 || len(resp.Warnings) != 1 || len(resp.FixNotes) != 1 {
			t.Fatalf("%d %.300s", code, body)
		}
		leak(fmt.Sprintf("check, %d bytes before the cut", off), body)
	}
}

// One click per instance: a click on another one goes on.
func TestTurnOnsAreByInstance(t *testing.T) {
	h, _ := turnOnHarness(t, "percona-xtradb-cluster")
	ref := instanceRef{k8sCluster: "main", namespace: "ns", name: "db"}
	for _, other := range []instanceRef{{"main", "ns", "db2"}, {"main", "ns2", "db"}, {"east", "ns", "db"}} {
		if !h.srv.turnOns.begin(other) {
			t.Fatalf("%v was held", other)
		}
	}
	if code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != 200 || !resp.Started {
		t.Errorf("held by another instance: %d %s", code, body)
	}
	if !h.srv.turnOns.begin(ref) || h.srv.turnOns.begin(ref) {
		t.Error("the instance's own turn")
	}
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != http.StatusConflict || !strings.Contains(body, "already being turned on") {
		t.Errorf("held by itself: %d %s", code, body)
	}
}

// A name of a saved server can hold anything, and people paste these
// commands: a shell must hand it to dbtrail whole, as one argument, and never
// as a flag. The plain ones stay plain.
func TestTurnOnCommandsQuoteTheName(t *testing.T) {
	names := map[string]string{
		"db.ns":           "db.ns",
		"my shop":         "'my shop'",
		"it's":            `'it'\''s'`,
		"a; echo pwned":   "'a; echo pwned'",
		"$(echo pwned)":   "'$(echo pwned)'",
		"`echo pwned`":    "'`echo pwned`'",
		"-rf":             "-- -rf",
		"--no-wait; x 'y": `-- '--no-wait; x '\''y'`,
	}
	saved := func(name string) (*harness, *registrationCore) {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		c.servers = []map[string]any{{"id": "a", "name": name, "flavor": "mysql", "has_source": true, "source_host": "db-haproxy.ns.svc", "source_port": "3306"}}
		return h, c
	}
	for name, want := range names {
		h, _ := saved(name)
		code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		if code != 200 || !resp.Started || resp.SnapshotCommand != "dbtrail snapshot run "+want {
			t.Errorf("%q: %d %s", name, code, body)
		}
		wantArgs := "[snapshot][run][" + name + "]"
		if strings.HasPrefix(name, "-") {
			wantArgs = "[snapshot][run][--][" + name + "]"
		}
		out, err := exec.Command("sh", "-c", `dbtrail() { printf '[%s]' "$@"; }; `+resp.SnapshotCommand).CombinedOutput()
		if err != nil || string(out) != wantArgs {
			t.Errorf("%q: a shell passes %s (%v), want %s", name, out, err, wantArgs)
		}
	}
	// Only now: the clicks above keep the whole deadline.
	shortTurnOn(t, 300*time.Millisecond)
	for name, want := range names {
		h, c := saved(name)
		c.startDelay = 600 * time.Millisecond
		_, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		if msg := errorOf(t, body); !strings.Contains(msg, "run this in the DBTrail pod:\n\n  dbtrail server start "+want) {
			t.Errorf("%q: %s", name, msg)
		}
	}
}

// The log names each failed check and warning, on one line each and without
// the password; so does an error of the start.
func TestTurnOnLogsTheChecks(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	const warn = `{"name":"Primary keys","status":"warn","detail":"shop.log has none\nusing secret-pw"}`
	c.startRaw = `{"doctor":{"checks":[{"name":"Grants","status":"fail","detail":"missing for secret-pw"},` + warn + `]},"started":false,"monitor":{"state":"stopped"}}`
	h.turnOn(t, instanceQuery, "tok", pickShop)
	for _, want := range []string{
		`main/ns/db by "a user the token does not name": failed check "Grants": "missing for [password]"` + "\n",
		`: warning "Primary keys": "shop.log has none\nusing [password]"` + "\n",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("%q is not in the log: %s", want, buf.String())
		}
	}
	buf.Reset()
	c.startRaw = `{"doctor":{"checks":[` + warn + `]},"started":true,"monitor":{"state":"pending"}}`
	h.turnOn(t, instanceQuery, "tok", pickShop)
	if !strings.Contains(buf.String(), `: warning "Primary keys": `) || strings.Contains(buf.String(), "secret-pw") {
		t.Errorf("a capture that started: %s", buf.String())
	}

	buf.Reset()
	c.startStatus, c.startRaw = 500, `{"error":"cannot connect as root:secret-pw@db"}`
	code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	for where, got := range map[string]string{"answer": body, "log": buf.String()} {
		if code != 502 || !strings.Contains(got, "cannot connect as root:[password]@db") || strings.Contains(got, "secret-pw") {
			t.Errorf("%s of a start error: %d %s", where, code, got)
		}
	}
}
