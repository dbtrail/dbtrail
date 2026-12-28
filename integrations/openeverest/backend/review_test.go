package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

// captureLog sends the standard logger to a buffer for the test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &buf
}

// A redirect is answered, never followed: the token goes to dbtrail.url only.
func TestDBTrailClientRedirect(t *testing.T) {
	var elsewhere atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		elsewhere.Add(1)
		_, _ = w.Write([]byte(`{"servers":[]}`))
	}))
	defer other.Close()
	for _, tc := range []struct {
		code     int
		location string
		want     string
	}{
		{http.StatusFound, other.URL + "/api/servers", "with a redirect (HTTP 302) to " + other.URL + "/api/servers"},
		{http.StatusMovedPermanently, "https://dbtrail.example/api/servers", "(HTTP 301) to https://dbtrail.example/api/servers"},
		{http.StatusTemporaryRedirect, "", "with a redirect (HTTP 307). The plugin does not follow redirects"},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tc.location != "" {
				w.Header().Set("Location", tc.location)
			}
			w.WriteHeader(tc.code)
		}))
		_, err := newDBTrailClient(s.URL, "AbC123xyz").servers(context.Background())
		s.Close()
		if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "set dbtrail.url to DBTrail's web interface itself") {
			t.Errorf("%d: %v", tc.code, err)
		}
		if err != nil && strings.Contains(err.Error(), "AbC123xyz") {
			t.Errorf("the error carries the token: %v", err)
		}
		t.Logf("tab text: %v", err)
	}
	if n := elsewhere.Load(); n != 0 {
		t.Errorf("the redirect was followed %d time(s)", n)
	}
}

// A 200 that is not DBTrail's API is said as such, never as an empty list.
func TestDBTrailClientNotItsAPI(t *testing.T) {
	for _, tc := range []struct {
		name, path, body string
		monitor          bool
	}{
		{"HTML page", "/api/servers", "<html><body>Welcome</body></html>", false},
		{"JSON without servers", "/api/servers", `{"status":"ok"}`, false},
		{"servers of the wrong shape", "/api/servers", `{"servers":"none"}`, false},
		{"a JSON list", "/api/servers", `[]`, false},
		{"monitor without monitor", "/api/servers/1/monitor", `{"state":"running"}`, true},
		{"monitor as HTML", "/api/servers/1/monitor", `<html></html>`, true},
	} {
		f := &tokenServer{body: map[string]string{tc.path: tc.body}}
		s := httptest.NewServer(f.handler())
		c := newDBTrailClient(s.URL, "AbC123xyz")
		var err error
		if tc.monitor {
			_, err = c.monitor(context.Background(), "1")
		} else {
			var got []dbtrailServer
			got, err = c.servers(context.Background())
			if got != nil {
				t.Errorf("%s: servers %+v", tc.name, got)
			}
		}
		s.Close()
		want := "DBTrail's web interface at " + s.URL + " answered something that is not its API to GET " + tc.path
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	// DBTrail's own empty list is a list.
	f := &tokenServer{body: map[string]string{"/api/servers": `{"servers":null}`}}
	s := httptest.NewServer(f.handler())
	defer s.Close()
	if got, err := newDBTrailClient(s.URL, "t").servers(context.Background()); err != nil || len(got) != 0 {
		t.Errorf("servers null: %v %+v", err, got)
	}
}

// Through the tab: a 200 that is not the API is an error, not "not recorded".
func TestStatusNotItsAPI(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("<html>login</html>"))
	}))
	defer s.Close()
	h.srv.dbtrail = newDBTrailClient(s.URL, "mon-tok-1234")
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; d.Registered || !strings.Contains(d.Error, "not its API") {
		t.Fatalf("dbtrail: %+v", d)
	}
}

// The token never reaches the log: not on a 401, not on a connection failure.
func TestTokenNeverLogged(t *testing.T) {
	const tok = "Sup3rSecretT0ken"
	buf := captureLog(t)
	f := &tokenServer{status: map[string]int{"/api/servers": 401}}
	s := httptest.NewServer(f.handler())
	if _, err := newDBTrailClient(s.URL, tok).servers(context.Background()); err == nil {
		t.Fatal("no error on 401")
	}
	s.Close()
	// The same address, now closed: the connection fails.
	if _, err := newDBTrailClient(s.URL, tok).servers(context.Background()); err == nil {
		t.Fatal("no error on a closed address")
	}
	// And through the handler, whose log lines name DBTrail's errors.
	h := newHarness(t, "percona-xtradb-cluster")
	h.srv.dbtrail = newDBTrailClient(s.URL, tok)
	h.status(t, "namespace=ns&instance=db", "tok")
	// A 401 through the handler too.
	s401 := httptest.NewServer((&tokenServer{status: map[string]int{"/api/servers": 401}}).handler())
	defer s401.Close()
	h.srv.dbtrail = newDBTrailClient(s401.URL, tok)
	h.status(t, "namespace=ns&instance=db", "tok")
	// The client's own lines, not just any line: without them the test
	// proves nothing about what the client logs.
	if n := strings.Count(buf.String(), "dbtrail GET /api/servers"); n < 2 {
		t.Fatalf("the client logged %d line(s) of its own, want one per failed connection: %q", n, buf.String())
	}
	// And the handler's line for a 401, which carries the client's error.
	if !strings.Contains(buf.String(), "dbtrail servers: DBTrail's web interface refused the plugin's monitoring token") {
		t.Fatalf("no 401 line from the handler: %q", buf.String())
	}
	if strings.Contains(buf.String(), tok) {
		t.Fatalf("the token is in the log: %s", buf.String())
	}
}

// The token everest-server passes in X-Everest-User wins over an
// Authorization header.
func TestStatusPrefersEverestUserHeader(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	req := httptest.NewRequest(http.MethodGet, "/api/status?namespace=ns&instance=db", nil)
	req.Header.Set("X-Everest-User", "tok")
	req.Header.Set("Authorization", "Bearer other")
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("code %d: %s", rec.Code, rec.Body)
	}
	if seen, _ := h.ev.seen.Load().(string); seen != "Bearer tok" {
		t.Fatalf("the Everest API got %q", seen)
	}
}

// The OpenEverest API's refusals name it and what was read, so they are not
// taken for DBTrail refusing its token.
func TestStatusEverestRefusalWords(t *testing.T) {
	for _, tc := range []struct {
		status int
		token  string
		want   string
	}{
		{http.StatusUnauthorized, "wrong", "the OpenEverest API did not accept your session (HTTP 401) while reading the instance"},
		{http.StatusForbidden, "tok", "the OpenEverest API does not let you read the instance (HTTP 403)"},
		{http.StatusNotFound, "tok", "the OpenEverest API found no instance (HTTP 404)"},
	} {
		h := newHarness(t, "percona-xtradb-cluster")
		if tc.status != http.StatusUnauthorized {
			h.ev.instStatus = tc.status
		}
		code, _, body := h.status(t, "namespace=ns&instance=db", tc.token)
		var e struct{ Error string }
		_ = json.Unmarshal([]byte(body), &e)
		if code != tc.status || !strings.HasPrefix(e.Error, tc.want) {
			t.Errorf("%d: code %d, %q", tc.status, code, e.Error)
		}
		if strings.Contains(e.Error, "token") || strings.Contains(e.Error, "DBTrail") {
			t.Errorf("%d: reads as DBTrail's: %q", tc.status, e.Error)
		}
	}
}

// A 404 on /connection says the endpoint may not exist in this version, is
// logged, and is a warning; a 403 is the one "you may not" (info).
func TestStatusConnectionRefusals(t *testing.T) {
	buf := captureLog(t)
	h := newHarness(t, "percona-xtradb-cluster")
	h.ev.connStatus = http.StatusNotFound
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	c := resp.Capture
	if c.Checked || c.NotAllowed || !strings.Contains(c.Reason, "may not have that endpoint") {
		t.Fatalf("404: %+v", c)
	}
	if !strings.Contains(buf.String(), "connection details of main/ns/db") {
		t.Fatalf("404 not logged: %q", buf.String())
	}
	h.ev.connStatus = http.StatusForbidden
	if _, resp, _ = h.status(t, "namespace=ns&instance=db", "tok"); !resp.Capture.NotAllowed {
		t.Fatalf("403: %+v", resp.Capture)
	}
	h.ev.connStatus = 0
	h.srv.probeMySQL = func(context.Context, *connection, bool) (map[string]string, error) {
		return nil, context.DeadlineExceeded
	}
	if _, resp, _ = h.status(t, "namespace=ns&instance=db", "tok"); resp.Capture.NotAllowed || resp.Capture.Checked {
		t.Fatalf("probe failure: %+v", resp.Capture)
	}
}

// An instance with no provider is said as such, and logged.
func TestStatusNoProvider(t *testing.T) {
	buf := captureLog(t)
	h := newHarness(t, "")
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	if !resp.NoProvider || resp.Supported {
		t.Fatalf("no provider: %s", body)
	}
	if !strings.Contains(buf.String(), "reports no provider") {
		t.Fatalf("not logged: %q", buf.String())
	}
	h = newHarness(t, "valkey")
	if _, resp, _ = h.status(t, "namespace=ns&instance=db", "tok"); resp.NoProvider || resp.Supported {
		t.Fatalf("valkey: %+v", resp)
	}
}

func TestStatusOtherClusterNamesBoth(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.ev.cluster = "east"
	_, resp, _ := h.status(t, "k8sCluster=east&namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; d.InstanceCluster != "east" || d.DBTrailCluster != "main" {
		t.Fatalf("clusters: %+v", d)
	}
}

// DBTrail's retrying and phase reach the tab as DBTrail sends them.
func TestStatusMonitorFields(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/monitor") {
			_, _ = w.Write([]byte(`{"monitor":{"state":"pending","retrying":true,"phase":"resume_cleanup_waiting","phase_detail":"connection 812, running for 14m0s"}}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"servers": h.dt.servers})
	}))
	defer s.Close()
	h.srv.dbtrail = newDBTrailClient(s.URL, "mon-tok-1234")
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	sv := resp.DBTrail.Server
	if sv == nil || sv.State != "pending" || !sv.Retrying || sv.Phase != "resume_cleanup_waiting" || sv.PhaseDetail != "connection 812, running for 14m0s" {
		t.Fatalf("server: %+v", sv)
	}
}

// pgHarness with no published database: a server of any database on the same
// address records the instance, since the tab's Turn on DBTrail adds the one
// the user chose. With several, which database DBTrail records is not known:
// the publication and REPLICA IDENTITY are not judged (#3881; before, they
// were judged in postgres, assumed). With one, its database is checked. With
// a published name, servers of other databases are named.
func TestStatusPGDatabaseAssumed(t *testing.T) {
	h := pgHarness(t, nil)
	h.ev.conn["host"] = "db-primary.ns.svc"
	delete(h.ev.conn, "database")
	h.dt.servers = []dbtrailServer{
		{ID: "1", Name: "billing", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432", SourceDatabase: "billing"},
		{ID: "2", Name: "audit", HasSource: true, SourceHost: "db-primary.ns", SourceDatabase: "audit"},
		{ID: "3", Name: "audit-2", HasSource: true, SourceHost: "db-primary.ns.svc", SourceDatabase: "audit"},
		{ID: "4", Name: "elsewhere", HasSource: true, SourceHost: "other.ns.svc", SourceDatabase: "x"},
		{ID: "5", Name: "other-port", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5433", SourceDatabase: "y"},
	}
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	if c := resp.Capture; c.Database != "" || c.DatabaseAssumed || !c.DatabaseUnknown || byName(t, c.Checks, "publication bintrail_pub").Fix != "" {
		t.Fatalf("capture: %+v", c)
	}
	d := resp.DBTrail
	if !d.Registered || !d.Ambiguous || strings.Join(d.Candidates, ",") != "billing,audit,audit-2" || d.Database != "" || d.OtherDatabases != nil {
		t.Fatalf("dbtrail: %s", body)
	}
	// One of them: that one, whatever its database, and the checks read
	// its database, assumed no more.
	var checked []string
	h.srv.probePostgres = func(_ context.Context, c *connection, _ string, _ bool) (pgProbe, error) {
		checked = append(checked, pgDatabase(c))
		return pgProbe{}, nil
	}
	h.dt.servers = h.dt.servers[:1]
	if _, resp, body = h.status(t, "namespace=ns&instance=db", "tok"); resp.DBTrail.Server == nil || resp.DBTrail.Server.Name != "billing" || resp.DBTrail.Ambiguous {
		t.Fatalf("one: %s", body)
	}
	if c := resp.Capture; c.Database != "billing" || c.DatabaseAssumed || strings.Join(checked, ",") != "billing" {
		t.Fatalf("one, capture: %+v, checked %q", c, checked)
	}
	if h.ev.conn["database"] != "" {
		t.Errorf("the published connection was changed: %v", h.ev.conn)
	}
	// Ambiguous again: the database is unknown; the server's settings are
	// still read, in postgres.
	checked = nil
	h.dt.servers = []dbtrailServer{
		{ID: "1", Name: "billing", HasSource: true, SourceHost: "db-primary.ns.svc", SourceDatabase: "billing"},
		{ID: "3", Name: "audit-2", HasSource: true, SourceHost: "db-primary.ns.svc", SourceDatabase: "audit"},
	}
	if _, resp, _ = h.status(t, "namespace=ns&instance=db", "tok"); resp.Capture.Database != "" || resp.Capture.DatabaseAssumed || !resp.Capture.DatabaseUnknown || strings.Join(checked, ",") != "postgres" {
		t.Fatalf("ambiguous, capture: %+v, checked %q", resp.Capture, checked)
	}
	h.dt.servers = []dbtrailServer{
		{ID: "1", Name: "billing", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432", SourceDatabase: "billing"},
		{ID: "2", Name: "audit", HasSource: true, SourceHost: "db-primary.ns", SourceDatabase: "audit"},
		{ID: "3", Name: "audit-2", HasSource: true, SourceHost: "db-primary.ns.svc", SourceDatabase: "audit"},
		{ID: "4", Name: "elsewhere", HasSource: true, SourceHost: "other.ns.svc", SourceDatabase: "x"},
		{ID: "5", Name: "other-port", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5433", SourceDatabase: "y"},
	}
	// Published: not assumed; the same naming of other databases.
	h.ev.conn["database"] = "shop"
	_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; d.Registered || d.Database != "shop" || strings.Join(d.OtherDatabases, ",") != "audit,billing" || resp.Capture.DatabaseAssumed {
		t.Fatalf("published: %+v %+v", d, resp.Capture)
	}
	// With DBTrail's namespace unknown, a host saved with no namespace is a
	// guess, and a guess is not named as a database DBTrail records.
	h.srv.namespace = ""
	h.dt.servers = []dbtrailServer{
		{ID: "1", Name: "billing", HasSource: true, SourceHost: "db-primary.ns.svc", SourceDatabase: "billing"},
		{ID: "6", Name: "guess", HasSource: true, SourceHost: "db-primary", SourceDatabase: "guessed"},
	}
	if _, resp, _ = h.status(t, "namespace=ns&instance=db", "tok"); strings.Join(resp.DBTrail.OtherDatabases, ",") != "billing" {
		t.Fatalf("unsure: %+v", resp.DBTrail)
	}
	// MySQL never names databases.
	m := newHarness(t, "percona-xtradb-cluster")
	m.dt.servers = nil
	if _, resp, _ = m.status(t, "namespace=ns&instance=db", "tok"); resp.DBTrail.OtherDatabases != nil || resp.DBTrail.Database != "" {
		t.Fatalf("mysql: %+v", resp.DBTrail)
	}
}

// spec.components that cannot be read: unknown, warned, and no primary.
func TestStatusPGPoolerUnknown(t *testing.T) {
	for _, comp := range []any{
		map[string]any{"proxy": map[string]any{"type": "pgbouncer"}},
		map[string]any{"proxy": map[string]any{"type": "pgbouncer", "replicas": "1"}},
		map[string]any{"proxy": map[string]any{"type": "haproxy", "replicas": 1}},
		[]any{"proxy"},
	} {
		h := pgHarness(t, comp)
		_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
		// Nothing matched: warned, with the derived primary.
		if d := resp.DBTrail; !d.PoolerUnknown || d.PrimaryAddress != "db-primary.ns.svc:5432" || d.Registered {
			t.Errorf("%v, nothing matched: %+v", comp, d)
		}
		// A server on the derived primary matches, and then no warning.
		h.dt.servers = []dbtrailServer{{ID: "p", Name: "shop", HasSource: true, SourceHost: "db-primary.ns.svc", SourceDatabase: "shop"}}
		_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
		if d := resp.DBTrail; d.PoolerUnknown || !d.Registered || d.Server == nil || d.Server.Name != "shop" {
			t.Errorf("%v, recorded on the primary: %+v", comp, d)
		}
		// Recorded on the published host: no warning either.
		h.dt.servers = []dbtrailServer{{ID: "b", Name: "shop-b", HasSource: true, SourceHost: "db-pgbouncer.ns.svc", SourceDatabase: "shop"}}
		if _, resp, _ = h.status(t, "namespace=ns&instance=db", "tok"); resp.DBTrail.PoolerUnknown || !resp.DBTrail.Registered {
			t.Errorf("%v, recorded on the published host: %+v", comp, resp.DBTrail)
		}
	}
	for _, comp := range []any{pgbouncerOn, map[string]any{"proxy": map[string]any{"type": "pgbouncer", "replicas": 0}}, nil} {
		h := pgHarness(t, comp)
		if _, resp, _ := h.status(t, "namespace=ns&instance=db", "tok"); resp.DBTrail.PoolerUnknown {
			t.Errorf("%v: unknown", comp)
		}
	}
}

// MariaDB and PostgreSQL before 13 lack a setting: "not available", never a
// fix for a setting that does not exist.
func TestChecksNotAvailable(t *testing.T) {
	maria := goodMySQL()
	delete(maria, "gtid_mode")
	delete(maria, "enforce_gtid_consistency")
	maria["version"] = "10.11.6-MariaDB-log"
	for _, provider := range []string{"mariadb", "percona-server-mysql"} {
		checks := evalMySQL(maria, provider)
		for _, n := range []string{"gtid_mode", "enforce_gtid_consistency"} {
			c := byName(t, checks, n)
			if !c.NA || !c.OK || c.Fix != "" || c.Have != notAvailableHave {
				t.Errorf("%s on %s: %+v", n, provider, c)
			}
		}
		if !ready(checks) {
			t.Errorf("%s: not ready", provider)
		}
	}
	// A MySQL that does not report them is still "(not reported)".
	mysql := goodMySQL()
	delete(mysql, "gtid_mode")
	mysql["version"] = "8.4.8"
	if c := byName(t, evalMySQL(mysql, "percona-server-mysql"), "gtid_mode"); c.NA || c.OK || c.Have != notReported {
		t.Errorf("mysql: %+v", c)
	}
	// MariaDB that reports one is judged on it.
	maria["gtid_mode"] = "OFF"
	if c := byName(t, evalMySQL(maria, "mariadb"), "gtid_mode"); c.NA || c.OK {
		t.Errorf("mariadb reporting it: %+v", c)
	}

	pg := func(version string) check {
		vars := goodPG()
		delete(vars, "max_slot_wal_keep_size")
		if version != "" {
			vars["server_version_num"] = version
		}
		return byName(t, evalPostgres(pgProbe{vars: vars, pubExists: true, pubTables: 1}, "bintrail_pub"), "max_slot_wal_keep_size")
	}
	if c := pg("120017"); !c.NA || c.Fix != "" {
		t.Errorf("pg 12: %+v", c)
	}
	for _, v := range []string{"160004", "", "garbage"} {
		if c := pg(v); c.NA || c.OK || c.Have != notReported {
			t.Errorf("pg %q: %+v", v, c)
		}
	}
}

// Behind a pooler, the databases DBTrail records instead are said on the
// address they were found on: the published pooler or the primary.
func TestStatusPGOtherDatabasesPerAddress(t *testing.T) {
	h := pgHarness(t, pgbouncerOn)
	h.dt.servers = []dbtrailServer{
		{ID: "1", Name: "orders", HasSource: true, SourceHost: "db-primary.ns.svc", SourceDatabase: "orders"},
		{ID: "2", Name: "old", HasSource: true, SourceHost: "db-pgbouncer.ns.svc", SourceDatabase: "legacy"},
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	d := resp.DBTrail
	if d.Registered || d.Database != "shop" || d.PrimaryAddress != "db-primary.ns.svc:5432" ||
		strings.Join(d.PrimaryOtherDatabases, ",") != "orders" || strings.Join(d.OtherDatabases, ",") != "legacy" {
		t.Fatalf("dbtrail: %+v", d)
	}
	// Only on the primary: nothing said of the pooler.
	h.dt.servers = h.dt.servers[:1]
	if _, resp, _ = h.status(t, "namespace=ns&instance=db", "tok"); resp.DBTrail.OtherDatabases != nil || strings.Join(resp.DBTrail.PrimaryOtherDatabases, ",") != "orders" {
		t.Fatalf("primary only: %+v", resp.DBTrail)
	}
}
