package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

const captureYes = `srv1 {"capture_account":true}`

// portRefusedText is DBTrail's reason for a PostgreSQL server its port does
// not serve, as GET /api/servers lists it (PGPortNotServed).
const portRefusedText = `the PostgreSQL port does not serve server "db.ns": it has no forwarding user, and forwarding as the account DBTrail captures with is turned off for it.`

func (h *harness) prepareReports(t *testing.T, query, token string) (int, reportsResult, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/prepare-reports?"+query, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	var res reportsResult
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
			t.Fatalf("decode: %v: %s", err, rec.Body)
		}
	}
	return rec.Code, res, rec.Body.String()
}

func (c *registrationCore) sent() (reads, routes []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.reads), slices.Clone(c.routes)
}

// mysqlSaved is a MySQL server DBTrail records for the harness's instance,
// with no copy.
func mysqlSaved() map[string]any {
	return map[string]any{"id": "srv1", "name": "db.ns", "flavor": "mysql", "has_source": true, "source_host": "db-haproxy.ns.svc",
		"source_port": "3306", "source_user": "root", "schemas": "shop", "ssl_mode": "required"}
}

// pgSaved is a PostgreSQL server DBTrail records for the harness's instance
// as user, which its port does not serve.
func pgSaved(user string) map[string]any {
	return map[string]any{"id": "srv1", "name": "db.ns", "flavor": "postgres", "has_source": true, "source_host": "db-primary.ns.svc",
		"source_port": "5432", "source_database": "shop", "source_user": user, "source_publication": "bintrail_pub", "pg_port_refused": portRefusedText}
}

// The ticked box: once the capture started, the click starts the first full
// read. Without it nothing is started, as before.
func TestTurnOnPreparesReports(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	code, resp, body := h.turnOn(t, instanceQuery, "tok", `{"databases":["shop"],"prepare_reports":true}`)
	if code != http.StatusOK || !resp.Started || resp.Reports == nil || resp.Reports.Read != reportsStarted || resp.Reports.Forward != "" || resp.Reports.Server != "db.ns" {
		t.Fatalf("%d %s", code, body)
	}
	if reads, routes := c.sent(); !slices.Equal(reads, []string{"srv1"}) || len(routes) != 0 {
		t.Errorf("sent reads %v, routes %v", reads, routes)
	}
	if strings.Contains(body, "secret-pw") {
		t.Errorf("the password is in the answer: %s", body)
	}

	h, c = turnOnHarness(t, "percona-xtradb-cluster")
	for _, b := range []string{pickShop, `{"databases":["shop"],"prepare_reports":false}`, `{"databases":["shop"],"prepare_reports":null}`} {
		code, resp, body = h.turnOn(t, instanceQuery, "tok", b)
		if code != http.StatusOK || resp.Reports != nil {
			t.Errorf("%s: %d %s", b, code, body)
		}
	}
	if reads, routes := c.sent(); len(reads) != 0 || len(routes) != 0 {
		t.Errorf("not asked, and sent reads %v, routes %v", reads, routes)
	}
}

// A capture that did not start gets no full read.
func TestTurnOnChecksFailNoReports(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.startRaw = `{"doctor":{"checks":[{"name":"Source MySQL connection","status":"fail","detail":"refused"}]},"started":false,"monitor":{"state":"stopped"}}`
	code, resp, body := h.turnOn(t, instanceQuery, "tok", `{"databases":["shop"],"prepare_reports":true}`)
	if code != http.StatusOK || resp.Started || resp.Reports != nil {
		t.Fatalf("%d %s", code, body)
	}
	if reads, _ := c.sent(); len(reads) != 0 {
		t.Errorf("a full read was started for a capture that is off: %v", reads)
	}
}

// A capture that was on already: the ticked box still prepares reports, and
// one DBTrail retries or that stalled does not.
func TestTurnOnAlreadyOnPreparesReports(t *testing.T) {
	for state, want := range map[string]bool{"running": true, "pending": true, "stalled": false, "lost_position": false} {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		c.servers = []map[string]any{mysqlSaved()}
		c.states["srv1"] = map[string]any{"state": state}
		code, resp, body := h.turnOn(t, instanceQuery, "tok", `{"prepare_reports":true}`)
		if code != http.StatusOK || !resp.AlreadyOn || (resp.Reports != nil) != want {
			t.Errorf("%s: %d %s", state, code, body)
		}
		if reads, _ := c.sent(); (len(reads) == 1) != want {
			t.Errorf("%s: reads %v", state, reads)
		}
	}
}

// On PostgreSQL a server just added is captured with the account OpenEverest
// publishes: the full read starts, and forwarding is not asked for.
func TestTurnOnPostgresReportsNeedOwnLogin(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	code, resp, body := h.turnOn(t, instanceQuery, "tok", `{"prepare_reports":true}`)
	if code != http.StatusOK || !resp.Started || resp.Reports == nil || resp.Reports.Read != reportsStarted || resp.Reports.Forward != reportsNeedsOwnLogin {
		t.Fatalf("%d %s", code, body)
	}
	if reads, routes := c.sent(); !slices.Equal(reads, []string{"srv1"}) || len(routes) != 0 {
		t.Errorf("sent reads %v, routes %v", reads, routes)
	}
}

// The button: it starts the read once, and a second press finds it running.
func TestPrepareReportsMySQL(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.servers = []map[string]any{mysqlSaved()}
	logged := captureLog(t)
	_, st, body := h.status(t, instanceQuery, "tok")
	if rp := st.DBTrail.Reports; rp == nil || !rp.Button || !rp.Read || rp.Forward || rp.NeedsOwnLogin {
		t.Fatalf("status: %s", body)
	}
	code, res, body := h.prepareReports(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Read != reportsStarted || res.Forward != "" || res.Server != "db.ns" {
		t.Fatalf("%d %s", code, body)
	}
	code, res, body = h.prepareReports(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Read != reportsRunning {
		t.Fatalf("again: %d %s", code, body)
	}
	if reads, routes := c.sent(); !slices.Equal(reads, []string{"srv1"}) || len(routes) != 0 {
		t.Errorf("sent reads %v, routes %v", reads, routes)
	}
	// While it reads there is nothing left to press.
	if _, st, body = h.status(t, instanceQuery, "tok"); st.DBTrail.Reports != nil || st.DBTrail.Copy == nil || st.DBTrail.Copy.State != copyReading {
		t.Errorf("status while reading: %s", body)
	}
	for _, secret := range []string{"secret-pw", "reg-tok", "mon-tok"} {
		if strings.Contains(body, secret) || strings.Contains(logged.String(), secret) {
			t.Errorf("%q in the answer or the log", secret)
		}
	}
	if !strings.Contains(logged.String(), `prepare reports: main/ns/db by`) || !strings.Contains(logged.String(), "full read started, forwarding not needed") {
		t.Errorf("log: %s", logged.String())
	}
}

// What DBTrail answers to the start of a full read, each in its own word.
func TestPrepareReportsReadAnswers(t *testing.T) {
	for _, tc := range []struct {
		name       string
		set        func(c *registrationCore)
		want, note string
		posts      bool
	}{
		{name: "a copy exists", set: func(c *registrationCore) { c.firstRun = firstRunDone }, want: reportsReady},
		{name: "full reads are off", set: func(c *registrationCore) { c.baselineGet = http.StatusForbidden }, want: reportsOff},
		{name: "DBTrail does not say", set: func(c *registrationCore) { c.firstRun = firstRunCheckError }, want: reportsUnknown, note: "could not read this server's index"},
		{name: "409 of a read that runs", set: func(c *registrationCore) {
			c.readStatus, c.readError, c.readRace = http.StatusConflict, "a baseline is already running for this server", true
		}, want: reportsRunning, posts: true},
		{name: "409 with the code of a read that runs", set: func(c *registrationCore) {
			c.readStatus, c.readError, c.readCode = http.StatusConflict, "a baseline is already running for this server", codeReadRunning
		}, want: reportsRunning, posts: true},
		{name: "409 of a copy DBTrail found", set: func(c *registrationCore) {
			c.readStatus, c.readError, c.readCode = http.StatusConflict, "this server already has a snapshot", codeSnapshotExists
		}, want: reportsReady, posts: true},
		{name: "409 of another job", set: func(c *registrationCore) {
			c.readStatus, c.readError, c.readCode = http.StatusConflict, "an update of the copy runs for this server", codeReadBusy
		}, want: reportsBusy, note: "an update of the copy runs", posts: true},
		{name: "409 of a read that failed before", set: func(c *registrationCore) {
			c.readStatus, c.readError, c.readCode = http.StatusConflict, "the earlier full read of this server failed", "registration_read_failed"
		}, want: reportsRefused, note: "the earlier full read of this server failed", posts: true},
		{name: "an older DBTrail's words with the code", set: func(c *registrationCore) {
			c.readStatus, c.readError, c.readCode = http.StatusForbidden, "forbidden: the registration token only calls GET /api/servers", codeTokenRoute
		}, want: reportsOldDBTrail, posts: true},
		{name: "409 of a shared folder", set: func(c *registrationCore) {
			c.readStatus, c.readError = http.StatusConflict, "the snapshot folder is one the server other writes too"
		}, want: reportsRefused, note: "the snapshot folder is one the server other writes too", posts: true},
		{name: "no snapshot folder", set: func(c *registrationCore) {
			c.readStatus, c.readError = http.StatusBadRequest, "this server has no local snapshot folder"
		}, want: reportsRefused, note: "this server has no local snapshot folder", posts: true},
		{name: "an older DBTrail", set: func(c *registrationCore) {
			c.readStatus, c.readError = http.StatusForbidden, "forbidden: the registration token only calls GET /api/servers, POST /api/servers, POST /api/servers/{id}/monitor/start and POST /api/servers/{id}/source-login"
		}, want: reportsOldDBTrail, posts: true},
		{name: "outside the cluster", set: func(c *registrationCore) {
			c.readStatus, c.readError = http.StatusForbidden, "the source is not a service name inside the cluster"
		}, want: reportsRefused, note: "not a service name inside the cluster", posts: true},
		{name: "a broken DBTrail", set: func(c *registrationCore) { c.readStatus, c.readError = http.StatusInternalServerError, "" }, want: reportsMaybe, note: "HTTP 500", posts: true},
	} {
		h, c := turnOnHarness(t, "percona-xtradb-cluster")
		c.servers = []map[string]any{mysqlSaved()}
		tc.set(c)
		code, res, body := h.prepareReports(t, instanceQuery, "tok")
		if code != http.StatusOK || res.Read != tc.want || !strings.Contains(res.ReadNote, tc.note) || (tc.note == "") != (res.ReadNote == "") {
			t.Errorf("%s: %d %s", tc.name, code, body)
		}
		// The command only when DBTrail was asked and did not start it.
		if asked := tc.posts && tc.want != reportsRunning && tc.want != reportsReady && tc.want != reportsBusy; (res.ReadCommand == "dbtrail snapshot run db.ns") != asked || (res.ReadCommand == "") == asked {
			t.Errorf("%s: command %q", tc.name, res.ReadCommand)
		}
		if reads, _ := c.sent(); len(reads) != 0 {
			t.Errorf("%s: a read DBTrail refused is counted as started: %v", tc.name, reads)
		}
		c.mu.Lock()
		misuse := c.misuse
		c.mu.Unlock()
		if len(misuse) != 0 {
			t.Errorf("%s: sent %v", tc.name, misuse)
		}
		if strings.Contains(body, "secret-pw") {
			t.Errorf("%s: the password is in the answer", tc.name)
		}
	}
}

// DBTrail's words reach the tab without the database's password.
func TestPrepareReportsRedacts(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.servers = []map[string]any{mysqlSaved()}
	c.readStatus, c.readError = http.StatusBadRequest, "cannot read with root:secret-pw@tcp(db)"
	code, res, body := h.prepareReports(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Read != reportsRefused || strings.Contains(body, "secret-pw") || !strings.Contains(res.ReadNote, "[password]") {
		t.Errorf("%d %s", code, body)
	}
}

// PostgreSQL: forwarding is asked for only when DBTrail connects with its
// own login, with the one body DBTrail takes.
func TestPrepareReportsPostgresForwarding(t *testing.T) {
	// DBTrail's own login.
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	c.servers = []map[string]any{pgSaved("dbtrail_db")}
	c.firstRun = firstRunDone
	_, st, body := h.status(t, instanceQuery, "tok")
	if rp := st.DBTrail.Reports; rp == nil || !rp.Button || rp.Read || !rp.Forward || rp.NeedsOwnLogin || st.DBTrail.PortRefused == "" {
		t.Fatalf("status: %s", body)
	}
	c.routeWarning = "the role can bypass row-level security"
	code, res, body := h.prepareReports(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Forward != reportsOn || res.Read != reportsReady || res.ForwardWarning != "the role can bypass row-level security" {
		t.Fatalf("%d %s", code, body)
	}
	if reads, routes := c.sent(); len(reads) != 0 || !slices.Equal(routes, []string{captureYes}) {
		t.Errorf("sent reads %v, routes %v", reads, routes)
	}
	// The port serves it now: nothing left to do.
	if _, st, body = h.status(t, instanceQuery, "tok"); st.DBTrail.Reports != nil || st.DBTrail.PortLine == "" {
		t.Errorf("status after: %s", body)
	}

	// The account OpenEverest publishes: the plugin asks DBTrail for nothing.
	h, c = turnOnHarness(t, "provider-cloudnative-pg")
	c.servers = []map[string]any{pgSaved("postgres")}
	_, st, body = h.status(t, instanceQuery, "tok")
	if rp := st.DBTrail.Reports; rp == nil || !rp.Button || !rp.Read || rp.Forward || !rp.NeedsOwnLogin {
		t.Fatalf("status: %s", body)
	}
	code, res, body = h.prepareReports(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Forward != reportsNeedsOwnLogin || res.Read != reportsStarted {
		t.Fatalf("%d %s", code, body)
	}
	if reads, routes := c.sent(); !slices.Equal(reads, []string{"srv1"}) || len(routes) != 0 {
		t.Errorf("sent reads %v, routes %v", reads, routes)
	}
	// With a copy and the published account, the button has nothing to do.
	c.mu.Lock()
	c.firstRun, c.reads = firstRunDone, nil
	c.mu.Unlock()
	if _, st, body = h.status(t, instanceQuery, "tok"); st.DBTrail.Reports == nil || st.DBTrail.Reports.Button || !st.DBTrail.Reports.NeedsOwnLogin {
		t.Errorf("status with a copy: %s", body)
	}
}

// Servers the plugin leaves alone: one with a forwarding account of its own,
// one whose forwarding account is the capture account, one whose account
// DBTrail does not name, and one the port serves.
func TestPrepareReportsForwardingLeftAlone(t *testing.T) {
	for name, change := range map[string]func(s map[string]any){
		"a forwarding user":         func(s map[string]any) { s["route_user"] = "reader" },
		"forwarding user = capture": func(s map[string]any) { s["route_is_capture"] = true },
		"no account named":          func(s map[string]any) { delete(s, "source_user") },
		"served":                    func(s map[string]any) { delete(s, "pg_port_refused") },
	} {
		h, c := turnOnHarness(t, "provider-cloudnative-pg")
		srv := pgSaved("dbtrail_db")
		change(srv)
		c.servers = []map[string]any{srv}
		c.firstRun = firstRunDone
		if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.Reports != nil {
			t.Errorf("%s: status %s", name, body)
		}
		code, res, body := h.prepareReports(t, instanceQuery, "tok")
		if code != http.StatusOK || res.Forward != "" || res.Read != reportsReady {
			t.Errorf("%s: %d %s", name, code, body)
		}
		if reads, routes := c.sent(); len(reads) != 0 || len(routes) != 0 {
			t.Errorf("%s: sent reads %v, routes %v", name, reads, routes)
		}
	}
}

// What DBTrail answers to the yes, each in its own word.
func TestPrepareReportsForwardAnswers(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		msg        string
		want, note string
	}{
		{"an older DBTrail", http.StatusForbidden, "forbidden: the registration token only calls GET /api/servers, POST /api/servers", reportsOldDBTrail, ""},
		{"outside the cluster", http.StatusForbidden, "the source is not a service name inside the cluster", reportsRefused, "not a service name inside the cluster"},
		{"the source cannot be read", http.StatusBadRequest, "the server's source cannot be read", reportsRefused, "source cannot be read"},
		{"a broken DBTrail", http.StatusBadGateway, "", reportsMaybe, "HTTP 502"},
	} {
		h, c := turnOnHarness(t, "provider-cloudnative-pg")
		c.servers = []map[string]any{pgSaved("dbtrail_db")}
		c.firstRun = firstRunDone
		c.routeStatus, c.routeError = tc.status, tc.msg
		code, res, body := h.prepareReports(t, instanceQuery, "tok")
		if code != http.StatusOK || res.Forward != tc.want || !strings.Contains(res.ForwardNote, tc.note) || (tc.note == "") != (res.ForwardNote == "") || res.Read != reportsReady {
			t.Errorf("%s: %d %s", tc.name, code, body)
		}
	}
}

// A yes DBTrail saved while its port still does not forward is not said as
// done, and the list keeps the refusal.
func TestPrepareReportsForwardingStaysOff(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	c.servers = []map[string]any{pgSaved("dbtrail_db")}
	c.firstRun = firstRunDone
	c.routeOff = true
	code, res, body := h.prepareReports(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Forward != reportsRefused || !strings.Contains(res.ForwardNote, "not one the port can forward with") {
		t.Errorf("%d %s", code, body)
	}
}

// After a full read that failed DBTrail refuses the token another, so the
// tab does not offer one.
func TestPrepareReportsNotOfferedAfterAFailedRead(t *testing.T) {
	if v := reportsNeeds(familyMySQL, "db", dbtrailServer{}, copyView{State: copyFailed}); v.Read {
		t.Error("a full read is offered after one that failed")
	}
	if v := reportsNeeds(familyMySQL, "db", dbtrailServer{}, copyView{State: copyNone}); !v.Read {
		t.Error("no full read is offered for a server with no copy")
	}
	if v := reportsNeeds(familyMySQL, "db", dbtrailServer{}, copyView{State: copyNone, ReadsOff: true}); v.Read {
		t.Error("a full read is offered while DBTrail refuses them")
	}
}

// Who may press it: the user Turn on DBTrail lets, on a database DBTrail
// records, with a registration token.
func TestPrepareReportsRefusals(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	if code, _, body := h.prepareReports(t, instanceQuery, "tok"); code != http.StatusConflict || !strings.Contains(body, "press Turn on DBTrail first") {
		t.Errorf("not recorded: %d %s", code, body)
	}
	c.servers = []map[string]any{mysqlSaved()}
	h.ev.perms = `{"enabled":true,"permissions":[["u","instances","read","*/*/*"],["u","instances","read-connection","*/*/*"]]}`
	if code, _, body := h.prepareReports(t, instanceQuery, "tok"); code != http.StatusForbidden || !strings.Contains(body, "so you cannot prepare reports for it") {
		t.Errorf("reads only: %d %s", code, body)
	}
	if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.Reports == nil || st.DBTrail.Reports.Button || !st.DBTrail.Reports.Read {
		t.Errorf("status, reads only: %s", body)
	}
	h.ev.perms = ""
	if code, _, body := h.prepareReports(t, instanceQuery, "wrong"); code == http.StatusOK {
		t.Errorf("a token OpenEverest refuses: %d %s", code, body)
	}
	if code, _, body := h.prepareReports(t, instanceQuery, ""); code != http.StatusUnauthorized {
		t.Errorf("no token: %d %s", code, body)
	}
	// One click at a time for an instance, shared with the other buttons.
	ref := instanceRef{k8sCluster: "main", namespace: "ns", name: "db"}
	h.srv.turnOns.take(ref, clickTurnOn)
	if code, _, body := h.prepareReports(t, instanceQuery, "tok"); code != http.StatusConflict || !strings.Contains(body, "already being turned on") {
		t.Errorf("during a turn on: %d %s", code, body)
	}
	h.srv.turnOns.end(ref)
	h.srv.turnOns.take(ref, clickReports)
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != http.StatusConflict || !strings.Contains(body, "reports are being prepared") {
		t.Errorf("turn on during it: %d %s", code, body)
	}
	h.srv.turnOns.end(ref)
	if reads, routes := c.sent(); len(reads) != 0 || len(routes) != 0 {
		t.Errorf("a refused click sent reads %v, routes %v", reads, routes)
	}
	// Without a registration token there is no button, and no click.
	h.srv.registration = nil
	if code, _, body := h.prepareReports(t, instanceQuery, "tok"); code != http.StatusServiceUnavailable {
		t.Errorf("no token: %d %s", code, body)
	}
	if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.Reports == nil || st.DBTrail.Reports.Button || !st.DBTrail.Reports.Read {
		t.Errorf("status, no token: %s", body)
	}
}

// DBTrail's own login, on PostgreSQL: once DBTrail uses it, the plugin lets
// the port forward as it, and says so; the plan said it would.
func TestOwnLoginAllowsForwarding(t *testing.T) {
	h, oc, _ := ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	oc.servers[0]["pg_port_refused"] = portRefusedText
	code, p, body := h.ownPlan(t)
	if code != http.StatusOK || !slices.ContainsFunc(p.Notes, func(n string) bool {
		return strings.Contains(n, "Once DBTrail connects as dbtrail_db, the plugin lets DBTrail's PostgreSQL port send to the database")
	}) {
		t.Fatalf("plan: %d %s", code, body)
	}
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Login != "new" || res.Forward != reportsOn || res.ForwardingOff ||
		!strings.HasSuffix(res.Message, "The plugin also let DBTrail's PostgreSQL port send to the database, as dbtrail_db, what the copy does not answer: reads only, and only of tables of the copy.") {
		t.Fatalf("apply: %d %s", code, body)
	}
	if _, routes := oc.sent(); !slices.Equal(routes, []string{captureYes}) {
		t.Errorf("routes %v", routes)
	}
	if strings.Contains(body, "Gen3rated") || strings.Contains(body, "pg-secret-pw") {
		t.Errorf("a password is in the answer: %s", body)
	}
}

// A yes DBTrail took back with the old login is given again, and the answer
// does not tell the user to do it by hand.
func TestOwnLoginForwardingGivenAgain(t *testing.T) {
	answer := func(off bool) string {
		b, _ := json.Marshal(map[string]any{"login": "new", "capturing": true, "monitor": map[string]any{"state": "running"}, "forwarding_off": off})
		return string(b)
	}
	h, oc, _ := ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	oc.status, oc.raw = http.StatusOK, answer(true)
	_, p, _ := h.ownPlan(t)
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Forward != reportsOn || res.ForwardingOff || strings.Contains(res.Message, "allow it again") {
		t.Fatalf("%d %s", code, body)
	}

	// DBTrail refuses the yes: what it took back stays off, and the answer
	// says both.
	h, oc, _ = ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	oc.status, oc.raw = http.StatusOK, answer(true)
	oc.routeStatus, oc.routeError = http.StatusForbidden, "forbidden: the registration token only calls GET /api/servers"
	_, p, _ = h.ownPlan(t)
	code, res, body = h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Forward != reportsOldDBTrail || !res.ForwardingOff ||
		!strings.Contains(res.Message, "allow it again") || !strings.Contains(res.Message, "older than this plugin") {
		t.Fatalf("refused: %d %s", code, body)
	}
}

// The yes is not asked for when DBTrail does not use the new login, when the
// server forwards with an account of its own, or on MySQL.
func TestOwnLoginNoForwarding(t *testing.T) {
	// DBTrail kept the old login.
	h, oc, _ := ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	oc.status, oc.raw = http.StatusOK, `{"login":"old","capturing":true,"monitor":{"state":"running"},"error_code":"checks_failed","doctor":{"checks":[{"name":"x","status":"fail"}]}}`
	_, p, _ := h.ownPlan(t)
	if code, res, body := h.ownApply(t, planBody(p)); code != http.StatusOK || res.Forward != "" {
		t.Errorf("old login: %d %s", code, body)
	}
	if _, routes := oc.sent(); len(routes) != 0 {
		t.Errorf("old login: routes %v", routes)
	}

	// A forwarding account of its own.
	h, oc, _ = ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	oc.servers[0]["route_user"] = "reader"
	code, p, body := h.ownPlan(t)
	if code != http.StatusOK || slices.ContainsFunc(p.Notes, func(n string) bool { return strings.Contains(n, "PostgreSQL port") }) {
		t.Fatalf("plan: %d %s", code, body)
	}
	if code, res, body := h.ownApply(t, planBody(p)); code != http.StatusOK || res.Login != "new" || res.Forward != "" {
		t.Errorf("forwarding user: %d %s", code, body)
	}
	if _, routes := oc.sent(); len(routes) != 0 {
		t.Errorf("forwarding user: routes %v", routes)
	}

	// MySQL: its port does not forward with the capture account.
	h, oc, _ = ownHarness(t, "percona-xtradb-cluster")
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	_, p, _ = h.ownPlan(t)
	if code, res, body := h.ownApply(t, planBody(p)); code != http.StatusOK || res.Login != "new" || res.Forward != "" ||
		res.Message != "DBTrail now connects as dbtrail_db. Its capture runs and has reached the database." {
		t.Errorf("mysql: %d %s", code, body)
	}
	if _, routes := oc.sent(); len(routes) != 0 {
		t.Errorf("mysql: routes %v", routes)
	}
}

// The words of a forwarding that did not go through, each whole.
func TestOwnForwardText(t *testing.T) {
	for _, tc := range []struct {
		r    ownLoginResult
		want string
	}{
		{ownLoginResult{Forward: reportsOn, ForwardWarning: "it is a superuser."}, " The plugin also let DBTrail's PostgreSQL port send to the database, as dbtrail_db, what the copy does not answer: reads only, and only of tables of the copy. DBTrail warns about that role: it is a superuser."},
		{ownLoginResult{Forward: reportsRefused, ForwardNote: "DBTrail refused it (HTTP 403): no."}, " DBTrail's PostgreSQL port does not forward as dbtrail_db yet, which reports through the port need: DBTrail refused it: DBTrail refused it (HTTP 403): no. Press Prepare reports on this tab to try again."},
		{ownLoginResult{Forward: reportsMaybe}, " The plugin asked DBTrail to let its PostgreSQL port forward as dbtrail_db, which reports through the port need, and DBTrail's answer did not arrive. The tab shows whether the port serves this server, and offers Prepare reports when it does not."},
	} {
		if got := ownForwardText("dbtrail_db", tc.r); got != tc.want {
			t.Errorf("%+v:\n got %q\nwant %q", tc.r, got, tc.want)
		}
	}
}
