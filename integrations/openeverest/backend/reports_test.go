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

func (h *harness) allowForwarding(t *testing.T, query, token string) (int, reportsResult, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/allow-forwarding?"+query, nil)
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

func (c *registrationCore) sent() (routes []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.routes)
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

// On MySQL there is nothing to allow: the tab offers nothing and a click asks
// DBTrail for nothing.
func TestAllowForwardingMySQL(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	c.servers = []map[string]any{mysqlSaved()}
	if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.Reports != nil {
		t.Errorf("status: %s", body)
	}
	code, res, body := h.allowForwarding(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Forward != reportsNothing || res.Server != "db.ns" {
		t.Errorf("%d %s", code, body)
	}
	if routes := c.sent(); len(routes) != 0 {
		t.Errorf("sent routes %v", routes)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.misuse) != 0 {
		t.Errorf("sent %v", c.misuse)
	}
}

// DBTrail's words reach the tab without the database's password.
func TestAllowForwardingRedacts(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	c.servers = []map[string]any{pgSaved("dbtrail_db")}
	c.routeStatus, c.routeError = http.StatusBadRequest, "cannot read with postgres:pg-secret-pw@db"
	code, res, body := h.allowForwarding(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Forward != reportsRefused || strings.Contains(body, "secret-pw") || !strings.Contains(res.ForwardNote, "[password]") {
		t.Errorf("%d %s", code, body)
	}
}

// PostgreSQL: forwarding is asked for only when DBTrail connects with its
// own login, with the one body DBTrail takes.
func TestAllowForwardingPostgresForwarding(t *testing.T) {
	// DBTrail's own login.
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	c.servers = []map[string]any{pgSaved("dbtrail_db")}
	_, st, body := h.status(t, instanceQuery, "tok")
	if rp := st.DBTrail.Reports; rp == nil || !rp.Button || !rp.Forward || rp.NeedsOwnLogin || st.DBTrail.PortRefused == "" {
		t.Fatalf("status: %s", body)
	}
	c.routeWarning = "the role can bypass row-level security"
	code, res, body := h.allowForwarding(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Forward != reportsOn || res.ForwardWarning != "the role can bypass row-level security" {
		t.Fatalf("%d %s", code, body)
	}
	if routes := c.sent(); !slices.Equal(routes, []string{captureYes}) {
		t.Errorf("sent routes %v", routes)
	}
	// The port serves it now: nothing left to do. No copy yet, so no line.
	if _, st, body = h.status(t, instanceQuery, "tok"); st.DBTrail.Reports != nil || st.DBTrail.PortRefused != "" {
		t.Errorf("status after: %s", body)
	}

	// The account OpenEverest publishes: the plugin asks DBTrail for nothing.
	h, c = turnOnHarness(t, "provider-cloudnative-pg")
	c.servers = []map[string]any{pgSaved("postgres")}
	_, st, body = h.status(t, instanceQuery, "tok")
	if rp := st.DBTrail.Reports; rp == nil || rp.Button || rp.Forward || !rp.NeedsOwnLogin || !rp.PublishedAccount {
		t.Fatalf("status: %s", body)
	}
	code, res, body = h.allowForwarding(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Forward != reportsNeedsOwnLogin || !res.PublishedAccount {
		t.Fatalf("%d %s", code, body)
	}
	if routes := c.sent(); len(routes) != 0 {
		t.Errorf("sent routes %v", routes)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.misuse) != 0 {
		t.Errorf("sent %v", c.misuse)
	}
}

// An account made by hand, neither the one OpenEverest publishes nor the
// login the plugin creates (#3906): DBTrail's own login still comes first,
// and nothing says DBTrail connects with the published account.
func TestAllowForwardingHandMadeAccount(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	if h.ev.conn["username"] == "dbtrail_p3" || h.ev.conn["username"] == "" {
		t.Fatalf("the harness publishes %q", h.ev.conn["username"])
	}
	c.servers = []map[string]any{pgSaved("dbtrail_p3")}
	_, st, body := h.status(t, instanceQuery, "tok")
	if rp := st.DBTrail.Reports; rp == nil || rp.Button || rp.Forward || !rp.NeedsOwnLogin || rp.PublishedAccount {
		t.Fatalf("status: %s", body)
	}
	if strings.Contains(body, "published_account") {
		t.Errorf("status names the published account: %s", body)
	}
	code, res, body := h.allowForwarding(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Forward != reportsNeedsOwnLogin || res.PublishedAccount || strings.Contains(body, "published_account") {
		t.Fatalf("%d %s", code, body)
	}
	if routes := c.sent(); len(routes) != 0 {
		t.Errorf("sent routes %v", routes)
	}
}

func TestPublishedAccount(t *testing.T) {
	cases := []struct {
		name string
		conn *connection
		user string
		want bool
	}{
		{"the published one", &connection{Username: "postgres"}, "postgres", true},
		{"spaces around either", &connection{Username: " postgres "}, "postgres\n", true},
		{"made by hand", &connection{Username: "postgres"}, "dbtrail_p3", false},
		{"other case is another role", &connection{Username: "postgres"}, "Postgres", false},
		{"DBTrail names none", &connection{Username: "postgres"}, "", false},
		{"neither names one", &connection{}, "", false},
		{"no connection details", nil, "postgres", false},
	}
	for _, c := range cases {
		if got := publishedAccount(c.conn, dbtrailServer{SourceUser: c.user}); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// Servers the plugin leaves alone: one with a forwarding account of its own,
// one whose forwarding account is the capture account, one whose account
// DBTrail does not name, and one the port serves.
func TestAllowForwardingForwardingLeftAlone(t *testing.T) {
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
		if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.Reports != nil {
			t.Errorf("%s: status %s", name, body)
		}
		code, res, body := h.allowForwarding(t, instanceQuery, "tok")
		if code != http.StatusOK || res.Forward != reportsNothing {
			t.Errorf("%s: %d %s", name, code, body)
		}
		if routes := c.sent(); len(routes) != 0 {
			t.Errorf("%s: sent routes %v", name, routes)
		}
	}
}

// What DBTrail answers to the yes, each in its own word.
func TestAllowForwardingForwardAnswers(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		msg        string
		want, note string
	}{
		{"an older DBTrail, with the code", http.StatusForbidden, "forbidden: the registration token only calls GET /api/servers|" + codeTokenRoute, reportsOldDBTrail, ""},
		{"an older DBTrail", http.StatusForbidden, "forbidden: the registration token only calls GET /api/servers, POST /api/servers", reportsOldDBTrail, ""},
		{"outside the cluster", http.StatusForbidden, "the source is not a service name inside the cluster", reportsRefused, "not a service name inside the cluster"},
		{"the source cannot be read", http.StatusBadRequest, "the server's source cannot be read", reportsRefused, "source cannot be read"},
		{"a broken DBTrail", http.StatusBadGateway, "", reportsMaybe, "HTTP 502"},
	} {
		h, c := turnOnHarness(t, "provider-cloudnative-pg")
		c.servers = []map[string]any{pgSaved("dbtrail_db")}
		c.routeStatus, c.routeError = tc.status, tc.msg
		if msg, code, ok := strings.Cut(tc.msg, "|"); ok {
			c.routeError, c.routeCode = msg, code
		}
		code, res, body := h.allowForwarding(t, instanceQuery, "tok")
		if code != http.StatusOK || res.Forward != tc.want || !strings.Contains(res.ForwardNote, tc.note) || (tc.note == "") != (res.ForwardNote == "") {
			t.Errorf("%s: %d %s", tc.name, code, body)
		}
	}
}

// A yes DBTrail saved while its port still does not forward is not said as
// done, and the list keeps the refusal.
func TestAllowForwardingForwardingStaysOff(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	c.servers = []map[string]any{pgSaved("dbtrail_db")}
	c.routeOff = true
	code, res, body := h.allowForwarding(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Forward != reportsRefused || !strings.Contains(res.ForwardNote, "not one the port can forward with") {
		t.Errorf("%d %s", code, body)
	}
}

// Who may press it: the user Turn on DBTrail lets, on a database DBTrail
// records, with a registration token.
func TestAllowForwardingRefusals(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	if code, _, body := h.allowForwarding(t, instanceQuery, "tok"); code != http.StatusConflict || !strings.Contains(body, "press Turn on DBTrail first") {
		t.Errorf("not recorded: %d %s", code, body)
	}
	c.servers = []map[string]any{mysqlSaved()}
	h.ev.perms = `{"enabled":true,"permissions":[["u","instances","read","*/*/*"],["u","instances","read-connection","*/*/*"]]}`
	if code, _, body := h.allowForwarding(t, instanceQuery, "tok"); code != http.StatusForbidden || !strings.Contains(body, "so you cannot allow DBTrail's port to forward for it") {
		t.Errorf("reads only: %d %s", code, body)
	}
	h.ev.perms = ""
	if code, _, body := h.allowForwarding(t, instanceQuery, "wrong"); code == http.StatusOK {
		t.Errorf("a token OpenEverest refuses: %d %s", code, body)
	}
	if code, _, body := h.allowForwarding(t, instanceQuery, ""); code != http.StatusUnauthorized {
		t.Errorf("no token: %d %s", code, body)
	}
	// One click at a time for an instance, shared with the other buttons.
	ref := instanceRef{k8sCluster: "main", namespace: "ns", name: "db"}
	h.srv.turnOns.take(ref, clickTurnOn)
	if code, _, body := h.allowForwarding(t, instanceQuery, "tok"); code != http.StatusConflict || !strings.Contains(body, "already being turned on") {
		t.Errorf("during a turn on: %d %s", code, body)
	}
	h.srv.turnOns.end(ref)
	h.srv.turnOns.take(ref, clickForward)
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop); code != http.StatusConflict || !strings.Contains(body, "is being allowed to forward") {
		t.Errorf("turn on during it: %d %s", code, body)
	}
	h.srv.turnOns.end(ref)
	if routes := c.sent(); len(routes) != 0 {
		t.Errorf("a refused click sent routes %v", routes)
	}
	// Without a registration token there is no button, and no click.
	h.srv.registration = nil
	if code, _, body := h.allowForwarding(t, instanceQuery, "tok"); code != http.StatusServiceUnavailable {
		t.Errorf("no token: %d %s", code, body)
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
	if routes := oc.sent(); !slices.Equal(routes, []string{captureYes}) {
		t.Errorf("routes %v", routes)
	}
	if strings.Contains(body, "Gen3rated") || strings.Contains(body, "pg-secret-pw") {
		t.Errorf("a password is in the answer: %s", body)
	}
}

// DBTrail's warning about the login it saved the yes for reaches the tab
// through the own-login answer: in its own field, which the tab reads to draw
// the result as a warning, and in the message, which still says the plugin
// let the port forward.
func TestOwnLoginForwardWarning(t *testing.T) {
	h, oc, _ := ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	oc.servers[0]["pg_port_refused"] = portRefusedText
	oc.routeWarning = "the role can bypass row-level security"
	_, p, _ := h.ownPlan(t)
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Forward != reportsOn ||
		!strings.Contains(body, `"forward_warning":"the role can bypass row-level security"`) ||
		!strings.Contains(res.Message, "The plugin also let DBTrail's PostgreSQL port send to the database, as dbtrail_db") ||
		!strings.HasSuffix(res.Message, " DBTrail warned about that role: the role can bypass row-level security.") {
		t.Fatalf("apply: %d %s", code, body)
	}
}

// A warning of only spaces is none: not in the answer, not in the words.
func TestForwardWarningOfSpacesIsNone(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	c.servers = []map[string]any{pgSaved("dbtrail_db")}
	c.routeWarning = " \n\t "
	code, res, body := h.allowForwarding(t, instanceQuery, "tok")
	if code != http.StatusOK || res.Forward != reportsOn || strings.Contains(body, "forward_warning") {
		t.Fatalf("allow forwarding: %d %s", code, body)
	}

	h2, oc, _ := ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	oc.servers[0]["pg_port_refused"] = portRefusedText
	oc.routeWarning = "  "
	_, p, _ := h2.ownPlan(t)
	code, ores, body := h2.ownApply(t, planBody(p))
	if code != http.StatusOK || ores.Forward != reportsOn || strings.Contains(body, "forward_warning") || strings.Contains(ores.Message, "warned") {
		t.Fatalf("own login: %d %s", code, body)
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
	if code != http.StatusOK || res.Forward != reportsOldDBTrail || !strings.Contains(body, `"forward":"old_dbtrail"`) || !res.ForwardingOff ||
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
	if routes := oc.sent(); len(routes) != 0 {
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
	if routes := oc.sent(); len(routes) != 0 {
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
	if routes := oc.sent(); len(routes) != 0 {
		t.Errorf("mysql: routes %v", routes)
	}
}

// The words of how the forwarding went, each whole. Each says what happened
// at the click, never what the port does now: the tab keeps the result while
// the card above it moves on.
func TestOwnForwardText(t *testing.T) {
	for _, tc := range []struct {
		r    ownLoginResult
		want string
	}{
		{ownLoginResult{Forward: reportsOn}, " The plugin also let DBTrail's PostgreSQL port send to the database, as dbtrail_db, what the copy does not answer: reads only, and only of tables of the copy."},
		{ownLoginResult{Forward: reportsOn, ForwardWarning: "it is a superuser."}, " The plugin also let DBTrail's PostgreSQL port send to the database, as dbtrail_db, what the copy does not answer: reads only, and only of tables of the copy. DBTrail warned about that role: it is a superuser."},
		{ownLoginResult{Forward: reportsRefused, ForwardNote: "DBTrail refused it (HTTP 403): no."}, " DBTrail refused to let its PostgreSQL port forward as dbtrail_db, which reports through the port need: DBTrail refused it (HTTP 403): no. Press Allow forwarding on this tab to try again."},
		{ownLoginResult{Forward: reportsRefused}, " DBTrail refused to let its PostgreSQL port forward as dbtrail_db, which reports through the port need. Press Allow forwarding on this tab to try again."},
		{ownLoginResult{Forward: reportsOldDBTrail}, " DBTrail did not let the plugin allow its PostgreSQL port to forward as dbtrail_db, which reports through the port need, so this DBTrail is older than this plugin. Upgrade DBTrail and its chart, then press Allow forwarding on this tab."},
		{ownLoginResult{Forward: reportsMaybe}, " The plugin asked DBTrail to let its PostgreSQL port forward as dbtrail_db, which reports through the port need, and DBTrail's answer did not arrive. The tab shows whether the port serves this server, and offers Allow forwarding when it does not."},
	} {
		got := ownForwardText("dbtrail_db", tc.r)
		if got != tc.want {
			t.Errorf("%+v:\n got %q\nwant %q", tc.r, got, tc.want)
		}
		t.Logf("%s:%s", tc.r.Forward, got)
	}
}

// The button is offered only to a user who may press it, and only with a
// registration token; what is left to do is said either way.
func TestAllowForwardingButtonNeedsPermissionAndToken(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	c.servers = []map[string]any{pgSaved("dbtrail_db")}
	h.ev.perms = `{"enabled":true,"permissions":[["u","instances","read","*/*/*"],["u","instances","read-connection","*/*/*"]]}`
	if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.Reports == nil || st.DBTrail.Reports.Button || !st.DBTrail.Reports.Forward {
		t.Errorf("status, reads only: %s", body)
	}
	h.ev.perms = ""
	if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.Reports == nil || !st.DBTrail.Reports.Button {
		t.Errorf("status, may update: %s", body)
	}
	h.srv.registration = nil
	if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.Reports == nil || st.DBTrail.Reports.Button || !st.DBTrail.Reports.Forward {
		t.Errorf("status, no token: %s", body)
	}
}
