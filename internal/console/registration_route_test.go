package console

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/dbtrail/dbtrail/ext"
)

// The registration token on PUT /api/servers/{id}/route with
// {"capture_account": true}, through the real middleware and handlers.
// Edge cases, one row or test each: every other body (another field, a user
// or password, false, null, a string, a number, an object, an array, a BOM,
// an empty or non-JSON body, a second JSON value, other letter case, a key
// given twice), the size limit at 4096 and 4097 bytes; an outside MySQL and
// PostgreSQL source, an edited one, one with no source; what the ports do
// after the yes (capture account, a forwarding user of its own); a MySQL or
// MariaDB server, refused (#3832); the warning about the capture role kept
// to a fixed sentence, and the role checked once, not on every repeat
// (#3831); a save that fails;
// the access token, a scoped session, and the monitoring and history tokens
// unchanged or kept off; the neighbours that need the same permission, and
// POST /api/servers/{id}/baseline, kept off.

// newRegistrationRouteServer is newRegistrationServer with a recording
// baseline controller and an empty registry: each test adds its servers.
func newRegistrationRouteServer(t *testing.T) (*Server, *stubBaselineCtrl) {
	t.Helper()
	return newRegistrationRouteServerWith(t, &stubMonitorCtrl{})
}

func newRegistrationRouteServerWith(t *testing.T, mctrl MonitorController) (*Server, *stubBaselineCtrl) {
	t.Helper()
	clearStores(t)
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	bctrl := &stubBaselineCtrl{status: BaselineStatus{State: "running", Since: "2026-12-25T01:02:03Z"}}
	srv, err := New(Config{
		Listen:            regTestHost,
		Token:             monTestAccess,
		MonitoringToken:   monTestToken,
		HistoryToken:      histTestToken,
		RegistrationToken: regTestToken,
		Registry:          reg,
		MonitorCtrl:       mctrl,
		BaselineCtrl:      bctrl,
		AuthPath:          filepath.Join(t.TempDir(), "auth.yaml"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv, bctrl
}

// addRouteServer adds a server with source and a folder of its own.
func addRouteServer(t *testing.T, srv *Server, e ServerEntry) ServerEntry {
	t.Helper()
	if e.DSN == "" {
		e.DSN = "u:" + monTestDSNSecret + "@tcp(127.0.0.1:9)/idx_" + e.Name
	}
	if e.BaselineDir == "" {
		e.BaselineDir = t.TempDir()
	}
	added, err := srv.cm.reg.Add(e)
	if err != nil {
		t.Fatal(err)
	}
	return added
}

const (
	regPGInCluster  = "postgres://repl:" + monTestSourceSecret + "@pg.shop.svc:5432/app?sslmode=require"
	regPGOutside    = "postgres://repl:" + monTestSourceSecret + "@10.0.0.5:5432/app?sslmode=require"
	regMySQLOutside = "repl:" + monTestSourceSecret + "@tcp(10.0.0.5:3306)/"
)

// errorOf reads the error sentence and code of an answer.
func errorOf(t *testing.T, rec interface{ Bytes() []byte }) (msg, code string) {
	t.Helper()
	var out struct{ Error, Code string }
	_ = json.Unmarshal(rec.Bytes(), &out)
	return out.Error, out.Code
}

// jsonKeysOf is the set of top-level keys of a JSON object.
func jsonKeysOf(t *testing.T, b []byte) []string {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("%s: %v", b, err)
	}
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}

func TestRegistrationAllowedRoutesAreTheFive(t *testing.T) {
	want := []tokenRoute{
		{"GET", "/api/servers"},
		{"POST", "/api/servers"},
		{"POST", "/api/servers/{}/monitor/start"},
		{"POST", "/api/servers/{}/source-login"},
		{"PUT", "/api/servers/{}/route"},
	}
	if !slices.Equal(registrationAllowedRoutes, want) {
		t.Errorf("registrationAllowedRoutes = %v, want %v", registrationAllowedRoutes, want)
	}
}

// evil.com.svc is a service named evil in a namespace named com: the rule is
// on the shape of the name, and this pins today's answer.
func TestInClusterServiceHostTakesEvilComSvc(t *testing.T) {
	if err := inClusterServiceHost("evil.com.svc"); err != nil {
		t.Errorf("evil.com.svc = %v, want accepted as <service>.<namespace>.svc", err)
	}
}

// The full read and the routes near PUT /api/servers/{id}/route stay closed
// to the registration token, with the 403 that lists what it may call: the
// route list keeps them off, as it keeps PUT /api/servers/{id} off, and the
// policy holds no baseline:create.
func TestRegistrationTokenNeighboursOfTheRouteStayClosed(t *testing.T) {
	srv, bctrl := newRegistrationRouteServer(t)
	e := addRouteServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
	for _, c := range []struct{ method, path string }{
		{"POST", "/api/servers/" + e.ID + "/baseline"},
		{"POST", "/api/servers/" + e.ID + "/baseline/restore"},
		{"POST", "/api/servers/" + e.ID + "/sql-export"},
		{"POST", "/api/servers/" + e.ID + "/verify"},
		{"GET", "/api/servers/" + e.ID + "/baseline/estimate"},
		{"GET", "/api/servers/" + e.ID + "/baseline"},
		{"DELETE", "/api/servers/" + e.ID + "/route"},
		{"PUT", "/api/servers/" + e.ID},
	} {
		rec := regDo(t, srv, c.method, c.path, regTestToken, `{"capture_account":true}`)
		if msg, code := errorOf(t, rec.Body); rec.Code != http.StatusForbidden || msg != registrationRouteMessage || code != reasonRegistrationTokenRoute {
			t.Errorf("%s %s = %d %s, want the registration token's 403", c.method, c.path, rec.Code, rec.Body)
		}
	}
	if len(bctrl.triggered) != 0 {
		t.Errorf("triggered %+v, want nothing started", bctrl.triggered)
	}
	if got, _ := srv.cm.reg.Get(e.ID); got.ForwardWithCaptureAccount {
		t.Error("a refused request saved the answer")
	}
}

// The monitoring and history tokens do not call the route.
func TestOtherTokensCannotForward(t *testing.T) {
	srv, bctrl := newRegistrationRouteServer(t)
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	for _, tok := range []string{monTestToken, histTestToken} {
		if rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", tok, `{"capture_account":true}`); rec.Code != http.StatusForbidden {
			t.Errorf("route with %s = %d %s, want 403", tok, rec.Code, rec.Body)
		}
	}
	if len(bctrl.triggered) != 0 {
		t.Errorf("triggered %+v, want nothing started", bctrl.triggered)
	}
	if got, _ := srv.cm.reg.Get(e.ID); got.ForwardWithCaptureAccount {
		t.Error("another token saved the answer")
	}
}

// registrationAnswerKeys are the keys the token's 200 on the route may carry.
var registrationAnswerKeys = []string{"id", "name", "flavor", "has_source", "source_host", "source_port", "source_database", "monitor_state", "forwarding", "forwarding_note", "capture_account_warning"}

func TestRegistrationTokenAllowsForwardingWithTheCaptureAccount(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	srv, _ := newRegistrationRouteServer(t)
	exact := `{"capture_account":true}`
	for i, body := range []string{
		exact,
		"{ \"capture_account\" :\n\ttrue }\n",
		// A key given twice counts once, its last value, as the full-access
		// decoder reads it.
		`{"capture_account":false,"capture_account":true}`,
		// Exactly at the limit.
		exact + strings.Repeat(" ", 4096-len(exact)),
	} {
		e := addRouteServer(t, srv, ServerEntry{Name: "pg" + string(rune('a'+i)), SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
		before, _ := srv.cm.reg.Get(e.ID)
		rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, body)
		if rec.Code != http.StatusOK {
			t.Errorf("%q = %d %s, want 200", body, rec.Code, rec.Body)
			continue
		}
		after, _ := srv.cm.reg.Get(e.ID)
		if !after.ForwardWithCaptureAccount || after.ForwardWithCaptureAccountFor != "repl@pg.shop.svc:5432" {
			t.Errorf("%q: saved %v for %q, want yes for repl@pg.shop.svc:5432", body, after.ForwardWithCaptureAccount, after.ForwardWithCaptureAccountFor)
		}
		want := before
		want.ForwardWithCaptureAccount, want.ForwardWithCaptureAccountFor = after.ForwardWithCaptureAccount, after.ForwardWithCaptureAccountFor
		if a, b := entryJSON(t, after), entryJSON(t, want); a != b {
			t.Errorf("%q: something other than the answer changed:\n got %s\nwant %s", body, a, b)
		}
		for _, k := range jsonKeysOf(t, rec.Body.Bytes()) {
			if !slices.Contains(registrationAnswerKeys, k) {
				t.Errorf("%q: the answer carries %q: %s", body, k, rec.Body)
			}
		}
		var out registrationCaptureAnswerDTO
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Forwarding != "capture_account" || out.ForwardingNote != "" {
			t.Errorf("%q: forwarding %q %q (%v), want capture_account", body, out.Forwarding, out.ForwardingNote, err)
		}
		for _, secret := range []string{monTestDSNSecret, monTestSourceSecret, e.BaselineDir, "repl"} {
			if strings.Contains(rec.Body.String(), secret) {
				t.Errorf("%q: the answer holds %q", body, secret)
			}
		}
		if log := buf.String(); !strings.Contains(log, "forwarding with the capture account allowed with the registration token") || !strings.Contains(log, "id="+e.ID) || !strings.Contains(log, "remote=") {
			t.Errorf("%q: log = %q, want the change named with the registration token", body, log)
		}
		buf.Reset()
	}
}

// What the port does after the yes, said without an account or an address.
func TestRegistrationTokenRouteSaysWhatForwards(t *testing.T) {
	srv, _ := newRegistrationRouteServer(t)
	own := addRouteServer(t, srv, ServerEntry{Name: "own", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p",
		RouteDSN: "postgres://fwdself:" + monTestRouteSecret + "@pg.shop.svc:5432/app?sslmode=require"})
	rec := regDo(t, srv, "PUT", "/api/servers/"+own.ID+"/route", regTestToken, `{"capture_account":true}`)
	var out registrationCaptureAnswerDTO
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &out) != nil || out.Forwarding != "forwarding_user" || !strings.Contains(out.ForwardingNote, "own forwarding user") {
		t.Errorf("%d %s, want forwarding_user with its note", rec.Code, rec.Body)
	}
	for _, leak := range []string{"fwdself", monTestRouteSecret, monTestSourceSecret, "repl"} {
		if strings.Contains(rec.Body.String(), leak) {
			t.Errorf("the answer holds %q", leak)
		}
	}
}

// The token's yes on a MySQL or MariaDB server inside the cluster is refused
// and nothing is stored (#3832): the MySQL port never forwards with the
// capture account, so the yes would only change that port's refusal
// sentence. Edge cases: MySQL, MariaDB, an entry with no flavor (MySQL), one
// with a forwarding user of its own, one that already holds a yes a person
// gave (kept, not taken back), a PostgreSQL edited to MySQL between the
// first check and the save; the access token and a session unchanged.
func TestRegistrationTokenRefusesAServerThatIsNotPostgres(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	sink := installFakeSink(t)
	ctrl := &countingWarnerCtrl{}
	srv, _ := newRegistrationRouteServerWith(t, ctrl)
	const mariaSource = "repl:" + monTestSourceSecret + "@tcp(maria.shop.svc:3306)/"
	plain := addRouteServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
	explicit := addRouteServer(t, srv, ServerEntry{Name: "explicit", SourceDSN: "repl:" + monTestSourceSecret + "@tcp(db2.shop.svc:3306)/", Flavor: FlavorMySQL})
	maria := addRouteServer(t, srv, ServerEntry{Name: "maria", SourceDSN: mariaSource, Flavor: FlavorMariaDB})
	own := addRouteServer(t, srv, ServerEntry{Name: "own", SourceDSN: "repl:" + monTestSourceSecret + "@tcp(db3.shop.svc:3306)/",
		RouteDSN: "app_ro:" + monTestRouteSecret + "@tcp(db3.shop.svc:3306)/"})
	for _, e := range []ServerEntry{plain, explicit, maria, own} {
		before, _ := srv.cm.reg.Get(e.ID)
		_, refusedBefore := srv.flashbackForwardDSN(e.ID)
		buf.Reset()
		rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, `{"capture_account":true}`)
		msg, code := errorOf(t, rec.Body)
		if rec.Code != http.StatusBadRequest || code != "registration_not_postgres" || !strings.Contains(msg, "PostgreSQL server only") || !strings.Contains(msg, "nothing was saved") {
			t.Errorf("%s: %d %s, want 400 registration_not_postgres", e.Name, rec.Code, rec.Body)
		}
		for _, leak := range []string{monTestSourceSecret, monTestRouteSecret, "repl", "app_ro", ".shop.svc"} {
			if strings.Contains(rec.Body.String(), leak) {
				t.Errorf("%s: the answer holds %q", e.Name, leak)
			}
		}
		after, _ := srv.cm.reg.Get(e.ID)
		if a, b := entryJSON(t, after), entryJSON(t, before); a != b {
			t.Errorf("%s: a refused request changed the server:\n got %s\nwant %s", e.Name, a, b)
		}
		// What the MySQL port says when it refuses to forward is what it
		// said before.
		if _, refusedAfter := srv.flashbackForwardDSN(e.ID); refusedAfter != refusedBefore || strings.Contains(refusedAfter, "allows forwarding with the account DBTrail captures with") {
			t.Errorf("%s: the port's refusal went from %q to %q", e.Name, refusedBefore, refusedAfter)
		}
		if log := buf.String(); !strings.Contains(log, "registration token refused") || !strings.Contains(log, "reason=registration_not_postgres") || !strings.Contains(log, "id="+e.ID) {
			t.Errorf("%s: log = %q, want the refusal with its reason", e.Name, log)
		}
		if strings.Contains(buf.String(), "allowed with the registration token") {
			t.Errorf("%s: the log says the change was allowed: %s", e.Name, buf.String())
		}
	}
	if ctrl.calls.Load() != 0 {
		t.Errorf("the capture role was checked %d times for refused requests, want 0", ctrl.calls.Load())
	}
	// Not a denial: the token may reach these servers, and nothing is audited.
	if evs := sink.all(); len(evs) != 0 {
		t.Errorf("audit events %+v, want none", evs)
	}

	// A yes a person gave is kept: the refusal stores nothing, in either way.
	if rec := regDo(t, srv, "PUT", "/api/servers/"+plain.ID+"/route", monTestAccess, `{"capture_account":true}`); rec.Code != http.StatusOK {
		t.Fatalf("access token = %d %s, want 200", rec.Code, rec.Body)
	}
	held, _ := srv.cm.reg.Get(plain.ID)
	if !held.ForwardWithCaptureAccount || held.ForwardWithCaptureAccountFor != "repl@db.shop.svc:3306" {
		t.Fatalf("the access token's yes on MySQL: %v for %q, want it saved as before", held.ForwardWithCaptureAccount, held.ForwardWithCaptureAccountFor)
	}
	if rec := regDo(t, srv, "PUT", "/api/servers/"+plain.ID+"/route", regTestToken, `{"capture_account":true}`); rec.Code != http.StatusBadRequest {
		t.Errorf("token on a MySQL that holds a yes = %d %s, want 400", rec.Code, rec.Body)
	}
	if got, _ := srv.cm.reg.Get(plain.ID); entryJSON(t, got) != entryJSON(t, held) {
		t.Errorf("the token changed a MySQL server that held a yes: %s", entryJSON(t, got))
	}
	// A session with full access keeps its answer too.
	tok, _, err := srv.sessions.IssueWithPolicy("ops@example.com", &ext.AccessPolicy{Permissions: []ext.Permission{ext.PermServersRead, ext.PermServersWrite}})
	if err != nil {
		t.Fatal(err)
	}
	if rec := regDo(t, srv, "PUT", "/api/servers/"+maria.ID+"/route", tok, `{"capture_account":true}`); rec.Code != http.StatusOK {
		t.Errorf("session = %d %s, want 200", rec.Code, rec.Body)
	}
	if got, _ := srv.cm.reg.Get(maria.ID); !got.ForwardWithCaptureAccount {
		t.Error("the session's yes on MariaDB was not saved")
	}

	// A PostgreSQL made a MySQL between the first check and the save: the
	// check under the registry's lock refuses.
	pgSrv, _ := newRegistrationRouteServer(t) // one installation per family
	pg := addRouteServer(t, pgSrv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	registrationCaptureBeforeSave = func(id string) {
		if err := pgSrv.cm.reg.UpdateWith(id, func(cur ServerEntry) (ServerEntry, bool) {
			cur.Flavor, cur.SourceDSN, cur.SourceSlot, cur.SourcePublication = FlavorMySQL, "repl:"+monTestSourceSecret+"@tcp(db4.shop.svc:3306)/", "", ""
			return cur, true
		}); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { registrationCaptureBeforeSave = nil })
	rec := regDo(t, pgSrv, "PUT", "/api/servers/"+pg.ID+"/route", regTestToken, `{"capture_account":true}`)
	if _, code := errorOf(t, rec.Body); rec.Code != http.StatusBadRequest || code != "registration_not_postgres" {
		t.Errorf("edited to MySQL before the save: %d %s, want 400 registration_not_postgres", rec.Code, rec.Body)
	}
	if got, _ := pgSrv.cm.reg.Get(pg.ID); got.IsPostgres() || got.ForwardWithCaptureAccount {
		t.Error("edited to MySQL before the save: the answer was stored")
	}
}

// countingWarnerCtrl counts the capture role checks and answers them with
// its warning.
type countingWarnerCtrl struct {
	stubMonitorCtrl
	calls   atomic.Int64
	warning string
}

func (c *countingWarnerCtrl) CaptureRoleWarning(context.Context, ServerEntry) string {
	c.calls.Add(1)
	return c.warning
}

// The capture role check opens a connection to the source, and the token
// gets a fixed sentence for whatever it finds: a repeat of the token's
// request, which a controller sends on a timer, does not run it (#3831).
// Edge cases: the first request (checked, sentence given), repeats (not
// checked, no sentence), a yes a person gave first (the token's request
// changes nothing: not checked), a yes given for another account (the
// request turns forwarding on again: checked), a server with a forwarding
// user of its own (never checked, by anybody), a person saving the setting
// over and over (checked every time, real words every time).
func TestRegistrationTokenRepeatDoesNotCheckTheCaptureRoleAgain(t *testing.T) {
	const real = `The role "pgadmin_master" is a superuser`
	ctrl := &countingWarnerCtrl{warning: real}
	srv, _ := newRegistrationRouteServerWith(t, ctrl)
	put := func(id, token string) (int, string) {
		t.Helper()
		rec := regDo(t, srv, "PUT", "/api/servers/"+id+"/route", token, `{"capture_account":true}`)
		var out struct {
			Forwarding string `json:"forwarding"`
			Warning    string `json:"capture_account_warning"`
		}
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &out) != nil {
			t.Fatalf("PUT = %d %s, want 200", rec.Code, rec.Body)
		}
		if token == regTestToken && out.Forwarding != "capture_account" && out.Forwarding != "forwarding_user" {
			t.Fatalf("forwarding %q: %s", out.Forwarding, rec.Body)
		}
		return int(ctrl.calls.Load()), out.Warning
	}
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	if n, w := put(e.ID, regTestToken); n != 1 || w != registrationCaptureWarning {
		t.Fatalf("the request that turns it on: %d checks, warning %q, want 1 and the fixed sentence", n, w)
	}
	for i := range 3 {
		if n, w := put(e.ID, regTestToken); n != 1 || w != "" {
			t.Fatalf("repeat %d: %d checks, warning %q, want still 1 and no sentence", i+1, n, w)
		}
	}
	// The setting is still on after the repeats.
	if got, _ := srv.cm.reg.Get(e.ID); !got.ForwardWithCaptureAccount || !pgForwardTargetOf(got).CaptureAccount {
		t.Fatalf("after the repeats the server does not forward with the capture account: %+v", got)
	}
	// A person keeps the check and its words on every save.
	for i := range 2 {
		if n, w := put(e.ID, monTestAccess); n != 2+i || w != real {
			t.Fatalf("access token, save %d: %d checks, warning %q, want %d and the real warning", i+1, n, w, 2+i)
		}
	}
	base := int(ctrl.calls.Load())

	// A yes a person gave first: the token's request changes nothing.
	byPerson := addRouteServer(t, srv, ServerEntry{Name: "byperson", SourceDSN: "postgres://repl:" + monTestSourceSecret + "@pg2.shop.svc:5432/app?sslmode=require", Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	if n, _ := put(byPerson.ID, monTestAccess); n != base+1 {
		t.Fatalf("a person's first yes: %d checks, want %d", n, base+1)
	}
	if n, w := put(byPerson.ID, regTestToken); n != base+1 || w != "" {
		t.Errorf("the token after a person's yes: %d checks, warning %q, want no new check and no sentence", n, w)
	}

	// The yes was given for the account before: the source's user changed,
	// so the port stopped forwarding. The token's request turns it on again,
	// and that one is checked.
	if err := srv.cm.reg.UpdateWith(byPerson.ID, func(cur ServerEntry) (ServerEntry, bool) {
		cur.SourceDSN = "postgres://other:" + monTestSourceSecret + "@pg2.shop.svc:5432/app?sslmode=require"
		return cur, true
	}); err != nil {
		t.Fatal(err)
	}
	if got, _ := srv.cm.reg.Get(byPerson.ID); pgForwardTargetOf(got).CaptureAccount {
		t.Fatal("the yes still holds after the source's user changed; this case needs it not to")
	}
	if n, w := put(byPerson.ID, regTestToken); n != base+2 || w != registrationCaptureWarning {
		t.Errorf("the token after the source's user changed: %d checks, warning %q, want one more and the fixed sentence", n, w)
	}
	if n, w := put(byPerson.ID, regTestToken); n != base+2 || w != "" {
		t.Errorf("its repeat: %d checks, warning %q, want no new check", n, w)
	}

	// A forwarding user of its own: the capture account is not used, so
	// nobody's request checks it.
	own := addRouteServer(t, srv, ServerEntry{Name: "own", SourceDSN: "postgres://repl:" + monTestSourceSecret + "@pg3.shop.svc:5432/app?sslmode=require", Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p",
		RouteDSN: "postgres://fwdself:" + monTestRouteSecret + "@pg3.shop.svc:5432/app?sslmode=require"})
	for _, token := range []string{regTestToken, regTestToken, monTestAccess} {
		if n, w := put(own.ID, token); n != base+2 || w != "" {
			t.Errorf("a server with a forwarding user of its own: %d checks, warning %q, want none", n, w)
		}
	}
}

// warningMonitorCtrl answers the capture role check with a fixed warning.
type warningMonitorCtrl struct {
	stubMonitorCtrl
	warning string
}

func (c *warningMonitorCtrl) CaptureRoleWarning(context.Context, ServerEntry) string {
	return c.warning
}

// The warning about the capture role reaches the token as one fixed
// sentence: the real one names the role and can carry the driver's text.
func TestRegistrationTokenCaptureWarningIsFixed(t *testing.T) {
	const real = `The role "pgadmin_master" is a superuser; could not check: failed to connect to user=pgadmin_master database=app`
	srv, _ := newRegistrationRouteServerWith(t, &warningMonitorCtrl{warning: real})
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, `{"capture_account":true}`)
	var out registrationCaptureAnswerDTO
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &out) != nil || out.CaptureAccountWarning != registrationCaptureWarning {
		t.Fatalf("= %d %s, want the fixed warning", rec.Code, rec.Body)
	}
	for _, leak := range []string{"pgadmin_master", "user=", "database=", "failed to connect"} {
		if strings.Contains(rec.Body.String(), leak) {
			t.Errorf("the answer holds %q: %s", leak, rec.Body)
		}
	}
	// A person keeps the real warning.
	rec = regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", monTestAccess, `{"capture_account":true}`)
	var full serverDTO
	if json.Unmarshal(rec.Body.Bytes(), &full) != nil || full.CaptureAccountWarning != real {
		t.Errorf("access token warning = %q, want the real one", full.CaptureAccountWarning)
	}
}

func TestRegistrationTokenRouteBodyRefusals(t *testing.T) {
	srv, _ := newRegistrationRouteServer(t)
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	before, _ := srv.cm.reg.Get(e.ID)
	for _, body := range []string{
		`{"capture_account":false}`,
		`{"capture_account":null}`,
		`{"capture_account":"true"}`,
		`{"capture_account":1}`,
		`{"capture_account":{"on":true}}`,
		`{"capture_account":[true]}`,
		"\ufeff" + `{"capture_account":true}`,
		`{"capture_account":true,"user":"x"}`,
		`{"capture_account":true,"password":"secretpw"}`,
		`{"user":"fwd","password":"secretpw"}`,
		`{"user":"fwd"}`,
		`{"capture_account":true,"extra":1}`,
		`{"CAPTURE_ACCOUNT":true}`,
		`{"Capture_Account":true}`,
		`{"capture_account":true,"Capture_Account":false}`,
		`{"capture_account":true,"capture_account":false}`,
		`{}`,
		``,
		`not json`,
		`true`,
		`[{"capture_account":true}]`,
		`{"capture_account":true} {"user":"x"}`,
		`{"capture_account":true}{"capture_account":false}`,
	} {
		rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, body)
		if msg, code := errorOf(t, rec.Body); rec.Code != http.StatusBadRequest || msg != registrationRouteBodyMessage || code != reasonRegistrationFields {
			t.Errorf("%q = %d %s, want 400 with the body the token may send", body, rec.Code, rec.Body)
		}
		if strings.Contains(rec.Body.String(), "secretpw") {
			t.Errorf("%q: the refusal repeats the password", body)
		}
	}
	exact := `{"capture_account":true}`
	for _, body := range []string{
		exact + strings.Repeat(" ", 4097-len(exact)),
		`{"capture_account":true,"pad":"` + strings.Repeat("x", 5000) + `"}`,
	} {
		rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, body)
		if _, code := errorOf(t, rec.Body); rec.Code != http.StatusRequestEntityTooLarge || code != codeBodyTooLarge {
			t.Errorf("a body of %d bytes = %d %s, want 413 %q", len(body), rec.Code, rec.Body, codeBodyTooLarge)
		}
	}
	if after, _ := srv.cm.reg.Get(e.ID); entryJSON(t, after) != entryJSON(t, before) {
		t.Errorf("a refused body changed the server:\n got %s\nwant %s", entryJSON(t, after), entryJSON(t, before))
	}
}

func TestRegistrationTokenRouteSourceRefusals(t *testing.T) {
	srv, _ := newRegistrationRouteServer(t)
	pgOut := addRouteServer(t, srv, ServerEntry{Name: "pgout", SourceDSN: regPGOutside, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	edited := addRouteServer(t, srv, ServerEntry{Name: "edited", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	if err := srv.cm.reg.UpdateWith(edited.ID, func(cur ServerEntry) (ServerEntry, bool) {
		cur.SourceDSN = "postgres://repl:" + monTestSourceSecret + "@pg.example.com:5432/app?sslmode=require"
		return cur, true
	}); err != nil {
		t.Fatal(err)
	}
	noSource, err := srv.cm.reg.Add(ServerEntry{Name: "nosource", DSN: "u:p@tcp(127.0.0.1:9)/idx_ns", Flavor: FlavorPostgres})
	if err != nil {
		t.Fatal(err)
	}
	my, _ := newRegistrationRouteServer(t) // one installation per family
	myOut := addRouteServer(t, my, ServerEntry{Name: "myout", SourceDSN: regMySQLOutside})
	for _, c := range []struct {
		srv      *Server
		name, id string
		code     int
		reason   string
		msg      string
	}{
		{srv, "outside the cluster", pgOut.ID, 403, reasonRegistrationSourceRefused, "Kubernetes service name"},
		{my, "MySQL outside the cluster", myOut.ID, 403, reasonRegistrationSourceRefused, "Kubernetes service name"},
		{srv, "source edited to an outside name", edited.ID, 403, reasonRegistrationSourceRefused, "Kubernetes service name"},
		{srv, "no source", noSource.ID, 400, codeNoSource, "no source database"},
		{srv, "no such server", "nope", 404, codeUnknownServer, ErrUnknownServer.Error()},
		{srv, "the command-line server", bootServerID, 409, codeBootServer, "command-line server"},
	} {
		rec := regDo(t, c.srv, "PUT", "/api/servers/"+c.id+"/route", regTestToken, `{"capture_account":true}`)
		msg, code := errorOf(t, rec.Body)
		if rec.Code != c.code || code != c.reason || !strings.Contains(msg, c.msg) {
			t.Errorf("%s: %d %s, want %d %q %q", c.name, rec.Code, rec.Body, c.code, c.reason, c.msg)
		}
		if strings.Contains(rec.Body.String(), monTestSourceSecret) {
			t.Errorf("%s: the answer holds the source password", c.name)
		}
	}
	for _, id := range []string{pgOut.ID, edited.ID, noSource.ID} {
		if got, _ := srv.cm.reg.Get(id); got.ForwardWithCaptureAccount {
			t.Errorf("%s: a refused request saved the answer", got.Name)
		}
	}
	if got, _ := my.cm.reg.Get(myOut.ID); got.ForwardWithCaptureAccount {
		t.Error("myout: a refused request saved the answer")
	}
	// The access token keeps its answer for a server outside the cluster.
	if rec := regDo(t, srv, "PUT", "/api/servers/"+pgOut.ID+"/route", monTestAccess, `{"capture_account":true}`); rec.Code != http.StatusOK {
		t.Errorf("access token = %d %s, want 200", rec.Code, rec.Body)
	}
	if got, _ := srv.cm.reg.Get(pgOut.ID); !got.ForwardWithCaptureAccount {
		t.Error("the access token's yes was not saved")
	}
}

// The check that runs under the registry's lock refuses, and saves nothing.
func TestSetForwardWithCaptureAccountIfRefuses(t *testing.T) {
	srv, _ := newRegistrationRouteServer(t)
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	no := errors.New("no")
	var seen ServerEntry
	if _, err := srv.cm.reg.SetForwardWithCaptureAccountIf(e.ID, true, func(cur ServerEntry) error { seen = cur; return no }); !errors.Is(err, no) {
		t.Fatalf("err = %v, want the allow's refusal", err)
	}
	if seen.ID != e.ID {
		t.Errorf("allow saw %q, want the stored entry", seen.ID)
	}
	if got, _ := srv.cm.reg.Get(e.ID); got.ForwardWithCaptureAccount {
		t.Error("a refused allow saved the answer")
	}
}

// The access token's PUT /api/servers/{id}/route keeps its full answer and
// its other bodies, and the full-access refusals carry codes.
func TestAccessTokenRouteUnchangedByTheRegistrationRule(t *testing.T) {
	srv, _ := newRegistrationRouteServer(t)
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", monTestAccess, `{"capture_account":true}`)
	var full serverDTO
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &full) != nil || full.Kind != "registry" || full.BaselineDir != e.BaselineDir || !full.ForwardWithCaptureAccount {
		t.Errorf("access token yes = %d %s, want the full view", rec.Code, rec.Body)
	}
	if rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", monTestAccess, `{"capture_account":false}`); rec.Code != http.StatusOK {
		t.Errorf("access token no = %d %s, want 200", rec.Code, rec.Body)
	}
	if got, _ := srv.cm.reg.Get(e.ID); got.ForwardWithCaptureAccount {
		t.Error("the access token's no was not saved")
	}
	for _, c := range []struct {
		path, body string
		status     int
		code       string
	}{
		{"/api/servers/" + bootServerID + "/route", `{"capture_account":true}`, 409, codeBootServer},
		{"/api/servers/nope/route", `{"capture_account":true}`, 404, codeUnknownServer},
		{"/api/servers/" + e.ID + "/route", `not json`, 400, codeInvalidBody},
		{"/api/servers/" + e.ID + "/route", `{"capture_account":true,"user":"x"}`, 400, codeInvalidBody},
	} {
		rec := regDo(t, srv, "PUT", c.path, monTestAccess, c.body)
		if _, code := errorOf(t, rec.Body); rec.Code != c.status || code != c.code {
			t.Errorf("access token %s %s = %d %s, want %d %q", c.path, c.body, rec.Code, rec.Body, c.status, c.code)
		}
	}
}

// A session that holds servers:write but is not the token keeps every body
// of the route: the token's rule keys on the token, not on the permission.
func TestScopedSessionRouteUnchanged(t *testing.T) {
	srv, _ := newRegistrationRouteServer(t)
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	tok, _, err := srv.sessions.IssueWithPolicy("ops@example.com", &ext.AccessPolicy{Permissions: []ext.Permission{ext.PermServersRead, ext.PermServersWrite}})
	if err != nil {
		t.Fatal(err)
	}
	if rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", tok, `{"capture_account":true}`); rec.Code != 200 || !strings.Contains(rec.Body.String(), `"kind":"registry"`) {
		t.Errorf("session yes = %d %s, want the full view", rec.Code, rec.Body)
	}
	if rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", tok, `{"capture_account":false}`); rec.Code != 200 {
		t.Errorf("session no = %d %s, want 200", rec.Code, rec.Body)
	}
	if rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", tok, `{"user":"fwd","password":"fwd-password-1"}`); rec.Code != 200 {
		t.Errorf("session forwarding user = %d %s, want 200", rec.Code, rec.Body)
	}
	if got, _ := srv.cm.reg.Get(e.ID); got.RouteDSN == "" || got.ForwardWithCaptureAccount {
		t.Errorf("session left %q / %v, want a forwarding user and the answer no", got.RouteDSN, got.ForwardWithCaptureAccount)
	}
}

// A server with no source is the normal 400 no_source on the route, and not
// a denial of the token's rule: no audit event.
func TestRegistrationTokenNoSourceIsNotADenial(t *testing.T) {
	sink := installFakeSink(t)
	srv, bctrl := newRegistrationRouteServer(t)
	e := addRouteServer(t, srv, ServerEntry{Name: "nosource"})
	for _, c := range []struct{ method, path, body string }{
		{"PUT", "/api/servers/" + e.ID + "/route", `{"capture_account":true}`},
	} {
		rec := regDo(t, srv, c.method, c.path, regTestToken, c.body)
		if _, code := errorOf(t, rec.Body); rec.Code != http.StatusBadRequest || code != codeNoSource {
			t.Errorf("%s %s = %d %s, want 400 %q", c.method, c.path, rec.Code, rec.Body, codeNoSource)
		}
	}
	if evs := sink.all(); len(evs) != 0 {
		t.Errorf("audit events %+v, want none", evs)
	}
	if len(bctrl.triggered) != 0 {
		t.Errorf("triggered %+v", bctrl.triggered)
	}
}

// storeCaptureAnswer with an allow that refuses (the re-check under the
// registry's lock): 403 with its code, one audit event, nothing stored.
func TestStoreCaptureAnswerAllowRefuses(t *testing.T) {
	sink := installFakeSink(t)
	srv, _ := newRegistrationRouteServer(t)
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	req := httptest.NewRequest("PUT", "/api/servers/"+e.ID+"/route", nil)
	req = req.WithContext(context.WithValue(req.Context(), authKindCtxKey{}, authKindRegistration))
	rec := httptest.NewRecorder()
	_, _, ok := srv.storeCaptureAnswer(rec, req, e.ID, true, func(ServerEntry) error { return &sourceRefusal{errNotInCluster} })
	msg, code := errorOf(t, rec.Body)
	if ok || rec.Code != http.StatusForbidden || code != reasonRegistrationSourceRefused || msg != errNotInCluster.Error() {
		t.Errorf("= %v %d %s, want 403 %q", ok, rec.Code, rec.Body, reasonRegistrationSourceRefused)
	}
	if evs := sink.all(); len(evs) != 1 || evs[0].Action != "authz.denied" || evs[0].Detail["reason"] != reasonRegistrationSourceRefused {
		t.Errorf("audit events %+v, want one authz.denied", evs)
	}
	if got, _ := srv.cm.reg.Get(e.ID); got.ForwardWithCaptureAccount {
		t.Error("a refused allow saved the answer")
	}
}

// registrationForwarding's two PostgreSQL "off" answers, and no account or
// address in either.
func TestRegistrationForwardingOff(t *testing.T) {
	for _, c := range []struct {
		name string
		e    ServerEntry
		note string
	}{
		{"a forwarding account that cannot be read", ServerEntry{Flavor: FlavorPostgres, SourceDSN: regPGInCluster, RouteDSN: "postgres://pg.shop.svc:5432/app"},
			"the forwarding account saved on this server cannot be read"},
		{"no yes saved", ServerEntry{Flavor: FlavorPostgres, SourceDSN: regPGInCluster},
			"the source address is not one the port can forward with as the capture account"},
	} {
		state, note := registrationForwarding(c.e)
		if state != "off" || note != c.note {
			t.Errorf("%s: %q %q, want off %q", c.name, state, note, c.note)
		}
	}
}

// Every code and reason a program decides by, pinned to its word: renaming
// one breaks every caller that reads it.
func TestRegistrationCodesAreTheirWords(t *testing.T) {
	for got, want := range map[string]string{
		codeBootServer:                  "boot_server",
		codeUnknownServer:               "unknown_server",
		codeNoSource:                    "no_source",
		codeSourceUnreadable:            "source_unreadable",
		codeRegistryReadOnly:            "registry_read_only",
		codeSaveFailed:                  "save_failed",
		codeBodyTooLarge:                "body_too_large",
		codeBodyUnreadable:              "body_unreadable",
		codeInvalidBody:                 "invalid_body",
		codeForwardingLoginFailed:       "forwarding_login_failed",
		codeInvalidForwardingUser:       "invalid_forwarding_user",
		codeServerChanged:               "server_changed",
		reasonRegistrationTokenRoute:    "registration_token_route",
		reasonRegistrationSourceRefused: "registration_source_refused",
		reasonRegistrationFields:        "registration_fields",
		reasonRegistrationNotPostgres:   "registration_not_postgres",
	} {
		if got != want {
			t.Errorf("code %q, want %q", got, want)
		}
	}
}

// A save that fails gives the token a fixed sentence, the error going to the
// log; the access token keeps the real one.
func TestRegistrationTokenSaveFailedIsFixed(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	srv, _ := newRegistrationRouteServer(t)
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	dir := filepath.Dir(srv.cm.reg.Path())
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, `{"capture_account":true}`)
	msg, code := errorOf(t, rec.Body)
	if rec.Code != http.StatusInternalServerError || code != codeSaveFailed || msg != registrationSaveFailedMessage {
		t.Fatalf("= %d %s, want 500 %q with the fixed sentence", rec.Code, rec.Body, codeSaveFailed)
	}
	if log := buf.String(); !strings.Contains(log, "could not be saved") || !strings.Contains(log, "server=pg") {
		t.Errorf("log = %q, want the real error with the server", log)
	}
	rec = regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", monTestAccess, `{"capture_account":true}`)
	if msg, code := errorOf(t, rec.Body); rec.Code != http.StatusInternalServerError || code != codeSaveFailed || msg == registrationSaveFailedMessage {
		t.Errorf("access token = %d %s, want 500 with the real error", rec.Code, rec.Body)
	}
}

// A source edited to an outside name after the first check and before the
// save is refused by the check under the registry's lock: 403, one audit
// event, nothing saved.
func TestRegistrationTokenRouteSourceEditedBeforeTheSave(t *testing.T) {
	sink := installFakeSink(t)
	srv, _ := newRegistrationRouteServer(t)
	e := addRouteServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	registrationCaptureBeforeSave = func(id string) {
		if err := srv.cm.reg.UpdateWith(id, func(cur ServerEntry) (ServerEntry, bool) {
			cur.SourceDSN = regPGOutside
			return cur, true
		}); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { registrationCaptureBeforeSave = nil })
	rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, `{"capture_account":true}`)
	if msg, code := errorOf(t, rec.Body); rec.Code != http.StatusForbidden || code != reasonRegistrationSourceRefused || msg != errNotInCluster.Error() {
		t.Fatalf("= %d %s, want 403 %q", rec.Code, rec.Body, reasonRegistrationSourceRefused)
	}
	if got, _ := srv.cm.reg.Get(e.ID); got.ForwardWithCaptureAccount {
		t.Error("the answer was saved for a source edited to an outside name")
	}
	if evs := sink.all(); len(evs) != 1 || evs[0].Action != "authz.denied" || evs[0].Detail["reason"] != reasonRegistrationSourceRefused {
		t.Errorf("audit events %+v, want one authz.denied", evs)
	}
}
