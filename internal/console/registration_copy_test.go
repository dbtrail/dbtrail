package console

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

// The registration token on POST /api/servers/{id}/baseline (the first full
// read into the copy) and PUT /api/servers/{id}/route with
// {"capture_account": true}, through the real middleware and handlers.
// Edge cases, one row or test each: an in-cluster MySQL and PostgreSQL source
// (accepted); a source outside the cluster, and one edited to an outside name
// after it was added (403, nothing started or saved); an id that does not
// exist (404); a server with no folder of its own and a PostgreSQL server
// with no slot or publication (400, as for a person); a read that already
// runs (its 409 passed through); every other body of the route (another
// field, a user or password, false, null, a string, a number, an empty or
// non-JSON body, a second JSON value, other letter case, a key given twice);
// a MySQL server (the answer the full-access path gives); the access token
// unchanged; the monitoring and history tokens kept off both routes; and the
// neighbours that need the same permission kept off.

// newRegistrationCopyServer is newRegistrationServer with a recording
// baseline controller and an empty registry: each test adds its servers.
func newRegistrationCopyServer(t *testing.T) (*Server, *stubBaselineCtrl) {
	t.Helper()
	clearStores(t)
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	bctrl := &stubBaselineCtrl{status: BaselineStatus{State: "running"}}
	srv, err := New(Config{
		Listen:            regTestHost,
		Token:             monTestAccess,
		MonitoringToken:   monTestToken,
		HistoryToken:      histTestToken,
		RegistrationToken: regTestToken,
		Registry:          reg,
		MonitorCtrl:       &stubMonitorCtrl{},
		BaselineCtrl:      bctrl,
		AuthPath:          filepath.Join(t.TempDir(), "auth.yaml"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv, bctrl
}

// addCopyServer adds a server with source and a folder of its own.
func addCopyServer(t *testing.T, srv *Server, e ServerEntry) ServerEntry {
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

func TestRegistrationTokenStartsTheFirstRead(t *testing.T) {
	// One installation per family: an installation serves MySQL and MariaDB
	// or PostgreSQL.
	for _, want := range []ServerEntry{
		{Name: "shop", SourceDSN: regTestSource},
		{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"},
	} {
		srv, bctrl := newRegistrationCopyServer(t)
		e := addCopyServer(t, srv, want)
		before := len(bctrl.triggered)
		rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", regTestToken, "")
		if rec.Code != http.StatusAccepted || len(bctrl.triggered) != before+1 || bctrl.triggered[before].ServerID != e.ID {
			t.Errorf("%s: read = %d %s, triggered %+v; want 202 and one read of it", e.Name, rec.Code, rec.Body, bctrl.triggered)
		}
		var out struct {
			Baseline BaselineStatus `json:"baseline"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Baseline.State != "running" {
			t.Errorf("%s: answer %s (%v), want the read's state", e.Name, rec.Body, err)
		}
	}
}

func TestRegistrationTokenFirstReadRefusals(t *testing.T) {
	srv, bctrl := newRegistrationCopyServer(t)
	outside := addCopyServer(t, srv, ServerEntry{Name: "outside", SourceDSN: regMySQLOutside})
	pg, pgCtrl := newRegistrationCopyServer(t) // one installation per family
	pgOutside := addCopyServer(t, pg, ServerEntry{Name: "pgout", SourceDSN: regPGOutside, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	edited := addCopyServer(t, srv, ServerEntry{Name: "edited", SourceDSN: regTestSource})
	if err := srv.cm.reg.UpdateWith(edited.ID, func(cur ServerEntry) (ServerEntry, bool) {
		cur.SourceDSN = "repl:" + monTestSourceSecret + "@tcp(db.example.com:3306)/"
		return cur, true
	}); err != nil {
		t.Fatal(err)
	}
	noFolder, err := srv.cm.reg.Add(ServerEntry{Name: "nofolder", DSN: "u:p@tcp(127.0.0.1:9)/idx_nf", SourceDSN: regTestSource})
	if err != nil {
		t.Fatal(err)
	}
	noSlot := addCopyServer(t, pg, ServerEntry{Name: "noslot", SourceDSN: regPGInCluster, Flavor: FlavorPostgres})
	for _, c := range []struct {
		srv      *Server
		name, id string
		code     int
		msg      string
	}{
		{srv, "MySQL outside the cluster", outside.ID, 403, "Kubernetes service name"},
		{pg, "PostgreSQL outside the cluster", pgOutside.ID, 403, "Kubernetes service name"},
		{srv, "source edited to an outside name", edited.ID, 403, "Kubernetes service name"},
		{srv, "no such server", "nope", 404, ErrUnknownServer.Error()},
		{srv, "no folder of its own", noFolder.ID, 400, "no local snapshot folder"},
		{pg, "PostgreSQL with no slot or publication", noSlot.ID, 400, "replication slot/publication"},
	} {
		rec := regDo(t, c.srv, "POST", "/api/servers/"+c.id+"/baseline", regTestToken, "")
		if rec.Code != c.code || !strings.Contains(rec.Body.String(), c.msg) {
			t.Errorf("%s: %d %s, want %d %q", c.name, rec.Code, rec.Body, c.code, c.msg)
		}
		if strings.Contains(rec.Body.String(), monTestSourceSecret) {
			t.Errorf("%s: the answer holds the source password", c.name)
		}
	}
	if len(bctrl.triggered) != 0 || len(pgCtrl.triggered) != 0 {
		t.Errorf("triggered %+v %+v, want nothing started", bctrl.triggered, pgCtrl.triggered)
	}
	// A person with the access token still reads a server outside the
	// cluster.
	if rec := regDo(t, srv, "POST", "/api/servers/"+outside.ID+"/baseline", monTestAccess, ""); rec.Code != http.StatusAccepted || len(bctrl.triggered) != 1 {
		t.Errorf("access token = %d %s, want 202", rec.Code, rec.Body)
	}
}

// A read that already runs is the controller's 409, passed through as it is.
func TestRegistrationTokenFirstReadAlreadyRunning(t *testing.T) {
	srv, bctrl := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
	bctrl.err = ErrBaselineRunning
	rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", regTestToken, "")
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), ErrBaselineRunning.Error()) {
		t.Errorf("read while one runs = %d %s, want 409 %q", rec.Code, rec.Body, ErrBaselineRunning)
	}
}

func TestRegistrationTokenFirstReadIsLogged(t *testing.T) {
	sink := installFakeSink(t)
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	srv, _ := newRegistrationCopyServer(t)
	in := addCopyServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
	out := addCopyServer(t, srv, ServerEntry{Name: "outside", SourceDSN: regMySQLOutside})
	regDo(t, srv, "POST", "/api/servers/"+in.ID+"/baseline", regTestToken, "")
	if log := buf.String(); !strings.Contains(log, "full read into the copy started with the registration token") || !strings.Contains(log, "actor="+registrationTokenActor) || !strings.Contains(log, "id="+in.ID) {
		t.Errorf("log = %q, want the read named with the registration token", log)
	}
	buf.Reset()
	before := len(sink.all())
	regDo(t, srv, "POST", "/api/servers/"+out.ID+"/baseline", regTestToken, "")
	log := buf.String()
	if !strings.Contains(log, "reason="+reasonRegistrationSourceRefused) || strings.Contains(log, "10.0.0.5") || strings.Contains(log, monTestSourceSecret) {
		t.Errorf("log = %q, want the refusal's reason and no host or password", log)
	}
	evs := sink.all()[before:]
	if len(evs) != 1 || evs[0].Action != "authz.denied" || evs[0].Actor != registrationTokenActor || evs[0].Detail["reason"] != reasonRegistrationSourceRefused {
		t.Errorf("audit events = %+v, want one authz.denied by %q", evs, registrationTokenActor)
	}
	// The access token's read is not named as the registration token's.
	buf.Reset()
	regDo(t, srv, "POST", "/api/servers/"+in.ID+"/baseline", monTestAccess, "")
	if strings.Contains(buf.String(), "with the registration token") {
		t.Errorf("log = %q: the access token's read is named as the registration token's", buf.String())
	}
}

// The routes behind the same permission as the read, and the size estimate,
// stay closed to the registration token: the route list is what keeps them
// off, as it keeps PUT /api/servers/{id} off.
func TestRegistrationTokenNeighboursOfTheReadStayClosed(t *testing.T) {
	srv, bctrl := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
	for _, c := range []struct{ method, path string }{
		{"POST", "/api/servers/" + e.ID + "/baseline/restore"},
		{"POST", "/api/servers/" + e.ID + "/sql-export"},
		{"POST", "/api/servers/" + e.ID + "/verify"},
		{"GET", "/api/servers/" + e.ID + "/baseline/estimate"},
		{"GET", "/api/servers/" + e.ID + "/baseline"},
		{"DELETE", "/api/servers/" + e.ID + "/route"},
		{"PUT", "/api/servers/" + e.ID},
	} {
		rec := regDo(t, srv, c.method, c.path, regTestToken, `{"capture_account":true}`)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), registrationRouteMessage) {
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

// The monitoring and history tokens call neither route.
func TestOtherTokensCannotReadOrForward(t *testing.T) {
	srv, bctrl := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	for _, tok := range []string{monTestToken, histTestToken} {
		if rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", tok, ""); rec.Code != http.StatusForbidden {
			t.Errorf("read with %s = %d %s, want 403", tok, rec.Code, rec.Body)
		}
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

func TestRegistrationTokenAllowsForwardingWithTheCaptureAccount(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	srv, _ := newRegistrationCopyServer(t)
	for i, body := range []string{
		`{"capture_account":true}`,
		"{ \"capture_account\" :\n\ttrue }\n",
		// A key given twice counts once, its last value, as the full-access
		// decoder reads it.
		`{"capture_account":false,"capture_account":true}`,
	} {
		e := addCopyServer(t, srv, ServerEntry{Name: "pg" + string(rune('a'+i)), SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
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
		// The short view GET /api/servers gives this token, nothing more.
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(rec.Body.Bytes(), &keys); err != nil {
			t.Fatal(err)
		}
		for k := range keys {
			switch k {
			case "id", "name", "flavor", "has_source", "source_host", "source_port", "source_database", "monitor_state", "capture_account_warning":
			default:
				t.Errorf("%q: the answer carries %q: %s", body, k, rec.Body)
			}
		}
		for _, secret := range []string{monTestDSNSecret, monTestSourceSecret, e.BaselineDir} {
			if strings.Contains(rec.Body.String(), secret) {
				t.Errorf("%q: the answer holds %q", body, secret)
			}
		}
		if log := buf.String(); !strings.Contains(log, "forwarding with the capture account allowed with the registration token") || !strings.Contains(log, "id="+e.ID) {
			t.Errorf("%q: log = %q, want the change named with the registration token", body, log)
		}
		buf.Reset()
	}
}

func TestRegistrationTokenRouteBodyRefusals(t *testing.T) {
	srv, _ := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p", RouteDSN: ""})
	before, _ := srv.cm.reg.Get(e.ID)
	for _, body := range []string{
		`{"capture_account":false}`,
		`{"capture_account":null}`,
		`{"capture_account":"true"}`,
		`{"capture_account":1}`,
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
		var out struct{ Error, Code string }
		if rec.Code != http.StatusBadRequest || json.Unmarshal(rec.Body.Bytes(), &out) != nil || out.Error != registrationRouteBodyMessage || out.Code != reasonRegistrationFields {
			t.Errorf("%q = %d %s, want 400 with the body the token may send", body, rec.Code, rec.Body)
		}
		if strings.Contains(rec.Body.String(), "secretpw") {
			t.Errorf("%q: the refusal repeats the password", body)
		}
	}
	if rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, `{"capture_account":true,"pad":"`+strings.Repeat("x", 5000)+`"}`); rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("a body over 4096 bytes = %d %s, want 413", rec.Code, rec.Body)
	}
	if after, _ := srv.cm.reg.Get(e.ID); entryJSON(t, after) != entryJSON(t, before) {
		t.Errorf("a refused body changed the server:\n got %s\nwant %s", entryJSON(t, after), entryJSON(t, before))
	}
}

func TestRegistrationTokenRouteSourceRefusals(t *testing.T) {
	srv, _ := newRegistrationCopyServer(t)
	pgOut := addCopyServer(t, srv, ServerEntry{Name: "pgout", SourceDSN: regPGOutside, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
	edited := addCopyServer(t, srv, ServerEntry{Name: "edited", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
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
	for _, c := range []struct {
		name, id string
		code     int
		msg      string
	}{
		{"outside the cluster", pgOut.ID, 403, "Kubernetes service name"},
		{"source edited to an outside name", edited.ID, 403, "Kubernetes service name"},
		{"no source", noSource.ID, 403, registrationNoSourceMessage},
		{"no such server", "nope", 404, ErrUnknownServer.Error()},
		{"the command-line server", bootServerID, 409, "command-line server"},
	} {
		rec := regDo(t, srv, "PUT", "/api/servers/"+c.id+"/route", regTestToken, `{"capture_account":true}`)
		if rec.Code != c.code || !strings.Contains(rec.Body.String(), c.msg) {
			t.Errorf("%s: %d %s, want %d %q", c.name, rec.Code, rec.Body, c.code, c.msg)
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
	// The access token keeps its answer for a server outside the cluster.
	if rec := regDo(t, srv, "PUT", "/api/servers/"+pgOut.ID+"/route", monTestAccess, `{"capture_account":true}`); rec.Code != http.StatusOK {
		t.Errorf("access token = %d %s, want 200", rec.Code, rec.Body)
	}
	if got, _ := srv.cm.reg.Get(pgOut.ID); !got.ForwardWithCaptureAccount {
		t.Error("the access token's yes was not saved")
	}
}

// A MySQL server gets the answer the full-access path gives: the yes is
// saved, and the MySQL port does not act on it (capture_forward.go).
func TestRegistrationTokenRouteOnMySQL(t *testing.T) {
	srv, _ := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
	if rec := regDo(t, srv, "PUT", "/api/servers/"+e.ID+"/route", regTestToken, `{"capture_account":true}`); rec.Code != http.StatusOK {
		t.Fatalf("MySQL = %d %s, want 200", rec.Code, rec.Body)
	}
	got, _ := srv.cm.reg.Get(e.ID)
	if !got.ForwardWithCaptureAccount || got.ForwardWithCaptureAccountFor != "repl@db.shop.svc:3306" {
		t.Errorf("saved %v for %q, want yes for repl@db.shop.svc:3306", got.ForwardWithCaptureAccount, got.ForwardWithCaptureAccountFor)
	}
}

// The access token's PUT /api/servers/{id}/route keeps its full answer and
// its other bodies.
func TestAccessTokenRouteUnchangedByTheRegistrationRule(t *testing.T) {
	srv, _ := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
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
}
