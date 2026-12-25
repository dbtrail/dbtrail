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
	"strconv"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/readableschemas"
)

// The registration token on POST /api/servers/{id}/baseline (the first full
// read into the copy) and PUT /api/servers/{id}/route with
// {"capture_account": true}, through the real middleware and handlers.
// Edge cases, one row or test each:
//   - the read: an in-cluster MySQL and PostgreSQL source (202, a short view,
//     marked as the token's in the run history); a source outside the
//     cluster, and one edited to an outside name after it was added (403,
//     before any other check); an id that does not exist, the command-line
//     server, a server with no folder of its own, a PostgreSQL server with no
//     slot or publication, a folder shared with another server, the trigger
//     off (each its code); a read that already runs and another job of the
//     server (409, two codes, no "started" line); a server that already has
//     a snapshot (this process's last read succeeded or published, or its
//     folder holds one) and one whose folder cannot be read (refused); a
//     first read that failed and left nothing (202 again);
//   - the route: every other body (another field, a user or password, false,
//     null, a string, a number, an object, an array, a BOM, an empty or
//     non-JSON body, a second JSON value, other letter case, a key given
//     twice), the size limit at 4096 and 4097 bytes; an outside MySQL and
//     PostgreSQL source, an edited one, one with no source; what the ports do
//     after the yes (capture account, a forwarding user of its own, MySQL);
//     the warning about the capture role kept to a fixed sentence;
//   - the access token, a scoped session, and the monitoring and history
//     tokens unchanged or kept off; the neighbours that need the same
//     permission kept off.

// newRegistrationCopyServer is newRegistrationServer with a recording
// baseline controller and an empty registry: each test adds its servers.
func newRegistrationCopyServer(t *testing.T) (*Server, *stubBaselineCtrl) {
	t.Helper()
	return newRegistrationCopyServerWith(t, &stubMonitorCtrl{})
}

func newRegistrationCopyServerWith(t *testing.T, mctrl MonitorController) (*Server, *stubBaselineCtrl) {
	t.Helper()
	clearStores(t)
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	bctrl := &stubBaselineCtrl{status: BaselineStatus{State: "running", Since: "2026-12-25T01:02:03Z"}}
	hist, err := OpenBaselineHistory(filepath.Join(t.TempDir(), "baseline-history.json"))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(Config{
		Listen:            regTestHost,
		Token:             monTestAccess,
		MonitoringToken:   monTestToken,
		HistoryToken:      histTestToken,
		RegistrationToken: regTestToken,
		Registry:          reg,
		MonitorCtrl:       mctrl,
		BaselineCtrl:      bctrl,
		BaselineHistory:   hist,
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

func TestRegistrationAllowedRoutesAreTheSix(t *testing.T) {
	want := []tokenRoute{
		{"GET", "/api/servers"},
		{"POST", "/api/servers"},
		{"POST", "/api/servers/{}/monitor/start"},
		{"POST", "/api/servers/{}/source-login"},
		{"POST", "/api/servers/{}/baseline"},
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

func TestRegistrationTokenStartsTheFirstRead(t *testing.T) {
	// One installation per family: an installation serves MySQL and MariaDB
	// or PostgreSQL.
	for _, want := range []ServerEntry{
		{Name: "shop", SourceDSN: regTestSource},
		{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"},
	} {
		srv, bctrl := newRegistrationCopyServer(t)
		// A status that carries what the token must not read: table names
		// and an error with a connection string.
		bctrl.status = BaselineStatus{
			State: "running", Since: "2026-12-25T01:02:03Z",
			LastError:     "dial repl:" + monTestSourceSecret + "@tcp(db.shop.svc:3306)/: refused",
			RefusedTables: []RefusedTable{{Name: "shop.secret_table", Verdict: "refused"}},
			LeftOutTables: []RefusedTable{{Name: "shop.left_out_table", Verdict: "left_out"}},
			Tables:        7,
		}
		e := addCopyServer(t, srv, want)
		rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", regTestToken, "")
		if rec.Code != http.StatusAccepted || len(bctrl.triggered) != 1 || bctrl.triggered[0].ServerID != e.ID {
			t.Fatalf("%s: read = %d %s, triggered %+v; want 202 and one read of it", e.Name, rec.Code, rec.Body, bctrl.triggered)
		}
		if got := bctrl.triggered[0].Trigger; got != BaselineRunTriggerRegistration {
			t.Errorf("%s: run marked %q, want %q", e.Name, got, BaselineRunTriggerRegistration)
		}
		var out struct {
			Baseline json.RawMessage `json:"baseline"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if ks := jsonKeysOf(t, out.Baseline); !slices.Equal(ks, []string{"since", "state"}) {
			t.Errorf("%s: the token's state carries %v: %s", e.Name, ks, rec.Body)
		}
		for _, leak := range []string{"secret_table", "left_out_table", monTestSourceSecret, "dial"} {
			if strings.Contains(rec.Body.String(), leak) {
				t.Errorf("%s: the answer holds %q: %s", e.Name, leak, rec.Body)
			}
		}
		// A person's read is not marked, and keeps the full state.
		other := addCopyServer(t, srv, ServerEntry{Name: want.Name + "2", SourceDSN: want.SourceDSN, Flavor: want.Flavor, SourceSlot: want.SourceSlot, SourcePublication: want.SourcePublication})
		rec = regDo(t, srv, "POST", "/api/servers/"+other.ID+"/baseline", monTestAccess, "")
		if rec.Code != http.StatusAccepted || bctrl.triggered[1].Trigger != "" || !strings.Contains(rec.Body.String(), `"tables":7`) {
			t.Errorf("%s: access token read = %d %s, trigger %q; want 202, unmarked, the full state", e.Name, rec.Code, rec.Body, bctrl.triggered[1].Trigger)
		}
	}
}

// The token's read is the first one: a server that has a snapshot is
// refused, and one whose locations cannot be read is refused too.
func TestRegistrationTokenReadsOnlyTheFirstSnapshot(t *testing.T) {
	for _, c := range []struct {
		name   string
		status BaselineStatus
		lister func(context.Context, string) (bool, error)
		code   int
		reason string
	}{
		{"this process's read succeeded", BaselineStatus{State: "succeeded"}, nil, 409, reasonRegistrationSnapshotExists},
		{"a failed read that published", BaselineStatus{State: "failed", Published: true}, nil, 409, reasonRegistrationSnapshotExists},
		{"a snapshot in the folder", BaselineStatus{State: "idle"}, func(context.Context, string) (bool, error) { return true, nil }, 409, reasonRegistrationSnapshotExists},
		{"the folder cannot be read", BaselineStatus{State: "idle"}, func(_ context.Context, src string) (bool, error) {
			return false, errors.New(src + ": permission denied")
		}, 503, reasonRegistrationSnapshotUnknown},
		{"a first read failed and left nothing", BaselineStatus{State: "failed", LastError: "mydumper: exit status 2"}, func(context.Context, string) (bool, error) { return false, nil }, 409, reasonRegistrationReadFailed},
		{"a read failed but the folder holds a snapshot", BaselineStatus{State: "failed"}, func(context.Context, string) (bool, error) { return true, nil }, 409, reasonRegistrationSnapshotExists},
		{"an empty folder, never read", BaselineStatus{State: "idle"}, nil, 202, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, bctrl := newRegistrationCopyServer(t)
			bctrl.status = c.status
			srv.snapshotLister = c.lister
			e := addCopyServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
			rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", regTestToken, "")
			msg, code := errorOf(t, rec.Body)
			if rec.Code != c.code || code != c.reason {
				t.Fatalf("= %d %s, want %d %q", rec.Code, rec.Body, c.code, c.reason)
			}
			if c.code == 202 && len(bctrl.triggered) != 1 {
				t.Errorf("triggered %+v, want one read", bctrl.triggered)
			}
			if c.code != 202 {
				if len(bctrl.triggered) != 0 {
					t.Errorf("triggered %+v, want nothing started", bctrl.triggered)
				}
				if strings.Contains(msg, e.BaselineDir) || strings.Contains(msg, "permission denied") {
					t.Errorf("the refusal names the folder or its error: %q", msg)
				}
				if strings.Contains(msg, "mydumper") {
					t.Errorf("the refusal repeats the failed read's error: %q", msg)
				}
				// A person still reads it.
				if rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", monTestAccess, ""); rec.Code != http.StatusAccepted {
					t.Errorf("access token = %d %s, want 202", rec.Code, rec.Body)
				}
			}
		})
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
	// Outside the cluster AND without a folder: the source is checked first.
	outsideNoFolder, err := srv.cm.reg.Add(ServerEntry{Name: "outnofolder", DSN: "u:p@tcp(127.0.0.1:9)/idx_onf", SourceDSN: regMySQLOutside})
	if err != nil {
		t.Fatal(err)
	}
	noFolder, err := srv.cm.reg.Add(ServerEntry{Name: "nofolder", DSN: "u:p@tcp(127.0.0.1:9)/idx_nf", SourceDSN: regTestSource})
	if err != nil {
		t.Fatal(err)
	}
	noSource := addCopyServer(t, srv, ServerEntry{Name: "nosource"})
	noSlot := addCopyServer(t, pg, ServerEntry{Name: "noslot", SourceDSN: regPGInCluster, Flavor: FlavorPostgres})
	shared := t.TempDir()
	sharedA := addCopyServer(t, srv, ServerEntry{Name: "shareda", SourceDSN: regTestSource, BaselineDir: shared})
	addCopyServer(t, srv, ServerEntry{Name: "sharedb", SourceDSN: regTestSource, BaselineDir: shared})
	off, offID := newRegistrationServer(t, nil) // no baseline controller
	for _, c := range []struct {
		srv      *Server
		name, id string
		code     int
		reason   string
		msg      string
	}{
		{srv, "MySQL outside the cluster", outside.ID, 403, reasonRegistrationSourceRefused, "Kubernetes service name"},
		{pg, "PostgreSQL outside the cluster", pgOutside.ID, 403, reasonRegistrationSourceRefused, "Kubernetes service name"},
		{srv, "source edited to an outside name", edited.ID, 403, reasonRegistrationSourceRefused, "Kubernetes service name"},
		{srv, "outside and without a folder", outsideNoFolder.ID, 403, reasonRegistrationSourceRefused, "Kubernetes service name"},
		{srv, "no such server", "nope", 404, codeUnknownServer, ErrUnknownServer.Error()},
		{srv, "the command-line server", bootServerID, 409, codeBootServer, "command-line server"},
		{srv, "no folder of its own", noFolder.ID, 400, codeNoLocalFolder, "no local snapshot folder"},
		{srv, "no source", noSource.ID, 400, codeNoSource, "no source configured"},
		{pg, "PostgreSQL with no slot or publication", noSlot.ID, 400, codePGNoSlotPublication, "replication slot/publication"},
		{srv, "a folder another server writes", sharedA.ID, 409, codeSharedLocation, "sharedb"},
		{off, "the trigger is off", offID, 403, codeBaselineTriggerOff, "BINTRAIL_CONSOLE_BASELINE_TRIGGER=1"},
	} {
		rec := regDo(t, c.srv, "POST", "/api/servers/"+c.id+"/baseline", regTestToken, "")
		msg, code := errorOf(t, rec.Body)
		if rec.Code != c.code || code != c.reason || !strings.Contains(msg, c.msg) {
			t.Errorf("%s: %d %s, want %d %q %q", c.name, rec.Code, rec.Body, c.code, c.reason, c.msg)
		}
		if strings.Contains(rec.Body.String(), monTestSourceSecret) {
			t.Errorf("%s: the answer holds the source password", c.name)
		}
	}
	if len(bctrl.triggered) != 0 || len(pgCtrl.triggered) != 0 {
		t.Errorf("triggered %+v %+v, want nothing started", bctrl.triggered, pgCtrl.triggered)
	}
	// A person with the access token still reads a server outside the
	// cluster, and gets the same codes for the same refusals.
	if rec := regDo(t, srv, "POST", "/api/servers/"+outside.ID+"/baseline", monTestAccess, ""); rec.Code != http.StatusAccepted || len(bctrl.triggered) != 1 {
		t.Errorf("access token = %d %s, want 202", rec.Code, rec.Body)
	}
	if rec := regDo(t, srv, "POST", "/api/servers/"+noFolder.ID+"/baseline", monTestAccess, ""); rec.Code != 400 {
		t.Errorf("access token, no folder = %d %s, want 400", rec.Code, rec.Body)
	} else if _, code := errorOf(t, rec.Body); code != codeNoLocalFolder {
		t.Errorf("access token, no folder: code %q, want %q", code, codeNoLocalFolder)
	}
}

// otherJobErr is a Trigger refusal for another job of the server.
type otherJobErr struct{}

func (otherJobErr) Error() string {
	return "an update of this server's snapshot from the recorded changes is running"
}
func (otherJobErr) Is(target error) bool { return target == ErrBaselineRunning }
func (otherJobErr) OtherJob() bool       { return true }

// A read that already runs, or another job of the server, is the
// controller's 409, passed through with a code each, and nothing says a read
// started.
func TestRegistrationTokenFirstReadAlreadyRunning(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	for _, c := range []struct {
		err  error
		code string
	}{
		{ErrBaselineRunning, codeBaselineRunning},
		{otherJobErr{}, codeBaselineBusy},
		{errors.New("the lock mode in the option file is not one DBTrail knows"), codeBaselineStartFailed},
	} {
		srv, bctrl := newRegistrationCopyServer(t)
		e := addCopyServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
		bctrl.err = c.err
		buf.Reset()
		rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", regTestToken, "")
		msg, code := errorOf(t, rec.Body)
		want, wantMsg, level := http.StatusConflict, c.err.Error(), "level=INFO"
		if c.code == codeBaselineStartFailed {
			want, wantMsg, level = http.StatusInternalServerError, registrationStartFailedMessage, "level=WARN"
		}
		if rec.Code != want || code != c.code || msg != wantMsg {
			t.Errorf("%v: %d %s, want %d %q %q", c.err, rec.Code, rec.Body, want, c.code, wantMsg)
		}
		log := buf.String()
		if strings.Contains(log, "started with the registration token") {
			t.Errorf("%v: log says a read started: %q", c.err, log)
		}
		if !strings.Contains(log, level+` msg="console: registration token refused"`) || !strings.Contains(log, "reason="+c.code) ||
			!strings.Contains(log, "server=shop") || !strings.Contains(log, "remote=192.0.2.1:1234") {
			t.Errorf("%v: log = %q, want the refusal at %s with its code, the server and the caller's address", c.err, log, level)
		}
		if c.code == codeBaselineStartFailed && !strings.Contains(log, "lock mode in the option file") {
			t.Errorf("%v: log = %q, want the real error in the log", c.err, log)
		}
		// The access token gets the same code, and the real sentence.
		if rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", monTestAccess, ""); rec.Code != want {
			t.Errorf("%v: access token = %d", c.err, rec.Code)
		} else if msg, code := errorOf(t, rec.Body); code != c.code || msg != c.err.Error() {
			t.Errorf("%v: access token %q %q, want %q and the real error", c.err, code, msg, c.code)
		}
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
	noFolder, err := srv.cm.reg.Add(ServerEntry{Name: "nofolder", DSN: "u:p@tcp(127.0.0.1:9)/idx_nf", SourceDSN: regTestSource})
	if err != nil {
		t.Fatal(err)
	}
	regDo(t, srv, "POST", "/api/servers/"+in.ID+"/baseline", regTestToken, "")
	if log := buf.String(); !strings.Contains(log, "full read into the copy started with the registration token") || !strings.Contains(log, "actor="+registrationTokenActor) || !strings.Contains(log, "id="+in.ID) || !strings.Contains(log, "remote=") {
		t.Errorf("log = %q, want the read named with the registration token and the caller's address", log)
	}
	buf.Reset()
	before := len(sink.all())
	regDo(t, srv, "POST", "/api/servers/"+out.ID+"/baseline", regTestToken, "")
	log := buf.String()
	if !strings.Contains(log, "reason="+reasonRegistrationSourceRefused) || !strings.Contains(log, "remote=") || strings.Contains(log, "10.0.0.5") || strings.Contains(log, monTestSourceSecret) {
		t.Errorf("log = %q, want the refusal's reason and no host or password", log)
	}
	evs := sink.all()[before:]
	if len(evs) != 1 || evs[0].Action != "authz.denied" || evs[0].Actor != registrationTokenActor || evs[0].Detail["reason"] != reasonRegistrationSourceRefused {
		t.Errorf("audit events = %+v, want one authz.denied by %q", evs, registrationTokenActor)
	}
	// A refusal that is not the token's own rule is logged for it too.
	buf.Reset()
	regDo(t, srv, "POST", "/api/servers/"+noFolder.ID+"/baseline", regTestToken, "")
	if log := buf.String(); !strings.Contains(log, "registration token refused") || !strings.Contains(log, "reason="+codeNoLocalFolder) || !strings.Contains(log, "id="+noFolder.ID) {
		t.Errorf("log = %q, want the no-folder refusal logged for the token", log)
	}
	// The access token's read is not named as the registration token's.
	buf.Reset()
	regDo(t, srv, "POST", "/api/servers/"+out.ID+"/baseline", monTestAccess, "")
	if strings.Contains(buf.String(), "registration token") {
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

// registrationAnswerKeys are the keys the token's 200 on the route may carry.
var registrationAnswerKeys = []string{"id", "name", "flavor", "has_source", "source_host", "source_port", "source_database", "monitor_state", "forwarding", "forwarding_note", "capture_account_warning"}

func TestRegistrationTokenAllowsForwardingWithTheCaptureAccount(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	srv, _ := newRegistrationCopyServer(t)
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

// What the ports do after the yes, said without an account or an address.
func TestRegistrationTokenRouteSaysWhatForwards(t *testing.T) {
	pg, _ := newRegistrationCopyServer(t)
	own := addCopyServer(t, pg, ServerEntry{Name: "own", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p",
		RouteDSN: "postgres://fwdself:" + monTestRouteSecret + "@pg.shop.svc:5432/app?sslmode=require"})
	my, _ := newRegistrationCopyServer(t)
	mysql := addCopyServer(t, my, ServerEntry{Name: "shop", SourceDSN: regTestSource})
	for _, c := range []struct {
		srv        *Server
		id, state  string
		noteSubstr string
	}{
		{pg, own.ID, "forwarding_user", "own forwarding user"},
		{my, mysql.ID, "off", "MySQL port does not forward with the capture account"},
	} {
		rec := regDo(t, c.srv, "PUT", "/api/servers/"+c.id+"/route", regTestToken, `{"capture_account":true}`)
		var out registrationCaptureAnswerDTO
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &out) != nil || out.Forwarding != c.state || !strings.Contains(out.ForwardingNote, c.noteSubstr) {
			t.Errorf("%s: %d %s, want forwarding %q with %q", c.id, rec.Code, rec.Body, c.state, c.noteSubstr)
		}
		for _, leak := range []string{"fwdself", monTestRouteSecret, monTestSourceSecret, "repl"} {
			if strings.Contains(rec.Body.String(), leak) {
				t.Errorf("%s: the answer holds %q", c.id, leak)
			}
		}
	}
	// The MySQL yes is saved, as for a person (capture_forward.go).
	got, _ := my.cm.reg.Get(mysql.ID)
	if !got.ForwardWithCaptureAccount || got.ForwardWithCaptureAccountFor != "repl@db.shop.svc:3306" {
		t.Errorf("MySQL saved %v for %q, want yes for repl@db.shop.svc:3306", got.ForwardWithCaptureAccount, got.ForwardWithCaptureAccountFor)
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
	srv, _ := newRegistrationCopyServerWith(t, &warningMonitorCtrl{warning: real})
	e := addCopyServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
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
	srv, _ := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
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
	my, _ := newRegistrationCopyServer(t) // one installation per family
	myOut := addCopyServer(t, my, ServerEntry{Name: "myout", SourceDSN: regMySQLOutside})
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
	srv, _ := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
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
	srv, _ := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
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

// One server per database for the registration token: a second create of a
// source a registered server reads (same family, host after normalising,
// port) is refused, so the token cannot get a second first full read.
// Normalising: case, a final dot, and the short and long service names.
func TestRegistrationTokenAddsADatabaseOnce(t *testing.T) {
	body := func(host, port string) string {
		return `{"source_host":"` + host + `","source_port":"` + port + `","source_user":"repl","source_password":"pw","schemas":"shop"}`
	}
	for _, c := range []struct {
		name, first, second, port2 string
		want                       int
	}{
		{"the same host twice", "db.shop.svc", "db.shop.svc", "3306", 409},
		{"the long name after the short one", "db.shop.svc", "db.shop.svc.cluster.local", "3306", 409},
		{"the short name after the long one", "db.shop.svc.cluster.local", "db.shop.svc", "3306", 409},
		{"a final dot", "db.shop.svc.cluster.local", "db.shop.svc.cluster.local.", "3306", 409},
		{"other letter case", "db.shop.svc", "DB.Shop.SVC", "3306", 409},
		{"another port", "db.shop.svc", "db.shop.svc", "3307", 201},
		{"another namespace", "db.shop.svc", "db.blog.svc", "3306", 201},
		{"another service", "db.shop.svc", "db2.shop.svc", "3306", 201},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
			if rec := regDo(t, srv, "POST", "/api/servers", regTestToken, body(c.first, "3306")); rec.Code != http.StatusCreated {
				t.Fatalf("first add = %d %s", rec.Code, rec.Body)
			}
			first := onlyEntry(t, srv)
			rec := regDo(t, srv, "POST", "/api/servers", regTestToken, body(c.second, c.port2))
			if rec.Code != c.want {
				t.Fatalf("second add = %d %s, want %d", rec.Code, rec.Body, c.want)
			}
			if c.want != http.StatusConflict {
				return
			}
			msg, code := errorOf(t, rec.Body)
			if code != reasonRegistrationSourceExists || msg != (&sourceExistsError{name: first.Name, id: first.ID}).Error() || !strings.Contains(msg, first.ID) {
				t.Errorf("refusal %q %q, want %q naming %s (%s)", code, msg, reasonRegistrationSourceExists, first.Name, first.ID)
			}
			if n := len(srv.cm.reg.List()); n != 1 {
				t.Errorf("%d servers after the refusal, want 1", n)
			}
			// A person still adds a second server for it.
			if rec := regDo(t, srv, "POST", "/api/servers", monTestAccess, body(c.second, c.port2)); rec.Code != http.StatusCreated {
				t.Errorf("access token = %d %s, want 201", rec.Code, rec.Body)
			}
		})
	}
}

// Two creates of one database at once: the check runs under the registry's
// lock, so exactly one is added.
func TestRegistrationTokenConcurrentAddsOfOneDatabase(t *testing.T) {
	srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
	const n = 8
	codes := make(chan int, n)
	start := make(chan struct{})
	for range n {
		go func() {
			<-start
			codes <- regDo(t, srv, "POST", "/api/servers", regTestToken,
				`{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`).Code
		}()
	}
	close(start)
	got := map[int]int{}
	for range n {
		got[<-codes]++
	}
	if got[http.StatusCreated] != 1 || got[http.StatusConflict] != n-1 || len(srv.cm.reg.List()) != 1 {
		t.Errorf("answers %v and %d servers, want one 201, %d 409 and one server", got, len(srv.cm.reg.List()), n-1)
	}
}

// The check under the lock refuses on its own, and adds nothing.
func TestAddAutoNamedIfRefuses(t *testing.T) {
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Add(ServerEntry{Name: "a", DSN: "u:p@tcp(127.0.0.1:9)/a", SourceDSN: regTestSource}); err != nil {
		t.Fatal(err)
	}
	e := ServerEntry{DSN: "u:p@tcp(127.0.0.1:9)/b", SourceDSN: "other:pw@tcp(DB.shop.svc.cluster.local.:3306)/"}
	_, err = reg.AddAutoNamedIf(e, "b", func(servers []ServerEntry) error { return registrationDuplicateSource(servers, ServerEntry{}, e) })
	var exists *sourceExistsError
	if !errors.As(err, &exists) || exists.name != "a" || len(reg.List()) != 1 {
		t.Errorf("err %v and %d servers, want the existing server named and nothing added", err, len(reg.List()))
	}
}

// A server with no source is the normal 400 no_source on both routes, and
// not a denial of the token's rule: no audit event.
func TestRegistrationTokenNoSourceIsNotADenial(t *testing.T) {
	sink := installFakeSink(t)
	srv, bctrl := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "nosource"})
	for _, c := range []struct{ method, path, body string }{
		{"POST", "/api/servers/" + e.ID + "/baseline", ""},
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
	srv, _ := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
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
		codeBaselineTriggerOff:            "baseline_trigger_off",
		codeReadOnlyConsole:               "read_only_console",
		codeBootServer:                    "boot_server",
		codeUnknownServer:                 "unknown_server",
		codeNoSource:                      "no_source",
		codeNoLocalFolder:                 "no_local_folder",
		codePGNoSlotPublication:           "pg_no_slot_publication",
		codeSharedLocation:                "shared_location",
		codeBaselineRunning:               "baseline_running",
		codeBaselineBusy:                  "baseline_busy",
		codeBaselineStartFailed:           "baseline_start_failed",
		codeSourceUnreadable:              "source_unreadable",
		codeRegistryReadOnly:              "registry_read_only",
		codeSaveFailed:                    "save_failed",
		codeBodyTooLarge:                  "body_too_large",
		codeBodyUnreadable:                "body_unreadable",
		codeInvalidBody:                   "invalid_body",
		codeForwardingLoginFailed:         "forwarding_login_failed",
		codeInvalidForwardingUser:         "invalid_forwarding_user",
		codeServerChanged:                 "server_changed",
		reasonRegistrationTokenRoute:      "registration_token_route",
		reasonRegistrationSnapshotExists:  "registration_snapshot_exists",
		reasonRegistrationSnapshotUnknown: "registration_snapshot_unknown",
		reasonRegistrationReadFailed:      "registration_read_failed",
		reasonRegistrationSourceExists:    "registration_source_exists",
		reasonRegistrationSourceUnknown:   "registration_source_unknown",
		reasonRegistrationSourceRefused:   "registration_source_refused",
		reasonRegistrationFields:          "registration_fields",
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
	srv, _ := newRegistrationCopyServer(t)
	e := addCopyServer(t, srv, ServerEntry{Name: "pg", SourceDSN: regPGInCluster, Flavor: FlavorPostgres, SourceSlot: "s", SourcePublication: "p"})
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

// racingFinderCtrl adds the same database to the registry while the create
// asks the source which databases it reads: between the create's first
// check and its save, the window the check under the lock closes.
type racingFinderCtrl struct {
	stubMonitorCtrl
	add func()
}

func (c *racingFinderCtrl) ReadableSchemas(context.Context, ServerEntry) (readableschemas.Result, error) {
	c.add()
	return readableschemas.Result{Schemas: []string{"shop"}}, nil
}

func TestRegistrationTokenAddRacingAnotherAdd(t *testing.T) {
	ctrl := &racingFinderCtrl{}
	srv := newEmptyRegistrationServer(t, ctrl)
	ctrl.add = func() {
		if _, err := srv.cm.reg.Add(ServerEntry{Name: "first", DSN: "u:p@tcp(127.0.0.1:9)/first", SourceDSN: regTestSource}); err != nil {
			t.Error(err)
		}
	}
	rec := regDo(t, srv, "POST", "/api/servers", regTestToken, `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw"}`)
	if _, code := errorOf(t, rec.Body); rec.Code != http.StatusConflict || code != reasonRegistrationSourceExists || len(srv.cm.reg.List()) != 1 {
		t.Errorf("= %d %s with %d servers, want 409 %q and only the racing server", rec.Code, rec.Body, len(srv.cm.reg.List()), reasonRegistrationSourceExists)
	}
}

// registrationDuplicateSource over the stored side: only an address the
// token could send itself is compared; any other same-family address, in the
// registry or the command-line server's, refuses with
// registration_source_unknown; another family does not block.
func TestRegistrationDuplicateSourceStoredSide(t *testing.T) {
	pgNew := ServerEntry{Flavor: FlavorPostgres, SourceDSN: regPGInCluster} // pg.shop.svc:5432
	myNew := ServerEntry{Flavor: FlavorMySQL, SourceDSN: regTestSource}     // db.shop.svc:3306
	odd := []struct {
		name string
		e    ServerEntry
		new  ServerEntry
	}{
		{"MySQL short name db.shop", ServerEntry{Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(db.shop:3306)/"}, myNew},
		{"MySQL bare name db", ServerEntry{Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(db:3306)/"}, myNew},
		{"MySQL IP", ServerEntry{Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(10.96.0.12:3306)/"}, myNew},
		{"MySQL DSN that does not parse", ServerEntry{Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(db.shop.svc:3306"}, myNew},
		{"PostgreSQL host parameter", ServerEntry{Flavor: FlavorPostgres, SourceDSN: "postgres://repl@x/app?host=pg.shop.svc"}, pgNew},
		{"PostgreSQL two hosts", ServerEntry{Flavor: FlavorPostgres, SourceDSN: "postgres://repl@a.x.svc:5432,pg.shop.svc:5432/app"}, pgNew},
		{"PostgreSQL short name", ServerEntry{Flavor: FlavorPostgres, SourceDSN: "postgres://repl@pg.shop:5432/app"}, pgNew},
		{"PostgreSQL IP", ServerEntry{Flavor: FlavorPostgres, SourceDSN: "postgres://repl@10.96.0.12:5432/app"}, pgNew},
		{"PostgreSQL keyword form", ServerEntry{Flavor: FlavorPostgres, SourceDSN: "host=pg.shop.svc port=5432"}, pgNew},
	}
	for _, c := range odd {
		stored := c.e
		stored.Name, stored.ID = "old", "o1"
		boot := c.e
		boot.ID = bootServerID
		for where, err := range map[string]error{
			"registry":     registrationDuplicateSource([]ServerEntry{stored}, ServerEntry{}, c.new),
			"command line": registrationDuplicateSource(nil, boot, c.new),
		} {
			if code, ok := registrationDuplicateCode(err); !ok || code != reasonRegistrationSourceUnknown || err.Error() != errSourceNotComparable.Error() {
				t.Errorf("%s in the %s: %v, want %q", c.name, where, err, reasonRegistrationSourceUnknown)
			}
		}
		// The same odd entry of the other family does not block.
		other := pgNew
		if c.new.Flavor == FlavorPostgres {
			other = myNew
		}
		if err := registrationDuplicateSource([]ServerEntry{stored}, ServerEntry{}, other); err != nil {
			t.Errorf("%s, other family: %v, want allowed", c.name, err)
		}
	}
	for _, c := range []struct {
		name   string
		stored []ServerEntry
		boot   ServerEntry
		e      ServerEntry
		want   string
	}{
		{"a comparable server on another host", []ServerEntry{{Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(db.other.svc:3306)/"}}, ServerEntry{}, myNew, ""},
		{"a match beside an odd one", []ServerEntry{{Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(db:3306)/"}, {Name: "old", ID: "o1", Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(DB.shop.svc.cluster.local.:3306)/"}}, ServerEntry{}, myNew, reasonRegistrationSourceExists},
		{"a server with no source", []ServerEntry{{Flavor: FlavorMySQL}}, ServerEntry{}, myNew, ""},
		{"the command-line server, MySQL", nil, ServerEntry{ID: bootServerID, Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(db.shop.svc.cluster.local:3306)/"}, myNew, reasonRegistrationSourceExists},
		{"the command-line server, PostgreSQL", nil, ServerEntry{ID: bootServerID, Flavor: FlavorPostgres, SourceDSN: "postgres://repl@pg.shop.svc.cluster.local/app"}, pgNew, reasonRegistrationSourceExists},
		{"the command-line server, other database", nil, ServerEntry{ID: bootServerID, Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(db.blog.svc:3306)/"}, myNew, ""},
		{"no command-line server", nil, ServerEntry{}, myNew, ""},
	} {
		err := registrationDuplicateSource(c.stored, c.boot, c.e)
		code, _ := registrationDuplicateCode(err)
		if code != c.want || (c.want == "") != (err == nil) {
			t.Errorf("%s: %v (%q), want %q", c.name, err, code, c.want)
		}
	}
}

// The command-line server's source through the create: the token cannot
// register the database this process already captures.
func TestRegistrationTokenAddsNotTheBootDatabase(t *testing.T) {
	clearStores(t)
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(Config{
		Listen: regTestHost, Token: monTestAccess, RegistrationToken: regTestToken, Registry: reg,
		MonitorCtrl: &stubMonitorCtrl{}, BootSourceDSN: "repl:" + monTestSourceSecret + "@tcp(db.shop.svc:3306)/",
		AuthPath: filepath.Join(t.TempDir(), "auth.yaml"),
	})
	if err != nil {
		t.Fatal(err)
	}
	body := `{"source_host":"db.shop.svc.cluster.local","source_user":"repl","source_password":"pw","schemas":"shop"}`
	rec := regDo(t, srv, "POST", "/api/servers", regTestToken, body)
	msg, code := errorOf(t, rec.Body)
	if rec.Code != http.StatusConflict || code != reasonRegistrationSourceExists || !strings.Contains(msg, bootServerID) || len(reg.List()) != 0 {
		t.Errorf("= %d %s with %d servers, want 409 %q naming the command-line server", rec.Code, rec.Body, len(reg.List()), reasonRegistrationSourceExists)
	}
	if rec := regDo(t, srv, "POST", "/api/servers", regTestToken, `{"source_host":"db.blog.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`); rec.Code != http.StatusCreated {
		t.Errorf("another database = %d %s, want 201", rec.Code, rec.Body)
	}
}

// A stored source that cannot be read refuses the token's create, with its
// code and the server named, and adds nothing; a person still adds it.
func TestRegistrationTokenAddRefusedOnAnUnreadableSource(t *testing.T) {
	srv := newEmptyRegistrationServer(t, &stubMonitorCtrl{})
	old, err := srv.cm.reg.Add(ServerEntry{Name: "handmade", DSN: "u:p@tcp(127.0.0.1:9)/hm", SourceDSN: "repl:pw@tcp(db.other.svc:3306)/"})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.cm.reg.UpdateWith(old.ID, func(cur ServerEntry) (ServerEntry, bool) {
		cur.SourceDSN = "repl:pw@tcp(db.other.svc:3306"
		return cur, true
	}); err != nil {
		t.Fatal(err)
	}
	body := `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`
	rec := regDo(t, srv, "POST", "/api/servers", regTestToken, body)
	msg, code := errorOf(t, rec.Body)
	if rec.Code != http.StatusConflict || code != reasonRegistrationSourceUnknown || msg != errSourceNotComparable.Error() || len(srv.cm.reg.List()) != 1 {
		t.Errorf("= %d %s, want 409 %q with the fixed sentence", rec.Code, rec.Body, reasonRegistrationSourceUnknown)
	}
	if rec := regDo(t, srv, "POST", "/api/servers", monTestAccess, body); rec.Code != http.StatusCreated {
		t.Errorf("access token = %d %s, want 201", rec.Code, rec.Body)
	}
}

// The full read that failed is read from the run history on disk too, so a
// read whose process died (recorded as interrupted at the next start) or one
// that failed before a restart is not started again by the token. Only full
// reads count, a skipped slot is not a run, and a later successful read
// (a person's) moves the answer on to the snapshot it wrote.
func TestRegistrationTokenReadFailedOnDisk(t *testing.T) {
	dump := func(errText, trigger string) BaselineRunRecord {
		return BaselineRunRecord{Kind: BaselineRunDump, Error: errText, Trigger: trigger, StartedAt: "2026-12-25T01:00:00Z", FinishedAt: "2026-12-25T01:05:00Z"}
	}
	interrupted := "interrupted: the DBTrail process running this full read stopped before it finished (killed, out of memory, or restarted); found when DBTrail started again, and what it left on disk was removed"
	for _, c := range []struct {
		name     string
		recs     []BaselineRunRecord
		snapshot bool
		code     int
		reason   string
	}{
		{"no records", nil, false, 202, ""},
		{"the newest full read was interrupted", []BaselineRunRecord{dump(interrupted, BaselineRunTriggerRegistration)}, false, 409, reasonRegistrationReadFailed},
		{"the newest full read failed", []BaselineRunRecord{dump("mydumper: exit status 2", "")}, false, 409, reasonRegistrationReadFailed},
		{"an older failure, then a success", []BaselineRunRecord{dump("mydumper: exit status 2", ""), dump("", "")}, true, 409, reasonRegistrationSnapshotExists},
		{"a person's success after an interrupted read", []BaselineRunRecord{dump(interrupted, BaselineRunTriggerRegistration), dump("", "")}, true, 409, reasonRegistrationSnapshotExists},
		{"an update after a failed full read", []BaselineRunRecord{dump("mydumper: exit status 2", ""), {Kind: BaselineRunRefresh, Trigger: BaselineRunTriggerScheduled}}, false, 409, reasonRegistrationReadFailed},
		{"a skipped slot after a failed full read", []BaselineRunRecord{dump("mydumper: exit status 2", ""), {Kind: BaselineRunDump, Trigger: BaselineRunTriggerScheduled, SkipReason: "another job held the server"}}, false, 409, reasonRegistrationReadFailed},
		{"a success with nothing left on disk", []BaselineRunRecord{dump("", "")}, false, 202, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, bctrl := newRegistrationCopyServer(t)
			bctrl.status = BaselineStatus{State: "idle"} // a restart: this process knows nothing
			srv.snapshotLister = func(context.Context, string) (bool, error) { return c.snapshot, nil }
			e := addCopyServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
			for _, r := range c.recs {
				r.ServerID = e.ID
				if err := srv.baselineHistory.Append(r); err != nil {
					t.Fatal(err)
				}
			}
			rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", regTestToken, "")
			msg, code := errorOf(t, rec.Body)
			if rec.Code != c.code || code != c.reason {
				t.Fatalf("= %d %s, want %d %q", rec.Code, rec.Body, c.code, c.reason)
			}
			if want := 0; c.code == 202 {
				want = 1
				if len(bctrl.triggered) != want {
					t.Errorf("triggered %+v, want one read", bctrl.triggered)
				}
			} else if len(bctrl.triggered) != 0 || strings.Contains(msg, "mydumper") || strings.Contains(msg, "out of memory") {
				t.Errorf("triggered %+v, message %q: want nothing started and no copy of the error", bctrl.triggered, msg)
			}
		})
	}
	// No run history (it could not be opened): unknown, refused.
	srv, bctrl := newRegistrationCopyServer(t)
	bctrl.status = BaselineStatus{State: "idle"}
	srv.baselineHistory = nil
	e := addCopyServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
	rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", regTestToken, "")
	if _, code := errorOf(t, rec.Body); rec.Code != http.StatusServiceUnavailable || code != reasonRegistrationSnapshotUnknown || len(bctrl.triggered) != 0 {
		t.Errorf("no history = %d %s, want 503 %q and nothing started", rec.Code, rec.Body, reasonRegistrationSnapshotUnknown)
	}
	if rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", monTestAccess, ""); rec.Code != http.StatusAccepted {
		t.Errorf("access token without history = %d, want 202", rec.Code)
	}
}

// PostgreSQL: one server per database, so a second database on the same
// host and port is another first read; MySQL and MariaDB: one per host and
// port, since the full read locks the whole server.
func TestRegistrationDuplicateSourceDatabase(t *testing.T) {
	pg := func(dsn string) ServerEntry {
		return ServerEntry{Name: "old", ID: "o1", Flavor: FlavorPostgres, SourceDSN: dsn}
	}
	for _, c := range []struct {
		name          string
		stored, added ServerEntry
		want          string
	}{
		{"PostgreSQL, two databases", pg("postgres://repl@pg.shop.svc:5432/app"), pg("postgres://repl@pg.shop.svc:5432/billing"), ""},
		{"PostgreSQL, one database twice", pg("postgres://repl@pg.shop.svc:5432/app"), pg("postgres://other@pg.shop.svc.cluster.local/app?sslmode=require"), reasonRegistrationSourceExists},
		{"PostgreSQL, no database is the user's", pg("postgres://app@pg.shop.svc:5432"), pg("postgres://repl@pg.shop.svc:5432/app"), reasonRegistrationSourceExists},
		{"PostgreSQL, database case kept", pg("postgres://repl@pg.shop.svc:5432/App"), pg("postgres://repl@pg.shop.svc:5432/app"), ""},
		{"PostgreSQL, a dbname parameter is not compared", pg("postgres://repl@pg.shop.svc:5432/app?dbname=x"), pg("postgres://repl@pg.shop.svc:5432/billing"), reasonRegistrationSourceUnknown},
		{"PostgreSQL, a database sent with its own slash", pg("postgres://repl@pg.shop.svc:5432/app"), pg("postgres://repl@pg.shop.svc:5432//app"), reasonRegistrationSourceUnknown},
		{"PostgreSQL, a stored path of two slashes", pg("postgres://repl@pg.shop.svc:5432//app"), pg("postgres://repl@pg.shop.svc:5432/billing"), reasonRegistrationSourceUnknown},
		{"PostgreSQL, a path of only slashes", pg("postgres://repl@pg.shop.svc:5432/app"), pg("postgres://repl@pg.shop.svc:5432///"), reasonRegistrationSourceUnknown},
		{"MySQL, two databases", ServerEntry{Name: "old", ID: "o1", Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(db.shop.svc:3306)/app"}, ServerEntry{Flavor: FlavorMySQL, SourceDSN: "repl:pw@tcp(db.shop.svc:3306)/billing"}, reasonRegistrationSourceExists},
	} {
		err := registrationDuplicateSource([]ServerEntry{c.stored}, ServerEntry{}, c.added)
		code, _ := registrationDuplicateCode(err)
		if code != c.want || (c.want == "") != (err == nil) {
			t.Errorf("%s: %v (%q), want %q", c.name, err, code, c.want)
		}
	}
}

// A full read in the run journal that never recorded how it ended (another
// process's, or a dead one the start-up cleanup left because its lock file
// is gone or another host wrote it) holds the token back too. This
// process's own running read is not this check's: Trigger answers it.
func TestRegistrationTokenReadUnfinishedInJournal(t *testing.T) {
	for _, c := range []struct {
		name   string
		job    BaselineJob
		state  string
		code   int
		reason string
	}{
		{"a full read journaled by another host", BaselineJob{Kind: BaselineRunDump, Host: "boot:another-host"}, "idle", 409, reasonRegistrationReadFailed},
		{"a full read with no lock file left", BaselineJob{Kind: BaselineRunDump}, "idle", 409, reasonRegistrationReadFailed},
		{"a full read that recorded its end", BaselineJob{Kind: BaselineRunDump, Recorded: true}, "idle", 202, ""},
		{"an update", BaselineJob{Kind: BaselineRunRefresh, Host: "boot:another-host"}, "idle", 202, ""},
		{"this process's running read", BaselineJob{Kind: BaselineRunDump}, "running", 202, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, bctrl := newRegistrationCopyServer(t)
			bctrl.status = BaselineStatus{State: c.state}
			srv.snapshotLister = func(context.Context, string) (bool, error) { return false, nil }
			e := addCopyServer(t, srv, ServerEntry{Name: "shop", SourceDSN: regTestSource})
			j := c.job
			j.RunID, j.ServerID, j.StartedAt = "run-1", e.ID, "2026-12-25T01:00:00Z"
			if err := srv.baselineHistory.BeginJob(j); err != nil {
				t.Fatal(err)
			}
			// Another server's unfinished read is not this one's.
			if err := srv.baselineHistory.BeginJob(BaselineJob{RunID: "run-2", ServerID: "other", Kind: BaselineRunDump}); err != nil {
				t.Fatal(err)
			}
			rec := regDo(t, srv, "POST", "/api/servers/"+e.ID+"/baseline", regTestToken, "")
			msg, code := errorOf(t, rec.Body)
			if rec.Code != c.code || code != c.reason {
				t.Fatalf("= %d %s, want %d %q", rec.Code, rec.Body, c.code, c.reason)
			}
			if c.code != 202 && (msg != registrationReadUnfinishedMessage || len(bctrl.triggered) != 0) {
				t.Errorf("message %q, triggered %+v: want the unfinished-read message and nothing started", msg, bctrl.triggered)
			}
		})
	}
}

// A run of updates longer than the history keeps must not push out the
// failed full read that holds the token back.
func TestLastFullReadFailedSurvivesTheCap(t *testing.T) {
	h, err := OpenBaselineHistory(filepath.Join(t.TempDir(), "h.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Append(BaselineRunRecord{ServerID: "s1", Kind: BaselineRunDump, Error: "mydumper: exit status 2"}); err != nil {
		t.Fatal(err)
	}
	for i := range BaselineRunHistoryCap + 5 {
		if err := h.Append(BaselineRunRecord{ServerID: "s1", Kind: BaselineRunRefresh, Trigger: BaselineRunTriggerScheduled, StartedAt: strconv.Itoa(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(h.List("s1")); n > BaselineRunHistoryCap {
		t.Fatalf("%d records kept, cap %d", n, BaselineRunHistoryCap)
	}
	if !h.LastFullReadFailed("s1") {
		t.Error("the failed full read was pushed out by updates")
	}
	reopened, err := OpenBaselineHistory(h.Path())
	if err != nil || !reopened.LastFullReadFailed("s1") {
		t.Errorf("after reopening: %v, failed=%v", err, err == nil && reopened.LastFullReadFailed("s1"))
	}
}
