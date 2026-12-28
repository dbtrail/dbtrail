package console

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/readableschemas"
)

// #3465: the registration token's first server turns the port for SQL
// clients on, as a person's first server does, and the token is never given
// the password. Edge cases, one test each: nothing saved (on, routing on, no
// password answered, one saved); a password made ahead (kept, none made); a
// port turned off (stays off); not the first server (stays off, with the
// reason); a port this process does not manage (the reason); a session of
// another kind with the token's very permissions (still refused: the
// exception is the token, not its policy); a token request carrying a data
// access policy (still refused); a token add and a person's add at once
// (one password, never in the token's answer); and the real route, POST
// /api/servers through tokenMiddleware, for MySQL and PostgreSQL, with a
// person's add on that route left as it was.

// registrationPortRequest is a request as tokenMiddleware lets the
// registration token in: its auth kind and its fixed policy.
func registrationPortRequest() *http.Request {
	req := newServerRequest()
	ctx := context.WithValue(req.Context(), authKindCtxKey{}, authKindRegistration)
	ctx = context.WithValue(ctx, policyCtxKey{}, &ext.AccessPolicy{Permissions: slices.Clone(registrationPermissions)})
	return req.WithContext(ctx)
}

// onlyEnabled is the whole answer the token may get: whether the port is
// on, whether this request turned it on, and why it was left off.
func onlyEnabled(t *testing.T, got *newServerPortDTO, on, turnedOn bool) {
	t.Helper()
	want := flashbackStatusDTO{Enabled: on}
	if got.flashbackStatusDTO != want || got.TurnedOn != turnedOn || got.Password != "" {
		t.Fatalf("answer to the token: %+v, want enabled %v turned_on %v and nothing more", got, on, turnedOn)
	}
}

func TestRegistrationPort_firstServerTurnsItOnWithoutAnsweringThePassword_3465(t *testing.T) {
	s, ctl, path := newManagedFlashback(t, Config{})
	logs := captureSlog(t)
	got := s.portOnForNewServer(registrationPortRequest(), true)
	onlyEnabled(t, got, true, true)
	if got.NotTurnedOn != "" {
		t.Fatalf("turned on with a reason: %+v", got)
	}
	f, err := LoadFlashbackFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !f.Enabled || !f.Routing || f.Listen == "" || !strings.HasPrefix(f.Password, flashbackPasswordPrefix) || f.PortNotChosen {
		t.Fatalf("the file: %+v", f)
	}
	if len(ctl.calls) != 1 || ctl.calls[0] != f.Listen {
		t.Fatalf("the port was asked to open %v, want once at %q", ctl.calls, f.Listen)
	}
	if st := s.flashbackStatus(); !st.Enabled || !st.HasPassword {
		t.Fatalf("status after: %+v", st)
	}
	out := logs.String()
	if !strings.Contains(out, "was turned on as the registration token added the first server") ||
		!strings.Contains(out, "shown to nobody") || !strings.Contains(out, "port-password") ||
		!strings.Contains(out, "dbtrail port new-password") || !strings.Contains(out, "actor="+registrationTokenActor) {
		t.Errorf("log: %s", out)
	}
	if strings.Contains(out, f.Password) {
		t.Fatalf("the log carries the password: %s", out)
	}
	// The next server, by the token or a person: the port is on and nothing
	// is turned on or answered again.
	if again := s.portOnForNewServer(newServerRequest(), true); again.TurnedOn || again.Password != "" || !again.Enabled {
		t.Fatalf("a person's add after it: %+v", again)
	}
}

func TestRegistrationPort_aPasswordMadeAheadIsKept_3465(t *testing.T) {
	s, _, path := newManagedFlashback(t, Config{})
	code, made, raw := doFlashback(t, s, "POST", "/api/flashback/password", "")
	if code != 200 || made["password"] == nil {
		t.Fatalf("password ahead = %d %s", code, raw)
	}
	logs := captureSlog(t)
	got := s.portOnForNewServer(registrationPortRequest(), true)
	onlyEnabled(t, got, true, true)
	f, err := LoadFlashbackFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !f.Enabled || f.Password != made["password"] {
		t.Fatalf("the file: enabled %v, password kept %v", f.Enabled, f.Password == made["password"])
	}
	if out := logs.String(); !strings.Contains(out, "with the password made before it") || !strings.Contains(out, "password_created=false") {
		t.Errorf("log: %s", out)
	}
}

// A port turned off before stays off, and the token's program shows nobody
// that: it is told a fixed reason, and the log says the port was left off
// and how to turn it on. A person is told nothing new and nothing is logged.
func TestRegistrationPort_aPortTurnedOffStaysOff_3465(t *testing.T) {
	for _, first := range []bool{true, false} {
		s, ctl, path := newManagedFlashback(t, Config{})
		if code, _, raw := doFlashback(t, s, "PUT", "/api/flashback", `{"enabled":false}`); code != 200 {
			t.Fatalf("seed = %d %s", code, raw)
		}
		before, _ := os.ReadFile(path)
		calls := len(ctl.calls)
		logs := captureSlog(t)
		got := s.portOnForNewServer(registrationPortRequest(), first)
		onlyEnabled(t, got, false, false)
		if got.NotTurnedOn != registrationPortChosenOffMessage {
			t.Fatalf("first %v: reason: %+v", first, got)
		}
		added := "a server"
		if first {
			added = "the first server"
		}
		out := logs.String()
		line := lineWith(out, "registration token added "+added+" and the MySQL port is off and was left off: it was turned off before")
		if !strings.Contains(line, "Turn it on:  dbtrail port on") || !strings.Contains(line, "level=WARN") || strings.Count(out, "was left off") != 1 {
			t.Errorf("first %v: log: %s", first, out)
		}
		t.Logf("logged: %s", line)
		if after, _ := os.ReadFile(path); string(after) != string(before) || len(ctl.calls) != calls {
			t.Fatalf("first %v: the saved setting changed or the port was asked to open:\n%s\nwas\n%s", first, after, before)
		}
		logs.Reset()
		if p := s.portOnForNewServer(newServerRequest(), first); p.Enabled || p.NotTurnedOn != "" {
			t.Fatalf("first %v: a person's answer: %+v", first, p)
		}
		if out := logs.String(); strings.Contains(out, "left off") {
			t.Errorf("first %v: a person's add logged: %s", first, out)
		}
	}
}

// A port turned on before is on: the token's first server is told so and
// nothing more, and nothing is logged about it being left off.
func TestRegistrationPort_aPortTurnedOnBeforeSaysOnAndLogsNothing_3465(t *testing.T) {
	s, ctl, path := newManagedFlashback(t, Config{})
	if code, _, raw := doFlashback(t, s, "PUT", "/api/flashback", `{"enabled":true}`); code != 200 {
		t.Fatalf("seed = %d %s", code, raw)
	}
	before, _ := os.ReadFile(path)
	calls := len(ctl.calls)
	logs := captureSlog(t)
	got := s.portOnForNewServer(registrationPortRequest(), true)
	onlyEnabled(t, got, true, false)
	if got.NotTurnedOn != "" {
		t.Fatalf("reason on a port that is on: %+v", got)
	}
	if out := logs.String(); strings.Contains(out, "left off") || strings.Contains(out, "was turned on") {
		t.Errorf("log: %s", out)
	}
	if after, _ := os.ReadFile(path); string(after) != string(before) || len(ctl.calls) != calls {
		t.Fatalf("the saved setting changed or the port was asked to open")
	}
}

// Not the first server, nobody chose: the token is told why, as before, and
// the log says so with the command, once.
func TestRegistrationPort_notTheFirstServerTurnsNothingOn_3465(t *testing.T) {
	s, ctl, path := newManagedFlashback(t, Config{})
	logs := captureSlog(t)
	got := s.portOnForNewServer(registrationPortRequest(), false)
	onlyEnabled(t, got, false, false)
	if !strings.Contains(got.NotTurnedOn, "already had servers") {
		t.Fatalf("reason: %+v", got)
	}
	out := logs.String()
	line := lineWith(out, "registration token added a server and the MySQL port is off and was left off: DBTrail already had servers")
	if !strings.Contains(line, "Turn it on:  dbtrail port on") || !strings.Contains(line, "level=WARN") || strings.Count(out, "was left off") != 1 {
		t.Errorf("log: %s", out)
	}
	t.Logf("logged: %s", line)
	if _, err := os.Stat(path); err == nil || len(ctl.calls) != 0 {
		t.Fatalf("something was saved or opened: stat err %v, calls %v", err, ctl.calls)
	}
	logs.Reset()
	if p := s.portOnForNewServer(newServerRequest(), false); !strings.Contains(p.NotTurnedOn, "already had servers") {
		t.Fatalf("a person's answer: %+v", p)
	}
	if out := logs.String(); strings.Contains(out, "left off") {
		t.Errorf("a person's add logged: %s", out)
	}
}

func TestRegistrationPort_whereThePortIsNotManagedHere_3465(t *testing.T) {
	s, err := New(Config{Listen: "127.0.0.1:8090", Token: fbTok})
	if err != nil {
		t.Fatal(err)
	}
	// The fixed sentence sends the reader to the log, so the log has the
	// line on every add, the first or not.
	for _, first := range []bool{true, false} {
		logs := captureSlog(t)
		got := s.portOnForNewServer(registrationPortRequest(), first)
		onlyEnabled(t, got, false, false)
		if got.NotTurnedOn != registrationPortFailedMessage {
			t.Fatalf("first %v: reason: %+v, want the fixed sentence", first, got)
		}
		added := "a server"
		if first {
			added = "the first server"
		}
		out := logs.String()
		line := lineWith(out, "registration token added "+added+" and the MySQL port is off and was left off: this console does not run the MySQL port")
		if !strings.Contains(line, "When that is resolved, turn it on:  dbtrail port on") {
			t.Errorf("first %v: log: %s", first, out)
		}
		t.Logf("logged: %s", line)
	}
	// A person is told the reason itself, as before.
	if p := s.portOnForNewServer(newServerRequest(), true); !strings.Contains(p.NotTurnedOn, "does not run") {
		t.Fatalf("a person's reason: %+v", p)
	}
}

// A setting that cannot be saved: the error names the settings file's path,
// so the token is told the fixed sentence and the log has the error.
func TestRegistrationPort_aSettingThatCannotBeSavedIsAFixedSentence_3465(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only folder")
	}
	s, ctl, path := newManagedFlashback(t, Config{})
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	logs := captureSlog(t)
	got := s.portOnForNewServer(registrationPortRequest(), true)
	onlyEnabled(t, got, false, false)
	if got.NotTurnedOn != registrationPortFailedMessage || strings.Contains(got.NotTurnedOn, dir) {
		t.Fatalf("reason: %+v, want the fixed sentence", got)
	}
	out := logs.String()
	line := lineWith(out, "registration token added the first server and the MySQL port is off and was left off: its setting could not be saved")
	if !strings.Contains(line, dir) || !strings.Contains(line, "Fix the cause, then turn it on:  dbtrail port on. No later server turns it on by itself") {
		t.Errorf("log: %s, want the error with its path and the next step", out)
	}
	t.Logf("logged: %s", line)
	if len(ctl.calls) != 0 {
		t.Fatalf("the port was opened with nothing saved: %v", ctl.calls)
	}
}

// The same through POST /api/servers: the body never holds the folder.
func TestRegistrationPort_theCreateRouteHidesASaveError_3465(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only folder")
	}
	srv, fc, path := newRegistrationPortServer(t, &stubMonitorCtrl{})
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	rec := regDo(t, srv, "POST", "/api/servers", regTestToken, `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("code=%d %s", rec.Code, rec.Body)
	}
	port := regPortAnswer(t, rec.Body.Bytes())
	var why string
	_ = json.Unmarshal(port["not_turned_on"], &why)
	if why != registrationPortFailedMessage || strings.Contains(rec.Body.String(), dir) {
		t.Fatalf("answer: %s", rec.Body)
	}
	if len(fc.calls) != 0 {
		t.Fatalf("port opened %v", fc.calls)
	}
}

// The exception is the registration token's auth kind, not its policy: any
// other credential holding exactly servers:read and servers:write is still
// refused, and so is one with servers:write and settings:read.
func TestRegistrationPort_otherSessionsWithoutSettingsWriteAreStillRefused_3465(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kind  authKind
		perms []ext.Permission
	}{
		{"session with the token's permissions", authKindSession, registrationPermissions},
		{"history token kind with the token's permissions", authKindHistory, registrationPermissions},
		{"no kind with the token's permissions", authKindNone, registrationPermissions},
		{"session with servers:write and settings:read", authKindSession, []ext.Permission{ext.PermServersWrite, ext.PermSettingsRead}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctl, path := newManagedFlashback(t, Config{})
			req := newServerRequest()
			ctx := context.WithValue(req.Context(), authKindCtxKey{}, tc.kind)
			ctx = context.WithValue(ctx, policyCtxKey{}, &ext.AccessPolicy{Permissions: slices.Clone(tc.perms)})
			got := s.portOnForNewServer(req.WithContext(ctx), true)
			if got.TurnedOn || got.Enabled || got.Password != "" || !strings.Contains(got.NotTurnedOn, "may not change settings") {
				t.Fatalf("refused session: %+v", got)
			}
			if _, err := os.Stat(path); err == nil || len(ctl.calls) != 0 {
				t.Fatalf("something was saved or opened: stat err %v, calls %v", err, ctl.calls)
			}
		})
	}
}

// The data access policy gate stands for the token too. Its real policy has
// none; this one does, and nothing is turned on.
func TestRegistrationPort_aDataPolicyStillRefuses_3465(t *testing.T) {
	s, ctl, path := newManagedFlashback(t, Config{})
	req := newServerRequest()
	ctx := context.WithValue(req.Context(), authKindCtxKey{}, authKindRegistration)
	ctx = context.WithValue(ctx, policyCtxKey{}, &ext.AccessPolicy{Profile: "analyst", Permissions: slices.Clone(registrationPermissions)})
	got := s.portOnForNewServer(req.WithContext(ctx), true)
	onlyEnabled(t, got, false, false)
	if !strings.Contains(got.NotTurnedOn, "data access policy") {
		t.Fatalf("reason: %+v", got)
	}
	if _, err := os.Stat(path); err == nil || len(ctl.calls) != 0 {
		t.Fatalf("something was saved or opened: stat err %v, calls %v", err, ctl.calls)
	}
}

// A first server added by the token and one added by a person at the same
// moment: one password is made, the token never gets it, and a person gets
// it only when the person's add was the one that turned the port on.
func TestRegistrationPort_tokenAndPersonAtOnceMakeOnePassword_3465(t *testing.T) {
	for range 20 {
		s, _, path := newManagedFlashback(t, Config{})
		var tok, person *newServerPortDTO
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); tok = s.portOnForNewServer(registrationPortRequest(), true) }()
		go func() { defer wg.Done(); person = s.portOnForNewServer(newServerRequest(), true) }()
		wg.Wait()
		f, err := LoadFlashbackFile(path)
		if err != nil || !f.Enabled || f.Password == "" {
			t.Fatalf("file %+v (%v)", f, err)
		}
		// Whoever won, the token's whole answer is the reduced one.
		onlyEnabled(t, tok, true, tok.TurnedOn)
		if tok.NotTurnedOn != "" {
			t.Fatalf("the token's answer: %+v", tok)
		}
		if tok.TurnedOn == person.TurnedOn {
			t.Fatalf("both or neither turned it on: token %+v, person %+v", tok, person)
		}
		if person.TurnedOn != (person.Password != "") || (person.Password != "" && person.Password != f.Password) {
			t.Fatalf("the person's answer: %+v, saved password matches %v", person, person.Password == f.Password)
		}
	}
}

// newRegistrationPortServer is newEmptyRegistrationServer with this process
// managing the port for SQL clients.
func newRegistrationPortServer(t *testing.T, ctrl MonitorController) (*Server, *fakeFlashbackControl, string) {
	t.Helper()
	clearStores(t)
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "state", FlashbackFileName)
	srv, err := New(Config{Listen: regTestHost, Token: monTestAccess, RegistrationToken: regTestToken, Registry: reg,
		MonitorCtrl: ctrl, FlashbackPath: path, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	fc := &fakeFlashbackControl{fail: map[string]error{}}
	srv.ManageFlashback(fc)
	return srv, fc, path
}

// regPortAnswer decodes the create answer's port and checks it holds the
// three keys the token may get and no other.
func regPortAnswer(t *testing.T, body []byte) map[string]json.RawMessage {
	t.Helper()
	var top struct {
		Port map[string]json.RawMessage `json:"port"`
	}
	if err := json.Unmarshal(body, &top); err != nil || top.Port == nil {
		t.Fatalf("no port in the answer (%v): %s", err, body)
	}
	for k := range top.Port {
		if k != "enabled" && k != "turned_on" && k != "not_turned_on" {
			t.Errorf("key %q in the token's port answer: %s", k, body)
		}
	}
	return top.Port
}

func TestRegistrationPort_theCreateRouteTurnsThePortOn_3465(t *testing.T) {
	for _, tc := range []struct {
		name, body, logged, notLogged string
		ctrl                          MonitorController
	}{
		{"mysql", `{"name":"shop","source_host":"db.shop.svc","source_port":"3306","source_user":"repl","source_password":"pw"}`,
			"the MySQL port was turned on as the registration token added the first server", "PostgreSQL",
			&finderCtrl{res: readableschemas.Result{Schemas: []string{"shop"}}}},
		{"postgres", `{"flavor":"postgres","source_host":"pg.shop.svc","source_user":"repl","source_password":"pw","source_database":"app","source_slot":"s","source_publication":"p"}`,
			"the PostgreSQL port was turned on as the registration token added the first server", "MySQL",
			&stubMonitorCtrl{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, fc, path := newRegistrationPortServer(t, tc.ctrl)
			logs := captureSlog(t)
			rec := regDo(t, srv, "POST", "/api/servers", regTestToken, tc.body)
			if rec.Code != http.StatusCreated {
				t.Fatalf("code=%d %s", rec.Code, rec.Body)
			}
			body := rec.Body.Bytes()
			port := regPortAnswer(t, body)
			if string(port["enabled"]) != "true" || string(port["turned_on"]) != "true" {
				t.Fatalf("port answer: %s", body)
			}
			if _, ok := port["not_turned_on"]; ok {
				t.Fatalf("a reason on a port turned on: %s", body)
			}
			f, err := LoadFlashbackFile(path)
			if err != nil || !f.Enabled || f.Password == "" {
				t.Fatalf("the file %+v (%v)", f, err)
			}
			if strings.Contains(string(body), f.Password) || strings.Contains(string(body), `"password"`) {
				t.Fatalf("the token's answer carries the password: %s", body)
			}
			if len(fc.calls) != 1 {
				t.Fatalf("port opened %v", fc.calls)
			}
			out := logs.String()
			if !strings.Contains(out, tc.logged) || strings.Contains(out, f.Password) {
				t.Errorf("log: %s", out)
			}
			if line := lineWith(out, "registration token added the first server"); strings.Contains(line, tc.notLogged) {
				t.Errorf("the line names the other family: %s", line)
			}
		})
	}
}

// lineWith is the first line of out holding sub.
func lineWith(out, sub string) string {
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, sub) {
			return line
		}
	}
	return ""
}

func TestRegistrationPort_theCreateRouteSecondServerTurnsNothingOn_3465(t *testing.T) {
	srv, fc, _ := newRegistrationPortServer(t, &stubMonitorCtrl{})
	first := `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`
	if rec := regDo(t, srv, "POST", "/api/servers", regTestToken, first); rec.Code != http.StatusCreated {
		t.Fatalf("first = %d %s", rec.Code, rec.Body)
	}
	second := `{"source_host":"db2.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`
	// The plugin's normal path: the port is on, so nothing warns.
	logs := captureSlog(t)
	rec := regDo(t, srv, "POST", "/api/servers", regTestToken, second)
	if out := logs.String(); strings.Contains(out, "was left off") {
		t.Errorf("the second add, with the port on, warned: %s", out)
	}
	if rec.Code != http.StatusCreated {
		t.Fatalf("second = %d %s", rec.Code, rec.Body)
	}
	port := regPortAnswer(t, rec.Body.Bytes())
	if string(port["enabled"]) != "true" || string(port["turned_on"]) != "false" {
		t.Fatalf("second add: %s", rec.Body)
	}
	if len(fc.calls) != 1 {
		t.Fatalf("port opened %v, want once", fc.calls)
	}
}

func TestRegistrationPort_theCreateRouteWithServersAlreadyKeepsItOff_3465(t *testing.T) {
	srv, fc, path := newRegistrationPortServer(t, &stubMonitorCtrl{})
	if _, err := srv.cm.reg.Add(ServerEntry{Name: "old", DSN: "u:p@tcp(h:3306)/old"}); err != nil {
		t.Fatal(err)
	}
	rec := regDo(t, srv, "POST", "/api/servers", regTestToken, `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("code=%d %s", rec.Code, rec.Body)
	}
	port := regPortAnswer(t, rec.Body.Bytes())
	var why string
	_ = json.Unmarshal(port["not_turned_on"], &why)
	if string(port["enabled"]) != "false" || string(port["turned_on"]) != "false" || !strings.Contains(why, "already had servers") {
		t.Fatalf("answer: %s", rec.Body)
	}
	if _, err := os.Stat(path); err == nil || len(fc.calls) != 0 {
		t.Fatalf("the port was saved or opened: stat %v, calls %v", err, fc.calls)
	}
}

// A refused add opens nothing.
func TestRegistrationPort_aRefusedAddOpensNothing_3465(t *testing.T) {
	srv, fc, path := newRegistrationPortServer(t, &stubMonitorCtrl{})
	rec := regDo(t, srv, "POST", "/api/servers", regTestToken, `{"source_host":"db.example.com","source_user":"repl","source_password":"pw","schemas":"shop"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("code=%d %s", rec.Code, rec.Body)
	}
	if _, err := os.Stat(path); err == nil || len(fc.calls) != 0 {
		t.Fatalf("the port was saved or opened: stat %v, calls %v", err, fc.calls)
	}
}

// A person's add on POST /api/servers leaves the port as it was, and its
// answer is the full server view, as before.
func TestRegistrationPort_aPersonsCreateLeavesThePortAsItWas_3465(t *testing.T) {
	srv, fc, path := newRegistrationPortServer(t, &stubMonitorCtrl{})
	rec := regDo(t, srv, "POST", "/api/servers", monTestAccess, `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop","baseline_dir":"`+t.TempDir()+`"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("code=%d %s", rec.Code, rec.Body)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &top); err != nil {
		t.Fatal(err)
	}
	// Its "port" is the index's port, a string, as before: not the port for
	// SQL clients the token is told about.
	if string(top["port"]) != `"3306"` {
		t.Fatalf("a person's create answer has another port: %s", rec.Body)
	}
	for _, k := range []string{"enabled", "turned_on", "not_turned_on"} {
		if _, ok := top[k]; ok {
			t.Fatalf("a person's create answer has %q: %s", k, rec.Body)
		}
	}
	if _, err := os.Stat(path); err == nil || len(fc.calls) != 0 {
		t.Fatalf("the port was saved or opened: stat %v, calls %v", err, fc.calls)
	}
}

// A server given where DBTrail is started counts as a server: the token's
// first registry entry beside it is not the first server, so the port is
// left as it is and the token is told why.
func TestRegistrationPort_aServerGivenAtStartIsNotTheFirst_3465(t *testing.T) {
	clearStores(t)
	db, _, closeFn := newSQLMock(t)
	defer closeFn()
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "state", FlashbackFileName)
	srv, err := New(Config{Listen: regTestHost, Token: monTestAccess, RegistrationToken: regTestToken, Registry: reg,
		DB: db, DBName: "binlog_index", BootDSN: "cli:pw@tcp(127.0.0.1:3306)/binlog_index",
		MonitorCtrl: &stubMonitorCtrl{}, FlashbackPath: path, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	fc := &fakeFlashbackControl{fail: map[string]error{}}
	srv.ManageFlashback(fc)
	if !srv.cm.bootSelectable() || srv.cm.reg.Len() != 0 {
		t.Fatalf("setup: boot selectable %v, registry %d", srv.cm.bootSelectable(), srv.cm.reg.Len())
	}
	rec := regDo(t, srv, "POST", "/api/servers", regTestToken, `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("code=%d %s", rec.Code, rec.Body)
	}
	port := regPortAnswer(t, rec.Body.Bytes())
	var why string
	_ = json.Unmarshal(port["not_turned_on"], &why)
	if string(port["turned_on"]) != "false" || string(port["enabled"]) != "false" || !strings.Contains(why, "already had servers") {
		t.Fatalf("answer: %s", rec.Body)
	}
	if _, err := os.Stat(path); err == nil || len(fc.calls) != 0 {
		t.Fatalf("the port was saved or opened: stat %v, calls %v", err, fc.calls)
	}
}

// An add that is not saved turns nothing on: the port is looked at only
// after the server is in the registry.
func TestRegistrationPort_anAddThatIsNotSavedOpensNothing_3465(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only folder")
	}
	srv, fc, path := newRegistrationPortServer(t, &stubMonitorCtrl{})
	dir := filepath.Dir(srv.cm.reg.Path())
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	rec := regDo(t, srv, "POST", "/api/servers", regTestToken, `{"source_host":"db.shop.svc","source_user":"repl","source_password":"pw","schemas":"shop"}`)
	if rec.Code < 400 || srv.cm.reg.Len() != 0 {
		t.Fatalf("code=%d %s, %d saved; want a refusal and nothing saved", rec.Code, rec.Body, srv.cm.reg.Len())
	}
	if _, err := os.Stat(path); err == nil || len(fc.calls) != 0 {
		t.Fatalf("the port was saved or opened: stat %v, calls %v", err, fc.calls)
	}
}
