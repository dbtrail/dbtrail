package console

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
)

// POST /api/servers/{id}/source-login (source_login.go). Edge cases, one test
// or row each. The login: with @ : / ? # % spaces, a line break, unicode, a
// NUL, a user with a colon, empty, only spaces, null, a number. The saved
// source: MySQL with and without a password, a database, parameters, a unix
// socket or no login at all; a PostgreSQL URL with every part, several hosts,
// parameters that replace the login, and a key=value string. The server:
// stopped, running, retrying, failed, with a recorded loss, with no source,
// the command-line one, unknown, under serve. The way: a failed check, checks
// that cannot run, a caller that leaves, an edit, a stop or a removal in the
// middle, two at once, the same login again, a start that fails at once, one
// that fails right after, a way back that fails too, a stream that does not
// end in time. Who asks: the registration token inside and outside the
// cluster, the monitoring and history tokens, a full session. And the
// password, in no answer and no log line.

const (
	loginTestUser = "dbtrail_min"
	loginTestPass = "n3w-S3ntinel/@:?#% ñ"
	loginTestBody = `{"user":"dbtrail_min","password":"n3w-S3ntinel/@:?#% ñ"}`
)

func shortSourceLoginWaits(t *testing.T) {
	t.Helper()
	settle, hold := sourceLoginSettle, sourceLoginHold
	sourceLoginSettle, sourceLoginHold = 150*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { sourceLoginSettle, sourceLoginHold = settle, hold })
}

// newLoginServer is newRegistrationServer with its one server captured and
// running, or stopped.
func newLoginServer(t *testing.T, ctrl *stubMonitorCtrl, captured bool) (*Server, string) {
	t.Helper()
	shortSourceLoginWaits(t)
	srv, id := newRegistrationServer(t, ctrl)
	requireTLS(t, srv, id)
	if captured {
		want(t, srv, id, true)
		ctrl.status = MonitorStatus{State: "running", SourceConnected: true, CaptureConnected: true}
	}
	return srv, id
}

// hasCode reports whether a refusal carries the word a program decides by.
func hasCode(rec *httptest.ResponseRecorder, code string) bool {
	return strings.Contains(rec.Body.String(), `"code":"`+code+`"`)
}

// requireTLS makes the server one the registration token may change the login
// of (sourceRequiresTLS).
func requireTLS(t *testing.T, srv *Server, id string) {
	t.Helper()
	if err := srv.cm.reg.UpdateWith(id, func(e ServerEntry) (ServerEntry, bool) { e.SSLMode = "required"; return e, true }); err != nil {
		t.Fatal(err)
	}
}

func want(t *testing.T, srv *Server, id string, on bool) {
	t.Helper()
	if err := srv.cm.reg.UpdateWith(id, func(e ServerEntry) (ServerEntry, bool) { e.MonitorDesired = on; return e, true }); err != nil {
		t.Fatal(err)
	}
}

func postLogin(t *testing.T, srv *Server, id, bearer, body string) (*httptest.ResponseRecorder, sourceLoginResponse) {
	t.Helper()
	rec := regDo(t, srv, "POST", "/api/servers/"+id+"/source-login", bearer, body)
	var out sourceLoginResponse
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
	}
	noLoginSecret(t, "answer", rec.Body.String())
	return rec, out
}

// noLoginSecret fails when text holds the new password, as typed, as a URL
// writes it or as JSON does.
func noLoginSecret(t *testing.T, where, text string) {
	t.Helper()
	// The short ones too: hideLogins withholds a text that holds one.
	for _, s := range []string{"n3w-S3ntinel", monTestSourceSecret, "Sec0nd-pass", "Ax7q", "Rx7q", "Ty7q"} {
		if strings.Contains(text, s) {
			t.Errorf("the %s holds the password %q: %s", where, s, text)
		}
	}
}

func sourceOf(t *testing.T, srv *Server, id string) ServerEntry {
	t.Helper()
	e, ok := srv.cm.reg.Get(id)
	if !ok {
		t.Fatal("the server is gone")
	}
	return e
}

func TestSourceDSNWithLogin(t *testing.T) {
	logins := []struct{ user, password string }{
		{"dbtrail_min", "plain"},
		{"us@er", "p@ss:w/rd?a#b%c%2F"},
		{"with space", " lead and trail "},
		{"úsuario", "contraseña 密碼 🔑"},
		{"slash/user", "line\nbreak\ttab"},
		{"q?h#%", "(paren)&=+;'\"`\\"},
	}
	mysqlDSNs := []string{
		"repl:old@tcp(db.shop.svc:3306)/",
		"repl:o@l:d/x@tcp(db.shop.svc:3306)/shop?tls=skip-verify&timeout=5s&loc=America%2FBogota",
		"repl@tcp([::1]:3307)/",
		"tcp(db:3306)/",
		"repl:old@unix(/run/my@sql/s.sock)/",
		"unix(/tmp/mysql.sock)/shop",
	}
	for _, dsn := range mysqlDSNs {
		for _, l := range logins {
			got, err := sourceDSNWithLogin(dsn, FlavorMySQL, l.user, l.password)
			if err != nil {
				if strings.Contains(dsn, "unix(/run/my@sql") {
					continue // the driver itself reads that one another way: refused is right
				}
				t.Errorf("%q with %q: %v", dsn, l.user, err)
				continue
			}
			cfg, err := mysql.ParseDSN(got)
			if err != nil || cfg.User != l.user || cfg.Passwd != l.password {
				t.Errorf("%q with %q/%q reads back as %+v, %v", dsn, l.user, l.password, cfg, err)
			}
			// Everything after the login is the same bytes. The login ends at
			// the last '@' before the last '/', and a DSN may have none.
			if tail := dsn[strings.LastIndexByte(dsn[:strings.LastIndexByte(dsn, '/')], '@')+1:]; !strings.HasSuffix(got, "@"+tail) {
				t.Errorf("%q became %q: the address or its parameters changed", dsn, got)
			}
		}
	}
	pgDSNs := []string{
		"postgres://repl:old@pg.shop.svc:5432/app",
		"postgresql://repl:o%40ld@PG.shop.svc/My%20App?sslmode=verify-full&sslrootcert=%2Fetc%2Fca.crt&application_name=a+b",
		"postgres://repl@pg.shop.svc/app?options=-c%20x%3D1",
		"postgres://pg.shop.svc:5432/app",
		"postgres://repl:old@h1:5432,h2:5433/app?target_session_attrs=read-write",
	}
	for _, dsn := range pgDSNs {
		for _, l := range logins {
			got, err := sourceDSNWithLogin(dsn, FlavorPostgres, l.user, l.password)
			if err != nil {
				t.Errorf("%q with %q: %v", dsn, l.user, err)
				continue
			}
			u, err := url.Parse(got)
			if err != nil {
				t.Errorf("%q with %q does not parse", dsn, l.user)
				continue
			}
			pw, _ := u.User.Password()
			if u.User.Username() != l.user || pw != l.password {
				t.Errorf("%q with %q/%q reads back as %q/%q", dsn, l.user, l.password, u.User.Username(), pw)
			}
			rest := strings.TrimPrefix(dsn[strings.Index(dsn, "://"):], "://")
			rest = rest[strings.LastIndexByte(rest, '@')+1:]
			if !strings.HasSuffix(got, "@"+rest) || !strings.HasPrefix(got, dsn[:strings.Index(dsn, "://")+3]) {
				t.Errorf("%q became %q: more than the login changed", dsn, got)
			}
		}
	}
	for _, c := range []struct{ name, dsn, flavor, user, password string }{
		{"mysql user with a colon", mysqlDSNs[0], FlavorMySQL, "a:b", "x"},
		{"mysql NUL", mysqlDSNs[0], FlavorMySQL, "a", "x\x00y"},
		{"mariadb unreadable", "not a dsn s3cret", FlavorMariaDB, "a", "x"},
		{"pg NUL", pgDSNs[0], FlavorPostgres, "a\x00", "x"},
		{"pg key=value", "host=pg user=repl password=s3cret dbname=app", FlavorPostgres, "a", "x"},
		{"pg unreadable", "postgres://u:s3cret@h:%zz/db", FlavorPostgres, "a", "x"},
		{"pg user parameter", "postgres://pg/app?user=repl", FlavorPostgres, "a", "x"},
		{"pg password parameter", "postgres://repl@pg/app?password=s3cret", FlavorPostgres, "a", "x"},
		{"pg passfile", "postgres://repl@pg/app?passfile=/x", FlavorPostgres, "a", "x"},
		{"pg service", "postgres://repl@pg/app?service=x", FlavorPostgres, "a", "x"},
		{"pg servicefile", "postgres://repl@pg/app?servicefile=/x", FlavorPostgres, "a", "x"},
	} {
		if got, err := sourceDSNWithLogin(c.dsn, c.flavor, c.user, c.password); err == nil || got != "" || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("%s = %q, %v; want a refusal that does not repeat the source", c.name, got, err)
		}
	}
}

func TestSourceLoginBody(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	for _, body := range []string{
		``, `null`, `[]`, `"n3w-S3ntinel"`, `{`, `{}`,
		`{"user":"u"}`, `{"password":"n3w-S3ntinel"}`,
		`{"user":"","password":"n3w-S3ntinel"}`, `{"user":"  ","password":"n3w-S3ntinel"}`, `{"user":"u","password":""}`,
		`{"user":null,"password":"n3w-S3ntinel"}`, `{"user":"u","password":null}`, `{"user":"u","password":12345678}`,
		`{"user":["u"],"password":"n3w-S3ntinel"}`, `{"user":"u","password":"n3w-S3ntinel"} {}`,
	} {
		rec, _ := postLogin(t, srv, id, monTestAccess, body)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "both text and not empty") || strings.Contains(rec.Body.String(), "12345678") {
			t.Errorf("%s = %d %s, want 400 saying what to send", body, rec.Code, rec.Body)
		}
	}
	for _, key := range []string{"User", "PASSWORD", "source_dsn", "host", "schemas", "ssl_mode", ""} {
		body := `{"user":"u","password":"n3w-S3ntinel",` + strconv.Quote(key) + `:"n3w-S3ntinel"}`
		for _, tok := range []string{monTestAccess, regTestToken} {
			rec, _ := postLogin(t, srv, id, tok, body)
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "does not set") || tok == regTestToken && !hasCode(rec, reasonRegistrationFields) {
				t.Errorf("key %q = %d %s, want 400", key, rec.Code, rec.Body)
			}
		}
	}
	if rec, _ := postLogin(t, srv, id, monTestAccess, `{"user":"u","password":"`+strings.Repeat("x", 5000)+`"}`); rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("a 5000 byte password = %d, want 413", rec.Code)
	}
	if rec, _ := postLogin(t, srv, id, monTestAccess, `{"user":"a:b","password":"x"}`); rec.Code != http.StatusBadRequest {
		t.Errorf("a user with a colon = %d, want 400", rec.Code)
	}
	if len(ctrl.checked)+len(ctrl.restarted)+len(ctrl.stopped) != 0 || sourceOf(t, srv, id).SourceDSN != regTestSource {
		t.Error("a refused body reached the checks, the capture or the saved source")
	}
}

// A captured server: checked with the new login, saved, restarted without a
// Stop (which would acknowledge a loss). Everything but the login is kept.
func TestSourceLoginOnACapturedServer(t *testing.T) {
	for _, state := range []MonitorStatus{
		{State: "running", SourceConnected: true, CaptureConnected: true},
		{State: "pending"},
		{State: "stalled", SourceConnected: true, CaptureConnected: true},
		{State: "lost_position", LastError: "events lost", SourceConnected: true, CaptureConnected: true},
		{State: "failed", Retrying: true, LastError: "Access denied (retrying)"},
		{State: "failed", LastError: "gave up"},
	} {
		t.Run(state.State, func(t *testing.T) {
			ctrl := &stubMonitorCtrl{}
			srv, id := newLoginServer(t, ctrl, true)
			ctrl.status = state
			before := sourceOf(t, srv, id)
			ctrl.restart = func(id string) error {
				if got := sourceOf(t, srv, id).SourceDSN; !strings.HasPrefix(got, loginTestUser+":") {
					t.Error("the capture restarted before the new login was saved")
				}
				ctrl.status = MonitorStatus{State: "pending", SourceConnected: true, CaptureConnected: true}
				return nil
			}
			rec, out := postLogin(t, srv, id, regTestToken, loginTestBody)
			if rec.Code != http.StatusOK || out.Login != "new" || !out.Capturing || out.Error != "" || out.Doctor == nil || out.Monitor.State != "pending" {
				t.Fatalf("answer = %d %s", rec.Code, rec.Body)
			}
			if len(ctrl.restarted) != 1 || len(ctrl.stopped) != 0 || len(ctrl.started) != 0 {
				t.Errorf("restarted %v, stopped %v, started %v; want one restart and nothing else", ctrl.restarted, ctrl.stopped, ctrl.started)
			}
			after := sourceOf(t, srv, id)
			if want := loginTestUser + ":" + loginTestPass + "@tcp(db.shop.svc:3306)/"; after.SourceDSN != want {
				t.Errorf("saved source = %q, want %q", after.SourceDSN, want)
			}
			if len(ctrl.checked) != 1 || ctrl.checked[0].SourceDSN != after.SourceDSN || ctrl.checked[0].ID != id {
				t.Errorf("checked %+v, want the saved server with the new login", ctrl.checked)
			}
			after.SourceDSN = before.SourceDSN
			if a, b := mustJSON(t, after), mustJSON(t, before); a != b {
				t.Errorf("more than the source login changed:\n%s\n%s", b, a)
			}
		})
	}
}

func TestSourceLoginOnAStoppedServer(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, false)
	rec, out := postLogin(t, srv, id, monTestAccess, loginTestBody)
	if rec.Code != http.StatusOK || out.Login != "new" || out.Capturing || out.Monitor.State != "stopped" || out.Error != "" {
		t.Fatalf("answer = %d %s", rec.Code, rec.Body)
	}
	e := sourceOf(t, srv, id)
	if len(ctrl.restarted)+len(ctrl.started) != 0 || e.MonitorDesired || !strings.HasPrefix(e.SourceDSN, loginTestUser+":") {
		t.Errorf("a stopped server was started, or its login not saved: %+v", e)
	}
}

func TestSourceLoginFailedCheckChangesNothing(t *testing.T) {
	// The password in every text of the report: each one is hidden.
	ctrl := &stubMonitorCtrl{report: &DoctorReport{Failed: 1, FixBlock: "x " + loginTestPass, FixNotes: []string{"note " + loginTestPass}, Checks: []DoctorCheck{
		{Name: "Replication grants", Status: "fail", Detail: "missing: REPLICATION SLAVE; tried " + loginTestPass, Remediation: "GRANT " + loginTestPass,
			Statements: []string{"ALTER USER x IDENTIFIED BY '" + loginTestPass + "'"}},
	}}}
	srv, id := newLoginServer(t, ctrl, true)
	rec, out := postLogin(t, srv, id, regTestToken, loginTestBody)
	if rec.Code != http.StatusOK || out.Login != "old" || !out.Capturing || out.Doctor.Failed != 1 || out.Doctor.Checks[0].Remediation != "GRANT ***" ||
		out.Doctor.FixBlock != "x ***" || out.Doctor.FixNotes[0] != "note ***" || out.Doctor.Checks[0].Statements[0] != "ALTER USER x IDENTIFIED BY '***'" ||
		out.ErrorCode != sourceLoginErrChecksFailed || out.Error != "Replication grants: missing: REPLICATION SLAVE; tried ***" {
		t.Fatalf("answer = %d %s", rec.Code, rec.Body)
	}
	if len(ctrl.restarted) != 0 || sourceOf(t, srv, id).SourceDSN != regTestSource {
		t.Error("a failed check changed something")
	}
	// The login already saved, refused by the checks: nothing changed either.
	cfg, _ := mysql.ParseDSN(regTestSource)
	if _, out := postLoginRaw(t, srv, id, cfg.User, cfg.Passwd); out.Login != "old" {
		t.Errorf("login = %q, want old", out.Login)
	}
}

func postLoginRaw(t *testing.T, srv *Server, id, user, password string) (*httptest.ResponseRecorder, sourceLoginResponse) {
	t.Helper()
	return postLogin(t, srv, id, monTestAccess, `{"user":`+mustJSON(t, user)+`,"password":`+mustJSON(t, password)+`}`)
}

// The same login again (a repeated click) leaves a capture that runs alone,
// and restarts one that does not.
func TestSourceLoginTwice(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	postLogin(t, srv, id, regTestToken, loginTestBody)
	if _, out := postLogin(t, srv, id, regTestToken, loginTestBody); out.Login != "new" || !out.Capturing || len(ctrl.restarted) != 1 {
		t.Errorf("second call: %+v, restarts %v; want new, capturing, no second restart", out, ctrl.restarted)
	}
	ctrl.status = MonitorStatus{State: "failed", LastError: "x"}
	if _, out := postLogin(t, srv, id, regTestToken, loginTestBody); out.Login != "new" || !out.Capturing || len(ctrl.restarted) != 2 {
		t.Errorf("on a failed capture: %+v, restarts %v; want a restart", out, ctrl.restarted)
	}
	// It fails with the login it already had: there is no other to go back to,
	// not even when the source refuses it.
	for _, code := range []string{"", MonitorErrSourceLogin} {
		ctrl.status = MonitorStatus{State: "failed"}
		ctrl.restart = func(string) error {
			ctrl.status = MonitorStatus{State: "failed", LastError: "index down", ErrorCode: code}
			return nil
		}
		n := len(ctrl.restarted)
		if _, out := postLogin(t, srv, id, regTestToken, loginTestBody); out.Login != "new" || out.Capturing || out.Error != "index down" ||
			out.ErrorCode != sourceLoginErrRestartFailed || len(ctrl.restarted) != n+1 {
			t.Errorf("a failed restart with the same login (%q): %+v, restarts %v", code, out, ctrl.restarted)
		}
	}
}

// refusedBySource has the capture fail as a source that refuses the new login
// does, and run with any other. backFails: it refuses the previous one too.
func refusedBySource(t *testing.T, ctrl *stubMonitorCtrl, srv *Server, backFails bool) func(string) error {
	return func(id string) error {
		if strings.HasPrefix(sourceOf(t, srv, id).SourceDSN, loginTestUser+":") || backFails {
			ctrl.status = MonitorStatus{State: "failed", Retrying: true, ErrorCode: MonitorErrSourceLogin,
				LastError: "Access denied for " + loginTestPass + " (retrying)"}
			return nil
		}
		ctrl.status = MonitorStatus{State: "pending", SourceConnected: true, CaptureConnected: true}
		return nil
	}
}

// Only a source that refuses the new login for its user or permissions sends
// the change back.
func TestSourceLoginGoesBackWhenTheSourceRefusesIt(t *testing.T) {
	for _, backFails := range []bool{false, true} {
		t.Run("back fails="+strconv.FormatBool(backFails), func(t *testing.T) {
			buf := captureLog(t)
			ctrl := &stubMonitorCtrl{}
			srv, id := newLoginServer(t, ctrl, true)
			ctrl.restart = refusedBySource(t, ctrl, srv, backFails)
			rec, out := postLogin(t, srv, id, regTestToken, loginTestBody)
			if rec.Code != http.StatusOK || out.Login != "old" || out.Capturing == backFails {
				t.Fatalf("answer = %d %s", rec.Code, rec.Body)
			}
			wantCode := sourceLoginErrRolledBack
			if backFails {
				wantCode = sourceLoginErrRollbackFailed
			}
			if out.ErrorCode != wantCode || !strings.HasPrefix(out.Error, "the source refused the new login: Access denied for ***") ||
				!strings.Contains(out.Error, "previous login was saved back") || strings.Contains(out.Error, "Then:") != backFails {
				t.Errorf("error_code %q, error %q", out.ErrorCode, out.Error)
			}
			if sourceOf(t, srv, id).SourceDSN != regTestSource || !sourceOf(t, srv, id).MonitorDesired || len(ctrl.restarted) != 2 {
				t.Errorf("saved %q, restarts %v; want the previous login and two restarts", sourceOf(t, srv, id).SourceDSN, ctrl.restarted)
			}
			if !strings.Contains(buf.String(), "going back to the previous one") {
				t.Error("the way back is not in the log")
			}
			noLoginSecret(t, "log", buf.String())
		})
	}
}

// Every other failure keeps the new login, which passed the checks: the usual
// reason for the change is a rotated password, and the previous one may no
// longer work. One restart, the failure and its code in the answer.
func TestSourceLoginOtherFailuresKeepTheNewLogin(t *testing.T) {
	fail := func(ctrl *stubMonitorCtrl, st MonitorStatus, err error) func(string) error {
		return func(string) error { ctrl.status = st; return err }
	}
	for _, c := range []struct {
		name     string
		st       MonitorStatus
		err      error
		code, in string
	}{
		{"index down", MonitorStatus{State: "failed", Retrying: true, LastError: "index unreachable (retrying)"}, nil, sourceLoginErrRestartFailed, "index unreachable"},
		{"earlier cleanup", MonitorStatus{State: "failed", Retrying: true, LastError: "cleanup", ErrorCode: MonitorErrEarlierCleanup}, nil, sourceLoginErrRestartFailed, "cleanup"},
		{"source lost", MonitorStatus{State: "failed", Retrying: true, LastError: "nothing received", ErrorCode: MonitorErrSourceLost}, nil, sourceLoginErrRestartFailed, "nothing received"},
		{"the restart's own error", MonitorStatus{State: "stopped"}, errors.New("lock: index down"), sourceLoginErrRestartFailed, "lock: index down"},
		{"still stopping", MonitorStatus{State: "failed", Retrying: true}, ErrCaptureStillStopping, sourceLoginErrStillStopping, "still stopping"},
		{"lock waiting", MonitorStatus{State: "pending", Phase: monitorPhaseLockWaiting}, ErrCaptureLockWaiting, sourceLoginErrLockWaiting, "waiting for its lock"},
		{"waits for the lock after the restart", MonitorStatus{State: "pending", Phase: monitorPhaseLockWaiting}, nil, sourceLoginErrLockWaiting, "waiting for its lock"},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctrl := &stubMonitorCtrl{}
			srv, id := newLoginServer(t, ctrl, true)
			ctrl.restart = fail(ctrl, c.st, c.err)
			rec, out := postLogin(t, srv, id, regTestToken, loginTestBody)
			if rec.Code != http.StatusOK || out.Login != "new" || out.ErrorCode != c.code || !strings.Contains(out.Error, c.in) ||
				strings.Contains(out.Error, "new login") || len(ctrl.restarted) != 1 || !strings.HasPrefix(sourceOf(t, srv, id).SourceDSN, loginTestUser+":") {
				t.Errorf("answer = %d %s, restarts %v", rec.Code, rec.Body, ctrl.restarted)
			}
		})
	}
}

// A stream that does not end in time is no failure of the login: it stays,
// and the answer says capture is still stopping.
func TestSourceLoginStreamStillStopping(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	ctrl.restart = func(string) error {
		ctrl.status = MonitorStatus{State: "failed", Retrying: true, SourceConnected: true, CaptureConnected: true}
		return ErrCaptureStillStopping
	}
	_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
	if out.Login != "new" || out.Capturing || out.Error != ErrCaptureStillStopping.Error() || out.ErrorCode != sourceLoginErrStillStopping || len(ctrl.restarted) != 1 {
		t.Errorf("answer = %+v, restarts %v", out, ctrl.restarted)
	}
}

// A capture still in a startup step when the wait ends: not capturing yet, no
// way back, and the answer says where to follow it.
func TestSourceLoginCaptureStillStarting(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	ctrl.restart = func(string) error {
		ctrl.status = MonitorStatus{State: "pending", Phase: "resume_cleanup"}
		return nil
	}
	_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
	if out.Login != "new" || out.Capturing || out.ErrorCode != sourceLoginErrNotReachedYet || !strings.Contains(out.Error, "GET /api/servers/"+id+"/monitor") ||
		out.Monitor.State != "pending" || len(ctrl.restarted) != 1 {
		t.Errorf("answer = %+v, restarts %v", out, ctrl.restarted)
	}
}

// The change runs out of its time while it waits: its own code, no way back.
// The way back after a refusal has a time of its own, so it runs even when the
// first restart used all of the change's.
func TestSourceLoginWaitCut(t *testing.T) {
	// The change's time starts before the login is saved. On a slow machine the
	// save alone can use a short time up, and then the restart is never asked
	// for: that is the second case here, not the other two (#3864). So those
	// two run again, with four times the time, when a run did not get to the
	// restart.
	budgets := []time.Duration{100 * time.Millisecond, 400 * time.Millisecond, 1600 * time.Millisecond, 6400 * time.Millisecond}
	last := budgets[len(budgets)-1]
	keep := func(t *testing.T) {
		prev := sourceLoginApplyTimeout
		t.Cleanup(func() { sourceLoginApplyTimeout = prev })
	}
	t.Run("waiting", func(t *testing.T) {
		keep(t)
		for _, budget := range budgets {
			ctrl := &stubMonitorCtrl{}
			srv, id := newLoginServer(t, ctrl, true)
			sourceLoginApplyTimeout = budget
			sourceLoginSettle = 4 * budget
			ctrl.restart = func(string) error { ctrl.status = MonitorStatus{State: "pending"}; return nil }
			start := time.Now()
			_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
			if len(ctrl.restarted) == 0 && out.ErrorCode == sourceLoginErrWaitCut && budget < last {
				t.Logf("the save used up the %s of the change before the restart; again with more", budget)
				continue
			}
			if out.Login != "new" || out.ErrorCode != sourceLoginErrWaitCut || !strings.Contains(out.Error, "/monitor") || len(ctrl.restarted) != 1 || time.Since(start) > budget+5*time.Second {
				t.Errorf("answer = %+v, restarts %v, in %s (time of the change %s)", out, ctrl.restarted, time.Since(start), budget)
			}
			return
		}
	})
	t.Run("out of time before the restart", func(t *testing.T) {
		ctrl := &stubMonitorCtrl{}
		srv, id := newLoginServer(t, ctrl, true)
		prev := sourceLoginApplyTimeout
		sourceLoginApplyTimeout = time.Nanosecond
		t.Cleanup(func() { sourceLoginApplyTimeout = prev })
		_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
		if out.Login != "new" || out.ErrorCode != sourceLoginErrWaitCut || len(ctrl.restarted) != 0 {
			t.Errorf("answer = %+v, restarts %v", out, ctrl.restarted)
		}
	})
	t.Run("way back after the time ran out", func(t *testing.T) {
		keep(t)
		for _, budget := range budgets {
			ctrl := &stubMonitorCtrl{}
			srv, id := newLoginServer(t, ctrl, true)
			sourceLoginApplyTimeout = budget
			refuse := refusedBySource(t, ctrl, srv, false)
			ctrl.restart = func(id string) error {
				if len(ctrl.restarted) == 1 {
					time.Sleep(2 * budget) // past the change's time
				}
				return refuse(id)
			}
			_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
			// The way back saves too, in a time of the same length.
			if len(ctrl.restarted) < 2 && strings.Contains(out.Error, "ran out of time") && budget < last {
				t.Logf("a save used up the %s of the change before its restart; again with more", budget)
				continue
			}
			if out.Login != "old" || out.ErrorCode != sourceLoginErrRolledBack || !out.Capturing || len(ctrl.restarted) != 2 {
				t.Errorf("answer = %+v, restarts %v (time of the change %s)", out, ctrl.restarted, budget)
			}
			return
		}
	})
}

// A capture that fails after the wait ended: the answer copies its error.
func TestSourceLoginFailsAfterTheWait(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	sourceLoginHold = 0
	ctrl.restart = func(string) error {
		// Status calls from here: the wait's one (it holds at once), then
		// the answer's.
		base := ctrl.statusN
		ctrl.onStatus = func(n int) {
			if n == base+2 {
				ctrl.status = MonitorStatus{State: "failed", Retrying: true, LastError: "lost it with " + loginTestPass + " (retrying)"}
			}
		}
		ctrl.status = MonitorStatus{State: "running", SourceConnected: true, CaptureConnected: true}
		return nil
	}
	_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
	if out.Login != "new" || out.Capturing || out.ErrorCode != sourceLoginErrRestartFailed || !strings.HasPrefix(out.Error, "lost it with ***") {
		t.Errorf("answer = %+v", out)
	}
}

// A capture waiting for its lock is the other run's: refused before anything
// is saved.
func TestSourceLoginWhileTheCaptureWaitsForItsLock(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	ctrl.status = MonitorStatus{State: "pending", Phase: monitorPhaseLockWaiting}
	rec, _ := postLogin(t, srv, id, regTestToken, loginTestBody)
	if rec.Code != http.StatusConflict || !hasCode(rec, sourceLoginLockWaiting) || len(ctrl.restarted) != 0 || sourceOf(t, srv, id).SourceDSN != regTestSource {
		t.Errorf("= %d %s, restarts %v", rec.Code, rec.Body, ctrl.restarted)
	}
}

// What somebody does while the checks run wins: an edit of the source is a
// 409, a removal a 404, a stop leaves the server stopped with the new login,
// and an edit of another field is kept.
func TestSourceLoginSomethingChangesMeanwhile(t *testing.T) {
	edit := func(srv *Server, id string, f func(*ServerEntry)) {
		if err := srv.cm.reg.UpdateWith(id, func(e ServerEntry) (ServerEntry, bool) { f(&e); return e, true }); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("source edited", func(t *testing.T) {
		ctrl := &stubMonitorCtrl{}
		srv, id := newLoginServer(t, ctrl, true)
		ctrl.onDoctor = func(context.Context) {
			edit(srv, id, func(e *ServerEntry) { e.SourceDSN = "other:pw@tcp(db2.shop.svc:3306)/" })
		}
		rec, _ := postLogin(t, srv, id, regTestToken, loginTestBody)
		if rec.Code != http.StatusConflict || !hasCode(rec, "source_login_edited") || sourceOf(t, srv, id).SourceDSN != "other:pw@tcp(db2.shop.svc:3306)/" || len(ctrl.restarted) != 0 {
			t.Errorf("= %d %s, saved %q", rec.Code, rec.Body, sourceOf(t, srv, id).SourceDSN)
		}
	})
	t.Run("removed", func(t *testing.T) {
		ctrl := &stubMonitorCtrl{}
		srv, id := newLoginServer(t, ctrl, true)
		ctrl.onDoctor = func(context.Context) {
			if err := srv.cm.reg.Delete(id); err != nil {
				t.Error(err)
			}
		}
		rec, _ := postLogin(t, srv, id, regTestToken, loginTestBody)
		if rec.Code != http.StatusNotFound || srv.cm.reg.Len() != 0 || len(ctrl.restarted) != 0 {
			t.Errorf("= %d %s, %d servers", rec.Code, rec.Body, srv.cm.reg.Len())
		}
	})
	t.Run("stopped and another field edited", func(t *testing.T) {
		ctrl := &stubMonitorCtrl{}
		srv, id := newLoginServer(t, ctrl, true)
		ctrl.onDoctor = func(context.Context) {
			edit(srv, id, func(e *ServerEntry) { e.MonitorDesired = false; e.Schemas = "added" })
			ctrl.status = MonitorStatus{State: "stopped"}
		}
		_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
		e := sourceOf(t, srv, id)
		if out.Login != "new" || out.Capturing || out.Monitor.State != "stopped" || len(ctrl.restarted) != 0 || e.Schemas != "added" || e.MonitorDesired {
			t.Errorf("= %+v, restarts %v, saved %+v", out, ctrl.restarted, e)
		}
	})
	t.Run("source edited while the capture starts", func(t *testing.T) {
		ctrl := &stubMonitorCtrl{}
		srv, id := newLoginServer(t, ctrl, true)
		refuse := refusedBySource(t, ctrl, srv, false)
		ctrl.restart = func(id string) error {
			if len(ctrl.restarted) == 1 {
				edit(srv, id, func(e *ServerEntry) { e.SourceDSN = "other:pw@tcp(db2.shop.svc:3306)/" })
				ctrl.status = MonitorStatus{State: "failed", ErrorCode: MonitorErrSourceLogin, LastError: "Access denied"}
				return nil
			}
			return refuse(id)
		}
		_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
		if out.Login != "other" || out.ErrorCode != sourceLoginErrRollbackFailed || !strings.Contains(out.Error, "could not be saved back") ||
			sourceOf(t, srv, id).SourceDSN != "other:pw@tcp(db2.shop.svc:3306)/" || len(ctrl.restarted) != 2 {
			t.Errorf("= %+v, saved %q", out, sourceOf(t, srv, id).SourceDSN)
		}
	})
	// Removed while the capture starts with a login the source refuses:
	// nothing to save back, and nothing started again.
	t.Run("removed while the capture starts", func(t *testing.T) {
		ctrl := &stubMonitorCtrl{}
		srv, id := newLoginServer(t, ctrl, true)
		ctrl.restart = func(id string) error {
			if len(ctrl.restarted) == 1 {
				if err := srv.cm.reg.Delete(id); err != nil {
					t.Error(err)
				}
				ctrl.status = MonitorStatus{State: "failed", ErrorCode: MonitorErrSourceLogin, LastError: "Access denied"}
				return nil
			}
			// As the supervisor does for a server no longer in the registry.
			ctrl.status = MonitorStatus{State: "stopped"}
			return nil
		}
		rec, out := postLogin(t, srv, id, regTestToken, loginTestBody)
		if rec.Code != http.StatusOK || out.Login != "other" || out.ErrorCode != sourceLoginErrRollbackFailed || !strings.Contains(out.Error, "could not be saved back") ||
			srv.cm.reg.Len() != 0 || len(ctrl.restarted) != 2 || out.Capturing {
			t.Errorf("= %d %s, restarts %v", rec.Code, rec.Body, ctrl.restarted)
		}
	})
	// The stream started with the previous login does not end in time either.
	t.Run("still stopping on the way back", func(t *testing.T) {
		ctrl := &stubMonitorCtrl{}
		srv, id := newLoginServer(t, ctrl, true)
		refuse := refusedBySource(t, ctrl, srv, false)
		ctrl.restart = func(id string) error {
			if len(ctrl.restarted) == 2 {
				ctrl.status = MonitorStatus{State: "failed", Retrying: true}
				return ErrCaptureStillStopping
			}
			return refuse(id)
		}
		_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
		if out.Login != "old" || out.ErrorCode != sourceLoginErrRolledBack || !strings.Contains(out.Error, "Then: "+ErrCaptureStillStopping.Error()) ||
			sourceOf(t, srv, id).SourceDSN != regTestSource || len(ctrl.restarted) != 2 {
			t.Errorf("= %+v, restarts %v", out, ctrl.restarted)
		}
	})
}

// A caller that leaves while the checks run changes nothing; one that leaves
// after them does not stop the change half way.
func TestSourceLoginCallerLeaves(t *testing.T) {
	do := func(srv *Server, ctx context.Context, id string) {
		req := httptest.NewRequest("POST", "http://"+regTestHost+"/api/servers/"+id+"/source-login", strings.NewReader(loginTestBody)).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+regTestToken)
		req.Header.Set("Content-Type", "application/json")
		srv.Handler().ServeHTTP(httptest.NewRecorder(), req)
	}
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	ctx, cancel := context.WithCancel(context.Background())
	ctrl.onDoctor = func(context.Context) { cancel() }
	do(srv, ctx, id)
	if len(ctrl.checked) != 1 || len(ctrl.restarted) != 0 || sourceOf(t, srv, id).SourceDSN != regTestSource {
		t.Errorf("left during the checks: checked %d, restarts %v, saved %q", len(ctrl.checked), ctrl.restarted, sourceOf(t, srv, id).SourceDSN)
	}

	ctrl.onDoctor = nil
	ctx, cancel = context.WithCancel(context.Background())
	refuse := refusedBySource(t, ctrl, srv, false)
	ctrl.restart = func(id string) error {
		cancel()
		return refuse(id)
	}
	do(srv, ctx, id)
	if len(ctrl.restarted) != 2 || sourceOf(t, srv, id).SourceDSN != regTestSource {
		t.Errorf("left after the checks: restarts %v, saved %q; want the way back to finish", ctrl.restarted, sourceOf(t, srv, id).SourceDSN)
	}
}

func TestSourceLoginTwoAtOnce(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	// Every wait is bounded, and in is closed once whatever reaches Doctor:
	// a broken guard fails the test instead of hanging or panicking it.
	in, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	ctrl.onDoctor = func(context.Context) {
		once.Do(func() { close(in) })
		select {
		case <-release:
		case <-time.After(10 * time.Second):
		}
	}
	first := make(chan int, 1)
	go func() {
		// No t here: a goroutine may not end the test.
		req := httptest.NewRequest("POST", "http://"+regTestHost+"/api/servers/"+id+"/source-login", strings.NewReader(loginTestBody))
		req.Header.Set("Authorization", "Bearer "+regTestToken)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		first <- rec.Code
	}()
	select {
	case <-in:
	case code := <-first:
		t.Fatalf("the first = %d, before its checks", code)
	case <-time.After(10 * time.Second):
		t.Fatal("the first never reached its checks")
	}
	rec, _ := postLogin(t, srv, id, regTestToken, loginTestBody)
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "another change") || !hasCode(rec, "source_login_busy") {
		t.Errorf("the second = %d %s, want 409", rec.Code, rec.Body)
	}
	close(release)
	select {
	case code := <-first:
		if code != http.StatusOK {
			t.Errorf("the first = %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the first never ended")
	}
	ctrl.onDoctor = nil
	if rec, _ := postLogin(t, srv, id, regTestToken, loginTestBody); rec.Code != http.StatusOK {
		t.Errorf("after both ended = %d %s, want it free again", rec.Code, rec.Body)
	}
}

func TestSourceLoginRefusals(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	add := func(e ServerEntry) string {
		t.Helper()
		e.DSN = "u:p@tcp(127.0.0.1:9)/i"
		added, err := srv.cm.reg.Add(e)
		if err != nil {
			t.Fatal(err)
		}
		return added.ID
	}
	noSource := add(ServerEntry{Name: "no source"})
	outside := add(ServerEntry{Name: "outside", SourceDSN: "repl:" + monTestSourceSecret + "@tcp(10.0.0.5:3306)/"})
	for _, c := range []struct {
		name, id, token string
		code            int
		word            string // the "code" a program decides by; "" for none
	}{
		{"no source", noSource, monTestAccess, 400, ""},
		{"no source, registration", noSource, regTestToken, 400, reasonRegistrationNoSource},
		{"command line", bootServerID, monTestAccess, 409, sourceLoginBootServer},
		{"command line, registration", bootServerID, regTestToken, 409, sourceLoginBootServer},
		{"unknown", "nope", monTestAccess, 404, ""},
		{"outside the cluster, registration", outside, regTestToken, 403, reasonRegistrationSourceRefused},
		{"monitoring token", id, monTestToken, 403, ""},
		{"history token", id, histTestToken, 403, ""},
		{"no credential", id, "", 401, ""},
	} {
		if rec, _ := postLogin(t, srv, c.id, c.token, loginTestBody); rec.Code != c.code || c.word != "" && !hasCode(rec, c.word) {
			t.Errorf("%s = %d %s, want %d %q", c.name, rec.Code, rec.Body, c.code, c.word)
		}
	}
	// A login that cannot be saved, and a source this call cannot edit.
	for _, c := range []struct{ name, body, word string }{
		{"colon", `{"user":"a:b","password":"x"}`, sourceLoginUnstorable},
		{"NUL", `{"user":"a","password":"x\u0000y"}`, sourceLoginUnstorable},
	} {
		if rec, _ := postLogin(t, srv, id, monTestAccess, c.body); rec.Code != 400 || !hasCode(rec, c.word) {
			t.Errorf("%s = %d %s, want 400 %q", c.name, rec.Code, rec.Body, c.word)
		}
	}
	// A PostgreSQL installation of its own: one family per installation.
	pgCtrl := &stubMonitorCtrl{}
	pgSrv := newEmptyRegistrationServer(t, pgCtrl)
	const notEditable = "postgres://repl@pg.shop.svc/app?sslmode=require&passfile=/x"
	pgEntry, err := pgSrv.cm.reg.Add(ServerEntry{Name: "pg params", DSN: "u:p@tcp(127.0.0.1:9)/i", Flavor: "postgres", SourceSlot: "s", SourcePublication: "p",
		SourceDSN: notEditable})
	if err != nil {
		t.Fatal(err)
	}
	if rec, _ := postLogin(t, pgSrv, pgEntry.ID, monTestAccess, loginTestBody); rec.Code != 400 || !hasCode(rec, sourceLoginNotEditable) {
		t.Errorf("a source that cannot be edited = %d %s", rec.Code, rec.Body)
	}
	if len(pgCtrl.checked)+len(pgCtrl.restarted) != 0 || sourceOf(t, pgSrv, pgEntry.ID).SourceDSN != notEditable {
		t.Errorf("a source that cannot be edited reached the checks or the capture, or changed: %q", sourceOf(t, pgSrv, pgEntry.ID).SourceDSN)
	}
	if len(ctrl.checked)+len(ctrl.restarted) != 0 {
		t.Error("a refused request reached the checks or the capture")
	}
	// A person changes the login of the one outside the cluster.
	if rec, out := postLogin(t, srv, outside, monTestAccess, loginTestBody); rec.Code != 200 || out.Login != "new" {
		t.Errorf("access token outside the cluster = %d %s", rec.Code, rec.Body)
	}
	// The forwarding user cannot become the capture account.
	if err := srv.cm.reg.UpdateWith(id, func(e ServerEntry) (ServerEntry, bool) {
		e.RouteDSN = loginTestUser + ":r@tcp(db.shop.svc:3306)/"
		return e, true
	}); err != nil {
		t.Fatal(err)
	}
	if rec, _ := postLogin(t, srv, id, regTestToken, loginTestBody); rec.Code != 400 || !strings.Contains(rec.Body.String(), "not a separate one") ||
		!hasCode(rec, sourceLoginForwardingUser) || sourceOf(t, srv, id).SourceDSN != regTestSource {
		t.Errorf("the forwarding user = %d %s, want 400", rec.Code, rec.Body)
	}
	// Under serve nothing can check or restart: refused, for a program too.
	serve := newEmptyRegistrationServer(t, nil)
	if rec, _ := postLogin(t, serve, "x", regTestToken, loginTestBody); rec.Code != 403 || !strings.Contains(rec.Body.String(), "bintrail-console watch") ||
		!hasCode(rec, reasonRegistrationNeedsWatch) {
		t.Errorf("serve = %d %s, want 403 naming watch", rec.Code, rec.Body)
	}
}

// What the checks found was edited meanwhile: the new user became the
// forwarding user while the checks ran. Refused as an edit, nothing saved.
func TestSourceLoginForwardingUserSetMeanwhile(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	ctrl.onDoctor = func(context.Context) {
		if err := srv.cm.reg.UpdateWith(id, func(e ServerEntry) (ServerEntry, bool) {
			e.RouteDSN = loginTestUser + ":r@tcp(db.shop.svc:3306)/"
			return e, true
		}); err != nil {
			t.Error(err)
		}
	}
	rec, _ := postLogin(t, srv, id, regTestToken, loginTestBody)
	if rec.Code != http.StatusConflict || !hasCode(rec, sourceLoginEdited) || sourceOf(t, srv, id).SourceDSN != regTestSource || len(ctrl.restarted) != 0 {
		t.Errorf("= %d %s", rec.Code, rec.Body)
	}
}

type failingDoctor struct{ stubMonitorCtrl }

func (*failingDoctor) Doctor(context.Context, ServerEntry) (*DoctorReport, error) {
	return nil, errors.New("cannot run with " + loginTestPass)
}

func TestSourceLoginChecksThatCannotRun(t *testing.T) {
	ctrl := &failingDoctor{}
	shortSourceLoginWaits(t)
	srv, id := newRegistrationServer(t, ctrl)
	requireTLS(t, srv, id)
	want(t, srv, id, true)
	rec, _ := postLogin(t, srv, id, regTestToken, loginTestBody)
	if rec.Code != http.StatusInternalServerError || !hasCode(rec, sourceLoginChecksDidNotRun) || len(ctrl.restarted) != 0 || sourceOf(t, srv, id).SourceDSN != regTestSource {
		t.Errorf("= %d %s, want 500 and nothing changed", rec.Code, rec.Body)
	}
}

// The registration token's refusals are logged with a fixed reason and
// audited, without the host or a password; so is nothing else secret.
func TestSourceLoginIsLogged(t *testing.T) {
	sink := installFakeSink(t)
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	srv, id := newLoginServer(t, &stubMonitorCtrl{}, true)
	out, err := srv.cm.reg.Add(ServerEntry{Name: "outside", DSN: "u:p@tcp(127.0.0.1:9)/i", SourceDSN: "repl:" + monTestSourceSecret + "@tcp(10.0.0.5:3306)/"})
	if err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	before := len(sink.all())
	postLogin(t, srv, out.ID, regTestToken, loginTestBody)
	postLogin(t, srv, id, regTestToken, `{"user":"u","password":"n3w-S3ntinel","host":"x"}`)
	postLogin(t, srv, id, regTestToken, loginTestBody)
	log := buf.String()
	for _, w := range []string{
		"reason=" + reasonRegistrationSourceRefused, "reason=" + reasonRegistrationFields, "actor=" + registrationTokenActor,
		"source login change sent with the registration token", "login=new", "capturing=true",
	} {
		if !strings.Contains(log, w) {
			t.Errorf("the log lacks %q: %s", w, log)
		}
	}
	noLoginSecret(t, "log", log)
	if strings.Contains(log, "10.0.0.5") {
		t.Error("the log holds the refused host")
	}
	evs := sink.all()[before:]
	if len(evs) != 1 || evs[0].Action != "authz.denied" || evs[0].Actor != registrationTokenActor {
		t.Errorf("audit events = %+v, want the one refused server", evs)
	}
}

// PostgreSQL: the URL's other parts, the slot and the publication are kept. A
// yes about forwarding with the capture account goes with the user it was
// given about, as in PUT /api/servers/{id}; the answer says it. The way back
// does not give it back, and a new password for the same user keeps it.
func TestSourceLoginPostgres(t *testing.T) {
	const src = "postgres://admin:" + monTestSourceSecret + "@pg.shop.svc:5432/My-App?sslmode=require&application_name=a+b"
	for _, c := range []struct {
		name, user string
		fail       bool
		login      string
		off, yes   bool
	}{
		{"another user", loginTestUser, false, "new", true, false},
		{"another user, way back", loginTestUser, true, "old", true, false},
		{"same user, new password", "admin", false, "new", false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			shortSourceLoginWaits(t)
			buf := captureLog(t)
			ctrl := &stubMonitorCtrl{}
			srv := newEmptyRegistrationServer(t, ctrl)
			e, err := srv.cm.reg.Add(ServerEntry{Name: "pg", DSN: "u:p@tcp(127.0.0.1:9)/i", SourceDSN: src, Flavor: "postgres",
				SourceSlot: "slot1", SourcePublication: "pub1", Schemas: "public,shop", MonitorDesired: true})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := srv.cm.reg.SetForwardWithCaptureAccount(e.ID, true); err != nil {
				t.Fatal(err)
			}
			ctrl.restart = func(id string) error {
				if c.fail && len(ctrl.restarted) == 1 {
					ctrl.status = MonitorStatus{State: "failed", Retrying: true, ErrorCode: MonitorErrSourceLogin,
						LastError: "permission denied to start WAL sender; " + loginTestPass + " " + sourceOf(t, srv, id).SourceDSN + " (retrying)"}
					return nil
				}
				ctrl.status = MonitorStatus{State: "running", SourceConnected: true, CaptureConnected: true}
				return nil
			}
			rec, out := postLogin(t, srv, e.ID, regTestToken, `{"user":"`+c.user+`","password":"`+loginTestPass+`"}`)
			if rec.Code != 200 || out.Login != c.login || !out.Capturing || out.ForwardingOff != c.off || (out.Error != "") != c.fail || strings.Contains(out.Error, "turn that on again") != c.fail {
				t.Fatalf("answer = %d %s", rec.Code, rec.Body)
			}
			now := sourceOf(t, srv, e.ID)
			if now.SourceSlot != "slot1" || now.SourcePublication != "pub1" || now.Schemas != "public,shop" || captureAnswerHolds(now) != c.yes {
				t.Errorf("saved %+v", now)
			}
			wantDSN := src
			if !c.fail {
				wantDSN = "postgres://" + url.UserPassword(c.user, loginTestPass).String() + "@pg.shop.svc:5432/My-App?sslmode=require&application_name=a+b"
			}
			if now.SourceDSN != wantDSN {
				t.Errorf("saved %q, want %q", now.SourceDSN, wantDSN)
			}
			noLoginSecret(t, "log", buf.String())
			if strings.Contains(rec.Body.String(), "MySQL") {
				t.Errorf("the answer names MySQL: %s", rec.Body)
			}
		})
	}
}

// monitor/start starts the server as saved: a login changed while its checks
// ran is the one the capture gets.
func TestMonitorStartUsesTheSavedLogin(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, false)
	ctrl.onDoctor = func(context.Context) {
		ctrl.onDoctor = nil
		if _, _, err := srv.swapSourceDSN(id, regTestSource, "min:pw@tcp(db.shop.svc:3306)/", nil); err != nil {
			t.Error(err)
		}
	}
	if rec := regDo(t, srv, "POST", "/api/servers/"+id+"/monitor/start", regTestToken, ""); rec.Code != 200 {
		t.Fatalf("start = %d %s", rec.Code, rec.Body)
	}
	if len(ctrl.entries) != 1 || ctrl.entries[0].SourceDSN != "min:pw@tcp(db.shop.svc:3306)/" || !ctrl.entries[0].MonitorDesired {
		t.Errorf("started with %+v, want the saved login", ctrl.entries)
	}
}

// Every route the registration token may call is named in its 403.
func TestRegistrationRouteMessageNamesEveryRoute(t *testing.T) {
	for _, r := range registrationAllowedRoutes {
		if !strings.Contains(registrationRouteMessage, r.method+" "+strings.ReplaceAll(r.pattern, "{}", "{id}")) {
			t.Errorf("%q does not name %s %s", registrationRouteMessage, r.method, r.pattern)
		}
	}
	if !slices.Contains(registrationAllowedRoutes, tokenRoute{"POST", "/api/servers/{}/source-login"}) {
		t.Error("the registration token cannot change a login")
	}
}

// A yes about forwarding with the capture account that somebody takes back
// while the login changes stays taken back when the change fails.
func TestSourceLoginWayBackDoesNotForwardAgain(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	shortSourceLoginWaits(t)
	srv := newEmptyRegistrationServer(t, ctrl)
	e, err := srv.cm.reg.Add(ServerEntry{Name: "pg", DSN: "u:p@tcp(127.0.0.1:9)/i", Flavor: "postgres", MonitorDesired: true,
		SourceDSN: "postgres://admin:Ax7q@pg.shop.svc:5432/app?sslmode=require", SourceSlot: "s", SourcePublication: "p"})
	if err != nil {
		t.Fatal(err)
	}
	set := func(on bool) {
		if _, err := srv.cm.reg.SetForwardWithCaptureAccount(e.ID, on); err != nil {
			t.Error(err)
		}
	}
	set(true)
	ctrl.onDoctor = func(context.Context) { set(false) }
	ctrl.restart = func(string) error {
		if len(ctrl.restarted) == 1 {
			ctrl.status = MonitorStatus{State: "failed", ErrorCode: MonitorErrSourceLogin, LastError: "x"}
			return nil
		}
		ctrl.status = MonitorStatus{State: "running", SourceConnected: true, CaptureConnected: true}
		return nil
	}
	_, out := postLogin(t, srv, e.ID, regTestToken, loginTestBody)
	// It was off before the login was saved, so this change turned nothing off.
	if out.Login != "old" || out.ForwardingOff || strings.Contains(out.Error, "turn that on again") {
		t.Errorf("answer = %+v", out)
	}
	if now := sourceOf(t, srv, e.ID); now.ForwardWithCaptureAccount || pgForwardTargetOf(now).DSN != "" {
		t.Errorf("the port forwards with the capture account again: %+v", now)
	}
}

// A saved forwarding account that is the capture account is not used by the
// port. Another capture login would make it one of its own, and the port would
// send queries as the login being replaced: refused, before the checks and
// again on the server as it is when the login is saved.
func TestSourceLoginDoesNotMakeTheOldLoginTheForwardingOne(t *testing.T) {
	const mySource, pgSource = "admin:Ax7q@tcp(db.shop.svc:3306)/", "postgres://admin:Ax7q@pg.shop.svc:5432/app?sslmode=require"
	for _, c := range []struct{ name, flavor, source, route string }{
		{"mysql", "", mySource, "admin:Ax7q@tcp(DB.shop.svc.:3306)/"},
		{"postgres", "postgres", pgSource, "postgres://admin:Ax7q@pg.shop.svc/app"},
	} {
		for _, meanwhile := range []bool{false, true} {
			t.Run(c.name+",meanwhile="+strconv.FormatBool(meanwhile), func(t *testing.T) {
				ctrl := &stubMonitorCtrl{}
				shortSourceLoginWaits(t)
				srv := newEmptyRegistrationServer(t, ctrl)
				entry := ServerEntry{Name: "s", DSN: "u:p@tcp(127.0.0.1:9)/i", Flavor: c.flavor, SourceDSN: c.source, SSLMode: "required", RouteDSN: c.route, MonitorDesired: true}
				if c.flavor == "postgres" {
					entry.SSLMode, entry.SourceSlot, entry.SourcePublication = "", "s", "p"
				}
				if meanwhile {
					entry.RouteDSN = ""
				}
				e, err := srv.cm.reg.Add(entry)
				if err != nil {
					t.Fatal(err)
				}
				uses := func(e ServerEntry) bool {
					if e.IsPostgres() {
						return pgForwardTargetOf(e).DSN != ""
					}
					dsn, _ := srv.flashbackForwardDSN(e.ID)
					return dsn != ""
				}
				ctrl.onDoctor = func(context.Context) {
					if err := srv.cm.reg.UpdateWith(e.ID, func(e ServerEntry) (ServerEntry, bool) { e.RouteDSN = c.route; return e, true }); err != nil {
						t.Error(err)
					}
				}
				if !meanwhile && uses(sourceOf(t, srv, e.ID)) {
					t.Fatal("setup: the port already forwards with the capture account")
				}
				for _, tok := range []string{regTestToken, monTestAccess} {
					rec, _ := postLogin(t, srv, e.ID, tok, loginTestBody)
					if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "Remove or change the forwarding user first") || !hasCode(rec, sourceLoginForwardingIsCapture) {
						t.Errorf("= %d %s, want 409 naming the forwarding user", rec.Code, rec.Body)
					}
				}
				now := sourceOf(t, srv, e.ID)
				if now.SourceDSN != c.source || uses(now) || len(ctrl.restarted) != 0 || !meanwhile && len(ctrl.checked) != 0 {
					t.Errorf("saved %q, forwards %v, checks %d, restarts %v", now.SourceDSN, uses(now), len(ctrl.checked), ctrl.restarted)
				}
				// A new password for the same user changes none of that.
				ctrl.onDoctor = nil
				if rec, _ := postLoginRaw(t, srv, e.ID, "admin", "y"); rec.Code != http.StatusOK || uses(sourceOf(t, srv, e.ID)) {
					t.Errorf("same user = %d %s, forwards %v", rec.Code, rec.Body, uses(sourceOf(t, srv, e.ID)))
				}
			})
		}
	}
}

// The registration token sends no password to a source that may be read in
// plain text, not even for the checks. A person's session does.
func TestSourceLoginRegistrationTokenNeedsTLS(t *testing.T) {
	const my, pg = "repl:Rx7q@tcp(db.shop.svc:3306)/", "postgres://repl:Rx7q@pg.shop.svc:5432/app"
	for _, c := range []struct {
		flavor, source, mode string
		ok                   bool
	}{
		{"", my, "", false}, {"", my, "disabled", false}, {"", my, "preferred", false},
		{"", my, "required", true}, {"mariadb", my, "verify-ca", true}, {"", my, "verify-identity", true},
		{"mariadb", my, "preferred", false}, {"", my + "?tls=true", "", false}, // replication reads ssl_mode alone
		{"", my + "?tls=false", "required", false}, {"", my + "?tls=preferred", "required", false},
		{"", my + "?tls=preferred", "verify-identity", false}, {"", my + "?tls=skip-verify&allowFallbackToPlaintext=true", "required", false},
		{"", my + "?allowFallbackToPlaintext=true", "required", false},
		{"", my + "?tls=true", "required", true}, {"", my + "?tls=skip-verify", "required", true},
		{"postgres", pg, "", false}, {"postgres", pg + "?sslmode=disable", "", false}, {"postgres", pg + "?sslmode=allow", "", false},
		{"postgres", pg + "?sslmode=prefer", "", false}, {"postgres", pg + "?sslmode=", "", false}, {"postgres", pg + "?SSLMODE=require", "", false},
		{"postgres", pg + "?sslmode=prefer&sslmode=require", "", false},
		{"postgres", pg + "?sslmode=require", "", true}, {"postgres", pg + "?sslmode=verify-ca", "", true}, {"postgres", pg + "?sslmode=verify-full", "", true},
	} {
		t.Run(c.flavor+" "+c.source+" "+c.mode, func(t *testing.T) {
			buf := captureLog(t)
			ctrl := &stubMonitorCtrl{}
			shortSourceLoginWaits(t)
			srv := newEmptyRegistrationServer(t, ctrl)
			entry := ServerEntry{Name: "s", DSN: "u:p@tcp(127.0.0.1:9)/i", Flavor: c.flavor, SourceDSN: c.source, SSLMode: c.mode}
			if c.flavor == "postgres" {
				entry.SourceSlot, entry.SourcePublication = "s", "p"
			}
			e, err := srv.cm.reg.Add(entry)
			if err != nil {
				t.Fatal(err)
			}
			rec, _ := postLogin(t, srv, e.ID, regTestToken, loginTestBody)
			log := buf.String()
			if c.ok {
				if rec.Code != http.StatusOK {
					t.Errorf("= %d %s, want 200", rec.Code, rec.Body)
				}
			} else if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "requires TLS") || !hasCode(rec, "registration_source_tls") || !strings.Contains(log, "reason="+reasonRegistrationSourceTLS) ||
				len(ctrl.checked) != 0 || sourceOf(t, srv, e.ID).SourceDSN != c.source {
				t.Errorf("= %d %s, checks %d, want 403 before the checks; log %s", rec.Code, rec.Body, len(ctrl.checked), log)
			}
			if c.flavor == "postgres" && strings.Contains(rec.Body.String(), "MySQL") {
				t.Errorf("the answer names MySQL: %s", rec.Body)
			}
			rec, _ = postLogin(t, srv, e.ID, monTestAccess, loginTestBody)
			now := sourceOf(t, srv, e.ID)
			if rec.Code != http.StatusOK || now.SSLMode != c.mode || !strings.HasSuffix(now.SourceDSN, c.source[strings.Index(c.source, "@"):]) {
				t.Errorf("a session = %d %s, saved %q %q; want 200 and the TLS settings as they were", rec.Code, rec.Body, now.SourceDSN, now.SSLMode)
			}
		})
	}
	// Weakened while the checks ran: the login they passed with is not saved.
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	ctrl.onDoctor = func(context.Context) {
		if err := srv.cm.reg.UpdateWith(id, func(e ServerEntry) (ServerEntry, bool) { e.SSLMode = "disabled"; return e, true }); err != nil {
			t.Error(err)
		}
	}
	if rec, _ := postLogin(t, srv, id, regTestToken, loginTestBody); rec.Code != http.StatusConflict || !hasCode(rec, sourceLoginEdited) || sourceOf(t, srv, id).SourceDSN != regTestSource {
		t.Errorf("TLS turned off meanwhile = %d %s, want 409", rec.Code, rec.Body)
	}
}

// The port's open connections for the server are closed when the account it
// forwards with changes, as with any edit of the source, and the statements
// they ran are ended as the account they ran as. The same login again closes
// nothing.
func TestSourceLoginClosesThePortsConnections(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	var killMu sync.Mutex
	var killedAs []string
	srv.killSourceThreads = func(_ context.Context, dsn string, _ config.SSL, ids []uint32) error {
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			return err
		}
		killMu.Lock()
		killedAs = append(killedAs, cfg.User)
		killMu.Unlock()
		return nil
	}
	var dropped atomic.Int32
	open := func() {
		t.Helper()
		if _, ok := srv.TrackRoutedConn(id, srv.routed.generation(id), func() { dropped.Add(1) }, func() uint32 { return 77 }); !ok {
			t.Fatal("track refused")
		}
	}
	noRoute := func() {
		if err := srv.cm.reg.UpdateWith(id, func(e ServerEntry) (ServerEntry, bool) { e.RouteDSN = ""; return e, true }); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name   string
		before func()
		body   string
		drops  int32
		killAs []string
	}{
		// The port forwards with that one, which this change does not touch.
		{"a separate forwarding user", func() {}, loginTestBody, 0, nil},
		// Both open: the one of the first step was not closed.
		{"a new login, the port forwarding with the source's", noRoute, `{"user":"second","password":"Sec0nd-pass"}`, 2, []string{loginTestUser}},
		{"the same login again", func() {}, `{"user":"second","password":"Sec0nd-pass"}`, 0, nil},
	} {
		c.before()
		open()
		before := dropped.Load()
		killMu.Lock()
		killedAs = nil
		killMu.Unlock()
		if rec, _ := postLogin(t, srv, id, regTestToken, c.body); rec.Code != http.StatusOK {
			t.Fatalf("%s = %d %s", c.name, rec.Code, rec.Body)
		}
		srv.routedKills.Wait()
		killMu.Lock()
		got := slices.Clone(killedAs)
		killMu.Unlock()
		if n := dropped.Load() - before; n != c.drops || !slices.Equal(got, c.killAs) {
			t.Errorf("%s: closed %d, ended statements as %v; want %d, %v", c.name, n, got, c.drops, c.killAs)
		}
	}
}

// A capture with a recorded loss of changes (lost_position) that reached its
// source is capturing: the answer comes once it holds, not at the end of the
// wait, and the same login again restarts nothing. Real waits.
func TestSourceLoginLostPositionIsCapturing(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	sourceLoginSettle, sourceLoginHold = 8*time.Second, time.Second
	lost := MonitorStatus{State: "lost_position", LastError: "events lost", SourceConnected: true, CaptureConnected: true}
	ctrl.status = lost
	ctrl.restart = func(string) error { ctrl.status = lost; return nil }
	start := time.Now()
	_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
	if took := time.Since(start); out.Login != "new" || !out.Capturing || out.ErrorCode != "" || len(ctrl.restarted) != 1 || took > 4*time.Second {
		t.Errorf("new login: %+v, restarts %v, in %s", out, ctrl.restarted, took)
	}
	start = time.Now()
	_, out = postLogin(t, srv, id, regTestToken, loginTestBody)
	if took := time.Since(start); out.Login != "new" || !out.Capturing || len(ctrl.restarted) != 1 || took > time.Second {
		t.Errorf("same login: %+v, restarts %v, in %s", out, ctrl.restarted, took)
	}
}

// Every MySQL or MariaDB row sourceRequiresTLS accepts is one the connect
// rule (config.ConnectSSLWith) opens over TLS, with no second try without it
// when the server offers none.
func TestSourceRequiresTLSMatchesTheConnectRule(t *testing.T) {
	const my = "repl:Rx7q@tcp(db.shop.svc:3306)/"
	for _, c := range []struct{ source, mode string }{
		{my, ""}, {my, "disabled"}, {my, "preferred"}, {my, "required"}, {my, "verify-ca"}, {my, "verify-identity"},
		{my + "?tls=true", ""}, {my + "?tls=false", "required"}, {my + "?tls=preferred", "required"},
		{my + "?tls=skip-verify&allowFallbackToPlaintext=true", "required"}, {my + "?allowFallbackToPlaintext=true", "required"},
		{my + "?tls=true", "required"}, {my + "?tls=skip-verify", "required"}, {my + "?tls=preferred", "verify-identity"},
	} {
		for _, flavor := range []string{"", FlavorMariaDB} {
			e := ServerEntry{Flavor: flavor, SourceDSN: c.source, SSLMode: c.mode}
			var opens, plain int
			open := func(dsn string, tlsCfg *tls.Config) (struct{}, error) {
				opens++
				// As applyTLS does: a tls= in the DSN wins over tlsCfg.
				cfg, err := mysql.ParseDSN(dsn)
				if err != nil {
					t.Fatal(err)
				}
				encrypted := tlsCfg != nil
				if cfg.TLSConfig != "" {
					encrypted = cfg.TLSConfig != "false"
				}
				if !encrypted || cfg.AllowFallbackToPlaintext || cfg.TLSConfig == "preferred" {
					plain++
				}
				return struct{}{}, mysql.ErrNoTLS // a server that offers none
			}
			_, err := config.ConnectSSLWith(e.SourceDSN, e.SourceSSL(), nil, open)
			safe := plain == 0 && opens <= 1
			if sourceRequiresTLS(e) && !safe {
				t.Errorf("%q %q %q: accepted, but opened %d time(s), %d of them able to go without TLS (%v)", flavor, c.source, c.mode, opens, plain, err)
			}
		}
	}
}

// A password shaped like an address or its parameters is a password, and a
// unix socket with no login gets one.
func TestSourceDSNWithLoginOddShapes(t *testing.T) {
	for _, c := range []struct{ dsn, user, password string }{
		{"repl:old@tcp(db.shop.svc:3306)/shop?tls=true", "u", "x@tcp(evil.example:3306)/?tls=false&allowFallbackToPlaintext=true"},
		{"repl:old@tcp(db.shop.svc:3306)/", "u", "@tcp(evil.example:3306)/"},
		{"unix(/tmp/mysql.sock)/shop", "u", "p"},
		{"unix(/tmp/mysql.sock)/", "u", "x@tcp(evil.example:3306)/"},
	} {
		got, err := sourceDSNWithLogin(c.dsn, FlavorMySQL, c.user, c.password)
		if err != nil {
			t.Errorf("%q with %q: %v", c.dsn, c.password, err)
			continue
		}
		before, _ := mysql.ParseDSN(c.dsn)
		after, err := mysql.ParseDSN(got)
		if err != nil || after.User != c.user || after.Passwd != c.password || after.Net != before.Net || after.Addr != before.Addr ||
			after.TLSConfig != before.TLSConfig || after.AllowFallbackToPlaintext != before.AllowFallbackToPlaintext || after.DBName != before.DBName {
			t.Errorf("%q with %q became %q (%+v, %v)", c.dsn, c.password, got, after, err)
		}
	}
}

// A PostgreSQL password too short to replace safely withholds the whole text
// that holds it; a long one is replaced; a MySQL one is as config.ScrubDSNText
// leaves it.
func TestHideLoginsShortPostgresPassword(t *testing.T) {
	short := ServerEntry{Flavor: "postgres", SourceDSN: "postgres://u:pw%2F1@pg.shop.svc/app"}
	long := ServerEntry{Flavor: "postgres", SourceDSN: "postgres://u:long-enough@pg.shop.svc/app"}
	hide := hideLogins(short, long)
	for _, c := range []struct{ in, want string }{
		{"denied for pw/1", withheldLoginText},
		{"denied for pw%2F1", withheldLoginText},
		{"denied for long-enough", "denied for ***"},
		{"nothing secret", "nothing secret"},
	} {
		if got := hide(c.in); got != c.want {
			t.Errorf("hide(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// forwarding_off is about what this change did: a server somebody saved with
// another login meanwhile says nothing of it.
func TestSourceLoginForwardingOffOnlyForThisChange(t *testing.T) {
	ctrl := &stubMonitorCtrl{}
	shortSourceLoginWaits(t)
	srv := newEmptyRegistrationServer(t, ctrl)
	e, err := srv.cm.reg.Add(ServerEntry{Name: "pg", DSN: "u:p@tcp(127.0.0.1:9)/i", Flavor: "postgres", MonitorDesired: true,
		SourceDSN: "postgres://admin:Ax7q@pg.shop.svc:5432/app?sslmode=require", SourceSlot: "s", SourcePublication: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.cm.reg.SetForwardWithCaptureAccount(e.ID, true); err != nil {
		t.Fatal(err)
	}
	ctrl.restart = func(id string) error {
		if err := srv.cm.reg.UpdateWith(id, func(e ServerEntry) (ServerEntry, bool) {
			e.SourceDSN = "postgres://third:Ty7q@pg.shop.svc:5432/app?sslmode=require"
			return e, true
		}); err != nil {
			t.Error(err)
		}
		ctrl.status = MonitorStatus{State: "running", SourceConnected: true, CaptureConnected: true}
		return nil
	}
	_, out := postLogin(t, srv, e.ID, regTestToken, loginTestBody)
	if out.Login != "other" || out.ForwardingOff {
		t.Errorf("answer = %+v", out)
	}
}

// The registration token's log line comes at every end of a call, refused or
// not, with its status.
func TestSourceLoginRegistrationLogAtEveryEnd(t *testing.T) {
	buf := captureLog(t)
	ctrl := &stubMonitorCtrl{}
	srv, id := newLoginServer(t, ctrl, true)
	postLogin(t, srv, id, regTestToken, `{"user":"u"}`)
	postLogin(t, srv, bootServerID, regTestToken, loginTestBody)
	ctrl.report = &DoctorReport{Failed: 1, Checks: []DoctorCheck{{Name: "x", Status: "fail"}}}
	postLogin(t, srv, id, regTestToken, loginTestBody)
	log := buf.String()
	const line = "source login change sent with the registration token"
	if strings.Count(log, line) != 3 || !strings.Contains(log, "status=400") || !strings.Contains(log, "status=409") || !strings.Contains(log, "status=200") {
		t.Errorf("want one line per call with its status: %s", log)
	}
}

// The MySQL family opens a helper connection to the source before the one it
// captures with, and the second can be refused on its own (an account that
// needs TLS the stream does not use): the first alone is not a capture that
// came back.
func TestSourceLoginHelperConnectionIsNotCapturing(t *testing.T) {
	t.Run("refused on the replication connection", func(t *testing.T) {
		ctrl := &stubMonitorCtrl{}
		srv, id := newLoginServer(t, ctrl, true)
		ctrl.restart = func(id string) error {
			if !strings.HasPrefix(sourceOf(t, srv, id).SourceDSN, loginTestUser+":") {
				ctrl.onStatus = nil
				ctrl.status = MonitorStatus{State: "pending", SourceConnected: true, CaptureConnected: true}
				return nil
			}
			// Past the hold with the helper connection alone, then refused.
			polls := 0
			ctrl.status = MonitorStatus{State: "pending", SourceConnected: true}
			ctrl.onStatus = func(int) {
				if polls++; polls == 3 {
					ctrl.status = MonitorStatus{State: "failed", Retrying: true, ErrorCode: MonitorErrSourceLogin,
						LastError: "Access denied for user 'dbtrail_min' (retrying)"}
				}
			}
			return nil
		}
		_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
		if out.Login != "old" || out.ErrorCode != sourceLoginErrRolledBack || !out.Capturing || len(ctrl.restarted) != 2 {
			t.Errorf("answer = %+v, restarts %v; want the previous login back", out, ctrl.restarted)
		}
	})
	t.Run("never past the helper connection", func(t *testing.T) {
		ctrl := &stubMonitorCtrl{}
		srv, id := newLoginServer(t, ctrl, true)
		ctrl.restart = func(string) error {
			ctrl.status = MonitorStatus{State: "pending", SourceConnected: true}
			return nil
		}
		_, out := postLogin(t, srv, id, regTestToken, loginTestBody)
		if out.Login != "new" || out.Capturing || out.ErrorCode != sourceLoginErrNotReachedYet {
			t.Errorf("answer = %+v, want the new login, not capturing yet", out)
		}
	})
}

// A short MySQL password withholds the text as a short PostgreSQL one does,
// and a password that starts with another is hidden whole.
func TestHideLoginsMySQLAndPrefixes(t *testing.T) {
	old := ServerEntry{SourceDSN: "dbtrail_min:min@tcp(db.shop.svc:3306)/"}
	next := ServerEntry{SourceDSN: "dbtrail_min:Sh0rt!x@tcp(db.shop.svc:3306)/"}
	if got := hideLogins(old, next)("Error 1045 (28000): Access denied for user 'dbtrail_min'@'10.0.0.7'"); got != withheldLoginText {
		t.Errorf("a short old MySQL password: %q, want the text withheld", got)
	}
	old.SourceDSN = "u:hunter2-long@tcp(db.shop.svc:3306)/"
	next.SourceDSN = "u:hunter2-long!x@tcp(db.shop.svc:3306)/"
	for _, order := range [][]ServerEntry{{old, next}, {next, old}} {
		hide := hideLogins(order...)
		for in, want := range map[string]string{
			"tried hunter2-long!x and hunter2-long":               "tried *** and ***",
			"dsn u:hunter2-long!x@tcp(db.shop.svc:3306)/ refused": "dsn <dsn> refused",
		} {
			if got := hide(in); got != want {
				t.Errorf("hide(%q) = %q, want %q", in, got, want)
			}
		}
	}
	pg := ServerEntry{Flavor: "postgres", SourceDSN: "postgres://u:pw%2F1@pg.shop.svc/app"}
	if got := hideLogins(pg)("password authentication failed: pw/1"); got != withheldLoginText {
		t.Errorf("a short PostgreSQL password: %q", got)
	}
}

// A login that passed the checks and could not be saved says why, in the
// answer and in the log, with a code for every cause.
func TestSourceLoginNotSaved(t *testing.T) {
	for _, c := range []struct {
		name      string
		meanwhile func(srv *Server, id string)
		status    int
		code      string
	}{
		{"removed", func(srv *Server, id string) {
			if err := srv.cm.reg.Delete(id); err != nil {
				t.Error(err)
			}
		}, http.StatusNotFound, sourceLoginNotSaved},
		{"edited", func(srv *Server, id string) {
			if err := srv.cm.reg.UpdateWith(id, func(e ServerEntry) (ServerEntry, bool) {
				e.SourceDSN = "other:Ax7q@tcp(db.shop.svc:3306)/?tls=true"
				return e, true
			}); err != nil {
				t.Error(err)
			}
		}, http.StatusConflict, sourceLoginEdited},
	} {
		t.Run(c.name, func(t *testing.T) {
			buf := captureLog(t)
			ctrl := &stubMonitorCtrl{}
			srv, id := newLoginServer(t, ctrl, true)
			ctrl.onDoctor = func(context.Context) { c.meanwhile(srv, id) }
			rec, _ := postLogin(t, srv, id, regTestToken, loginTestBody)
			if rec.Code != c.status || !hasCode(rec, c.code) {
				t.Errorf("answer = %d %s, want %d %q", rec.Code, rec.Body, c.status, c.code)
			}
			if !strings.Contains(buf.String(), "passed the checks but was not saved") || !strings.Contains(buf.String(), "code="+c.code) {
				t.Errorf("the log does not say it: %s", buf.String())
			}
			if len(ctrl.restarted) != 0 {
				t.Errorf("restarted %v", ctrl.restarted)
			}
			noLoginSecret(t, "log", buf.String())
		})
	}
}
