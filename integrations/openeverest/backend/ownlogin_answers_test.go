package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

// ownAnswer is one answer of the fake DBTrail to a change of login: status
// 0 is 200, raw "" its usual answer.
type ownAnswer struct {
	status int
	raw    string
}

const testPassword = "Gen3rated-pass.word_abcdefghij"

// DBTrail's own words come through, without the password, and so do the
// notes on forwarding and on a stopped capture.
func TestOwnLoginCoreWords(t *testing.T) {
	for _, c := range []struct{ code, login, says string }{
		{"rolled_back", "old", "went back to the previous login"},
		{"restart_failed", "new", "for a reason other than the login"},
	} {
		h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
		fixedPassword(t, testPassword)
		oc.raw = `{"login":"` + c.login + `","capturing":false,"monitor":{"state":"stopped"},"error_code":"` + c.code + `",` +
			`"error":"the source said: Access denied for user 'dbtrail_db' (using password: ` + testPassword + `)","forwarding_off":true}`
		_, p, _ := h.ownPlan(t)
		code, res, body := h.ownApply(t, planBody(p))
		if code != http.StatusOK || res.ErrorCode != c.code {
			t.Fatalf("%s: %d %s", c.code, code, body)
		}
		for _, want := range []string{c.says, "DBTrail says: the source said: Access denied for user 'dbtrail_db'",
			"stopped forwarding this server's queries", "Its capture was stopped, and stays stopped"} {
			if !strings.Contains(res.Message, want) {
				t.Errorf("%s: no %q in %s", c.code, want, res.Message)
			}
		}
		if strings.Contains(body, testPassword) {
			t.Errorf("%s: the password is in the answer: %s", c.code, body)
		}
	}
}

// The admin session uses what OpenEverest publishes; the check logs in as
// the new account, with the generated password, the same TLS and the same CA.
// With and without verifying the CA, so a check that always passes false is
// caught.
func TestOwnLoginSessions(t *testing.T) {
	for _, family := range []string{"percona-xtradb-cluster", "provider-cloudnative-pg"} {
		for _, skip := range []bool{false, true} {
			h, _, fa := ownHarness(t, family)
			h.srv.skipCAVerify = skip
			fixedPassword(t, testPassword)
			_, p, _ := h.ownPlan(t)
			if code, _, body := h.ownApply(t, planBody(p)); code != http.StatusOK {
				t.Fatalf("%s: %d %s", family, code, body)
			}
			published := h.ev.conn
			if fa.openConn.Username != published["username"] || fa.openConn.Password != published["password"] {
				t.Errorf("%s: the admin session is %s", family, fa.openConn.Username)
			}
			v := fa.verifyConn
			if v.Username != p.Account || v.Password != testPassword {
				t.Errorf("%s: the check logged in as %q with another password", family, v.Username)
			}
			if v.Host != fa.openConn.Host || v.Port != fa.openConn.Port || v.CA != fa.openConn.CA || v.CA == "" || fa.openEncrypt != skip || fa.verifyEncrypt != skip {
				t.Errorf("%s, skip %t: the check's connection differs: %+v / %+v, encrypt %t / %t", family, skip, v, fa.openConn, fa.verifyEncrypt, fa.openEncrypt)
			}
		}
	}
}

func TestOwnLoginRotateThroughTheHandler(t *testing.T) {
	h, _, fa := ownHarness(t, "percona-xtradb-cluster")
	fixedPassword(t, testPassword)
	fa.facts.exists, fa.facts.owner = true, ownerOf(ownRef)
	_, p, _ := h.ownPlan(t)
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Created || p.Action != ownRotate || !strings.HasPrefix(fa.executed[0], "ALTER USER 'dbtrail_db'@'%' IDENTIFIED BY '"+testPassword+"'") {
		t.Fatalf("%d %+v %q %s", code, res, fa.executed, body)
	}
}

func TestOwnLoginNotSent(t *testing.T) {
	// DBTrail does not answer at all: nothing was sent, nothing is held.
	h, _, _ := ownHarness(t, "percona-xtradb-cluster")
	_, p, _ := h.ownPlan(t)
	h.srv.registration = newRegistrationClient("http://127.0.0.1:1", "reg-tok-9999")
	code, _, body := h.ownApply(t, planBody(p))
	if code != http.StatusBadGateway || !strings.Contains(body, "so nothing was sent") || !strings.Contains(body, "stays in the database") {
		t.Errorf("%d %s", code, body)
	}
	if !h.srv.turnOns.beginFor(ownRef, clickOwnLogin) {
		t.Error("held after a call that sent nothing")
	}
}

func TestOwnLoginCheckCannotLogIn(t *testing.T) {
	h, oc, fa := ownHarness(t, "percona-xtradb-cluster")
	fixedPassword(t, testPassword)
	fa.verifyErr = errors.New("Access denied for user 'dbtrail_db' (using password: " + testPassword + ")")
	_, p, _ := h.ownPlan(t)
	code, _, body := h.ownApply(t, planBody(p))
	if code != http.StatusBadGateway || !strings.Contains(body, "could not log in as the new account dbtrail_db") || strings.Contains(body, testPassword) || len(oc.logins) != 0 {
		t.Errorf("%d %s, %d calls to DBTrail", code, body, len(oc.logins))
	}
}

// A 5xx is a refusal only with a code DBTrail refuses with; anything else may
// have changed the login, and holds the instance.
func TestOwnLoginServerErrors(t *testing.T) {
	for _, c := range []struct {
		name, raw string
		status    int
		held      bool
		says      string
	}{
		{"no JSON", "<html>bad gateway</html>", http.StatusBadGateway, true, "DBTrail may be using it now"},
		{"JSON, unknown code", `{"error":"boom","code":"something_new"}`, http.StatusInternalServerError, true, "does not say whether it changed the login: "},
		{"JSON, no code", `{"error":"boom"}`, http.StatusInternalServerError, true, "DBTrail may be using it now"},
		{"a refusal", `{"error":"cannot write","code":"source_login_not_saved"}`, http.StatusInternalServerError, false, "could not save it"},
	} {
		h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
		oc.status, oc.raw = c.status, c.raw
		_, p, _ := h.ownPlan(t)
		code, _, body := h.ownApply(t, planBody(p))
		if code == http.StatusOK || !strings.Contains(body, c.says) {
			t.Errorf("%s: %d %s", c.name, code, body)
		}
		if held := !h.srv.turnOns.beginFor(ownRef, clickOwnLogin); held != c.held {
			t.Errorf("%s: held %t", c.name, held)
		}
	}
}

// A 403 or 404 is DBTrail's only in its own JSON.
func TestOwnLoginForbiddenAndNotFound(t *testing.T) {
	for _, c := range []struct {
		name, raw string
		status    int
		says      string
	}{
		{"old DBTrail", `{"error":"the registration token may only add a server"}`, http.StatusForbidden, "older than this button: upgrade DBTrail and its chart. DBTrail's words: "},
		{"a proxy's 403", "Forbidden", http.StatusForbidden, "Check dbtrail.url (it is http://127.0.0.1:"},
		{"a proxy's 404", "404 page not found", http.StatusNotFound, "Check dbtrail.url"},
		{"server gone", `{"error":"no server srv1"}`, http.StatusNotFound, "no longer has this server"},
	} {
		h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
		oc.status, oc.raw = c.status, c.raw
		_, p, _ := h.ownPlan(t)
		code, _, body := h.ownApply(t, planBody(p))
		if code == http.StatusOK || !strings.Contains(body, c.says) || !strings.Contains(body, "stays in the database") {
			t.Errorf("%s: %d %s", c.name, code, body)
		}
		if c.name != "old DBTrail" && strings.Contains(body, "older than") {
			t.Errorf("%s: taken for an old DBTrail: %s", c.name, body)
		}
	}
}

// Busy: the same password again while a whole change fits; then the
// instance is held, and the answer does not say what DBTrail uses.
func TestOwnLoginBusy(t *testing.T) {
	busy := ownAnswer{http.StatusConflict, `{"error":"busy","code":"source_login_busy"}`}
	h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
	fixedPassword(t, testPassword)
	oc.queue = []ownAnswer{busy, busy, {}}
	old := ownLoginBusyPause
	ownLoginBusyPause = 10 * time.Millisecond
	t.Cleanup(func() { ownLoginBusyPause = old })
	_, p, _ := h.ownPlan(t)
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Login != "new" || len(oc.logins) != 3 {
		t.Fatalf("%d %s, %d calls", code, body, len(oc.logins))
	}
	for _, l := range oc.logins {
		if l["password"] != testPassword || l["user"] != "dbtrail_db" {
			t.Errorf("another login was sent: %v", l["user"])
		}
	}

	// Busy until the click has no time for another whole change.
	h, oc, _ = ownHarness(t, "percona-xtradb-cluster")
	oc.status, oc.raw = busy.status, busy.raw
	oldD, oldB := ownLoginDeadline, ownLoginCoreBudget
	ownLoginDeadline, ownLoginCoreBudget = 2*time.Second, time.Second
	t.Cleanup(func() { ownLoginDeadline, ownLoginCoreBudget = oldD, oldB })
	_, p, _ = h.ownPlan(t)
	code, _, body = h.ownApply(t, planBody(p))
	if code != http.StatusConflict || !strings.Contains(body, "was created in the database, and DBTrail refused it") || strings.Contains(body, "changed nothing") || len(oc.logins) < 2 {
		t.Errorf("%d %s, %d calls", code, body, len(oc.logins))
	}
	if h.srv.turnOns.beginFor(ownRef, clickOwnLogin) {
		t.Error("not held")
	}
}

func TestOwnLoginExecErrors(t *testing.T) {
	for _, c := range []struct {
		name, provider string
		err            error
		status         int
		says           string
	}{
		{"PG refused", "provider-cloudnative-pg", &pgconn.PgError{Code: "42501", Message: "permission denied"}, http.StatusBadGateway, "the transaction was undone, nothing changed"},
		{"PG cut", "provider-cloudnative-pg", io.ErrUnexpectedEOF, http.StatusBadGateway, "The role may exist now"},
		{"PG lock", "provider-cloudnative-pg", errOwnLockBusy, http.StatusConflict, "another session is changing the role dbtrail_db"},
		{"PG changed", "provider-cloudnative-pg", errOwnChanged, http.StatusConflict, "changed between the plan and this click"},
		{"PG lock wait", "provider-cloudnative-pg", &pgconn.PgError{Code: "55P03", Message: "canceling statement due to lock timeout"}, http.StatusConflict, "waited 5s for a lock another transaction holds"},
		{"PG statement cut", "provider-cloudnative-pg", &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}, http.StatusConflict, "ran 8s, and the database stopped it there"},
		{"MySQL lost the race", "percona-xtradb-cluster", &mysql.MySQLError{Number: 1396, Message: "Operation CREATE USER failed"}, http.StatusConflict, "was created in the database after the plan was read"},
		{"MySQL grant refused", "percona-xtradb-cluster", &mysql.MySQLError{Number: 1045, Message: "denied"}, http.StatusBadGateway, "The account may exist now"},
	} {
		h, oc, fa := ownHarness(t, c.provider)
		fa.execErr = c.err
		_, p, _ := h.ownPlan(t)
		code, _, body := h.ownApply(t, planBody(p))
		if code != c.status || !strings.Contains(body, c.says) || len(oc.logins) != 0 {
			t.Errorf("%s: %d %s", c.name, code, body)
		}
		if c.name == "MySQL lost the race" && strings.Contains(body, "pressing the button") {
			t.Errorf("%s: promises a retry: %s", c.name, body)
		}
	}
}

// Whenever DBTrail does not end up with the new account, the answer says
// the account is there, by name.
func TestOwnLoginAccountStaysNamed(t *testing.T) {
	for _, raw := range []string{
		`{"login":"other","capturing":false,"error_code":"rollback_failed","error":"x"}`,
		`{"login":"other","capturing":true}`,
		`{"login":"old","capturing":false,"error_code":"wait_cut"}`,
	} {
		h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
		oc.raw = raw
		_, p, _ := h.ownPlan(t)
		code, res, body := h.ownApply(t, planBody(p))
		if code != http.StatusOK || !strings.Contains(res.Message, "The account dbtrail_db stays in the database") {
			t.Errorf("%s: %d %s", raw, code, body)
		}
	}
}

func TestBuildOwnPlanPostgresRoleRefusals(t *testing.T) {
	in := pgPlanInput()
	in.facts.exists, in.facts.owner, in.facts.mayAlter = true, ownerOf(ownRef), true
	if p := buildOwnPlan(in); p.Action != ownRotate {
		t.Fatalf("%+v", p)
	}
	in.facts.owns = 2
	if p := buildOwnPlan(in); p.Action != ownRefused || !strings.Contains(p.Reason, "owns 2 object(s)") || !strings.Contains(p.Reason, "'dbtrail_db'::pg_catalog.regrole") || len(p.Statements) != 0 {
		t.Errorf("owns: %+v", p)
	}
	in.facts.owns, in.facts.senders = 0, pgSenders{n: 1}
	if p := buildOwnPlan(in); p.Action != ownRefused || !strings.Contains(p.Reason, "1 replication connection(s) are logged in as the role dbtrail_db, or as a role dropped since") ||
		!strings.Contains(p.Reason, "a.backend_type IS NULL") || len(p.Statements) != 0 {
		t.Errorf("streaming: %+v", p)
	}
	in.facts.senders = pgSenders{unseen: 2}
	if p := buildOwnPlan(in); p.Action != ownRefused || !strings.Contains(p.Reason, "2 session(s) logged in as the role dbtrail_db, or as a role dropped since, could not be checked") ||
		!strings.Contains(p.Reason, "pg_read_all_stats") || strings.Contains(p.Reason, "replication connection(s) are") {
		t.Errorf("unseen: %+v", p)
	}
	// No role at all, and a replication connection of a dropped one: refused too.
	in.facts.exists, in.facts.owner = false, ""
	if p := buildOwnPlan(in); p.Action != ownRefused {
		t.Errorf("no role, a dropped role streaming: %+v", p)
	}
}
func TestOwnLoginReplaceTexts(t *testing.T) {
	for _, c := range []struct {
		name   string
		err    error
		status int
		says   []string
	}{
		{"streaming after", errOwnStreaming{senders: pgSenders{n: 1, unseen: 1}, oid: 16461}, http.StatusConflict, []string{"replaced the role dbtrail_db", "1 replication connection(s) are logged in", "1 session(s) logged in",
			"NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.oid = a.usesysid)", "pg_terminate_backend"}},
		{"could not look", errOwnStreaming{oid: 16461, err: io.ErrUnexpectedEOF}, http.StatusBadGateway, []string{"replaced the role dbtrail_db", "could not look for replication connections"}},
		{"drop refused", &pgconn.PgError{Code: "2BP01", Message: "role \"dbtrail_db\" cannot be dropped because some objects depend on it"}, http.StatusConflict,
			[]string{"refused to drop the role dbtrail_db", "nothing changed", "pg_shdepend", "row security policy"}},
	} {
		h, oc, fa := ownHarness(t, "provider-cloudnative-pg")
		fa.facts.exists, fa.facts.owner, fa.facts.mayAlter = true, ownerOf(ownRef), true
		fa.execErr = c.err
		_, p, _ := h.ownPlan(t)
		code, _, body := h.ownApply(t, planBody(p))
		if code != c.status || len(oc.logins) != 0 {
			t.Errorf("%s: %d %s", c.name, code, body)
		}
		for _, w := range c.says {
			if !strings.Contains(body, w) {
				t.Errorf("%s: no %q in %s", c.name, w, body)
			}
		}
		if strings.Contains(body, "MySQL") || strings.Contains(body, "new password") {
			t.Errorf("%s: %s", c.name, body)
		}
	}
	// A role replaced and then refused by DBTrail: the text says replaced.
	h, oc, fa := ownHarness(t, "provider-cloudnative-pg")
	fa.facts.exists, fa.facts.owner, fa.facts.mayAlter = true, ownerOf(ownRef), true
	oc.status, oc.raw = http.StatusConflict, `{"error":"x","code":"source_login_edited"}`
	_, p, _ := h.ownPlan(t)
	if _, _, body := h.ownApply(t, planBody(p)); !strings.Contains(body, "pressing the button again replaces it (drops it and creates it again)") || strings.Contains(body, "new password") {
		t.Errorf("%s", body)
	}
}

// Without time for DBTrail's whole change, DBTrail is not called.
func TestOwnLoginNoTimeLeftForDBTrail(t *testing.T) {
	h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
	oldD, oldB := ownLoginDeadline, ownLoginCoreBudget
	ownLoginDeadline, ownLoginCoreBudget = 2*time.Second, 5*time.Second
	t.Cleanup(func() { ownLoginDeadline, ownLoginCoreBudget = oldD, oldB })
	_, p, _ := h.ownPlan(t)
	code, _, body := h.ownApply(t, planBody(p))
	if code != http.StatusGatewayTimeout || !strings.Contains(body, "DBTrail was not told and still connects as root") || len(oc.logins) != 0 {
		t.Errorf("%d %s, %d calls", code, body, len(oc.logins))
	}
	if !h.srv.turnOns.beginFor(ownRef, clickOwnLogin) {
		t.Error("held although DBTrail was not called")
	}
}

// Refused after a busy: DBTrail may have ended an earlier change with any
// login, so the answer sends to the tab and does not name one.
func TestOwnLoginRefusedAfterBusy(t *testing.T) {
	busy := ownAnswer{http.StatusConflict, `{"error":"busy","code":"source_login_busy"}`}
	old := ownLoginBusyPause
	ownLoginBusyPause = 10 * time.Millisecond
	t.Cleanup(func() { ownLoginBusyPause = old })
	for _, then := range []ownAnswer{
		{http.StatusConflict, `{"error":"x","code":"source_login_edited"}`},
		{http.StatusConflict, `{"error":"x","code":"source_login_lock_waiting"}`},
		{http.StatusInternalServerError, `{"error":"x","code":"source_login_checks_did_not_run"}`},
	} {
		h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
		oc.queue = []ownAnswer{busy, then}
		_, p, _ := h.ownPlan(t)
		code, _, body := h.ownApply(t, planBody(p))
		if code == http.StatusOK || strings.Contains(body, "still connects as") || !strings.Contains(body, "which login it uses now is not known here: the tab shows it") {
			t.Errorf("%s: %d %s", then.raw, code, body)
		}
	}
	// The same refusal without a busy before it names the login.
	h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
	oc.queue = []ownAnswer{{http.StatusConflict, `{"error":"x","code":"source_login_edited"}`}}
	_, p, _ := h.ownPlan(t)
	if _, _, body := h.ownApply(t, planBody(p)); !strings.Contains(body, "DBTrail changed nothing and still connects as root") {
		t.Errorf("without a busy: %s", body)
	}
}

// The tab can show the account while DBTrail does not record: the timeout of
// a busy and the plan for an account in use say how to repair it.
func TestOwnLoginStaleRepair(t *testing.T) {
	for _, c := range []struct{ family, user string }{{"percona-xtradb-cluster", "root"}, {"provider-cloudnative-pg", "postgres"}} {
		h, oc, _ := ownHarness(t, c.family)
		oc.status, oc.raw = http.StatusConflict, `{"error":"busy","code":"source_login_busy"}`
		oldD, oldB, oldP := ownLoginDeadline, ownLoginCoreBudget, ownLoginBusyPause
		ownLoginDeadline, ownLoginCoreBudget, ownLoginBusyPause = 2*time.Second, time.Second, 10*time.Millisecond
		t.Cleanup(func() { ownLoginDeadline, ownLoginCoreBudget, ownLoginBusyPause = oldD, oldB, oldP })
		_, p, _ := h.ownPlan(t)
		_, _, body := h.ownApply(t, planBody(p))
		want := "dbtrail server edit --user=" + c.user + " -p " + p.Server
		if !strings.Contains(body, "is an older one than the database has") || !strings.Contains(body, want) {
			t.Errorf("%s busy: no %q in %s", c.family, want, body)
		}
	}
	in := pgPlanInput()
	in.srv.SourceUser = "dbtrail_db"
	in.facts.admin = "postgres"
	if p := buildOwnPlan(in); p.Action != ownAlready || !strings.Contains(p.Reason, "There is nothing to do.") || !strings.Contains(p.Reason, "dbtrail server edit --user=postgres -p "+p.Server) {
		t.Errorf("already: %+v", p)
	}
	if got := ownStaleRepair("shop", "dbtrail_db", "root@%", "account", false); !strings.Contains(got, "\n\n  dbtrail server edit --user=root -p shop\n") {
		t.Errorf("MySQL admin: %s", got)
	}
}

// A 4xx without DBTrail's words is not DBTrail's refusal: the answer does
// not say DBTrail changed nothing.
func TestOwnLoginForeign4xx(t *testing.T) {
	h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
	oc.status, oc.raw = http.StatusRequestEntityTooLarge, "<html>413 Request Entity Too Large</html>\n"
	_, p, _ := h.ownPlan(t)
	code, _, body := h.ownApply(t, planBody(p))
	if code == http.StatusOK || strings.Contains(body, "DBTrail changed nothing") || !strings.Contains(body, "Something answered HTTP 413 without DBTrail's own words") ||
		!strings.Contains(body, "stays in the database") {
		t.Errorf("%d %s", code, body)
	}
}

// A new login with no error and no capture: not said to run.
func TestOwnLoginNewNotConfirmed(t *testing.T) {
	for _, c := range []struct {
		raw     string
		unknown bool
	}{
		{`{"login":"new","capturing":false}`, true},
		{`{"login":"new","capturing":false,"monitor":{"state":"starting"}}`, true},
		{`{"login":"new","capturing":true,"monitor":{"state":"running"}}`, false},
		{`{"login":"new","capturing":false,"monitor":{"state":"stopped"}}`, false},
	} {
		h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
		oc.raw = c.raw
		_, p, _ := h.ownPlan(t)
		code, res, body := h.ownApply(t, planBody(p))
		if code != http.StatusOK || strings.Contains(res.Message, "does not confirm that its capture runs with dbtrail_db") != c.unknown {
			t.Errorf("%s: %d %s", c.raw, code, body)
		}
	}
}

// The texts on replication connections: whose they may be, by the action,
// and never "does not replace" once the role was replaced.
func TestPgSendersTexts(t *testing.T) {
	in := pgPlanInput()
	in.facts.senders = pgSenders{n: 1}
	p := buildOwnPlan(in)
	if p.Action != ownRefused || strings.Contains(p.Reason, "the role dbtrail_db") || !strings.Contains(p.Reason, "a role dropped before, whose name is no longer known") ||
		!strings.Contains(p.Reason, "does not create the role") || !strings.Contains(p.Reason, pgSendersMaybeDBTrail) {
		t.Errorf("create: %s", p.Reason)
	}
	p.family, p.Action, p.Account = familyPostgres, ownRotate, "dbtrail_db"
	msg := ownExecError(errOwnStreaming{senders: pgSenders{n: 1}}, context.Background(), p, "pw", func(s string) string { return s }).Error()
	if !strings.Contains(msg, "the plugin replaced the role dbtrail_db") || strings.Contains(msg, "does not replace") || !strings.Contains(msg, "the old role dbtrail_db, dropped now") ||
		strings.Index(msg, pgSendersMaybeDBTrail) < 0 || strings.Index(msg, pgSendersMaybeDBTrail) > strings.Index(msg, "pg_terminate_backend") {
		t.Errorf("committed: %s", msg)
	}
	msg = ownExecError(errOwnStreaming{err: errors.New("boom")}, context.Background(), p, "pw", func(s string) string { return s }).Error()
	if !strings.Contains(msg, pgSendersMaybeDBTrail) || strings.Index(msg, pgSendersMaybeDBTrail) > strings.Index(msg, "pg_terminate_backend") {
		t.Errorf("committed, not looked: %s", msg)
	}
}

// The repair line is copied into a shell: a server or account name with a
// space, a quote, a semicolon or a leading dash comes out as one word each,
// and the flags stay ahead of the "--" that a dashed name gets.
func TestOwnLoginRepairCommandQuoting(t *testing.T) {
	server, admin := "-my shop'; echo injected", "-ad min';x"
	words := func(line string) []string {
		t.Helper()
		out, err := exec.Command("sh", "-c", `printf '%s\n' `+strings.TrimPrefix(line, "dbtrail ")).Output()
		if err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		return strings.Split(strings.TrimSuffix(string(out), "\n"), "\n")
	}
	cmd := func(text string) string {
		t.Helper()
		// The command is a line of its own, two spaces in (commandLine).
		_, rest, ok := strings.Cut(text, "\n\n  dbtrail server edit ")
		if !ok {
			t.Fatalf("no command in %s", text)
		}
		line, _, _ := strings.Cut(rest, "\n")
		return "dbtrail server edit " + line
	}
	want := []string{"server", "edit", "--user=" + admin, "-p", "--", server}
	in := pgPlanInput()
	in.srv.Name, in.srv.SourceUser, in.facts.admin = server, "dbtrail_db", admin
	p := buildOwnPlan(in)
	if got := words(cmd(p.Reason)); !slices.Equal(got, want) {
		t.Errorf("already: %q", got)
	}
	if got := words(cmd(ownStaleRepair(server, "dbtrail_db", admin+"@%", "account", false))); !slices.Equal(got, want) {
		t.Errorf("MySQL: %q", got)
	}
	if got := words(serverEdit(server, "--schemas="+shellWord("a b,c'd"))); !slices.Equal(got, []string{"server", "edit", "--schemas=a b,c'd", "--", server}) {
		t.Errorf("schemas: %q", got)
	}
	if got := words(serverEdit("shop", "--user="+shellWord("root"), "-p")); !slices.Equal(got, []string{"server", "edit", "--user=root", "-p", "shop"}) {
		t.Errorf("plain: %q", got)
	}
}
