package main

import (
	"errors"
	"io"
	"net/http"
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
func TestOwnLoginSessions(t *testing.T) {
	for _, family := range []string{"percona-xtradb-cluster", "provider-cloudnative-pg"} {
		h, _, fa := ownHarness(t, family)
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
		if v.Host != fa.openConn.Host || v.Port != fa.openConn.Port || v.CA != fa.openConn.CA || v.CA == "" || fa.verifyEncrypt != fa.openEncrypt {
			t.Errorf("%s: the check's connection differs: %+v / %+v, encrypt %t / %t", family, v, fa.openConn, fa.verifyEncrypt, fa.openEncrypt)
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
			[]string{"refused to drop the role dbtrail_db", "nothing changed", "pg_shdepend", "DROP OWNED BY dbtrail_db"}},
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
