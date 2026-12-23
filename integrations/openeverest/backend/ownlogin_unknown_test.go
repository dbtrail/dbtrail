package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

// marked reads the mark of an answer that is not a 200: whether the body
// has "outcome_unknown" at all, and its value.
func marked(t *testing.T, body string) (has, value bool) {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		t.Fatalf("decode: %v: %s", err, body)
	}
	raw, has := m["outcome_unknown"]
	return has, string(raw) == "true"
}

// Every answer of the button that cannot say what the click left behind
// carries "outcome_unknown": true, and the ones that can say it leave the
// field out. The tab reads the field, never the words.
func TestOwnLoginOutcomeUnknown(t *testing.T) {
	busy := ownAnswer{http.StatusConflict, `{"error":"busy","code":"source_login_busy"}`}
	short := func(t *testing.T, deadline, budget time.Duration) {
		old, oldB, oldP := ownLoginDeadline, ownLoginCoreBudget, ownLoginBusyPause
		ownLoginDeadline, ownLoginCoreBudget, ownLoginBusyPause = deadline, budget, 10*time.Millisecond
		t.Cleanup(func() { ownLoginDeadline, ownLoginCoreBudget, ownLoginBusyPause = old, oldB, oldP })
	}
	for _, c := range []struct {
		name     string
		provider string
		// set prepares the harness before the plan is read.
		set func(t *testing.T, h *harness, oc *ownCore, fa *fakeAdmin)
		// status and says pin which answer this is.
		status  int
		says    string
		unknown bool
	}{
		// Not known.
		{"DBTrail's answer never came", "", func(t *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			short(t, 300*time.Millisecond, 100*time.Millisecond)
			oc.delay, oc.switchTo = time.Second, false
		}, http.StatusGatewayTimeout, "does not say how it ended", true},
		{"a click while the last one is held", "", func(_ *testing.T, h *harness, _ *ownCore, _ *fakeAdmin) {
			h.srv.turnOns.hold(ownRef, time.Minute)
		}, http.StatusConflict, "may still be running in DBTrail", true},
		{"DBTrail's 502 without JSON", "", func(_ *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			oc.status, oc.raw = http.StatusBadGateway, "<html>bad gateway</html>"
		}, http.StatusBadGateway, "does not say how it ended", true},
		{"DBTrail's 500 with a code the plugin does not know", "", func(_ *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			oc.status, oc.raw = http.StatusInternalServerError, `{"error":"boom","code":"something_new"}`
		}, http.StatusBadGateway, "does not say whether it changed the login", true},
		{"DBTrail's 500 without a code", "", func(_ *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			oc.status, oc.raw = http.StatusInternalServerError, `{"error":"boom"}`
		}, http.StatusBadGateway, "does not say how it ended", true},
		{"DBTrail's 200 that cannot be read", "", func(_ *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			oc.raw = `{"login":"sideways"}`
		}, http.StatusBadGateway, "does not say how it ended", true},
		{"busy until the click has no time left", "", func(t *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			short(t, 2*time.Second, time.Second)
			oc.status, oc.raw = busy.status, busy.raw
		}, http.StatusConflict, "What DBTrail connects with when that ends is not known here", true},
		{"refused after a busy, DBTrail's code", "", func(t *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			short(t, ownLoginDeadline, ownLoginCoreBudget)
			oc.queue = []ownAnswer{busy, {http.StatusConflict, `{"error":"x","code":"source_login_edited"}`}}
		}, http.StatusConflict, "which login it uses now is not known here", true},
		{"refused after a busy, a code of a newer DBTrail", "", func(t *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			short(t, ownLoginDeadline, ownLoginCoreBudget)
			oc.queue = []ownAnswer{busy, {http.StatusConflict, `{"error":"x","code":"source_login_tomorrow"}`}}
		}, http.StatusConflict, "which login it uses now is not known here", true},
		{"refused after a busy, the plugin's own words", "", func(t *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			short(t, ownLoginDeadline, ownLoginCoreBudget)
			oc.queue = []ownAnswer{busy, {http.StatusFound, ""}}
		}, http.StatusBadGateway, "which login it uses now is not known here", true},
		{"a 4xx that is not DBTrail's", "", func(_ *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			oc.status, oc.raw = http.StatusRequestEntityTooLarge, "<html>413 Request Entity Too Large</html>\n"
		}, http.StatusBadGateway, "cannot tell whether DBTrail saw this change", true},
		{"PostgreSQL: the session was lost while it wrote", "provider-cloudnative-pg", func(_ *testing.T, _ *harness, _ *ownCore, fa *fakeAdmin) {
			fa.execErr = io.ErrUnexpectedEOF
		}, http.StatusBadGateway, "cannot tell whether the database committed it", true},
		{"MySQL: a statement refused midway", "", func(_ *testing.T, _ *harness, _ *ownCore, fa *fakeAdmin) {
			fa.execErr = &mysql.MySQLError{Number: 1045, Message: "denied"}
		}, http.StatusBadGateway, "The account may exist now", true},

		// Known: nothing changed, or what changed is said.
		{"the plan changed", "", func(_ *testing.T, _ *harness, _ *ownCore, fa *fakeAdmin) {
			// Read by the plan too, so the hash sent below is another's.
		}, http.StatusConflict, "changed since its plan was shown", false},
		{"another click runs", "", func(_ *testing.T, h *harness, _ *ownCore, _ *fakeAdmin) {
			if !h.srv.turnOns.beginFor(ownRef, clickOwnLogin) {
				panic("taken")
			}
		}, http.StatusConflict, "is being created for this database", false},
		{"DBTrail refused, no busy before", "", func(_ *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			oc.status, oc.raw = http.StatusConflict, `{"error":"x","code":"source_login_edited"}`
		}, http.StatusConflict, "DBTrail changed nothing and still connects as root", false},
		{"DBTrail could not save it", "", func(_ *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			oc.status, oc.raw = http.StatusInternalServerError, `{"error":"cannot write","code":"source_login_not_saved"}`
		}, http.StatusBadGateway, "could not save it", false},
		{"a redirect, no busy before", "", func(_ *testing.T, _ *harness, oc *ownCore, _ *fakeAdmin) {
			oc.status = http.StatusFound
		}, http.StatusBadGateway, "answered POST /api/servers/srv1/source-login with a redirect", false},
		{"PostgreSQL refused the SQL", "provider-cloudnative-pg", func(_ *testing.T, _ *harness, _ *ownCore, fa *fakeAdmin) {
			fa.execErr = &pgconn.PgError{Code: "42501", Message: "permission denied"}
		}, http.StatusBadGateway, "the transaction was undone, nothing changed", false},
		{"PostgreSQL lock wait", "provider-cloudnative-pg", func(_ *testing.T, _ *harness, _ *ownCore, fa *fakeAdmin) {
			fa.execErr = &pgconn.PgError{Code: "55P03", Message: "canceling statement due to lock timeout"}
		}, http.StatusConflict, "nothing changed", false},
		{"MySQL: the name was taken meanwhile", "", func(_ *testing.T, _ *harness, _ *ownCore, fa *fakeAdmin) {
			fa.execErr = &mysql.MySQLError{Number: 1396, Message: "Operation CREATE USER failed"}
		}, http.StatusConflict, "the plugin created nothing", false},
		{"the new account lacks grants", "", func(_ *testing.T, _ *harness, _ *ownCore, fa *fakeAdmin) {
			fa.verifyErr = missingGrants{"BACKUP_ADMIN ON *.*"}
		}, http.StatusBadGateway, "DBTrail was not told and still connects as root", false},
		{"the admin cannot log in", "", func(_ *testing.T, _ *harness, _ *ownCore, fa *fakeAdmin) {
			fa.openErr = io.ErrUnexpectedEOF
		}, http.StatusBadGateway, "could not log in to the database as", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			provider := c.provider
			if provider == "" {
				provider = "percona-xtradb-cluster"
			}
			h, oc, fa := ownHarness(t, provider)
			_, p, _ := h.ownPlan(t)
			body := planBody(p)
			if c.name == "the plan changed" {
				body = `{"plan":"another"}`
			}
			c.set(t, h, oc, fa)
			code, _, got := h.ownApply(t, body)
			if code != c.status || !strings.Contains(got, c.says) {
				t.Fatalf("not the answer this case is about: %d %s", code, got)
			}
			has, value := marked(t, got)
			if c.unknown && !value {
				t.Errorf("an outcome the plugin cannot tell goes out without the mark: %s", got)
			}
			if !c.unknown && has {
				t.Errorf("an outcome the plugin knows carries the mark: %s", got)
			}
		})
	}
}

// The mark is the own-login button's: Turn on DBTrail, refused by the same
// hold with the same words, answers as it did.
func TestTurnOnCarriesNoOutcomeMark(t *testing.T) {
	h, _, _ := ownHarness(t, "percona-xtradb-cluster")
	h.srv.turnOns.hold(ownRef, time.Minute)
	code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
	if code != http.StatusConflict || !strings.Contains(body, "may still be running in DBTrail") {
		t.Fatalf("%d %s", code, body)
	}
	if has, _ := marked(t, body); has {
		t.Errorf("marked: %s", body)
	}
}

// The plan is read without a click: none of its refusals is an outcome.
func TestOwnLoginPlanCarriesNoOutcomeMark(t *testing.T) {
	h, _, _ := ownHarness(t, "percona-xtradb-cluster")
	h.srv.turnOns.hold(ownRef, time.Minute)
	if code, _, body := h.ownPlan(t); code != http.StatusOK {
		t.Fatalf("a hold refuses the plan: %d %s", code, body)
	}
	h.ev.perms = `{"enabled":true,"permissions":[["alice","instances","read","*/*/*"]]}`
	code, _, body := h.ownPlan(t)
	if code == http.StatusOK {
		t.Fatalf("%d %s", code, body)
	}
	if has, _ := marked(t, body); has {
		t.Errorf("marked: %s", body)
	}
}

// The status names the account DBTrail connects with, from DBTrail's list
// of servers, and follows it when DBTrail changes it.
func TestStatusSourceUser(t *testing.T) {
	for _, provider := range []string{"percona-xtradb-cluster", "provider-cloudnative-pg"} {
		h, oc, _ := ownHarness(t, provider)
		admin := "root"
		if providerFamily(provider) == familyPostgres {
			admin = "postgres"
		}
		code, st, body := h.status(t, instanceQuery, "tok")
		if code != http.StatusOK || !st.DBTrail.Registered || st.DBTrail.SourceUser != admin || !strings.Contains(body, `"source_user":"`+admin+`"`) {
			t.Fatalf("%s: %d %s", provider, code, body)
		}
		_, p, _ := h.ownPlan(t)
		if code, _, body := h.ownApply(t, planBody(p)); code != http.StatusOK {
			t.Fatalf("%s: %d %s", provider, code, body)
		}
		if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.SourceUser != p.Account {
			t.Errorf("%s: after the click: %s", provider, body)
		}

		// A DBTrail that does not say it, or says only spaces: no field,
		// rather than a guess or an empty name.
		for _, said := range []any{nil, "", "  "} {
			oc.registrationCore.mu.Lock()
			if said == nil {
				delete(oc.servers[0], "source_user")
			} else {
				oc.servers[0]["source_user"] = said
			}
			oc.registrationCore.mu.Unlock()
			if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.SourceUser != "" || strings.Contains(body, "source_user") {
				t.Errorf("%s: DBTrail says %v: %s", provider, said, body)
			}
		}
	}
}

// With more than one server that may capture the instance, no account is
// shown as this instance's.
func TestStatusSourceUserAmbiguous(t *testing.T) {
	h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
	oc.registrationCore.mu.Lock()
	second := map[string]any{}
	for k, v := range oc.servers[0] {
		second[k] = v
	}
	second["id"], second["name"], second["source_user"] = "srv2", "copy", "other"
	oc.servers = append(oc.servers, second)
	oc.registrationCore.mu.Unlock()
	_, st, body := h.status(t, instanceQuery, "tok")
	if !st.DBTrail.Ambiguous || st.DBTrail.SourceUser != "" || strings.Contains(body, "source_user") {
		t.Errorf("%s", body)
	}
}

// begin and beginFor take ref as a click would, for the tests that only
// need to know whether it was free.
func (t *turnOns) begin(ref instanceRef) bool { return t.beginFor(ref, clickTurnOn) }

func (t *turnOns) beginFor(ref instanceRef, button string) bool {
	refusal, _ := t.take(ref, button)
	return refusal == ""
}

// take answers the refusal and whether it is a hold from one look at ref.
func TestTakeSaysWhyItRefused(t *testing.T) {
	const turningOn, creating = "DBTrail is already being turned on for this database", "a login of DBTrail's own is being created for this database"
	for _, button := range []string{clickTurnOn, clickOwnLogin} {
		var ts turnOns
		if refusal, held := ts.take(ownRef, button); refusal != "" || held {
			t.Fatalf("%s: a free instance refused: %q %t", button, refusal, held)
		}
		want := turningOn
		if button == clickOwnLogin {
			want = creating
		}
		for _, next := range []string{clickTurnOn, clickOwnLogin} {
			if refusal, held := ts.take(ownRef, next); !strings.HasPrefix(refusal, want) || held {
				t.Errorf("%s while %s runs: %q, held %t", next, button, refusal, held)
			}
		}
		// It ended with nothing unknown: free again, and no word of a hold.
		ts.end(ownRef)
		if refusal, held := ts.take(ownRef, button); refusal != "" || held {
			t.Errorf("%s after a click that ended: %q %t", button, refusal, held)
		}
		// It ended without DBTrail's answer: held, and said so.
		ts.hold(ownRef, time.Minute)
		ts.end(ownRef)
		for _, next := range []string{clickTurnOn, clickOwnLogin} {
			if refusal, held := ts.take(ownRef, next); refusal != heldText || !held {
				t.Errorf("%s while held: %q, held %t", next, refusal, held)
			}
		}
		// A click that still runs is what is said, hold or not.
		ts.hold(ownRef, 0)
		ts.take(ownRef, button)
		ts.hold(ownRef, time.Minute)
		if refusal, held := ts.take(ownRef, button); !strings.HasPrefix(refusal, want) || held {
			t.Errorf("%s running and held: %q, held %t", button, refusal, held)
		}
		// Another instance is not in the way.
		other := ownRef
		other.name = "other"
		if refusal, _ := ts.take(other, button); refusal != "" {
			t.Errorf("another instance: %q", refusal)
		}
	}
}

// A click that ends cleanly while another is being refused: the refusal is
// about the click that was running, never the words or the mark of a hold
// that no one set.
func TestTakeNeverInventsAHold(t *testing.T) {
	var ts turnOns
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if refusal, _ := ts.take(ownRef, clickOwnLogin); refusal == "" {
				ts.end(ownRef)
			}
		}
	}()
	for range 200000 {
		refusal, held := ts.take(ownRef, clickOwnLogin)
		if refusal == "" {
			ts.end(ownRef)
			continue
		}
		if held || refusal == heldText {
			close(stop)
			<-done
			t.Fatalf("no hold was set, and the refusal says one: %q, held %t", refusal, held)
		}
	}
	close(stop)
	<-done
}

// The same through the handler: a click refused because another runs
// answers that one's words without the mark, whenever the other ends.
func TestOwnLoginRefusedByARunningClickIsNeverAHold(t *testing.T) {
	h, _, _ := ownHarness(t, "percona-xtradb-cluster")
	_, p, _ := h.ownPlan(t)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if h.srv.turnOns.beginFor(ownRef, clickOwnLogin) {
				h.srv.turnOns.end(ownRef)
			}
		}
	}()
	defer func() { close(stop); <-done }()
	refused := 0
	for range 300 {
		_, _, body := h.ownApply(t, `{"plan":"not `+p.Hash+`"}`)
		if strings.Contains(body, "is being created for this database") {
			refused++
		}
		if has, _ := marked(t, body); has || strings.Contains(body, "ended a moment ago") {
			t.Fatalf("no hold was set: %s", body)
		}
	}
	t.Logf("%d of 300 clicks were refused by the running one", refused)
}

// wrapStatus keeps everything of the error but its words.
func TestWrapStatusKeepsTheMark(t *testing.T) {
	in := &statusError{status: http.StatusBadGateway, message: "it broke.", upstream: 500, code: "c", jsonBody: true, unknown: true}
	var out *statusError
	if !errors.As(wrapStatus(in, "Before: ", ". After."), &out) {
		t.Fatal("not a statusError")
	}
	if want := (statusError{status: http.StatusBadGateway, message: "Before: it broke. After.", upstream: 500, code: "c", jsonBody: true, unknown: true}); *out != want {
		t.Errorf("%+v", *out)
	}
	in.unknown = false
	if errors.As(wrapStatus(in, "", ""), &out); out.unknown {
		t.Error("a mark from nowhere")
	}
	plain := errors.New("plain")
	if got := wrapStatus(plain, "a", "b"); got != plain {
		t.Errorf("%v", got)
	}
}
