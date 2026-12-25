package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// forwardFixture is src/testdata/forwarding-answers.json, which
// forward.test.tsx reads too.
type forwardFixture struct {
	Account string `json:"account"`
	Answers map[string]struct {
		Status  int    `json:"status"`
		Body    string `json:"body"`
		Hang    bool   `json:"hang"`
		Cut     bool   `json:"cut"`
		State   string `json:"state"`
		Message string `json:"message"`
		Warning string `json:"warning"`
	} `json:"answers"`
	Status map[string]struct {
		Server            map[string]any `json:"server"`
		CaptureForwarding string         `json:"capture_forwarding"`
		Reason            string         `json:"reason"`
	} `json:"status"`
}

func readForwardFixture(t *testing.T) forwardFixture {
	t.Helper()
	raw, err := os.ReadFile("../src/testdata/forwarding-answers.json")
	if err != nil {
		t.Fatal(err)
	}
	var f forwardFixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	if len(f.Answers) == 0 || len(f.Status) == 0 {
		t.Fatal("the fixture has no cases")
	}
	return f
}

// forwardHarness is the plugin on PostgreSQL, where DBTrail captures with
// the login the own-login button creates.
func forwardHarness(t *testing.T) (*harness, *ownCore) {
	t.Helper()
	h, oc, _ := ownHarness(t, "provider-cloudnative-pg")
	oc.registrationCore.mu.Lock()
	oc.registrationCore.servers[0]["source_user"] = "dbtrail_db"
	oc.registrationCore.mu.Unlock()
	return h, oc
}

func (h *harness) forward(t *testing.T) (int, forwardResult, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/forward?"+instanceQuery, nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	var res forwardResult
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
			t.Fatalf("decode: %v: %s", err, rec.Body)
		}
	}
	return rec.Code, res, rec.Body.String()
}

// shortForward makes the route's timeout short, for the cases that hang.
func shortForward(t *testing.T) {
	t.Helper()
	old := forwardTimeout
	forwardTimeout = 300 * time.Millisecond
	t.Cleanup(func() { forwardTimeout = old })
}

// forwardSecrets are what neither the tab nor the log may hold: the two
// tokens, the password OpenEverest publishes, and a password inside a source
// URL in DBTrail's sentences.
var forwardSecrets = []string{"reg-tok-9999", "mon-tok-1234", "pg-secret-pw", "S3creta", "S3 creta", "p@ss"}

// Every answer of DBTrail's has the plugin's words, which the fixture holds
// for the tab's test: read by code and forwarding, never by DBTrail's
// sentence. The body sent is exactly {"capture_account":true}, once, and the
// press is logged in one line, with the warning flag.
func TestForwardAnswers(t *testing.T) {
	f := readForwardFixture(t)
	shortForward(t)
	for name, c := range f.Answers {
		logged := captureLog(t)
		h, oc := forwardHarness(t)
		oc.routeStatus, oc.routeRaw, oc.routeCut = c.Status, c.Body, c.Cut
		if c.Status == 0 && c.Body != "" {
			oc.routeStatus = http.StatusOK
		}
		if c.Hang {
			oc.routeDelay = time.Second
		}
		code, res, body := h.forward(t)
		if code != http.StatusOK {
			t.Errorf("%s: %d %s", name, code, body)
			continue
		}
		msg := strings.ReplaceAll(res.Message, h.srv.registration.base, "<dbtrail.url>")
		if res.State != c.State || msg != c.Message || res.Warning != c.Warning {
			t.Errorf("%s:\n got %q %q %q\nwant %q %q %q", name, res.State, msg, res.Warning, c.State, c.Message, c.Warning)
		}
		if got := oc.routeCalls(); got != 1 {
			t.Errorf("%s: the route was called %d times", name, got)
		} else if oc.routes[0] != `srv1 {"capture_account":true}` {
			t.Errorf("%s: sent %q", name, oc.routes[0])
		}
		for _, w := range append([]string{"MySQL", "MariaDB"}, forwardSecrets...) {
			if strings.Contains(body, w) {
				t.Errorf("%s: %q in %s", name, w, body)
			}
		}
		log := logged.String()
		for _, w := range forwardSecrets {
			if strings.Contains(log, w) {
				t.Errorf("%s: %q in the log: %s", name, w, log)
			}
		}
		line := fmt.Sprintf(`forward: main/ns/db by %q, DBTrail server srv1: `, "a user the token does not name")
		want := fmt.Sprintf(", state %s, warning %t", c.State, c.Warning != "")
		if n := strings.Count(log, "forward: "); n != 1 || !strings.Contains(log, line) || !strings.Contains(log, want) {
			t.Errorf("%s: %d forward lines, want one with %q and %q: %s", name, n, line, want, log)
		}
	}
}

// The log line names the status and the code of DBTrail's answer.
func TestForwardLogLine(t *testing.T) {
	shortForward(t)
	for _, c := range []struct {
		name   string
		set    func(*harness, *ownCore)
		want   string
		absent string
	}{
		{"a refusal of DBTrail's", func(_ *harness, oc *ownCore) {
			oc.routeStatus, oc.routeRaw = http.StatusConflict, `{"error":"a reason in words","code":"brand_new"}`
		}, `DBTrail server srv1: HTTP 409, code "brand_new", state refused, warning false: DBTrail did not accept it: a reason in words`, ""},
		{"no answer in time", func(_ *harness, oc *ownCore) { oc.routeDelay = time.Second },
			`DBTrail server srv1: no HTTP answer, code "", state unknown, warning false` + "\n", ""},
		{"the token refused", func(h *harness, _ *ownCore) { h.srv.registration.token = "wrong" },
			`DBTrail server srv1: HTTP 401, code "", state refused, warning false: `, "no HTTP answer"},
		{"a word of a newer DBTrail", func(_ *harness, oc *ownCore) {
			oc.routeStatus, oc.routeRaw = http.StatusOK, `{"forwarding":"somewhere_new"}`
		}, `DBTrail server srv1: HTTP 200, code "", state unknown, warning false: `, "no HTTP answer"},
		{"a 200 that is not JSON", func(_ *harness, oc *ownCore) { oc.routeStatus, oc.routeRaw = http.StatusOK, "<html>" },
			`DBTrail server srv1: HTTP 200, code "", state unknown, warning false` + "\n", "no HTTP answer"},
		{"a 502 without DBTrail's words", func(_ *harness, oc *ownCore) { oc.routeStatus, oc.routeRaw = http.StatusBadGateway, "<html>" },
			`DBTrail server srv1: HTTP 502, code "", state unknown, warning false` + "\n", "no HTTP answer"},
		{"an answer cut after its status", func(_ *harness, oc *ownCore) {
			oc.routeStatus, oc.routeRaw, oc.routeShort = http.StatusOK, `{"forwarding":`, true
		}, `DBTrail server srv1: HTTP 200, code "", state unknown, warning false`, "no HTTP answer"},
	} {
		logged := captureLog(t)
		h, oc := forwardHarness(t)
		c.set(h, oc)
		h.forward(t)
		log := logged.String()
		if !strings.Contains(log, c.want) || (c.absent != "" && strings.Contains(log, c.absent)) {
			t.Errorf("%s: log %q, want %q without %q", c.name, log, c.want, c.absent)
		}
	}
	// A call that never left: the line carries the plugin's reason, since
	// send did not log it.
	logged := captureLog(t)
	h, _ := forwardHarness(t)
	same := func(v string) string { return v }
	h.srv.askForwarding(t.Context(), forwardAsk{where: "w", account: "dbtrail_db", hide: same})
	want := `forward: w, DBTrail server : no HTTP answer, code "", state refused, warning false: DBTrail listed this database's server without an id, so the plugin cannot ask it` + "\n"
	if !strings.HasSuffix(logged.String(), want) {
		t.Errorf("log %q, want %q", logged, want)
	}
}

// A cut of DBTrail's sentence that lands inside a URL's password leaves none
// of it: the password goes before the cut.
func TestForwardCutInsideAPassword(t *testing.T) {
	logged := captureLog(t)
	h, oc := forwardHarness(t)
	pw := strings.Repeat("S3creta", 10)
	text := strings.Repeat("x", turnOnMaxMessage-len("cannot reach postgres://u:")-20) + " cannot reach postgres://u:" + pw + "@host/db"
	raw, _ := json.Marshal(map[string]string{"error": text})
	oc.routeStatus, oc.routeRaw = http.StatusConflict, string(raw)
	_, res, body := h.forward(t)
	if strings.Contains(body, "S3cr") || strings.Contains(logged.String(), "S3cr") || res.State != forwardRefused {
		t.Errorf("a part of the password is left: %s", body)
	}
	if !strings.Contains(res.Message, "postgres://u@host/db") {
		t.Errorf("the URL is not kept readable: %q", res.Message)
	}
}

// hideURLPasswords keeps what is not a credential readable.
func TestHideURLPasswords(t *testing.T) {
	for in, want := range map[string]string{
		"postgres://u:p@ss@host/db":                         "postgres://u@host/db",
		"postgres://u@host/db":                              "postgres://u@host/db",
		"postgresql://host/db?user=u&password=S3creta&x=1":  "postgresql://host/db?user=u&password=[password]&x=1",
		"host=h password=S3creta dbname=d":                  "host=h password=[password] dbname=d",
		"host=h password='S3 creta' dbname=d":               "host=h password=[password] dbname=d",
		`host=h PASSWORD="S3 creta" dbname=d`:               "host=h PASSWORD=[password] dbname=d",
		"write to dba@example.com or see https://e.com/a@b": "write to dba@example.com or see https://e.com/a@b",
		"two: mysql://a:b@h1/x and postgres://c:d@h2/y":     "two: mysql://a@h1/x and postgres://c@h2/y",
	} {
		// Twice is once: send and the plugin's own pass both run it.
		if got := hideURLPasswords(hideURLPasswords(in)); got != want {
			t.Errorf("%q = %q, want %q", in, got, want)
		}
	}
}

// DBTrail's 401 to the token: the plugin's words, which name the Secret.
func TestForwardTokenRefused(t *testing.T) {
	h, oc := forwardHarness(t)
	h.srv.registration.token = "wrong"
	code, res, body := h.forward(t)
	if code != http.StatusOK || res.State != forwardRefused || !strings.HasPrefix(res.Message, "The plugin could not ask DBTrail: DBTrail's web interface refused the plugin's registration token (HTTP 401).") {
		t.Errorf("%d %s", code, body)
	}
	// The fake DBTrail refuses the token before it records the call.
	if strings.Contains(body, "wrong") || oc.routeCalls() != 0 {
		t.Errorf("token in the answer, or %d calls: %s", oc.routeCalls(), body)
	}
}

// A closed port: nothing was sent, so nothing changed, and the transport
// failure is logged once, by the call.
func TestForwardConnectionRefused(t *testing.T) {
	logged := captureLog(t)
	h, oc := forwardHarness(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := "http://" + l.Addr().String()
	_ = l.Close()
	h.srv.registration = newRegistrationClient(closed, "reg-tok-9999")
	code, res, body := h.forward(t)
	want := "The plugin could not ask DBTrail: DBTrail's web interface does not answer at " + closed + ", so nothing was sent."
	if code != http.StatusOK || res.State != forwardRefused || res.Message != want {
		t.Errorf("%d %s, want %q", code, body, want)
	}
	if oc.routeCalls() != 0 {
		t.Errorf("%d calls", oc.routeCalls())
	}
	if n := strings.Count(logged.String(), "connection refused"); n != 1 {
		t.Errorf("the failure is logged %d times: %s", n, logged)
	}
}

// DBTrail's list cannot be read before asking: the press says so, and asks
// nothing.
func TestForwardListFails(t *testing.T) {
	h, oc := forwardHarness(t)
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }))
	t.Cleanup(bad.Close)
	h.srv.dbtrail = newDBTrailClient(bad.URL, "mon-tok-1234")
	code, _, body := h.forward(t)
	var e struct{ Error string }
	_ = json.Unmarshal([]byte(body), &e)
	want := "DBTrail's web interface answered 502 to GET /api/servers"
	if code != http.StatusBadGateway || e.Error != want || oc.routeCalls() != 0 {
		t.Errorf("%d %q, want 502 %q, %d calls", code, e.Error, want, oc.routeCalls())
	}
}

// A server DBTrail lists without an id: nothing is sent.
func TestForwardServerWithoutID(t *testing.T) {
	h, oc := forwardHarness(t)
	delete(oc.registrationCore.servers[0], "id")
	code, _, body := h.forward(t)
	var e struct{ Error string }
	_ = json.Unmarshal([]byte(body), &e)
	want := "DBTrail listed the server that records this database without an id, so the plugin changed nothing"
	if code != http.StatusBadGateway || e.Error != want || oc.routeCalls() != 0 {
		t.Errorf("%d %q, want 502 %q, %d calls", code, e.Error, want, oc.routeCalls())
	}
}

// The status says what the port does from DBTrail's list, and reading it,
// however often, never calls the route (#3831).
func TestForwardStatus(t *testing.T) {
	f := readForwardFixture(t)
	for name, c := range f.Status {
		h, oc := forwardHarness(t)
		oc.registrationCore.mu.Lock()
		for k, v := range c.Server {
			oc.registrationCore.servers[0][k] = v
		}
		oc.registrationCore.mu.Unlock()
		for range 3 {
			code, st, body := h.status(t, instanceQuery, "tok")
			if code != http.StatusOK || st.DBTrail.CaptureForwarding != c.CaptureForwarding || st.DBTrail.CaptureForwardingReason != c.Reason {
				t.Errorf("%s: %d capture_forwarding %q %q, want %q %q: %s", name, code, st.DBTrail.CaptureForwarding, st.DBTrail.CaptureForwardingReason, c.CaptureForwarding, c.Reason, body)
				break
			}
			if strings.Contains(body, "S3creta") {
				t.Errorf("%s: DBTrail's text in the status: %s", name, body)
			}
		}
		if got := oc.routeCalls(); got != 0 {
			t.Errorf("%s: reading the status called the route %d times", name, got)
		}
	}
}

// The account OpenEverest publishes, even named like the own login, is never
// forwarded with, and the refusal says why.
func TestForwardNotWithThePublishedAccount(t *testing.T) {
	h, oc := forwardHarness(t)
	h.ev.conn["username"] = "dbtrail_db"
	if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.CaptureForwarding != "" {
		t.Errorf("status: %s", body)
	}
	code, _, body := h.forward(t)
	var e struct{ Error string }
	_ = json.Unmarshal([]byte(body), &e)
	want := "DBTrail connects to this database as dbtrail_db, which is also the account OpenEverest publishes, so the plugin does not let its port forward with it: " +
		"that account may do more than DBTrail needs. Give the database another account to publish, then create DBTrail's own login in this section"
	if code != http.StatusConflict || e.Error != want || oc.routeCalls() != 0 {
		t.Errorf("%d %q, want %q, %d calls", code, e.Error, want, oc.routeCalls())
	}
}

// Without DBTrail's own login in use, the button refuses and calls nothing.
func TestForwardRefusedBefore(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*harness, *ownCore)
		status int
		says   string
	}{
		{"the published account", func(_ *harness, oc *ownCore) { oc.registrationCore.servers[0]["source_user"] = "postgres" },
			409, "DBTrail connects to this database as postgres, not with its own login dbtrail_db, so the plugin does not let its port forward with that account. Create DBTrail's own login first, in this section"},
		{"another account", func(_ *harness, oc *ownCore) { oc.registrationCore.servers[0]["source_user"] = "app_reader" },
			409, "DBTrail connects to this database as app_reader, not with its own login dbtrail_db"},
		{"no account listed", func(_ *harness, oc *ownCore) { delete(oc.registrationCore.servers[0], "source_user") },
			409, "DBTrail's list does not say which account it connects to this database with"},
		{"not recorded", func(_ *harness, oc *ownCore) { oc.registrationCore.servers = nil },
			409, "DBTrail does not record this database yet: press Turn on DBTrail first"},
		{"no registration token", func(h *harness, _ *ownCore) { h.srv.registration = nil },
			503, "the plugin has no DBTrail registration token"},
		{"may not update", func(h *harness, _ *ownCore) {
			h.ev.perms = `{"enabled":true,"permissions":[["alice","instances","read","*/*/*"],["alice","instances","read-connection","*/*/*"]]}`
		}, 403, "you may not update this database in OpenEverest (action update on instances), so you cannot let DBTrail's port forward with DBTrail's own login"},
		{"two servers", func(_ *harness, oc *ownCore) {
			s := map[string]any{}
			for k, v := range oc.registrationCore.servers[0] {
				s[k] = v
			}
			s["id"], s["name"] = "srv2", "db.ns.2"
			oc.registrationCore.servers = append(oc.registrationCore.servers, s)
		}, 409, "more than one DBTrail server may record this database"},
	} {
		h, oc := forwardHarness(t)
		c.change(h, oc)
		code, _, body := h.forward(t)
		if code != c.status || !strings.Contains(body, c.says) {
			t.Errorf("%s: %d %s", c.name, code, body)
		}
		if oc.routeCalls() != 0 {
			t.Errorf("%s: the route was called", c.name)
		}
		if strings.Contains(body, "MySQL") {
			t.Errorf("%s: %s", c.name, body)
		}
	}
}

// Told already: the answer comes from DBTrail's list, nothing is asked.
func TestForwardToldAlready(t *testing.T) {
	for _, c := range []struct {
		server map[string]any
		state  string
		says   string
	}{
		{map[string]any{"forward_with_capture_account": true}, forwardCapture,
			"DBTrail was told already that its port may forward to this database, logged in as dbtrail_db, the statements the copy cannot answer. " +
				"A warning DBTrail may have about dbtrail_db is not shown here: DBTrail gives it only to a caller with full access. Nothing was asked again."},
		{map[string]any{"has_route": true}, forwardUser,
			"DBTrail's port forwards this server's statements with the forwarding user saved for it in DBTrail, not with dbtrail_db, while that user is set. Nothing was asked."},
		{map[string]any{"forward_with_capture_account": true, "capture_account_refused": "postgres://u:S3creta@host"}, forwardOff,
			"DBTrail's port does not forward this server's statements with dbtrail_db: the source address is not one the port can forward with as the capture account. Nothing was asked."},
		{map[string]any{"has_route": true, "route_unreadable": true}, forwardOff,
			"DBTrail's port does not forward this server's statements with dbtrail_db: the forwarding account saved on the server cannot be read. Nothing was asked."},
	} {
		logged := captureLog(t)
		h, oc := forwardHarness(t)
		for k, v := range c.server {
			oc.registrationCore.servers[0][k] = v
		}
		code, res, body := h.forward(t)
		if code != http.StatusOK || res.State != c.state || res.Message != c.says {
			t.Errorf("%s: %d %s\nwant %q", c.state, code, body, c.says)
		}
		if oc.routeCalls() != 0 {
			t.Errorf("%s: the route was called", c.state)
		}
		if want := "forward: main/ns/db by \"a user the token does not name\": not asked, DBTrail's list says " + c.state; strings.Count(logged.String(), "forward: ") != 1 || !strings.Contains(logged.String(), want) {
			t.Errorf("%s: log %q, want %q", c.state, logged, want)
		}
	}
}

// MySQL and MariaDB: no button, no state, no call.
func TestForwardMySQL(t *testing.T) {
	for _, provider := range []string{"percona-xtradb-cluster", "mariadb"} {
		h, oc, _ := ownHarness(t, provider)
		oc.registrationCore.servers[0]["source_user"] = "dbtrail_db"
		if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.CaptureForwarding != "" {
			t.Errorf("%s: status %s", provider, body)
		}
		code, _, body := h.forward(t)
		if code != http.StatusUnprocessableEntity || !strings.Contains(body, "on PostgreSQL databases only") || oc.routeCalls() != 0 {
			t.Errorf("%s: %d %s", provider, code, body)
		}
	}
}

// Two presses at once: one call, the other is refused while it runs.
func TestForwardConcurrent(t *testing.T) {
	h, oc := forwardHarness(t)
	oc.routeDelay = 300 * time.Millisecond
	var wg sync.WaitGroup
	codes := make([]int, 2)
	bodies := make([]string, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i == 1 {
				time.Sleep(100 * time.Millisecond)
			}
			codes[i], _, bodies[i] = h.forward(t)
		}()
	}
	wg.Wait()
	slices.Sort(codes)
	if !slices.Equal(codes, []int{http.StatusOK, http.StatusConflict}) || oc.routeCalls() != 1 {
		t.Errorf("codes %v, %d calls: %v", codes, oc.routeCalls(), bodies)
	}
	if !strings.Contains(strings.Join(bodies, " "), "the plugin is asking DBTrail to let its port forward") {
		t.Errorf("the refusal: %v", bodies)
	}
	// And a change of login waits for it too, as it does for the reverse.
	// DBTrail lists the answer as saved now: take it back, so the press calls.
	oc.registrationCore.mu.Lock()
	oc.registrationCore.servers[0]["forward_with_capture_account"] = false
	oc.registrationCore.mu.Unlock()
	oc.routeDelay = 300 * time.Millisecond
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.forward(t)
	}()
	time.Sleep(100 * time.Millisecond)
	ref := instanceRef{k8sCluster: "main", namespace: "ns", name: "db"}
	if refusal, _ := h.srv.turnOns.take(ref, clickOwnLogin); !strings.Contains(refusal, "asking DBTrail") {
		if refusal == "" {
			h.srv.turnOns.end(ref)
		}
		t.Errorf("own login during a press: %q", refusal)
	}
	<-done
}

// The own-login click on PostgreSQL asks once, right after DBTrail uses the
// new role, and reports it apart from the login.
func TestOwnLoginForwards(t *testing.T) {
	logged := captureLog(t)
	h, oc, _ := ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, testPassword)
	_, p, _ := h.ownPlan(t)
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Login != "new" || res.Forwarding == nil || res.Forwarding.State != forwardCapture {
		t.Fatalf("%d %s", code, body)
	}
	if res.Message != "DBTrail now connects as dbtrail_db. Its capture runs and has reached the database." {
		t.Errorf("the login's message: %q", res.Message)
	}
	if got := oc.routeCalls(); got != 1 || oc.routes[0] != `srv1 {"capture_account":true}` {
		t.Errorf("route calls %v", oc.routes)
	}
	// The status then says so, from the list, with no more calls.
	for range 2 {
		if _, st, body := h.status(t, instanceQuery, "tok"); st.DBTrail.CaptureForwarding != forwardCapture {
			t.Errorf("status: %s", body)
		}
	}
	if code, _, body := h.forward(t); code != http.StatusOK || !strings.Contains(body, "Nothing was asked again") {
		t.Errorf("pressed after: %d %s", code, body)
	}
	for _, want := range []string{
		`forward: own login of main/ns/db, DBTrail server srv1: HTTP 200, code "", state capture_account, warning false`,
		"error code \"\", forwarding capture_account, warning false",
	} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("log %q, want %q", logged, want)
		}
	}
	if oc.routeCalls() != 1 {
		t.Errorf("%d calls", oc.routeCalls())
	}
}

// DBTrail said it stopped forwarding for the old login: once it answers about
// the new one, that sentence goes, and the forwarding result says what is.
func TestOwnLoginForwardsAfterForwardingOff(t *testing.T) {
	for _, c := range []struct {
		routeStatus  int
		routeRaw     string
		state        string
		keepsOffNote bool
	}{
		{0, "", forwardCapture, false},
		{200, `{"forwarding":"off","forwarding_note":"the source address is not one the port can forward with as the capture account"}`, forwardOff, false},
		{409, `{"error":"x","code":"registry_read_only"}`, forwardRefused, true},
	} {
		h, oc, _ := ownHarness(t, "provider-cloudnative-pg")
		fixedPassword(t, testPassword)
		oc.raw = `{"login":"new","capturing":true,"monitor":{"state":"running"},"forwarding_off":true}`
		oc.routeStatus, oc.routeRaw = c.routeStatus, c.routeRaw
		_, p, _ := h.ownPlan(t)
		code, res, body := h.ownApply(t, planBody(p))
		if code != http.StatusOK || res.Login != "new" || res.Forwarding == nil || res.Forwarding.State != c.state {
			t.Errorf("%s: %d %s", c.state, code, body)
			continue
		}
		has := strings.Contains(res.Message, "stopped forwarding this server's queries")
		if has != c.keepsOffNote || res.ForwardingOff != c.keepsOffNote {
			t.Errorf("%s: forwarding_off %t, message %q", c.state, res.ForwardingOff, res.Message)
		}
	}
}

// A failure to ask leaves the login's success a success.
func TestOwnLoginForwardFailureIsApart(t *testing.T) {
	shortForward(t)
	for _, c := range []struct {
		status int
		raw    string
		delay  time.Duration
		state  string
	}{
		{403, `{"error":"forbidden"}`, 0, forwardOld},
		{500, `{"error":"x","code":"save_failed"}`, 0, forwardRefused},
		{0, "", time.Second, forwardUnknown},
	} {
		h, oc, _ := ownHarness(t, "provider-cloudnative-pg")
		fixedPassword(t, testPassword)
		oc.routeStatus, oc.routeRaw, oc.routeDelay = c.status, c.raw, c.delay
		_, p, _ := h.ownPlan(t)
		code, res, body := h.ownApply(t, planBody(p))
		if code != http.StatusOK || res.Login != "new" || !res.Capturing || res.Forwarding == nil || res.Forwarding.State != c.state ||
			res.Message != "DBTrail now connects as dbtrail_db. Its capture runs and has reached the database." {
			t.Errorf("%s: %d %s", c.state, code, body)
		}
		if oc.routeCalls() != 1 {
			t.Errorf("%s: %d calls", c.state, oc.routeCalls())
		}
	}
}

// Not asked: on MySQL, when DBTrail kept the old login, and when the click
// has no time left.
func TestOwnLoginDoesNotForward(t *testing.T) {
	h, oc, _ := ownHarness(t, "percona-xtradb-cluster")
	_, p, _ := h.ownPlan(t)
	if code, res, body := h.ownApply(t, planBody(p)); code != http.StatusOK || res.Forwarding != nil || strings.Contains(body, "forwarding\"") {
		t.Errorf("MySQL: %d %s", code, body)
	}
	if oc.routeCalls() != 0 {
		t.Errorf("MySQL: the route was called")
	}

	for _, login := range []string{"old", "other"} {
		h, oc, _ = ownHarness(t, "provider-cloudnative-pg")
		oc.raw = fmt.Sprintf(`{"login":%q,"capturing":true,"monitor":{"state":"running"},"error_code":"checks_failed"}`, login)
		_, p, _ = h.ownPlan(t)
		if code, res, body := h.ownApply(t, planBody(p)); code != http.StatusOK || res.Forwarding != nil {
			t.Errorf("%s: %d %s", login, code, body)
		}
		if oc.routeCalls() != 0 {
			t.Errorf("%s: the route was called", login)
		}
	}

	h, oc, _ = ownHarness(t, "provider-cloudnative-pg")
	old := ownLoginDeadline
	t.Cleanup(func() { ownLoginDeadline, ownLoginCoreBudget = old, 62*time.Second })
	// DBTrail answers in 1.5 s and the click has 2 s: no time for the route.
	ownLoginDeadline, ownLoginCoreBudget = 2*time.Second, 0
	forwardTimeout = time.Second
	t.Cleanup(func() { forwardTimeout = 15 * time.Second })
	oc.delay = 1500 * time.Millisecond
	_, p, _ = h.ownPlan(t)
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Login != "new" || res.Forwarding == nil || res.Forwarding.State != forwardNotAsked ||
		res.Forwarding.Message != "The plugin did not ask DBTrail to let its port forward with dbtrail_db: this click had no time left for it. Use the button for it in this section." {
		t.Errorf("no time: %d %s", code, body)
	}
	if oc.routeCalls() != 0 {
		t.Errorf("no time: the route was called")
	}
}

// Every text of this path names no other database.
func TestForwardTextsSayNoMySQL(t *testing.T) {
	same := func(v string) string { return v }
	var texts []string
	for _, w := range []string{forwardCapture, forwardUser, forwardOff} {
		texts = append(texts, forwardWords(forwardAnswer{Forwarding: w}, "dbtrail_db", same).Message, forwardStateText(w, "dbtrail_db", ""))
	}
	for _, code := range []string{"", "registration_fields", "invalid_body", "body_too_large", "body_unreadable", "registration_token_route",
		"registration_source_refused", "no_source", "source_unreadable", "unknown_server", "boot_server", "registry_read_only", "save_failed", "new"} {
		for _, status := range []int{400, 403, 404, 409, 500} {
			for _, js := range []bool{true, false} {
				texts = append(texts, forwardRefusal(&statusError{status: 502, upstream: status, code: code, jsonBody: js, message: "x"}, "dbtrail_db", "http://dbtrail", same).Message)
			}
		}
	}
	for _, s := range texts {
		if strings.Contains(s, "MySQL") || strings.Contains(s, "MariaDB") || s == "" {
			t.Errorf("a text: %q", s)
		}
	}
}

// The own-login click logs whether DBTrail's answer about forwarding carried
// a warning, in its own line and in the forward line.
func TestOwnLoginForwardLogsTheWarning(t *testing.T) {
	logged := captureLog(t)
	h, oc, _ := ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, testPassword)
	oc.routeStatus, oc.routeRaw = http.StatusOK, `{"id":"srv1","forwarding":"capture_account","capture_account_warning":"a fixed sentence"}`
	_, p, _ := h.ownPlan(t)
	if code, res, body := h.ownApply(t, planBody(p)); code != http.StatusOK || res.Forwarding == nil || res.Forwarding.Warning != "a fixed sentence" {
		t.Fatalf("%d %s", code, body)
	}
	for _, want := range []string{
		`forward: own login of main/ns/db, DBTrail server srv1: HTTP 200, code "", state capture_account, warning true`,
		"error code \"\", forwarding capture_account, warning true",
	} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("log %q, want %q", logged, want)
		}
	}
}

// A published password DBTrail names in its refusal is taken out by value
// before the patterns run: a pattern stops at &, ; or a quote and would leave
// the rest of the password where the value no longer matches. Below
// minRedactable a found password withholds the whole message instead.
func TestForwardHidesThePublishedPasswordFirst(t *testing.T) {
	const tail = "Qz7vKp9"
	type form struct{ name, text, keep string }
	forms := func(pw string) []form {
		return []form{
			{"bare", "cannot log in with " + pw + " right now", "cannot log in with"},
			{"url", "cannot reach postgres://u:" + pw + "@host/db right now", "right now"},
			{"keyword", "host=h password=" + pw + " dbname=d failed", "dbname=d failed"},
		}
	}
	for _, c := range []struct{ name, pw, leak string }{
		{"amp", "Tx&" + tail, tail},
		{"semicolon", "Tx;" + tail, tail},
		{"single quote", "Tx'" + tail, tail},
		{"double quote", `Tx"` + tail, tail},
		{"at", "Tx@" + tail, tail},
		{"slash", "Tx/" + tail, tail},
		{"short", "Kq&Zw9", "Zw9"},
	} {
		for _, f := range forms(c.pw) {
			check := func(path, msg, log string) {
				t.Helper()
				for _, v := range []string{c.pw, c.leak} {
					if strings.Contains(msg, v) || strings.Contains(log, v) {
						t.Errorf("%s %s %s: %q is left: %q, log %q", path, c.name, f.name, v, msg, log)
					}
				}
				keep := f.keep
				if len(c.pw) < minRedactable {
					keep = withheldText
				}
				if !strings.Contains(msg, keep) {
					t.Errorf("%s %s %s: %q is not kept: %q", path, c.name, f.name, keep, msg)
				}
			}
			raw, _ := json.Marshal(map[string]string{"error": f.text})

			logged := captureLog(t)
			h, oc := forwardHarness(t)
			h.ev.conn["password"] = c.pw
			oc.routeStatus, oc.routeRaw = http.StatusConflict, string(raw)
			_, res, _ := h.forward(t)
			check("button", res.Message, logged.String())

			logged = captureLog(t)
			h, oc, _ = ownHarness(t, "provider-cloudnative-pg")
			h.ev.conn["password"] = c.pw
			fixedPassword(t, testPassword)
			oc.routeStatus, oc.routeRaw = http.StatusConflict, string(raw)
			_, p, _ := h.ownPlan(t)
			_, own, body := h.ownApply(t, planBody(p))
			if own.Forwarding == nil {
				t.Errorf("own login %s %s: no forwarding: %s", c.name, f.name, body)
				continue
			}
			check("own login", own.Forwarding.Message, logged.String())
		}
	}
}

// DBTrail's web interface never shows its warning about the capture account,
// so no sentence of the plugin may send a reader there to see it.
func TestForwardWarningPointsNowhereFalse(t *testing.T) {
	stale := regexp.MustCompile(`(?i)saves? (this|the) setting|saving (this|the) setting|sees (it|why) when|shows to a person`)
	files, _ := filepath.Glob("*.go")
	for _, p := range []string{"../README.md", "../src/*.ts", "../src/*.tsx", "../src/testdata/*.json"} {
		m, _ := filepath.Glob(p)
		files = append(files, m...)
	}
	n := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") || strings.HasSuffix(f, ".test.tsx") || strings.HasSuffix(f, ".test.ts") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		n++
		// The README wraps its lines: read it as one line.
		if loc := stale.FindIndex([]byte(strings.Join(strings.Fields(string(b)), " "))); loc != nil {
			t.Errorf("%s points to a place that does not show the warning", f)
		}
	}
	if n < 5 {
		t.Fatalf("read %d files, the globs find nothing", n)
	}
}
