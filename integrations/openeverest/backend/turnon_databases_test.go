package main

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

// pickShop is the body of a click that chooses the harness's one database.
const pickShop = `{"databases":["shop"]}`

// pick is the body of a click that chooses names.
func pick(names ...string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = fmt.Sprintf("%q", n)
	}
	return `{"databases":[` + strings.Join(q, ",") + `]}`
}

// withDatabases makes the instance have names, and counts the reads.
func withDatabases(h *harness, names ...string) *atomic.Int32 {
	var reads atomic.Int32
	h.srv.listDatabases = func(context.Context, *connection, bool, string) ([]string, error) {
		reads.Add(1)
		return slices.Clone(names), nil
	}
	return &reads
}

func offeredNames(v turnOnView) []string {
	var out []string
	for _, d := range v.Databases {
		out = append(out, d.Name)
	}
	return out
}

// A name DBTrail's comma-separated list can hold as it is, and one it
// cannot.
func TestListableDatabase(t *testing.T) {
	for _, name := range []string{"shop", "Shop", "my shop", "we`ird", "o'brien", `dq"x`, "a_b%", "caf\u00e9", strings.Repeat("a", 64), "-x"} {
		if !listableDatabase(name) {
			t.Errorf("%q left out", name)
		}
	}
	for _, name := range []string{"", " ", " shop", "shop ", "a,b", "a\nb", "a\rb", "a\tb", "a\x00b", "a\x7fb", strings.Repeat("a", 65)} {
		if listableDatabase(name) {
			t.Errorf("%q offered", name)
		}
	}
}

// The names a click sends, checked against what the instance offers now.
func TestChosenDatabases(t *testing.T) {
	offered := []string{"app", "Shop", "shop", "we`ird"}
	for _, c := range []struct {
		name, family string
		chosen       []string
		want         string
		status       int
		says         string
	}{
		{"one", familyMySQL, []string{"shop"}, "shop", 0, ""},
		{"the offered order", familyMySQL, []string{"shop", "app"}, "app,shop", 0, ""},
		{"twice counts once", familyMySQL, []string{"app", "app"}, "app", 0, ""},
		{"case is a different name", familyMySQL, []string{"Shop"}, "Shop", 0, ""},
		{"a backtick passes whole", familyMySQL, []string{"we`ird"}, "we`ird", 0, ""},
		{"none", familyMySQL, nil, "", 400, "at least one"},
		{"empty list", familyMySQL, []string{}, "", 400, "at least one"},
		{"not there", familyMySQL, []string{"app", "gone"}, "", 409, `the database "gone" is not one`},
		{"two not there", familyMySQL, []string{"gone", "SHOP", "gone"}, "", 409, `the databases "gone", "SHOP" are not ones`},
		{"an empty name", familyMySQL, []string{""}, "", 409, `the database "" is not one`},
		{"a name with spaces around", familyMySQL, []string{" app"}, "", 409, `" app"`},
		{"postgres one", familyPostgres, []string{"app"}, "app", 0, ""},
		{"postgres twice counts once", familyPostgres, []string{"app", "app"}, "app", 0, ""},
		{"postgres none", familyPostgres, nil, "", 400, "the one database"},
		{"postgres two", familyPostgres, []string{"app", "shop"}, "", 400, "the one database"},
	} {
		picked, status, refusal := chosenDatabases(c.family, offered, c.chosen)
		if strings.Join(picked, ",") != c.want || status != c.status || !strings.Contains(refusal, c.says) || (c.says == "") != (refusal == "") {
			t.Errorf("%s: %q %d %q", c.name, picked, status, refusal)
		}
		if c.family == familyPostgres && strings.Contains(refusal, "MySQL") {
			t.Errorf("%s: %q", c.name, refusal)
		}
	}
}

// MySQL: the tab offers the databases the instance has, the system schemas
// left out by the reader, and names those it cannot put in DBTrail's list.
func TestStatusTurnOnMySQLDatabases(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	reads := withDatabases(h, "app", "Shop", "a,b", " lead", "shop", "shop")
	_, st, body := h.status(t, instanceQuery, "tok")
	v := st.TurnOn
	if strings.Join(offeredNames(v), "|") != "app|Shop|shop" || strings.Join(v.LeftOut, "|") != "a,b| lead" || v.Refusal != "" || v.Account != "root" {
		t.Fatalf("%+v", v)
	}
	for _, d := range v.Databases {
		if d.Slot != "" {
			t.Errorf("a slot on MySQL: %+v", d)
		}
	}
	if strings.Contains(body, "secret-pw") {
		t.Errorf("the password: %s", body)
	}
	// Recorded already: the button starts the saved server, no list.
	c.servers = []map[string]any{{"id": "1", "name": "db.ns", "flavor": "mysql", "has_source": true, "source_host": "db-haproxy.ns.svc", "source_port": "3306"}}
	n := reads.Load()
	if _, st, _ = h.status(t, instanceQuery, "tok"); st.TurnOn.Databases != nil || reads.Load() != n {
		t.Errorf("registered: %+v, %d reads", st.TurnOn, reads.Load()-n)
	}
	// Not allowed: nothing is read from the database for the button.
	c.servers = nil
	h.ev.perms = `{"enabled":true,"permissions":[["u","instances","read-connection","*/*/*"]]}`
	n = reads.Load()
	if _, st, _ = h.status(t, instanceQuery, "tok"); st.TurnOn.NotAllowed == "" || st.TurnOn.Databases != nil || reads.Load() != n {
		t.Errorf("not allowed: %+v, %d reads", st.TurnOn, reads.Load()-n)
	}
}

// What the tab says, and the click answers, when there is nothing to offer:
// the same refusal, and DBTrail is not asked.
func TestTurnOnNoDatabaseToOffer(t *testing.T) {
	certErr := x509.UnknownAuthorityError{}
	for _, tc := range []struct {
		name, provider string
		list           []string
		err            error
		says, not      string
	}{
		{"mysql, only system schemas", "percona-xtradb-cluster", nil, nil, "no database of its own yet", ""},
		{"mysql, only names the list cannot hold", "percona-xtradb-cluster", []string{"a,b"}, nil, "no database of its own yet", ""},
		{"mysql, unreadable", "percona-xtradb-cluster", nil, errors.New("dial tcp: secret-pw refused"), "could not read which databases", "secret-pw"},
		{"mysql, CA does not verify", "percona-xtradb-cluster", nil, certErr, "databaseTLS: encrypt", ""},
		{"mariadb, unreadable", "mariadb", nil, errors.New("boom"), "could not read which databases", ""},
		{"postgres, none", "provider-percona-postgresql", nil, nil, "may connect to no database here", "MySQL"},
		{"postgres, unreadable", "provider-percona-postgresql", nil, errors.New("password authentication failed for pg-secret-pw"), "could not read which databases", "pg-secret-pw"},
		{"postgres, timeout", "provider-percona-postgresql", nil, context.DeadlineExceeded, "did not answer within", "MySQL"},
	} {
		h, c := turnOnHarness(t, tc.provider)
		if providerFamily(tc.provider) == familyPostgres {
			delete(h.ev.conn, "database")
		}
		h.srv.listDatabases = func(context.Context, *connection, bool, string) ([]string, error) { return tc.list, tc.err }
		_, st, sbody := h.status(t, instanceQuery, "tok")
		code, _, body := h.turnOn(t, instanceQuery, "tok", pickShop)
		if code != http.StatusUnprocessableEntity || !strings.Contains(body, tc.says) || st.TurnOn.Refusal != errorOf(t, body) || st.TurnOn.Databases != nil {
			t.Errorf("%s: status %+v, click %d %s", tc.name, st.TurnOn, code, body)
		}
		if tc.not != "" && (strings.Contains(body, tc.not) || strings.Contains(sbody, tc.not)) {
			t.Errorf("%s: %q in %s", tc.name, tc.not, body)
		}
		if _, creates, starts := c.counts(); creates+starts != 0 {
			t.Errorf("%s: DBTrail was asked", tc.name)
		}
	}
}

// The click adds the server with the list chosen, checked against the
// instance at the click, and the own-login button then has a list to grant on.
func TestTurnOnMySQLDatabases(t *testing.T) {
	h, c := turnOnHarness(t, "percona-xtradb-cluster")
	reads := withDatabases(h, "app", "Shop", "shop", "we`ird_%")
	// Refused before DBTrail is asked: none, one not there, a case that is
	// not there, a body that is not JSON.
	for _, tc := range []struct {
		name, body string
		code       int
		says       string
	}{
		{"no body", "", 400, "at least one"},
		{"none chosen", `{"databases":[]}`, 400, "at least one"},
		{"another field only", `{"schemas":"app"}`, 400, "at least one"},
		{"not there", pick("app", "billing"), 409, `"billing"`},
		{"another case", pick("SHOP"), 409, `"SHOP"`},
		{"not JSON", "databases=app", 400, "reload the tab"},
		{"the wrong type", `{"databases":"app"}`, 400, "reload the tab"},
	} {
		code, _, body := h.turnOn(t, instanceQuery, "tok", tc.body)
		if code != tc.code || !strings.Contains(errorOf(t, body), tc.says) {
			t.Errorf("%s: %d %s", tc.name, code, body)
		}
	}
	if _, creates, starts := c.counts(); creates+starts != 0 {
		t.Fatalf("DBTrail was asked")
	}
	// Dropped between the status and the click.
	_, st, _ := h.status(t, instanceQuery, "tok")
	if len(st.TurnOn.Databases) != 4 {
		t.Fatalf("%+v", st.TurnOn)
	}
	withDatabases(h, "app", "Shop", "we`ird_%")
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pick("shop", "app")); code != 409 || !strings.Contains(errorOf(t, body), `"shop"`) {
		t.Errorf("dropped: %d %s", code, body)
	}
	reads = withDatabases(h, "app", "Shop", "shop", "we`ird_%")
	code, resp, body := h.turnOn(t, instanceQuery, "tok", pick("we`ird_%", "shop", "app", "shop"))
	if code != 200 || !resp.Added || !resp.Started || reads.Load() != 1 {
		t.Fatalf("%d %s (%d reads)", code, body, reads.Load())
	}
	if got := c.bodies[0]["schemas"]; got != "app,shop,we`ird_%" {
		t.Errorf("schemas %q", got)
	}
	// Pressed again: found, nothing read from the database or added.
	if code, resp, body := h.turnOn(t, instanceQuery, "tok", pick("other")); code != 200 || !resp.AlreadyOn || reads.Load() != 1 {
		t.Errorf("again: %d %s", code, body)
	}
	// What DBTrail saves is what the own-login button reads.
	schemas, bad := recordedSchemas(fmt.Sprint(c.bodies[0]["schemas"]))
	if bad != "" || strings.Join(schemas, "|") != "app|shop|we`ird_%" {
		t.Errorf("read back %q %q", schemas, bad)
	}
}

func TestTurnOnMariaDBDatabases(t *testing.T) {
	h, c := turnOnHarness(t, "mariadb")
	withDatabases(h, "shop", "app")
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pick("app")); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	if b := c.bodies[0]; b["flavor"] != "mariadb" || b["schemas"] != "app" {
		t.Errorf("sent %v", b)
	}
}

// Percona PostgreSQL publishes no database name: the tab offers the
// instance's databases, each with its slot, and the click adds the one
// chosen, which the status then finds.
func TestTurnOnPostgresChooseDatabase(t *testing.T) {
	h, c := turnOnHarness(t, "provider-percona-postgresql")
	delete(h.ev.conn, "database")
	reads := withDatabases(h, "app", "My-Shop", "postgres", "two\nlines")
	_, st, body := h.status(t, instanceQuery, "tok")
	v := st.TurnOn
	if v.Refusal != "" || v.Account != "postgres" || v.Slot != "" || v.Publication != "bintrail_pub" ||
		fmt.Sprint(v.Databases) != "[{app bintrail_app} {My-Shop bintrail_my_shop} {postgres bintrail_postgres}]" || strings.Join(v.LeftOut, "|") != "two\nlines" {
		t.Fatalf("%+v", v)
	}
	if strings.Contains(body, "MySQL") || strings.Contains(body, "pg-secret-pw") {
		t.Errorf("%s", body)
	}
	for _, tc := range []struct {
		name, body string
		code       int
	}{
		{"none", "", 400},
		{"two", pick("app", "postgres"), 400},
		{"not there", pick("shop"), 409},
		{"left out", pick("two\nlines"), 409},
	} {
		code, _, body := h.turnOn(t, instanceQuery, "tok", tc.body)
		if code != tc.code || strings.Contains(body, "MySQL") {
			t.Errorf("%s: %d %s", tc.name, code, body)
		}
	}
	code, resp, body := h.turnOn(t, instanceQuery, "tok", pick("My-Shop"))
	if code != 200 || !resp.Added || !resp.Started {
		t.Fatalf("%d %s", code, body)
	}
	b := c.bodies[0]
	if b["source_database"] != "My-Shop" || b["source_slot"] != "bintrail_my_shop" || b["source_publication"] != "bintrail_pub" || b["schemas"] != nil {
		t.Errorf("sent %v", b)
	}
	// The status finds the server of the database chosen, and offers no
	// other database; the second press adds nothing.
	n := reads.Load()
	_, st, _ = h.status(t, instanceQuery, "tok")
	if !st.DBTrail.Registered || st.DBTrail.Server == nil || st.DBTrail.Server.Name != "db.ns" || st.TurnOn.Databases != nil || reads.Load() != n {
		t.Errorf("status after: %+v %+v", st.DBTrail, st.TurnOn)
	}
	if code, resp, body := h.turnOn(t, instanceQuery, "tok", pick("app")); code != 200 || !resp.AlreadyOn {
		t.Errorf("again: %d %s", code, body)
	}
	if servers, creates, _ := c.counts(); servers != 1 || creates != 1 {
		t.Errorf("servers %d, creates %d", servers, creates)
	}
}

// A published database name is the one recorded, as before: nothing is
// listed, and a name the browser sends does not change it.
func TestTurnOnPostgresPublishedName(t *testing.T) {
	h, c := turnOnHarness(t, "provider-cloudnative-pg")
	h.ev.conn["host"] = "db-rw"
	reads := withDatabases(h, "app")
	_, st, _ := h.status(t, instanceQuery, "tok")
	if st.TurnOn.Databases != nil || st.TurnOn.Slot != "bintrail_shop" || st.TurnOn.Refusal != "" {
		t.Errorf("status: %+v", st.TurnOn)
	}
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pick("app")); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	if b := c.bodies[0]; b["source_database"] != "shop" || b["source_slot"] != "bintrail_shop" {
		t.Errorf("sent %v", b)
	}
	if reads.Load() != 0 {
		t.Errorf("listed %d times", reads.Load())
	}
	// A name of only spaces is no name.
	h, c = turnOnHarness(t, "provider-cloudnative-pg")
	h.ev.conn["host"], h.ev.conn["database"] = "db-rw", "  "
	withDatabases(h, "app")
	if code, _, body := h.turnOn(t, instanceQuery, "tok", pick("app")); code != 200 || c.bodies[0]["source_database"] != "app" {
		t.Errorf("spaces: %d %s", code, body)
	}
}

// Two databases whose slots would share a name: slotName folds case and
// replaces what a slot cannot hold, as dbtrail server add does.
func TestSlotNameFolds(t *testing.T) {
	if slotName("Shop") != slotName("shop") || slotName("a-b") != slotName("a_b") {
		t.Errorf("%s %s %s %s", slotName("Shop"), slotName("shop"), slotName("a-b"), slotName("a_b"))
	}
}
