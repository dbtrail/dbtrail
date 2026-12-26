package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
)

// tabHints is src/testdata/tab-hints.json, which dbtrail-tab.test.tsx reads
// too: the blocks are compared here with real answers, and the tab's text for
// them there.
type tabHints struct {
	Port map[string]struct {
		DBTrail map[string]any `json:"dbtrail"`
	} `json:"port"`
	Capture map[string]struct {
		Capture map[string]any `json:"capture"`
	} `json:"capture"`
}

func loadTabHints(t *testing.T) tabHints {
	t.Helper()
	raw, err := os.ReadFile("../src/testdata/tab-hints.json")
	if err != nil {
		t.Fatal(err)
	}
	var f tabHints
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// answerBlock is one block of a status answer, decoded as JSON values so the
// wire field names are compared, not the plugin's own struct.
func answerBlock(t *testing.T, body, name string) map[string]any {
	t.Helper()
	var resp map[string]json.RawMessage
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("decode: %v: %s", err, body)
	}
	var m map[string]any
	if err := json.Unmarshal(resp[name], &m); err != nil {
		t.Fatalf("decode %s: %v: %s", name, err, body)
	}
	return m
}

func TestPortPasswordCommand(t *testing.T) {
	cases := []struct{ ns, release, want string }{
		{"dbtrail", "dbtrail", "kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.port-password}' | base64 -d; echo"},
		{"", "", "kubectl -n '<namespace>' get secret '<release>' -o jsonpath='{.data.port-password}' | base64 -d; echo"},
		{"dbtrail-pg", "", "kubectl -n dbtrail-pg get secret '<release>' -o jsonpath='{.data.port-password}' | base64 -d; echo"},
	}
	for _, c := range cases {
		if got := portPasswordCommand(c.ns, c.release); got != c.want {
			t.Errorf("portPasswordCommand(%q, %q) = %s, want %s", c.ns, c.release, got, c.want)
		}
	}
	// The monitoring token's command is built the same way, unchanged.
	cl := newDBTrailClient("http://dbtrail:8090", "x")
	cl.namespace, cl.release = "dbtrail", "dbtrail"
	if got, want := cl.readTokenCommand(), "kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.monitoring-token}' | base64 -d"; got != want {
		t.Errorf("readTokenCommand = %s, want %s", got, want)
	}
}

// pgPortHarness records one PostgreSQL server, "shop", from the published
// address, whose copy is ready.
func pgPortHarness(t *testing.T) *harness {
	h := newHarness(t, "provider-percona-postgresql")
	h.srv.family = familyPostgres
	h.srv.portHost = "dbtrail-postgres"
	h.ev.conn = map[string]string{"host": "pg-primary.ns.svc", "port": "5432", "username": "postgres", "password": "pw-long-enough", "database": "shop", "ca.crt": "published-ca"}
	h.dt.servers = []dbtrailServer{{ID: "id1", Name: "shop", HasSource: true, SourceHost: "pg-primary.ns.svc", SourcePort: "5432", SourceDatabase: "shop"}}
	return h
}

// The command that prints the port's password comes beside the connection
// line, and only beside it, for both families, as the tab's fixture says.
func TestStatusPortPasswordBesideLine(t *testing.T) {
	fx := loadTabHints(t)
	for _, family := range []string{familyPostgres, familyMySQL} {
		t.Run(family, func(t *testing.T) {
			h := newHarness(t, "percona-xtradb-cluster")
			if family == familyPostgres {
				h = pgPortHarness(t)
			}
			h.srv.release = "dbtrail"
			_, _, body := h.status(t, "namespace=ns&instance=db", "tok")
			d := answerBlock(t, body, "dbtrail")
			want := fx.Port[family].DBTrail
			if len(want) != 2 {
				t.Fatalf("fixture for %s: %v", family, want)
			}
			for k, v := range want {
				if d[k] != v {
					t.Errorf("%s: %q, want %q", k, d[k], v)
				}
			}
			t.Logf("tab: %s\n%s", d["port_line"], d["port_password_command"])

			// No line, no command: several servers, so none is this one's.
			h.dt.servers = append(h.dt.servers, dbtrailServer{ID: "id2", Name: "shop-2", HasSource: true, SourceHost: h.dt.servers[0].SourceHost, SourcePort: h.dt.servers[0].SourcePort, SourceDatabase: h.dt.servers[0].SourceDatabase})
			_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
			if !resp.DBTrail.Ambiguous || resp.DBTrail.PortLine != "" || resp.DBTrail.PortPasswordCommand != "" {
				t.Errorf("ambiguous: %+v", resp.DBTrail)
			}
		})
	}
	// A port DBTrail refuses: its message, no line and no command.
	h := pgPortHarness(t)
	h.dt.servers[0].PGPortRefused = "the PostgreSQL port does not serve server \"shop\""
	if _, resp, _ := h.status(t, "namespace=ns&instance=db", "tok"); resp.DBTrail.PortRefused == "" || resp.DBTrail.PortLine != "" || resp.DBTrail.PortPasswordCommand != "" {
		t.Errorf("refused: %+v", resp.DBTrail)
	}
	// Namespace and release unknown: placeholders, never a guessed name.
	h = pgPortHarness(t)
	h.srv.namespace, h.srv.release = "", ""
	if _, resp, _ := h.status(t, "namespace=ns&instance=db", "tok"); resp.DBTrail.PortPasswordCommand != "kubectl -n '<namespace>' get secret '<release>' -o jsonpath='{.data.port-password}' | base64 -d; echo" {
		t.Errorf("unknown namespace: %q", resp.DBTrail.PortPasswordCommand)
	}
}

// dbtrailDown points the harness at a DBTrail that does not answer.
func dbtrailDown(h *harness) {
	s := httptest.NewServer(nil)
	s.Close()
	h.srv.dbtrail = newDBTrailClient(s.URL, "mon-tok-1234")
}

func TestChecksConn(t *testing.T) {
	one := dbtrailView{Server: &serverView{Name: "shop"}, sourceDatabase: "shopdb"}
	cases := []struct {
		name      string
		family    string
		published string
		d         dbtrailView
		database  string // pgDatabase of the connection the checks use
		unknown   bool
	}{
		{"pg, DBTrail did not answer", familyPostgres, "", dbtrailView{serversUnread: true}, "postgres", true},
		{"pg, spaces only, DBTrail did not answer", familyPostgres, "  ", dbtrailView{serversUnread: true}, "postgres", true},
		{"pg, published, DBTrail did not answer", familyPostgres, "billing", dbtrailView{serversUnread: true}, "billing", false},
		{"pg, DBTrail answered, none", familyPostgres, "", dbtrailView{}, "postgres", false},
		{"pg, DBTrail answered, several", familyPostgres, "", dbtrailView{Registered: true, Ambiguous: true}, "postgres", false},
		{"pg, DBTrail answered, one", familyPostgres, "", one, "shopdb", false},
		{"pg, spaces only, one", familyPostgres, " \t", one, "shopdb", false},
		{"pg, one with no database saved", familyPostgres, "", dbtrailView{Server: &serverView{Name: "shop"}}, "postgres", false},
		{"pg, published wins over one", familyPostgres, "billing", one, "billing", false},
		{"mysql, DBTrail did not answer", familyMySQL, "", dbtrailView{serversUnread: true}, "postgres", false},
	}
	for _, c := range cases {
		conn := &connection{Host: "h", Database: c.published}
		got, unknown := checksConn(c.family, conn, c.d)
		if pgDatabase(got) != c.database || unknown != c.unknown {
			t.Errorf("%s: database %q unknown %v, want %q %v", c.name, pgDatabase(got), unknown, c.database, c.unknown)
		}
		if conn.Database != c.published {
			t.Errorf("%s: the published connection was changed", c.name)
		}
	}
	if c, unknown := checksConn(familyPostgres, nil, dbtrailView{serversUnread: true}); c != nil || unknown {
		t.Errorf("no connection: %v %v", c, unknown)
	}
}

// With no published database name and DBTrail not answering, the checks that
// live in one database are not judged in postgres: no "missing" publication,
// no CREATE advice, no red. The server's settings are judged.
func TestStatusPGDBTrailDown(t *testing.T) {
	fx := loadTabHints(t)
	for _, published := range []string{"", "   "} {
		for _, name := range []string{"database_unknown", "database_unknown_failing"} {
			h := pgHarness(t, nil)
			h.ev.conn["host"] = "db-primary.ns.svc"
			h.ev.conn["database"] = published
			dbtrailDown(h)
			var checked []string
			h.srv.probePostgres = func(_ context.Context, c *connection, _ string, _ bool) (pgProbe, error) {
				checked = append(checked, pgDatabase(c))
				v := goodPG()
				if name == "database_unknown_failing" {
					v["wal_level"] = "replica"
				}
				// What postgres holds: no publication. Not to be judged.
				return pgProbe{vars: v}, nil
			}
			_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
			if resp.DBTrail.Error == "" || resp.DBTrail.Registered {
				t.Fatalf("dbtrail: %+v", resp.DBTrail)
			}
			if strings.Join(checked, ",") != "postgres" {
				t.Errorf("%q %s: the server's settings were read in %q", published, name, checked)
			}
			got := answerBlock(t, body, "capture")
			if want := fx.Capture[name].Capture; !reflect.DeepEqual(got, want) {
				gj, _ := json.Marshal(got)
				t.Errorf("%q %s: capture\n got %s\nwant %v", published, name, gj, want)
			}
			if strings.Contains(body, "CREATE PUBLICATION") || strings.Contains(body, `"missing"`) {
				t.Errorf("%q %s: advice judged in another database: %s", published, name, body)
			}
			t.Logf("%q %s: %s", published, name, mustJSON(got))
		}
	}
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// What does not change: a published name is checked as before with DBTrail
// down; DBTrail answering with no server, or not configured, assumes
// postgres as before; MySQL's checks are the same whether DBTrail answers.
func TestStatusDBTrailDownUnchanged(t *testing.T) {
	missing := func(_ context.Context, _ *connection, _ string, _ bool) (pgProbe, error) {
		return pgProbe{vars: goodPG()}, nil
	}
	h := pgHarness(t, nil)
	h.ev.conn["host"] = "db-primary.ns.svc"
	dbtrailDown(h)
	h.srv.probePostgres = missing
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if c := resp.Capture; c.Database != "shop" || c.DatabaseAssumed || c.DatabaseUnknown || c.Incomplete || c.Ready ||
		!strings.Contains(byName(t, c.Checks, "publication bintrail_pub").Fix, "CREATE PUBLICATION") {
		t.Errorf("published, DBTrail down: %+v", c)
	}

	for _, setup := range []struct {
		name string
		f    func(h *harness)
	}{
		{"answered, none", func(h *harness) {}},
		{"not configured", func(h *harness) { h.srv.dbtrail = nil }},
	} {
		h := pgHarness(t, nil)
		h.ev.conn["host"] = "db-primary.ns.svc"
		delete(h.ev.conn, "database")
		h.srv.probePostgres = missing
		setup.f(h)
		_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
		if c := resp.Capture; c.Database != "postgres" || !c.DatabaseAssumed || c.DatabaseUnknown || c.Incomplete ||
			byName(t, c.Checks, "publication bintrail_pub").Have != "missing" {
			t.Errorf("%s: %+v", setup.name, c)
		}
	}

	up := newHarness(t, "percona-xtradb-cluster")
	_, upResp, _ := up.status(t, "namespace=ns&instance=db", "tok")
	down := newHarness(t, "percona-xtradb-cluster")
	dbtrailDown(down)
	_, downResp, _ := down.status(t, "namespace=ns&instance=db", "tok")
	if !reflect.DeepEqual(upResp.Capture, downResp.Capture) || downResp.Capture.DatabaseUnknown || downResp.DBTrail.Error == "" {
		t.Errorf("mysql: up %+v, down %+v", upResp.Capture, downResp.Capture)
	}
}

func TestOnlyUnchecked(t *testing.T) {
	ok := check{Level: levelRequired, OK: true}
	bad := check{Level: levelRequired}
	advised := check{Level: levelRecommended}
	unchecked := check{Level: levelRequired, Unchecked: true}
	cases := []struct {
		name   string
		checks []check
		want   bool
	}{
		{"none", nil, false},
		{"all ok", []check{ok}, false},
		{"unchecked", []check{ok, unchecked}, true},
		{"unchecked and advised", []check{advised, unchecked}, true},
		{"unchecked and failing", []check{bad, unchecked}, false},
		{"failing", []check{bad}, false},
	}
	for _, c := range cases {
		if got := onlyUnchecked(c.checks); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	if ready([]check{ok, unchecked}) {
		t.Error("ready with a check not judged")
	}
}
