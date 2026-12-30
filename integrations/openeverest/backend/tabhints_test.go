package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// tabHints is src/testdata/tab-hints.json, which dbtrail-tab.test.tsx reads
// too: the blocks are compared here with real answers, and the tab's text for
// them there.
type tabHints struct {
	PasswordNote string `json:"password_note"`
	Port         map[string]struct {
		Family  string         `json:"family"`
		DBTrail map[string]any `json:"dbtrail"`
		Text    []string       `json:"text"`
	} `json:"port"`
	Capture map[string]struct {
		Capture map[string]any `json:"capture"`
	} `json:"capture"`
	// TurnOn: the full read's command a click that started recording
	// answers, from the names the plugin knows of DBTrail. Text is the tab's
	// (turn-on.test.tsx).
	TurnOn map[string]struct {
		DBTrailNames struct {
			Namespace string `json:"namespace"`
			Release   string `json:"release"`
		} `json:"dbtrail_names"`
		Server          string `json:"server"`
		SnapshotCommand string `json:"snapshot_command"`
	} `json:"turn_on"`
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
		// Two different names: swapped arguments would show.
		{"tools", "dbt", "kubectl -n tools get secret dbt -o jsonpath='{.data.port-password}' | base64 -d; echo"},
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

// The names in the password's command come from dbtrail.url only when its
// host has the shape of a Service; a setting always wins.
func TestSecretNames(t *testing.T) {
	cases := []struct {
		host, namespace, release, pod string
		wantNS, wantRelease           string
	}{
		{"dbtrail.dbtrail.svc.cluster.local", "", "", "everest-system", "dbtrail", "dbtrail"},
		{"dbt.tools.svc", "", "", "everest-system", "tools", "dbt"},
		{"DBT.Tools.svc.cluster.local.", "", "", "", "tools", "dbt"},
		{"dbt", "", "", "everest-system", "everest-system", "dbt"},
		{"dbt", "", "", "", "", "dbt"},
		// Not a Service for certain: placeholders.
		{"dbtrail.acme.io", "", "", "everest-system", "", ""},
		{"dbtrail.corp", "", "", "everest-system", "", ""},
		{"dbtrail.tools", "", "", "everest-system", "", ""},
		{"10.43.0.5", "", "", "everest-system", "", ""},
		{"fd00::5", "", "", "everest-system", "", ""},
		{"dbtrail.", "", "", "everest-system", "", ""},
		{"", "", "", "everest-system", "", ""},
		// Settings win, each on its own.
		{"dbtrail.acme.io", "set", "", "", "set", ""},
		{"dbtrail.acme.io", "", "mine", "", "", "mine"},
		{"dbt.tools.svc", "set", "mine", "", "set", "mine"},
		{"dbt.tools.svc", "set", "", "", "set", "dbt"},
		{"dbt", "", "mine", "everest-system", "everest-system", "mine"},
	}
	for _, c := range cases {
		ns, rel := secretNames(c.host, c.namespace, c.release, c.pod)
		if ns != c.wantNS || rel != c.wantRelease {
			t.Errorf("secretNames(%q, %q, %q, %q) = %q %q, want %q %q", c.host, c.namespace, c.release, c.pod, ns, rel, c.wantNS, c.wantRelease)
		}
	}

	// config wires it, and leaves the names the rest of the plugin uses as
	// they were (the monitoring token's 401 command still says dbtrail).
	t.Setenv("DBTRAIL_TOKEN", "tok")
	t.Setenv("DBTRAIL_NAMESPACE", "")
	t.Setenv("DBTRAIL_RELEASE", "")
	t.Setenv("POD_NAMESPACE", "everest-system")
	for _, c := range []struct {
		url, namespace, release string
		wantNS, wantRelease     string
	}{
		{"http://dbtrail.acme.io:8090", "", "", "", ""},
		{"http://dbtrail.corp:8090", "", "", "", ""},
		{"http://dbt.tools.svc.cluster.local:8090", "", "", "tools", "dbt"},
		{"http://dbt:8090", "", "", "everest-system", "dbt"},
		{"http://dbtrail.acme.io:8090", "set", "mine", "set", "mine"},
	} {
		t.Setenv("DBTRAIL_URL", c.url)
		t.Setenv("DBTRAIL_NAMESPACE", c.namespace)
		t.Setenv("DBTRAIL_RELEASE", c.release)
		s, err := config()
		if err != nil {
			t.Fatalf("%s: %v", c.url, err)
		}
		if s.secretNamespace != c.wantNS || s.secretRelease != c.wantRelease {
			t.Errorf("%s: secret names %q %q, want %q %q", c.url, s.secretNamespace, s.secretRelease, c.wantNS, c.wantRelease)
		}
	}
	t.Setenv("DBTRAIL_URL", "http://dbtrail.acme.io:8090")
	t.Setenv("DBTRAIL_NAMESPACE", "")
	t.Setenv("DBTRAIL_RELEASE", "")
	if s, err := config(); err != nil || s.release != "dbtrail" || !strings.Contains(s.dbtrail.readTokenCommand(), "get secret dbtrail ") {
		t.Errorf("the 401 command changed: %v %+v", err, s)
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
	// What the plugin knows of DBTrail in each case of the fixture. noPortHost:
	// dbtrail.portHost is empty, as in the chart's defaults. release: the
	// release the rest of the plugin uses, guessed from any host of
	// dbtrail.url, which the line must not use.
	known := map[string]struct {
		namespace, secretNamespace, secretRelease string
		noPortHost                                bool
		// portHost and server, when set: dbtrail.portHost and the saved
		// server's name.
		portHost, server string
		release          string
	}{
		"postgres":              {"dbtrail", "dbtrail", "dbtrail", false, "", "", ""},
		"mysql":                 {"dbtrail", "dbtrail", "dbtrail", false, "", "", ""},
		"placeholders":          {"", "", "", false, "", "", ""},
		"release_unknown":       {"dbtrail", "dbtrail", "", false, "", "", ""},
		"postgres_release_host": {"tools", "tools", "dbt", true, "", "", "dbt"},
		"mysql_release_host":    {"tools", "tools", "dbt", true, "", "", "dbt"},
		"line_release_unknown":  {"dbtrail", "dbtrail", "", true, "", "", "dbtrail"},
		// A character a terminal does not show as itself, in any name of
		// the line or the password command: neither is sent.
		"server_name_with_a_bidi_override": {"dbtrail", "dbtrail", "dbtrail", false, "", "shop\u202ex", ""},
		"port_host_with_a_line_separator":  {"dbtrail", "dbtrail", "dbtrail", false, "dbtrail-mysql\u2028x", "", ""},
		"namespace_with_a_newline":         {"dbtrail\nx", "dbtrail", "dbtrail", false, "", "", ""},
		"secret_namespace_with_a_tab":      {"dbtrail", "dbtrail\tx", "dbtrail", false, "", "", ""},
		"release_with_an_escape":           {"dbtrail", "dbtrail", "dbtrail\x1bx", true, "", "", ""},
	}
	var names []string
	for name := range fx.Port {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) != len(known) {
		t.Fatalf("fixture cases %v, want those of %v", names, known)
	}
	for _, name := range names {
		c := fx.Port[name]
		k, ok := known[name]
		if !ok {
			t.Fatalf("fixture case %s: not known here", name)
		}
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, "percona-xtradb-cluster")
			if c.Family == familyPostgres {
				h = pgPortHarness(t)
			}
			h.srv.namespace, h.srv.secretNamespace, h.srv.secretRelease = k.namespace, k.secretNamespace, k.secretRelease
			h.srv.release = k.release
			if k.noPortHost {
				h.srv.portHost = ""
			}
			if k.portHost != "" {
				h.srv.portHost = k.portHost
			}
			if k.server != "" {
				h.dt.servers[0].Name = k.server
			}
			_, _, body := h.status(t, "namespace=ns&instance=db", "tok")
			d := answerBlock(t, body, "dbtrail")
			want := c.DBTrail
			if want["port_line_left_out"] == true {
				// Neither command, and the tab's words say why
				// (dbtrail-tab.test.tsx).
				if len(want) != 1 || d["port_line"] != nil || d["port_password_command"] != nil || d["port_line_left_out"] != true {
					t.Errorf("left out: %v, want %v", d, want)
				}
				return
			}
			if len(want) != 2 {
				t.Fatalf("fixture for %s: %v", name, want)
			}
			if d["port_line_left_out"] != nil {
				t.Errorf("port_line_left_out = %v beside a line", d["port_line_left_out"])
			}
			for k, v := range want {
				if d[k] != v {
					t.Errorf("%s: %q, want %q", k, d[k], v)
				}
			}
			// The tab's last sentence is the password note, the same one
			// DBTrail prints (TestTabTextsMatchDBTrail).
			if len(c.Text) == 0 || c.Text[len(c.Text)-1] != fx.PasswordNote {
				t.Errorf("fixture text of %s does not end with the password note: %q", name, c.Text)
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
	// Two different names, so arguments swapped on the way would show. An
	// explicit portHost wins over the release in the line, on both families.
	h = pgPortHarness(t)
	h.srv.secretNamespace, h.srv.secretRelease = "tools", "dbt"
	if _, resp, _ := h.status(t, "namespace=ns&instance=db", "tok"); resp.DBTrail.PortPasswordCommand != "kubectl -n tools get secret dbt -o jsonpath='{.data.port-password}' | base64 -d; echo" ||
		resp.DBTrail.PortLine != "kubectl -n dbtrail run psql --rm -it --image=postgres:17 -- psql 'host=dbtrail-postgres port=5433 dbname=shop user=dbtrail_connect sslmode=require'" {
		t.Errorf("tools/dbt: %q\n%q", resp.DBTrail.PortLine, resp.DBTrail.PortPasswordCommand)
	}
	h = newHarness(t, "percona-xtradb-cluster")
	h.srv.portHost = "port.tools.svc"
	h.srv.secretNamespace, h.srv.secretRelease = "tools", "dbt"
	if _, resp, _ := h.status(t, "namespace=ns&instance=db", "tok"); resp.DBTrail.PortLine != "kubectl -n dbtrail run client --rm -it --image=mysql:8.4.9 -- mysql -h port.tools.svc -P 3309 -u shop -p" {
		t.Errorf("mysql portHost: %q", resp.DBTrail.PortLine)
	}
	// The password's command takes its own names, not the ones the
	// connection line and the matching use.
	h = pgPortHarness(t)
	h.srv.namespace, h.srv.release = "dbtrail", "dbtrail"
	h.srv.secretNamespace, h.srv.secretRelease = "", ""
	if _, resp, _ := h.status(t, "namespace=ns&instance=db", "tok"); resp.DBTrail.PortPasswordCommand != "kubectl -n '<namespace>' get secret '<release>' -o jsonpath='{.data.port-password}' | base64 -d; echo" {
		t.Errorf("names guessed: %q", resp.DBTrail.PortPasswordCommand)
	}
}

// The tab's texts say what DBTrail's own files say: the key its charts put
// the port's password in, and the note DBTrail prints under a client pod's
// line. A change there fails here (and the plugin's workflow runs on it).
func TestTabTextsMatchDBTrail(t *testing.T) {
	fx := loadTabHints(t)
	for _, path := range []string{
		"../../../deploy/helm/dbtrail/templates/secret.yaml",
		"../../../deploy/helm/dbtrail-postgres/templates/secret.yaml",
	} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), `"port-password"`) {
			t.Errorf("%s holds no key port-password, which the tab's command prints", path)
		}
	}
	note := corePasswordNote(t)
	if fx.PasswordNote == "" || note != fx.PasswordNote {
		t.Errorf("DBTrail's note %q is not the tab's %q", note, fx.PasswordNote)
	}
}

// corePasswordNote is k8sPasswordNote, read out of the core's source: the
// note dbtrail port status prints under a client pod's line.
func corePasswordNote(t *testing.T) string {
	t.Helper()
	const console = "../../../consoleapp/port_cluster_3556.go"
	raw, err := os.ReadFile(console)
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^const k8sPasswordNote = ("(?:[^"\\]|\\.)*")$`).FindStringSubmatch(string(raw))
	if m == nil {
		t.Fatalf("%s: no k8sPasswordNote", console)
	}
	note, err := strconv.Unquote(m[1])
	if err != nil {
		t.Fatal(err)
	}
	return note
}

// The Kubernetes guide, the PostgreSQL chart's README and both charts' notes
// say the core's password note under their client pod lines, word for word
// once line breaks and indentation are read as single spaces.
func TestPasswordNoteInDocs(t *testing.T) {
	note := corePasswordNote(t)
	for _, path := range []string{
		"../../../docs/kubernetes.md",
		"../../../deploy/helm/dbtrail-postgres/README.md",
		"../../../deploy/helm/dbtrail/templates/NOTES.txt",
		"../../../deploy/helm/dbtrail-postgres/templates/NOTES.txt",
	} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(strings.Join(strings.Fields(string(raw)), " "), note) {
			t.Errorf("%s does not say the core's password note %q", path, note)
		}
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
		// Changed on purpose: several servers (or one matched by a guess)
		// do not say which database DBTrail records either.
		{"pg, DBTrail answered, several", familyPostgres, "", dbtrailView{Registered: true, Ambiguous: true, Candidates: []string{"a", "b"}}, "postgres", true},
		{"pg, DBTrail answered, one unsure", familyPostgres, "", dbtrailView{Registered: true, Ambiguous: true, Candidates: []string{"a"}}, "postgres", true},
		{"pg, published, several", familyPostgres, "billing", dbtrailView{Registered: true, Ambiguous: true}, "billing", false},
		{"mysql, several", familyMySQL, "", dbtrailView{Registered: true, Ambiguous: true}, "postgres", false},
		{"pg, DBTrail answered, one", familyPostgres, "", one, "shopdb", false},
		{"pg, spaces only, one", familyPostgres, " \t", one, "shopdb", false},
		// Changed on purpose (#3887): one server that does not say its
		// database does not make postgres the database DBTrail records.
		{"pg, one with no database saved", familyPostgres, "", dbtrailView{Server: &serverView{Name: "shop"}}, "postgres", true},
		{"pg, one with spaces for a database", familyPostgres, "", dbtrailView{Server: &serverView{Name: "shop"}, sourceDatabase: "  "}, "postgres", true},
		{"pg, published, one with no database saved", familyPostgres, "billing", dbtrailView{Server: &serverView{Name: "shop"}}, "billing", false},
		{"mysql, one with no database saved", familyMySQL, "", dbtrailView{Server: &serverView{Name: "shop"}}, "postgres", false},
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
			t.Logf("%q %s: %s", published, name, mustJSON(t, got))
		}
	}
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

// pgNoDatabase is a PostgreSQL instance that publishes no database name, whose
// postgres database holds no publication: checks judged there would say it is
// missing and advise creating it.
func pgNoDatabase(t *testing.T) (*harness, *[]string) {
	h := pgHarness(t, nil)
	h.ev.conn["host"] = "db-primary.ns.svc"
	delete(h.ev.conn, "database")
	var checked []string
	h.srv.probePostgres = func(_ context.Context, c *connection, _ string, _ bool) (pgProbe, error) {
		checked = append(checked, pgDatabase(c))
		return pgProbe{vars: goodPG()}, nil
	}
	return h, &checked
}

// wantDatabaseUnknown says the capture block is the fixture's
// database_unknown: the server's settings judged in postgres, the publication
// and REPLICA IDENTITY not judged, and no CREATE advice anywhere.
func wantDatabaseUnknown(t *testing.T, name, body string, checked []string) {
	t.Helper()
	fx := loadTabHints(t)
	got := answerBlock(t, body, "capture")
	if want := fx.Capture["database_unknown"].Capture; !reflect.DeepEqual(got, want) {
		t.Errorf("%s: capture\n got %s\nwant %v", name, mustJSON(t, got), want)
	}
	if strings.Join(checked, ",") != "postgres" {
		t.Errorf("%s: the server's settings were read in %q", name, checked)
	}
	if strings.Contains(body, "CREATE PUBLICATION") || strings.Contains(body, `"missing"`) {
		t.Errorf("%s: advice judged in another database: %s", name, body)
	}
}

// DBTrail answers, but refuses the token: its list could not be read, as when
// it does not answer, and the card says why (the 401 advice).
func TestStatusPGDBTrailTokenRefused(t *testing.T) {
	h, checked := pgNoDatabase(t)
	h.dt.token = "rotated"
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; d.Registered || !strings.Contains(d.Error, "refused the plugin's monitoring token") {
		t.Fatalf("dbtrail: %+v", d)
	}
	if !resp.Capture.DatabaseUnknown {
		t.Errorf("database_unknown not set: %+v", resp.Capture)
	}
	wantDatabaseUnknown(t, "401", body, *checked)
}

// DBTrail answers, and more than one of its servers may record the instance:
// which database it records is not known either.
func TestStatusPGAmbiguousDatabaseUnknown(t *testing.T) {
	t.Run("several", func(t *testing.T) {
		h, checked := pgNoDatabase(t)
		h.dt.servers = []dbtrailServer{
			{ID: "s", Name: "shop", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432", SourceDatabase: "shop"},
			{ID: "b", Name: "billing", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432", SourceDatabase: "billing"},
		}
		_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
		if d := resp.DBTrail; !d.Ambiguous || d.Server != nil || d.Error != "" || strings.Join(d.Candidates, ",") != "shop,billing" {
			t.Fatalf("dbtrail: %+v", d)
		}
		wantDatabaseUnknown(t, "several", body, *checked)
	})
	t.Run("one unsure", func(t *testing.T) {
		// A host saved with no namespace, and DBTrail's namespace unknown:
		// the one match is a guess.
		h, checked := pgNoDatabase(t)
		h.srv.namespace = ""
		h.dt.servers = []dbtrailServer{{ID: "s", Name: "shop", HasSource: true, SourceHost: "db-primary", SourcePort: "5432", SourceDatabase: "shop"}}
		_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
		if d := resp.DBTrail; !d.Ambiguous || d.Server != nil || len(d.Candidates) != 1 {
			t.Fatalf("dbtrail: %+v", d)
		}
		wantDatabaseUnknown(t, "one unsure", body, *checked)
	})
	t.Run("one sure", func(t *testing.T) {
		// Unchanged: its database is the one checked.
		h, checked := pgNoDatabase(t)
		h.dt.servers = []dbtrailServer{{ID: "s", Name: "shop", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432", SourceDatabase: "shop"}}
		_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
		if c := resp.Capture; c.DatabaseUnknown || c.Database != "shop" || strings.Join(*checked, ",") != "shop" {
			t.Errorf("one sure: %+v, checked %q", c, *checked)
		}
	})
}

// One server records the instance and its entry in DBTrail's list carries no
// source_database (#3887): postgres is not taken for the database DBTrail
// records. The server-wide settings are judged, the publication and REPLICA
// IDENTITY are not, with no CREATE advice, and the answer names the server.
func TestStatusPGServerWithoutDatabase(t *testing.T) {
	fx := loadTabHints(t)
	for _, saved := range []string{"", "  "} {
		h, checked := pgNoDatabase(t)
		h.dt.servers = []dbtrailServer{{ID: "s", Name: "shop", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432", SourceDatabase: saved}}
		_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
		if d := resp.DBTrail; !d.Registered || d.Ambiguous || d.Server == nil || d.Server.Name != "shop" {
			t.Fatalf("%q: dbtrail: %+v", saved, d)
		}
		got := answerBlock(t, body, "capture")
		if want := fx.Capture["database_unsaid"].Capture; !reflect.DeepEqual(got, want) {
			t.Errorf("%q: capture\n got %s\nwant %v", saved, mustJSON(t, got), want)
		}
		if strings.Join(*checked, ",") != "postgres" {
			t.Errorf("%q: the server's settings were read in %q", saved, *checked)
		}
		if strings.Contains(body, "CREATE PUBLICATION") || strings.Contains(body, `"missing"`) {
			t.Errorf("%q: advice judged in another database: %s", saved, body)
		}
		t.Logf("%q: %s", saved, mustJSON(t, got))
	}

	// The other causes name no server: the DBTrail card says why.
	h, _ := pgNoDatabase(t)
	dbtrailDown(h)
	if _, resp, body := h.status(t, "namespace=ns&instance=db", "tok"); !resp.Capture.DatabaseUnknown || resp.Capture.DatabaseUnsaidBy != "" {
		t.Errorf("DBTrail down: %s", body)
	}
	// A published name is checked as before, whatever the server says.
	h = pgHarness(t, nil)
	h.ev.conn["host"] = "db-primary.ns.svc"
	h.dt.servers = []dbtrailServer{{ID: "s", Name: "shop", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432"}}
	h.srv.probePostgres = func(context.Context, *connection, string, bool) (pgProbe, error) { return pgProbe{vars: goodPG()}, nil }
	if _, resp, body := h.status(t, "namespace=ns&instance=db", "tok"); resp.Capture.DatabaseUnknown || resp.Capture.DatabaseUnsaidBy != "" || resp.Capture.Database != "shop" {
		t.Errorf("published: %s", body)
	}
}

// The settings cannot be read while the database is unknown: the answer says
// why, with no checks; the tab draws the reason and not the notice
// (dbtrail-tab.test.tsx, same fixture block).
func TestStatusPGDatabaseUnknownProbeFails(t *testing.T) {
	fx := loadTabHints(t)
	h, _ := pgNoDatabase(t)
	dbtrailDown(h)
	h.srv.probePostgres = func(context.Context, *connection, string, bool) (pgProbe, error) {
		return pgProbe{}, errors.New("dial tcp 10.0.0.7:5432: connect: connection refused")
	}
	_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
	got := answerBlock(t, body, "capture")
	if want := fx.Capture["database_unknown_probe_failed"].Capture; !reflect.DeepEqual(got, want) {
		t.Errorf("capture\n got %s\nwant %v", mustJSON(t, got), want)
	}
	if resp.Capture.Checked || resp.Capture.Reason == "" {
		t.Errorf("capture: %+v", resp.Capture)
	}
	t.Logf("capture: %s", mustJSON(t, got))
}

// The connection line names the port's Service <release>-postgres or
// <release>-mysql when dbtrail.portHost is empty, on the port the line
// dials. DBTrail's charts must still name that Service so: a change there
// fails here (and the plugin's workflow runs on it). A text check of the
// templates, one YAML document at a time.
func TestPortServiceMatchesCharts(t *testing.T) {
	for _, c := range []struct {
		family, path, suffix, port string
	}{
		{familyPostgres, "../../../deploy/helm/dbtrail-postgres/templates/services.yaml", pgPortServiceSuffix, "5433"},
		{familyMySQL, "../../../deploy/helm/dbtrail/templates/services.yaml", mysqlPortServiceSuffix, "3309"},
	} {
		raw, err := os.ReadFile(c.path)
		if err != nil {
			t.Fatal(err)
		}
		name := "\n  name: {{ .Release.Name }}" + c.suffix + "\n"
		var docs []string
		for _, doc := range strings.Split(string(raw), "\n---\n") {
			if strings.Contains(doc, "\nkind: Service\n") && strings.Contains(doc, name) {
				docs = append(docs, doc)
			}
		}
		if len(docs) != 1 {
			t.Errorf("%s: %d Services named {{ .Release.Name }}%s, want 1", c.path, len(docs), c.suffix)
			continue
		}
		if !regexp.MustCompile(`(?m)^\s*- \{name: \w+, port: ` + c.port + `,`).MatchString(docs[0]) {
			t.Errorf("%s: the Service {{ .Release.Name }}%s does not serve port %s:\n%s", c.path, c.suffix, c.port, docs[0])
		}
		// The line dials that Service on that port.
		line := portLine(c.family, "ns", "", "rel", "shop")
		want := map[string]string{familyPostgres: "host=rel" + c.suffix + " port=" + c.port + " ", familyMySQL: " -h rel" + c.suffix + " -P " + c.port + " "}[c.family]
		if !strings.Contains(line, want) {
			t.Errorf("%s line %q does not dial %q", c.family, line, want)
		}
	}
}

// The full read's command names DBTrail's pod as both charts make it, and is
// written as their notes and docs/kubernetes.md write it: a StatefulSet named
// after the release, with one replica, so its one pod is <release>-0, whose
// default container (the one kubectl exec runs in) is the console, which has
// the dbtrail command. The router's Deployment is not it: it does not take
// full reads.
func TestPodCommandMatchesCharts(t *testing.T) {
	cmd := func(ns, rel string) string { return snapshotRunCommand(ns, rel, "shop") }
	for _, chart := range []string{"../../../deploy/helm/dbtrail", "../../../deploy/helm/dbtrail-postgres"} {
		raw, err := os.ReadFile(chart + "/templates/server.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), "\n{{- $name := .Release.Name }}\n") {
			t.Errorf("%s/templates/server.yaml: $name is not the release's name", chart)
		}
		var sets []string
		for _, doc := range strings.Split(string(raw), "\n---\n") {
			if !strings.Contains(doc, "\nkind: StatefulSet\n") {
				continue
			}
			// The MySQL chart writes its StatefulSet once for a list of
			// name endings (#3888: a second pod that waits, "-standby").
			// The first ending is empty, so the first one is still named
			// after the release, and <release>-0 is still its pod.
			suffixed := strings.Contains(doc, "\n  name: {{ $name }}{{ $set }}\n") &&
				regexp.MustCompile(`(?m)^\{\{- \$sets := list "" \}\}$`).MatchString(string(raw)) &&
				regexp.MustCompile(`(?m)^\{\{- \$sets = list "" "[^"]+" \}\}$`).MatchString(string(raw))
			if suffixed || strings.Contains(doc, "\n  name: {{ $name }}\n") {
				sets = append(sets, doc)
			}
		}
		if len(sets) != 1 {
			t.Errorf("%s: %d StatefulSets named {{ $name }}, want 1", chart, len(sets))
			continue
		}
		for _, want := range []string{
			"\n  replicas: 1\n",
			"\n        kubectl.kubernetes.io/default-container: console\n",
			"\n      containers:\n        - name: console\n",
		} {
			if !strings.Contains(sets[0], want) {
				t.Errorf("%s: DBTrail's StatefulSet has no %q", chart, strings.TrimSpace(want))
			}
		}
		notes, err := os.ReadFile(chart + "/templates/NOTES.txt")
		if err != nil {
			t.Fatal(err)
		}
		// The chart's own line, with the plugin's command made from the
		// same two names in their place.
		want := strings.NewReplacer("NS", "{{ .Release.Namespace }}", "REL", "{{ .Release.Name }}").Replace(strings.TrimSuffix(cmd("NS", "REL"), "shop"))
		if !strings.Contains(string(notes), "\n  "+want) {
			t.Errorf("%s/templates/NOTES.txt does not write %q", chart, want)
		}
	}
	doc, err := os.ReadFile("../../../docs/kubernetes.md")
	if err != nil {
		t.Fatal(err)
	}
	if want := cmd("dbtrail", "dbtrail"); !strings.Contains(string(doc), "\n"+want+"\n") {
		t.Errorf("docs/kubernetes.md does not write %q", want)
	}
}

// The full read's command, as a shell reads it: the names the plugin does
// not know are placeholders, a name a shell would split or read otherwise is
// quoted, and one that starts with a dash is not read as a flag by dbtrail.
func TestSnapshotRunCommand(t *testing.T) {
	cases := []struct {
		ns, rel, server string
		want            string
		args            []string
	}{
		{"dbtrail", "dbtrail", "shop", "kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run shop", nil},
		// Two different names: swapped arguments would show.
		{"tools", "dbt", "shop-pg.dbs", "kubectl -n tools exec dbt-0 -- dbtrail snapshot run shop-pg.dbs", nil},
		{"", "", "shop", "kubectl -n '<namespace>' exec '<release>-0' -- dbtrail snapshot run shop", nil},
		{"tools", "", "shop", "kubectl -n tools exec '<release>-0' -- dbtrail snapshot run shop", nil},
		{"", "dbt", "shop", "kubectl -n '<namespace>' exec dbt-0 -- dbtrail snapshot run shop", nil},
		{"dbtrail", "dbtrail", "my shop", "kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run 'my shop'", nil},
		{"dbtrail", "dbtrail", "it's", `kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run 'it'\''s'`, nil},
		{"dbtrail", "dbtrail", "-x; $(id)", `kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run -- '-x; $(id)'`,
			[]string{"-n", "dbtrail", "exec", "dbtrail-0", "--", "dbtrail", "snapshot", "run", "--", "-x; $(id)"}},
	}
	for _, c := range cases {
		got := snapshotRunCommand(c.ns, c.rel, c.server)
		if got != c.want {
			t.Errorf("snapshotRunCommand(%q, %q, %q) = %s, want %s", c.ns, c.rel, c.server, got, c.want)
			continue
		}
		args := c.args
		if args == nil {
			ns, pod := c.ns, c.rel+"-0"
			if ns == "" {
				ns = "<namespace>"
			}
			if c.rel == "" {
				pod = "<release>-0"
			}
			args = []string{"-n", ns, "exec", pod, "--", "dbtrail", "snapshot", "run", c.server}
		}
		out, err := exec.Command("sh", "-c", `kubectl() { for a in "$@"; do printf '[%s]' "$a"; done; }; `+got).CombinedOutput()
		if want := "[" + strings.Join(args, "][") + "]"; err != nil || string(out) != want {
			t.Errorf("%s: a shell passes %s (%v), want %s", got, out, err, want)
		}
	}
}

// A character a terminal does not show as itself, in the server's name, the
// namespace or the release, leaves the command out: the tab then says it in
// words and says why, so no box with a Copy button can show a command other
// than the one built.
func TestSnapshotRunCommandRefusesControlCharacters(t *testing.T) {
	// Control characters (C0, DEL, C1 with U+0085), line and paragraph
	// separators, a bidi override and a zero-width space: none shows as
	// itself, so a command holding one can look like another.
	for _, ch := range []string{"\n", "\r", "\t", "\x1b", "\x7f", "\u0085", "\u2028", "\u2029", "\u202e", "\u2066", "\u200b", "\ufeff"} {
		for _, c := range []struct{ where, ns, rel, server string }{
			{"server name", "dbtrail", "dbtrail", "shop" + ch + "x"},
			{"namespace", "dbtrail" + ch + "x", "dbtrail", "shop"},
			{"release", "dbtrail", "dbtrail" + ch + "x", "shop"},
		} {
			if got := snapshotRunCommand(c.ns, c.rel, c.server); got != "" {
				t.Errorf("%q in the %s: %q, want no command", ch, c.where, got)
			}
			if got := unshownField(c.ns, c.rel, c.server); got != c.where {
				t.Errorf("%q in the %s: field %q", ch, c.where, got)
			}
			if got := statusCommand(c.server); strings.Contains(got, ch) {
				t.Errorf("%q in the %s: the status command %q carries it", ch, c.where, got)
			}
		}
	}
	// Names a terminal shows as they are keep their command: a space, a
	// quote, letters outside ASCII.
	for _, name := range []string{"shop x", "my shop's", "tienda-ñandú", "магазин", "店"} {
		if snapshotRunCommand("dbtrail", "dbtrail", name) == "" {
			t.Errorf("%q lost its command", name)
		}
		if got, want := statusCommand(name), serverCommand("snapshot status", name); got != want {
			t.Errorf("%q: status command %q, want %q", name, got, want)
		}
	}
}

// The command a click of Turn on DBTrail answers for the first full read is
// the one the tab's fixture holds, for DBTrail's names known and unknown.
func TestTurnOnSnapshotCommandMatchesTab(t *testing.T) {
	fx := loadTabHints(t)
	if len(fx.TurnOn) != 3 {
		t.Fatalf("turn_on cases: %d, want 3", len(fx.TurnOn))
	}
	for name, c := range fx.TurnOn {
		t.Run(name, func(t *testing.T) {
			h, core := turnOnHarness(t, "percona-xtradb-cluster")
			core.servers = []map[string]any{{"id": "a", "name": c.Server, "flavor": "mysql", "has_source": true, "source_host": "db-haproxy.ns.svc", "source_port": "3306"}}
			h.srv.secretNamespace, h.srv.secretRelease = c.DBTrailNames.Namespace, c.DBTrailNames.Release
			var logged bytes.Buffer
			log.SetOutput(&logged)
			t.Cleanup(func() { log.SetOutput(os.Stderr) })
			code, resp, body := h.turnOn(t, instanceQuery, "tok", pickShop)
			if code != 200 || !resp.Started {
				t.Fatalf("%d %s", code, body)
			}
			if resp.SnapshotCommand != c.SnapshotCommand {
				t.Errorf("snapshot_command = %s, want %s", resp.SnapshotCommand, c.SnapshotCommand)
			}
			// The click's log says why the command is left out, naming the
			// field; with a command it says nothing of the kind.
			leftOut := strings.Contains(logged.String(), "no command to copy: the server name holds a character the tab does not put in a command")
			if leftOut != (c.SnapshotCommand == "") {
				t.Errorf("log %q: says the command was left out %t, want %t", logged.String(), leftOut, c.SnapshotCommand == "")
			}
		})
	}
}

// A connection line left out is logged once per change, naming the field
// (here dbtrail.portHost alone) and never its character; shown again in
// between, the same refusal is logged again.
func TestPortLineLeftOutLogsOnce(t *testing.T) {
	var logged bytes.Buffer
	log.SetOutput(&logged)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	h := newHarness(t, "percona-xtradb-cluster")
	h.srv.namespace, h.srv.secretNamespace, h.srv.secretRelease = "dbtrail", "dbtrail", "dbtrail"
	read := func(portHost string, leftOut bool) {
		t.Helper()
		h.srv.portHost = portHost
		_, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
		if resp.DBTrail.PortLineLeftOut != leftOut || (resp.DBTrail.PortLine == "") != leftOut {
			t.Fatalf("portHost %q: %s", portHost, body)
		}
	}
	const said = "connection line of server "
	const field = "left out: the port's host (dbtrail.portHost) holds a character the tab does not put in a command"
	read("dbtrail-mysql\u200bx", true)
	read("dbtrail-mysql\u200bx", true)
	if n := strings.Count(logged.String(), field); n != 1 || !strings.Contains(logged.String(), said) {
		t.Errorf("after two reads, logged %d times: %q", n, logged.String())
	}
	read("dbtrail-mysql", false)
	read("dbtrail-mysql\u200bx", true)
	if n := strings.Count(logged.String(), field); n != 2 {
		t.Errorf("after a change back, logged %d times: %q", n, logged.String())
	}
	if strings.IndexFunc(logged.String(), func(r rune) bool { return r != '\n' && unshown(r) }) >= 0 {
		t.Errorf("the log carries the character: %q", logged.String())
	}
}
