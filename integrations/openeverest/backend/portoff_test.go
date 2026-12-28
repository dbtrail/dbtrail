package main

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
)

// When DBTrail says its port for SQL clients is set to off (sql_port_on:
// false in its list of servers), the status carries no connection line: it
// says the port is off and names the command that turns it on. A DBTrail
// that does not say, or says something that is no true or false, keeps the
// line, as before (#3879).
func TestStatusPortOff(t *testing.T) {
	pgRefusal := `the PostgreSQL port does not serve server "shop"`
	cases := []struct {
		name string
		// word is the answer's sql_port_on; nil leaves it out.
		word    any
		refused string
		off     bool
	}{
		{name: "DBTrail does not say", word: nil},
		{name: "on", word: true},
		{name: "off", word: false, off: true},
		{name: "null", word: json.RawMessage("null")},
		{name: "a word that is no true or false", word: "off"},
		{name: "a number", word: 0},
		{name: "off, and the server is not served either", word: false, refused: pgRefusal, off: true},
	}
	// src/testdata/port-off.json, which port-off.test.tsx renders: beside the
	// frontend because the image build type-checks its tests with only src/.
	raw, err := os.ReadFile("../src/testdata/port-off.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture map[string]string
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, family := range []string{familyMySQL, familyPostgres} {
		for _, tc := range cases {
			if tc.refused != "" && family == familyMySQL {
				continue
			}
			t.Run(family+"/"+tc.name, func(t *testing.T) {
				var h *harness
				port := "DBTrail's MySQL port"
				if family == familyPostgres {
					h = pgHarness(t, nil)
					h.dt.servers = []dbtrailServer{{ID: "p1", Name: "shop", HasSource: true, SourceHost: "db-pgbouncer.ns.svc", SourcePort: "5432",
						SourceDatabase: "shop", PGPortRefused: tc.refused}}
					port = "DBTrail's PostgreSQL port"
				} else {
					h = newHarness(t, "percona-xtradb-cluster")
				}
				h.dt.sqlPortOn = tc.word
				code, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
				if code != http.StatusOK {
					t.Fatalf("code %d: %s", code, body)
				}
				d := resp.DBTrail
				if d.Server == nil || d.Copy == nil || d.Copy.State != copyReady {
					t.Fatalf("the harness's server is not recorded with a ready copy: %s", body)
				}
				if !tc.off {
					if d.PortOff || d.PortLine == "" || d.PortRefused != "" || strings.Contains(body, `"port_off"`) {
						t.Fatalf("want the connection line and no port_off: %s", body)
					}
					return
				}
				want := fixture[family]
				if want == "" || !strings.HasPrefix(want, port+" is turned off") || !strings.Contains(want, "run dbtrail port on in the DBTrail pod") {
					t.Fatalf("the fixture's text for %s: %q", family, want)
				}
				if tc.refused != "" {
					want += " " + tc.refused
				}
				if !d.PortOff || d.PortLine != "" || d.PortRefused != want {
					t.Errorf("port_off %v, line %q, port_refused %q; want off, no line and %q", d.PortOff, d.PortLine, d.PortRefused, want)
				}
				if !strings.Contains(body, `"port_off":true`) || strings.Contains(body, `"port_line"`) {
					t.Errorf("the answer: %s", body)
				}
			})
		}
	}
}

// The plugin only reads the port's state: with the port off, a status read
// sends DBTrail nothing but GETs with the monitoring token (the fake records
// anything else as misuse).
func TestStatusPortOffChangesNothing(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	h.dt.sqlPortOn = false
	if code, resp, body := h.status(t, "namespace=ns&instance=db", "tok"); code != http.StatusOK || !resp.DBTrail.PortOff {
		t.Fatalf("code %d: %s", code, body)
	}
	if m := h.dt.misuse.Load(); m != nil {
		t.Errorf("the plugin sent DBTrail a request it must not: %v", m)
	}
}
