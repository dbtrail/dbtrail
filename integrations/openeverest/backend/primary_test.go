package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"os"
	"strings"
	"testing"
)

// instanceFrom decodes an Instance the way the Everest API sends it.
func instanceFrom(t *testing.T, provider, components string) *instance {
	t.Helper()
	body := `{"spec":{"providerRef":{"name":"` + provider + `"}`
	if components != "" {
		body += `,"components":` + components
	}
	body += `}}`
	var in instance
	if err := json.Unmarshal([]byte(body), &in); err != nil {
		t.Fatalf("an instance with components %s does not decode: %v", components, err)
	}
	return &in
}

func TestPGPrimaryHost(t *testing.T) {
	const pg = "provider-percona-postgresql"
	ref := instanceRef{k8sCluster: "main", namespace: "ns", name: "shop-pg"}
	cases := []struct {
		name, provider, components string
		ref                        *instanceRef
		want                       string
	}{
		{"pgbouncer, one replica", pg, `{"proxy":{"type":"pgbouncer","replicas":1}}`, nil, "shop-pg-primary.ns.svc"},
		{"pgbouncer, three replicas", pg, `{"engine":{"replicas":3},"proxy":{"type":"pgbouncer","replicas":3}}`, nil, "shop-pg-primary.ns.svc"},
		{"type in other case and spaces", pg, `{"proxy":{"type":" PgBouncer ","replicas":1}}`, nil, "shop-pg-primary.ns.svc"},
		{"pgbouncer, zero replicas", pg, `{"proxy":{"type":"pgbouncer","replicas":0}}`, nil, ""},
		{"pgbouncer, negative replicas", pg, `{"proxy":{"type":"pgbouncer","replicas":-1}}`, nil, ""},
		{"pgbouncer, replicas missing", pg, `{"proxy":{"type":"pgbouncer"}}`, nil, "?"},
		{"pgbouncer, replicas null", pg, `{"proxy":{"type":"pgbouncer","replicas":null}}`, nil, "?"},
		{"no proxy block", pg, `{"engine":{"replicas":1}}`, nil, ""},
		{"proxy null", pg, `{"proxy":null}`, nil, ""},
		{"no components", pg, ``, nil, ""},
		{"another proxy type", pg, `{"proxy":{"type":"haproxy","replicas":1}}`, nil, "?"},
		{"empty proxy type", pg, `{"proxy":{"type":"","replicas":1}}`, nil, "?"},
		{"proxy type with pgbouncer inside", pg, `{"proxy":{"type":"pgbouncer-ha","replicas":1}}`, nil, "?"},
		// A shape this plugin does not know turns the derivation off; it
		// must not fail the instance (instanceFrom fails the test if it does).
		{"replicas as a string", pg, `{"proxy":{"type":"pgbouncer","replicas":"1"}}`, nil, "?"},
		{"replicas as a fraction", pg, `{"proxy":{"type":"pgbouncer","replicas":1.5}}`, nil, "?"},
		{"type as a number", pg, `{"proxy":{"type":7,"replicas":1}}`, nil, "?"},
		{"components as a list", pg, `[{"name":"proxy","type":"pgbouncer","replicas":1}]`, nil, "?"},
		{"proxy as a string", pg, `{"proxy":"pgbouncer"}`, nil, "?"},
		// Postgres from another operator names its primary otherwise.
		{"CloudNativePG", "provider-cloudnative-pg", `{"proxy":{"type":"pgbouncer","replicas":1}}`, nil, ""},
		{"MySQL family", "percona-xtradb-cluster", `{"proxy":{"type":"pgbouncer","replicas":1}}`, nil, ""},
		{"MySQL family, its own proxy", "percona-server-mysql", `{"proxy":{"type":"haproxy","replicas":2}}`, nil, ""},
		{"unknown provider", "valkey", `{"proxy":{"type":"pgbouncer","replicas":1}}`, nil, ""},
		// The Service name must be a DNS label: no dots, at most 63 characters.
		{"instance name with a dot", pg, `{"proxy":{"type":"pgbouncer","replicas":1}}`,
			&instanceRef{k8sCluster: "main", namespace: "ns", name: "shop.pg"}, ""},
		{"instance name of 55 characters", pg, `{"proxy":{"type":"pgbouncer","replicas":1}}`,
			&instanceRef{k8sCluster: "main", namespace: "ns", name: strings.Repeat("a", 55)}, strings.Repeat("a", 55) + "-primary.ns.svc"},
		{"instance name of 56 characters", pg, `{"proxy":{"type":"pgbouncer","replicas":1}}`,
			&instanceRef{k8sCluster: "main", namespace: "ns", name: strings.Repeat("a", 56)}, ""},
	}
	for _, tc := range cases {
		r := ref
		if tc.ref != nil {
			r = *tc.ref
		}
		// "?" is unknown: spec.components could not be read.
		got, unknown := pgPrimaryHost(tc.provider, instanceFrom(t, tc.provider, tc.components), r)
		if unknown {
			// Unknown still derives the primary, under the same name guard.
			if want := r.name + "-primary." + r.namespace + ".svc"; got != want {
				t.Errorf("%s: unknown, derived %q, want %q", tc.name, got, want)
			}
			got = "?"
		}
		if got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
	if got, unknown := pgPrimaryHost(pg, nil, ref); got != "" || unknown {
		t.Errorf("no instance: got %q, %v", got, unknown)
	}
}

// A components block the plugin cannot read turns the derivation off, and
// the log says so; a block it reads says nothing.
func TestPGPrimaryHostLogsUnreadableComponents(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	ref := instanceRef{k8sCluster: "main", namespace: "ns", name: "db"}
	const pg = "provider-percona-postgresql"
	pgPrimaryHost(pg, instanceFrom(t, pg, `{"proxy":{"type":"pgbouncer","replicas":0}}`), ref)
	pgPrimaryHost(pg, instanceFrom(t, pg, `{"engine":{"replicas":1}}`), ref)
	if buf.Len() != 0 {
		t.Fatalf("logged for a block it reads: %s", buf.String())
	}
	if got, unknown := pgPrimaryHost(pg, instanceFrom(t, pg, `{"proxy":{"type":"pgbouncer","replicas":"1"}}`), ref); got != "db-primary.ns.svc" || !unknown {
		t.Fatalf("derived %q (unknown %v) from an unreadable block", got, unknown)
	}
	// The name guard holds when unknown too.
	long := instanceRef{k8sCluster: "main", namespace: "ns", name: strings.Repeat("a", 56)}
	if got, unknown := pgPrimaryHost(pg, instanceFrom(t, pg, `{"proxy":{"type":"pgbouncer","replicas":"1"}}`), long); got != "" || !unknown {
		t.Fatalf("long name, unknown: %q %v", got, unknown)
	}
	if !strings.Contains(buf.String(), "spec.components not read") {
		t.Fatalf("nothing logged for an unreadable block: %q", buf.String())
	}
}

// pgHarness is a Percona PostgreSQL instance db in ns whose published host is
// its pgBouncer pooler, as OpenEverest publishes it with the proxy on.
func pgHarness(t *testing.T, components any) *harness {
	t.Helper()
	h := newHarness(t, "provider-percona-postgresql")
	h.srv.family = familyPostgres
	h.srv.namespace = "dbtrail"
	h.ev.components = components
	h.ev.conn = map[string]string{"host": "db-pgbouncer.ns.svc", "port": "5432", "username": "postgres", "password": "pw-long-enough", "database": "shop", "ca.crt": "published-ca"}
	h.dt.servers = nil
	return h
}

var pgbouncerOn = map[string]any{"engine": map[string]any{"replicas": 1}, "proxy": map[string]any{"type": "pgbouncer", "replicas": 1}}

func TestStatusPGPoolerFindsPrimary(t *testing.T) {
	cases := []struct {
		name, host, port string
		dbtrailNS        string
		registered       bool
		ambiguous        bool
	}{
		{"primary, .svc", "db-primary.ns.svc", "5432", "dbtrail", true, false},
		{"primary, port left out", "db-primary.ns.svc", "", "dbtrail", true, false},
		{"primary, cluster domain", "db-primary.ns.svc.cluster.local", "5432", "dbtrail", true, false},
		{"primary, namespace only", "db-primary.ns", "5432", "dbtrail", true, false},
		{"primary, other case and trailing dot", "DB-Primary.NS.svc.", "5432", "dbtrail", true, false},
		{"primary, short name in DBTrail's namespace = the instance's", "db-primary", "5432", "ns", true, false},
		{"primary, short name in another namespace", "db-primary", "5432", "dbtrail", false, false},
		{"primary, short name, DBTrail's namespace unknown", "db-primary", "5432", "", true, true},
		{"primary, other port", "db-primary.ns.svc", "6432", "dbtrail", false, false},
		{"primary of another namespace", "db-primary.other.svc", "5432", "dbtrail", false, false},
		{"replicas, not the primary", "db-replicas.ns.svc", "5432", "dbtrail", false, false},
		{"the pooler, as published", "db-pgbouncer.ns.svc.cluster.local", "5432", "dbtrail", true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := pgHarness(t, pgbouncerOn)
			h.srv.namespace = tc.dbtrailNS
			h.dt.servers = []dbtrailServer{{ID: "x", Name: "shop", HasSource: true, SourceHost: tc.host, SourcePort: tc.port}}
			code, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
			if code != 200 {
				t.Fatalf("code %d: %s", code, body)
			}
			d := resp.DBTrail
			if d.Registered != tc.registered || d.Ambiguous != tc.ambiguous {
				t.Fatalf("registered %v ambiguous %v, want %v %v: %+v", d.Registered, d.Ambiguous, tc.registered, tc.ambiguous, d)
			}
			if tc.registered && !tc.ambiguous && (d.Server == nil || d.Server.Name != "shop" || d.Server.State != "running") {
				t.Fatalf("server: %+v", d)
			}
			if tc.ambiguous && strings.Join(d.Candidates, ",") != "shop" {
				t.Fatalf("candidates: %+v", d)
			}
			if d.Address != "db-pgbouncer.ns.svc:5432" || d.PrimaryAddress != "db-primary.ns.svc:5432" {
				t.Fatalf("addresses: %q, %q", d.Address, d.PrimaryAddress)
			}
		})
	}
}

// The settings are still checked through the host OpenEverest publishes.
func TestStatusPGPoolerChecksPublishedHost(t *testing.T) {
	h := pgHarness(t, pgbouncerOn)
	var probed string
	h.srv.probePostgres = func(_ context.Context, c *connection, _ string, _ bool) (pgProbe, error) {
		probed = c.Host
		return pgProbe{vars: goodPG(), pubExists: true, pubTables: 1}, nil
	}
	h.status(t, "namespace=ns&instance=db", "tok")
	if probed != "db-pgbouncer.ns.svc" {
		t.Fatalf("settings read from %q, want the published host", probed)
	}
}

func TestStatusPGPoolerNoDerivation(t *testing.T) {
	cases := []struct {
		name       string
		provider   string
		family     string
		components any
	}{
		{"proxy with zero replicas", "provider-percona-postgresql", familyPostgres, map[string]any{"proxy": map[string]any{"type": "pgbouncer", "replicas": 0}}},
		{"no proxy block", "provider-percona-postgresql", familyPostgres, map[string]any{"engine": map[string]any{"replicas": 1}}},
		{"no components", "provider-percona-postgresql", familyPostgres, nil},
		{"proxy of another type", "provider-percona-postgresql", familyPostgres, map[string]any{"proxy": map[string]any{"type": "haproxy", "replicas": 1}}},
		{"replicas as a string", "provider-percona-postgresql", familyPostgres, map[string]any{"proxy": map[string]any{"type": "pgbouncer", "replicas": "1"}}},
		{"components as a list", "provider-percona-postgresql", familyPostgres, []any{map[string]any{"type": "pgbouncer", "replicas": 1}}},
		{"CloudNativePG", "provider-cloudnative-pg", familyPostgres, pgbouncerOn},
		{"MySQL", "percona-xtradb-cluster", familyMySQL, pgbouncerOn},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := pgHarness(t, tc.components)
			h.ev.provider = tc.provider
			h.srv.family = tc.family
			port := defaultPort(tc.family)
			h.ev.conn["port"] = port
			h.dt.servers = []dbtrailServer{{ID: "x", Name: "shop", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: port}}
			code, resp, body := h.status(t, "namespace=ns&instance=db", "tok")
			if code != 200 {
				t.Fatalf("code %d: %s", code, body)
			}
			if !resp.Capture.Checked {
				t.Fatalf("the settings were not checked: %+v", resp.Capture)
			}
			if d := resp.DBTrail; d.Registered || d.PrimaryAddress != "" || d.Address != "db-pgbouncer.ns.svc:"+port {
				t.Fatalf("matched by a derived primary: %+v", d)
			}
		})
	}
}

// One server saved with the pooler's address and another with the
// primary's: which one records the database is not known.
func TestStatusPGPoolerAndPrimaryAmbiguous(t *testing.T) {
	h := pgHarness(t, pgbouncerOn)
	h.dt.servers = []dbtrailServer{
		{ID: "a", Name: "by-pooler", HasSource: true, SourceHost: "db-pgbouncer.ns.svc", SourcePort: "5432"},
		{ID: "b", Name: "by-primary", HasSource: true, SourceHost: "db-primary.ns.svc.cluster.local", SourcePort: "5432"},
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	d := resp.DBTrail
	if !d.Registered || !d.Ambiguous || d.Server != nil || d.PortLine != "" || strings.Join(d.Candidates, ",") != "by-pooler,by-primary" {
		t.Fatalf("pooler and primary: %+v", d)
	}
}

// Capture is per database, through the primary too.
func TestStatusPGPrimaryNarrowsByDatabase(t *testing.T) {
	h := pgHarness(t, pgbouncerOn)
	h.dt.servers = []dbtrailServer{
		{ID: "o", Name: "billing", HasSource: true, SourceHost: "db-primary.ns.svc", SourceDatabase: "billing"},
		{ID: "s", Name: "shop", HasSource: true, SourceHost: "db-primary.ns.svc", SourceDatabase: "shop"},
	}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; d.Ambiguous || d.Server == nil || d.Server.Name != "shop" {
		t.Fatalf("narrowed by database: %+v", d)
	}
	h.dt.servers = h.dt.servers[:1]
	_, resp, _ = h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; d.Registered || d.PrimaryAddress != "db-primary.ns.svc:5432" {
		t.Fatalf("another database only: %+v", d)
	}
}

// When OpenEverest already publishes the primary, nothing is derived: the
// one server is not counted twice, and the tab does not tell the primary
// apart from a pooler.
func TestStatusPGPublishedHostIsPrimary(t *testing.T) {
	h := pgHarness(t, pgbouncerOn)
	h.ev.conn["host"] = "db-primary.ns.svc.cluster.local"
	h.dt.servers = []dbtrailServer{{ID: "x", Name: "shop", HasSource: true, SourceHost: "db-primary.ns.svc"}}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; d.Ambiguous || d.Server == nil || d.Server.Name != "shop" || d.PrimaryAddress != "" {
		t.Fatalf("published primary: %+v", d)
	}
}

// A server saved with a bare name, DBTrail's namespace unknown, is compared
// by its first label, so it can match both the published host and the
// primary. It is one candidate, not two.
func TestStatusPGOneServerMatchesBoth(t *testing.T) {
	h := pgHarness(t, pgbouncerOn)
	h.srv.namespace = ""
	h.ev.conn["host"] = "db-primary.elsewhere.svc"
	h.dt.servers = []dbtrailServer{{ID: "x", Name: "shop", HasSource: true, SourceHost: "db-primary"}}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	if d := resp.DBTrail; !d.Ambiguous || strings.Join(d.Candidates, ",") != "shop" {
		t.Fatalf("one server, both hosts: %+v", d)
	}
}

func TestStatusPGPoolerNotRecorded(t *testing.T) {
	h := pgHarness(t, pgbouncerOn)
	h.dt.servers = []dbtrailServer{{ID: "x", Name: "elsewhere", HasSource: true, SourceHost: "other-primary.ns.svc"}}
	_, resp, _ := h.status(t, "namespace=ns&instance=db", "tok")
	d := resp.DBTrail
	if d.Registered || d.Server != nil || d.Error != "" {
		t.Fatalf("dbtrail: %+v", d)
	}
	if d.Address != "db-pgbouncer.ns.svc:5432" || d.PrimaryAddress != "db-primary.ns.svc:5432" {
		t.Fatalf("addresses: %q, %q", d.Address, d.PrimaryAddress)
	}
}
