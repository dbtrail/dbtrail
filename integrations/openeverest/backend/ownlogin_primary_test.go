package main

// Where the own-login button logs in on PostgreSQL: the primary DBTrail
// records from, never a pgBouncer pooler, for the plan and for the click.

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
)

func ownPGProxy(typ string, replicas any) map[string]any {
	return map[string]any{"proxy": map[string]any{"type": typ, "replicas": replicas}}
}

const (
	ownPercona     = "provider-percona-postgresql"
	ownCloudNative = "provider-cloudnative-pg"
	ownCannotTell  = "the plugin cannot tell this database's primary from a connection pooler, so it creates no login for it"
)

func TestOwnLoginPostgresHost(t *testing.T) {
	for _, tc := range []struct {
		name, provider, published, saved string
		components                       any
		// want is the host of every session; with code other than 200, the
		// click is refused with says and nothing is changed.
		want string
		code int
		says string
	}{
		{name: "Percona with pgBouncer", provider: ownPercona, published: "db-pgbouncer.ns.svc", saved: "db-primary.ns.svc",
			components: ownPGProxy("pgbouncer", 1), want: "db-primary.ns.svc", code: http.StatusOK},
		{name: "two pgBouncer replicas, saved with the cluster domain", provider: ownPercona, published: "db-pgbouncer.ns.svc",
			saved: "db-primary.ns.svc.cluster.local", components: ownPGProxy("pgbouncer", 2), want: "db-primary.ns.svc", code: http.StatusOK},
		{name: "published in upper case", provider: ownPercona, published: "DB-PgBouncer.NS.svc", saved: "db-primary.ns.svc",
			components: ownPGProxy("PgBouncer", 1), want: "db-primary.ns.svc", code: http.StatusOK},
		{name: "Percona without pgBouncer", provider: ownPercona, published: "db-ha.ns.svc", saved: "db-ha.ns.svc",
			want: "db-ha.ns.svc", code: http.StatusOK},
		{name: "pgBouncer with no replicas", provider: ownPercona, published: "db-ha.ns.svc", saved: "db-ha.ns.svc",
			components: ownPGProxy("pgbouncer", 0), want: "db-ha.ns.svc", code: http.StatusOK},
		{name: "CloudNativePG", provider: ownCloudNative, published: "db-rw.ns.svc", saved: "db-rw.ns.svc",
			want: "db-rw.ns.svc", code: http.StatusOK},

		{name: "components not readable", provider: ownPercona, published: "db-pgbouncer.ns.svc", saved: "db-primary.ns.svc",
			components: "text", code: http.StatusUnprocessableEntity, says: ownCannotTell},
		{name: "components not readable, the primary published", provider: ownPercona, published: "db-primary.ns.svc", saved: "db-primary.ns.svc",
			components: "text", code: http.StatusUnprocessableEntity, says: ownCannotTell},
		{name: "another proxy", provider: ownPercona, published: "db-x.ns.svc", saved: "db-primary.ns.svc",
			components: ownPGProxy("pgcat", 1), code: http.StatusUnprocessableEntity, says: ownCannotTell},
		{name: "CloudNativePG with a pooler", provider: ownCloudNative, published: "db-pooler.ns.svc", saved: "db-rw.ns.svc",
			components: ownPGProxy("pgbouncer", 1), code: http.StatusUnprocessableEntity, says: ownCannotTell},
		{name: "says no proxy and publishes one", provider: ownPercona, published: "db-pgbouncer.ns.svc", saved: "db-pgbouncer.ns.svc",
			components: ownPGProxy("pgbouncer", 0), code: http.StatusUnprocessableEntity, says: "which looks like a pgBouncer pooler, so the plugin creates no login for it"},
		{name: "DBTrail saved with the pooler", provider: ownPercona, published: "db-pgbouncer.ns.svc", saved: "db-pgbouncer.ns.svc",
			components: ownPGProxy("pgbouncer", 1), code: http.StatusConflict,
			says: "the DBTrail server db.ns records this database through db-pgbouncer.ns.svc, a connection pooler, and not from its primary db-primary.ns.svc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, oc, fa := ownHarness(t, tc.provider)
			h.ev.conn["host"] = tc.published
			h.ev.components = tc.components
			oc.registrationCore.servers[0]["source_host"] = tc.saved
			fixedPassword(t, testPassword)

			code, p, body := h.ownPlan(t)
			if tc.code != http.StatusOK {
				if code != tc.code || !strings.Contains(body, tc.says) {
					t.Fatalf("plan: %d %s", code, body)
				}
				// The click is refused the same way, before its hash is
				// even compared.
				if code, _, body := h.ownApply(t, `{"plan":"any"}`); code != tc.code || !strings.Contains(body, tc.says) {
					t.Errorf("click: %d %s", code, body)
				}
				seen := fa.seen()
				if slices.Contains(seen, "inspect") || len(fa.executed) != 0 || len(oc.logins) != 0 {
					t.Errorf("a refused click read or changed something: %v, %d statements, %d logins", seen, len(fa.executed), len(oc.logins))
				}
				if tc.code == http.StatusUnprocessableEntity && len(seen) != 0 {
					t.Errorf("logged in to the database before refusing: %v", seen)
				}
				if strings.Contains(body, "MySQL") {
					t.Errorf("a PostgreSQL answer names MySQL: %s", body)
				}
				return
			}
			if code != http.StatusOK || p.Action != ownCreate {
				t.Fatalf("plan: %d %s", code, body)
			}
			if fa.openConn.Host != tc.want {
				t.Errorf("the plan logged in to %q, want %q", fa.openConn.Host, tc.want)
			}
			fa.openConn = connection{}
			code, res, body := h.ownApply(t, planBody(p))
			if code != http.StatusOK || res.Login != "new" {
				t.Fatalf("click: %d %s", code, body)
			}
			o, v := fa.openConn, fa.verifyConn
			if o.Host != tc.want || v.Host != tc.want {
				t.Errorf("the click logged in to %q and checked the role on %q, want %q", o.Host, v.Host, tc.want)
			}
			if o.Port != "5432" || v.Port != "5432" || o.Username != "postgres" || o.Password != "pg-secret-pw" || v.Username != p.Account ||
				o.CA != "published-ca" || v.CA != "published-ca" || o.Database != "shop" || v.Database != "shop" {
				t.Errorf("the sessions changed more than the host: %+v / %+v", o, v)
			}
			if len(oc.logins) != 1 {
				t.Errorf("DBTrail was sent %d logins", len(oc.logins))
			}
		})
	}
}

// MySQL and MariaDB keep the published host, whatever the instance's
// components say.
func TestOwnLoginMySQLHostUnchanged(t *testing.T) {
	for _, components := range []any{nil, ownPGProxy("haproxy", 2), "text"} {
		h, _, fa := ownHarness(t, "percona-xtradb-cluster")
		h.ev.components = components
		fixedPassword(t, testPassword)
		_, p, body := h.ownPlan(t)
		if p.Action != ownCreate {
			t.Fatalf("%v: plan %s", components, body)
		}
		if code, _, body := h.ownApply(t, planBody(p)); code != http.StatusOK {
			t.Fatalf("%v: click %d %s", components, code, body)
		}
		if want := h.ev.conn["host"]; want != "db-haproxy.ns.svc.cluster.local" || fa.openConn.Host != want || fa.verifyConn.Host != want {
			t.Errorf("%v: logged in to %q and %q", components, fa.openConn.Host, fa.verifyConn.Host)
		}
	}
}

// ownLoginHost on what the harness cannot publish: an instance whose
// primary's Service has no name, spaces and case in the published host.
func TestOwnLoginHost(t *testing.T) {
	spec := func(components string) *instance {
		var in instance
		if components != "" {
			if err := json.Unmarshal([]byte(`{"spec":{"components":`+components+`}}`), &in); err != nil {
				t.Fatal(err)
			}
		}
		return &in
	}
	bouncer := `{"proxy":{"type":"pgbouncer","replicas":1}}`
	for _, tc := range []struct {
		name, provider, family, instance, components, published string
		want, refusal                                           string
	}{
		{"primary name too long", ownPercona, familyPostgres, strings.Repeat("a", 56), bouncer, "x-pgbouncer.ns.svc", "", ownCannotTell},
		{"primary name not a label", ownPercona, familyPostgres, "Db", bouncer, "db-pgbouncer.ns.svc", "", ownCannotTell},
		{"longest primary name", ownPercona, familyPostgres, strings.Repeat("a", 55), bouncer, "x.ns.svc", strings.Repeat("a", 55) + "-primary.ns.svc", ""},
		{"no pooler, spaces and case", ownPercona, familyPostgres, "db", "", " DB-PgBouncer.NS.svc. ", "", "looks like a pgBouncer pooler"},
		{"no pooler, an address", ownPercona, familyPostgres, "db", "", "10.0.0.7", "10.0.0.7", ""},
		{"a database named like the pooler", ownPercona, familyPostgres, "db-pgbouncer", bouncer, "db-pgbouncer-pgbouncer.ns.svc", "db-pgbouncer-primary.ns.svc", ""},
		{"MySQL with a pgBouncer in its components", "percona-xtradb-cluster", familyMySQL, "db", bouncer, "db-pgbouncer.ns.svc", "db-pgbouncer.ns.svc", ""},
		{"MySQL, components not readable", "percona-xtradb-cluster", familyMySQL, "db", `"text"`, "db-haproxy.ns.svc", "db-haproxy.ns.svc", ""},
	} {
		ref := instanceRef{k8sCluster: "main", namespace: "ns", name: tc.instance}
		host, refusal := ownLoginHost(tc.provider, tc.family, spec(tc.components), ref, &connection{Host: tc.published, Port: "5432"})
		if host != tc.want || (tc.refusal == "") != (refusal == "") || !strings.Contains(refusal, tc.refusal) {
			t.Errorf("%s: %q, %q", tc.name, host, refusal)
		}
	}
}
