package main

// Where the own-login button logs in on PostgreSQL: the primary DBTrail
// records from, never a pgBouncer pooler, for the plan and for the click.

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
)

func ownPGProxy(typ string, replicas any) map[string]any {
	return map[string]any{"proxy": map[string]any{"type": typ, "replicas": replicas}}
}

const (
	ownPercona       = "provider-percona-postgresql"
	ownCloudNative   = "provider-cloudnative-pg"
	ownCannotTell    = "the plugin cannot tell this database's primary from a connection pooler, so the plugin creates no login for it"
	ownNoPrimaryName = "this database runs behind pgBouncer, and the name of its primary's Service"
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
		// orphan: the role exists with this plugin's mark, so the plan
		// replaces it.
		orphan bool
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
			components: ownPGProxy("pgbouncer", 1), code: http.StatusUnprocessableEntity, says: "the plugin knows the address of the primary behind it only on Percona PostgreSQL"},
		{name: "CloudNativePG with another proxy", provider: ownCloudNative, published: "db-x.ns.svc", saved: "db-rw.ns.svc",
			components: ownPGProxy("pgcat", 1), code: http.StatusUnprocessableEntity, says: ownCannotTell},
		{name: "CloudNativePG, components not readable", provider: ownCloudNative, published: "db-rw.ns.svc", saved: "db-rw.ns.svc",
			components: "text", code: http.StatusUnprocessableEntity, says: ownCannotTell},
		{name: "CloudNativePG, replicas not readable", provider: ownCloudNative, published: "db-rw.ns.svc", saved: "db-rw.ns.svc",
			components: ownPGProxy("pgbouncer", "two"), code: http.StatusUnprocessableEntity, says: ownCannotTell},
		{name: "says no proxy and publishes one", provider: ownPercona, published: "db-pgbouncer.ns.svc", saved: "db-pgbouncer.ns.svc",
			components: ownPGProxy("pgbouncer", 0), code: http.StatusUnprocessableEntity, says: "which looks like a pgBouncer pooler, so the plugin creates no login for it"},
		{name: "a pooler's address in another namespace", provider: ownPercona, published: "db-pgbouncer.other-ns", saved: "db-pgbouncer.other-ns",
			code: http.StatusUnprocessableEntity, says: "which looks like a pgBouncer pooler, so the plugin creates no login for it"},
		{name: "a pooler's address outside the cluster's names", provider: ownPercona, published: "DB-PgBouncer.ns.svc.other.internal", saved: "db-pgbouncer.ns.svc.other.internal",
			code: http.StatusUnprocessableEntity, says: "which looks like a pgBouncer pooler, so the plugin creates no login for it"},
		{name: "DBTrail saved with the published address", provider: ownPercona, published: "db-pgbouncer.ns.svc", saved: "db-pgbouncer.ns.svc",
			components: ownPGProxy("pgbouncer", 1), code: http.StatusConflict,
			says: "the DBTrail server db.ns records this database from db-pgbouncer.ns.svc, the address OpenEverest publishes, and not from its primary, db-primary.ns.svc, " +
				"where the plugin creates the role and checks it, so the plugin changed nothing. Point the server at the primary with this in the DBTrail pod, then press the button again:\n\n  dbtrail server edit --host=db-primary.ns.svc db.ns\n\n" +
				"If DBTrail's PostgreSQL port forwards this server's queries with the account DBTrail captures with, the edit turns that off"},
		// #3761 hit before an upgrade: the role the old click left behind,
		// with this plugin's mark, is replaced on the primary.
		{name: "the role an earlier click left behind", provider: ownPercona, published: "db-pgbouncer.ns.svc", saved: "db-primary.ns.svc",
			components: ownPGProxy("pgbouncer", 1), orphan: true, want: "db-primary.ns.svc", code: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, oc, fa := ownHarness(t, tc.provider)
			h.ev.conn["host"] = tc.published
			h.ev.components = tc.components
			oc.registrationCore.servers[0]["source_host"] = tc.saved
			fixedPassword(t, testPassword)
			if tc.orphan {
				fa.facts.exists, fa.facts.owner, fa.facts.mayAlter = true, ownerOf(ownRef), true
			}

			code, p, body := h.ownPlan(t)
			if tc.code != http.StatusOK {
				if code != tc.code || !strings.Contains(errorOf(t, body), tc.says) {
					t.Fatalf("plan: %d %s", code, body)
				}
				// The click is refused the same way, before its hash is
				// even compared.
				if code, _, body := h.ownApply(t, `{"plan":"any"}`); code != tc.code || !strings.Contains(errorOf(t, body), tc.says) {
					t.Errorf("click: %d %s", code, body)
				}
				seen := fa.seen()
				if slices.Contains(seen, "inspect") || len(fa.executed) != 0 || len(oc.logins) != 0 {
					t.Errorf("a refused click read or changed something: %v, %d statements, %d logins", seen, len(fa.executed), len(oc.logins))
				}
				if tc.code == http.StatusUnprocessableEntity && len(seen) != 0 {
					t.Errorf("logged in to the database before refusing: %v", seen)
				}
				if tc.code == http.StatusUnprocessableEntity && !strings.Contains(body, "DBTrail's login on a database\\\" in the plugin's README") {
					t.Errorf("no way out in the refusal: %s", body)
				}
				if strings.Contains(body, "MySQL") {
					t.Errorf("a PostgreSQL answer names MySQL: %s", body)
				}
				return
			}
			wantAction := ownCreate
			if tc.orphan {
				wantAction = ownRotate
			}
			if code != http.StatusOK || p.Action != wantAction {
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
		{"primary name too long", ownPercona, familyPostgres, strings.Repeat("a", 56), bouncer, "x-pgbouncer.ns.svc", "", ownNoPrimaryName},
		{"primary name not a label", ownPercona, familyPostgres, "Db", bouncer, "db-pgbouncer.ns.svc", "", ownNoPrimaryName},
		{"longest primary name", ownPercona, familyPostgres, strings.Repeat("a", 55), bouncer, "x.ns.svc", strings.Repeat("a", 55) + "-primary.ns.svc", ""},
		{"no pooler, spaces and case", ownPercona, familyPostgres, "db", "", " DB-PgBouncer.NS.svc. ", "", "looks like a pgBouncer pooler"},
		{"no pooler, an address", ownPercona, familyPostgres, "db", "", "10.0.0.7", "10.0.0.7", ""},
		{"no pooler, another namespace", ownPercona, familyPostgres, "db", "", "db-pgbouncer.other-ns", "", "looks like a pgBouncer pooler"},
		{"no pooler, another domain", ownPercona, familyPostgres, "db", "", " DB-PgBouncer.ns.svc.other.internal. ", "", "looks like a pgBouncer pooler"},
		{"no pooler, a name ending like the pooler", ownPercona, familyPostgres, "db", "", "db-pgbouncer-ha.ns.svc.other.internal", "db-pgbouncer-ha.ns.svc.other.internal", ""},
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

// A failed login to a derived primary names it and where it comes from: the
// user saw only the published address. On the published host it says
// nothing of a primary.
func TestOwnLoginPrimaryOpenError(t *testing.T) {
	for _, tc := range []struct {
		name, published string
		components      any
		says, not       string
	}{
		{"the derived primary", "db-pgbouncer.ns.svc", ownPGProxy("pgbouncer", 1),
			"the plugin could not log in to the database on its primary, db-primary.ns.svc, which the plugin derives from the address OpenEverest publishes (db-pgbouncer.ns.svc) as postgres, the account OpenEverest publishes: dial tcp: connection refused. " +
				"To give DBTrail a login of its own by hand, follow \\\"DBTrail's login on a database\\\" in the plugin's README", ""},
		{"the published host", "db-primary.ns.svc", nil,
			"the plugin could not log in to the database as postgres, the account OpenEverest publishes: dial tcp: connection refused\"}", "by hand"},
	} {
		h, _, fa := ownHarness(t, ownPercona)
		h.ev.conn["host"] = tc.published
		h.ev.components = tc.components
		fa.openErr = errors.New("dial tcp: connection refused")
		code, _, body := h.ownPlan(t)
		if code != http.StatusBadGateway || !strings.Contains(body, tc.says) || (tc.not != "" && strings.Contains(body, tc.not)) {
			t.Errorf("%s: %d %s", tc.name, code, body)
		}
	}
}
