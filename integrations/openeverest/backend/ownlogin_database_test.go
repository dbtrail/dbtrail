package main

import (
	"net/http"
	"slices"
	"strings"
	"testing"
)

// OpenEverest publishes no database name and Turn on chose app: the session
// that reads and grants, and the new role's check, go to app, the database
// DBTrail records, never to postgres.
func TestOwnLoginPostgresChosenDatabase(t *testing.T) {
	h, oc, fa := ownHarness(t, "provider-cloudnative-pg")
	fixedPassword(t, "Gen3rated-pass.word_abcdefghij")
	delete(h.ev.conn, "database")
	oc.servers[0]["source_database"] = "app"
	fa.facts.database = "app"
	code, p, body := h.ownPlan(t)
	if code != http.StatusOK || p.Action != ownCreate || p.Database != "app" {
		t.Fatalf("plan: %d %s", code, body)
	}
	if fa.openConn.Database != "app" {
		t.Errorf("the plan's session went to %q", fa.openConn.Database)
	}
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Login != "new" {
		t.Fatalf("apply: %d %s", code, body)
	}
	if fa.openConn.Database != "app" || fa.verifyConn.Database != "app" {
		t.Errorf("session %q, check %q", fa.openConn.Database, fa.verifyConn.Database)
	}
	if h.ev.conn["database"] != "" {
		t.Errorf("the published connection was changed: %v", h.ev.conn)
	}
}

// A published name is used as it is: no database is taken from DBTrail.
func TestOwnLoginPostgresPublishedDatabase(t *testing.T) {
	h, _, fa := ownHarness(t, "provider-cloudnative-pg")
	code, _, body := h.ownPlan(t)
	if code != http.StatusOK || fa.openConn.Database != "shop" {
		t.Fatalf("plan: %d %s, session %q", code, body, fa.openConn.Database)
	}
}

// The database the session reads is not the one DBTrail records (a server
// changed between the two reads): nothing is granted.
func TestBuildOwnPlanPostgresOtherDatabase(t *testing.T) {
	in := pgPlanInput()
	in.facts.database = "postgres"
	p := buildOwnPlan(in)
	if p.Action != ownRefused || len(p.Statements) != 0 ||
		!strings.Contains(p.Reason, `the plugin read the database "postgres", but DBTrail records "shop" on this server, so it grants nothing`) {
		t.Errorf("%+v", p)
	}
	t.Log(p.Reason)
	// Same name: planned as before.
	in.facts.database = "shop"
	if p := buildOwnPlan(in); p.Action != ownCreate {
		t.Errorf("%+v", p)
	}
}

// Percona PostgreSQL behind pgBouncer, no database name published, app
// chosen at Turn on: every session goes to the primary AND to app. The host
// comes from the instance, the database from the saved server; both land on
// the one connection the plan, the click and the role's check use.
func TestOwnLoginPostgresPrimaryChosenDatabase(t *testing.T) {
	for _, tc := range []struct {
		name, saved string
		code        int
	}{
		{"saved with the primary", "db-primary.ns.svc", http.StatusOK},
		// The guard against a server saved with the pooler's address still
		// holds with the database taken from that server.
		{"saved with the published address", "db-pgbouncer.ns.svc", http.StatusConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, oc, fa := ownHarness(t, ownPercona)
			fixedPassword(t, testPassword)
			h.ev.conn["host"] = "db-pgbouncer.ns.svc"
			delete(h.ev.conn, "database")
			h.ev.components = ownPGProxy("pgbouncer", 1)
			oc.servers[0]["source_host"] = tc.saved
			oc.servers[0]["source_database"] = "app"
			fa.facts.database = "app"

			code, p, body := h.ownPlan(t)
			if tc.code != http.StatusOK {
				if code != tc.code || !strings.Contains(body, "records this database from db-pgbouncer.ns.svc, the address OpenEverest publishes") {
					t.Fatalf("plan: %d %s", code, body)
				}
				if slices.Contains(fa.seen(), "inspect") || len(fa.executed) != 0 || len(oc.logins) != 0 {
					t.Errorf("a refused plan read or changed something: %v", fa.seen())
				}
				return
			}
			if code != http.StatusOK || p.Action != ownCreate || p.Database != "app" {
				t.Fatalf("plan: %d %s", code, body)
			}
			if o := fa.openConn; o.Host != "db-primary.ns.svc" || o.Database != "app" {
				t.Errorf("the plan logged in to %s/%s, want db-primary.ns.svc/app", o.Host, o.Database)
			}
			fa.openConn = connection{}
			code, res, body := h.ownApply(t, planBody(p))
			if code != http.StatusOK || res.Login != "new" {
				t.Fatalf("click: %d %s", code, body)
			}
			o, v := fa.openConn, fa.verifyConn
			if o.Host != "db-primary.ns.svc" || o.Database != "app" || v.Host != "db-primary.ns.svc" || v.Database != "app" {
				t.Errorf("the click logged in to %s/%s and checked the role on %s/%s, want db-primary.ns.svc/app for both", o.Host, o.Database, v.Host, v.Database)
			}
			if h.ev.conn["host"] != "db-pgbouncer.ns.svc" || h.ev.conn["database"] != "" {
				t.Errorf("the published connection was changed: %v", h.ev.conn)
			}
		})
	}
}

// No published database name: the first read of DBTrail's server decides
// whether a session opens at all. A refusal there opens none, for the plan
// and for the click.
func TestOwnLoginPostgresNoSavedDatabase(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(oc *ownCore)
		says  string
	}{
		{"two servers may record it", func(oc *ownCore) {
			two := map[string]any{}
			for k, v := range oc.servers[0] {
				two[k] = v
			}
			two["id"], two["name"] = "srv2", "db2.ns"
			oc.servers = append(oc.servers, two)
		}, "more than one DBTrail server may record this database (db.ns, db2.ns), so the plugin changed nothing"},
		{"not recorded", func(oc *ownCore) { oc.servers = nil }, "DBTrail does not record this database yet: press Turn on DBTrail first"},
		{"no database saved", func(oc *ownCore) { oc.servers[0]["source_database"] = "" },
			"DBTrail's server db.ns does not say which database it records, and OpenEverest publishes no database name, so the plugin does not know where to grant and changed nothing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, oc, fa := ownHarness(t, ownPercona)
			delete(h.ev.conn, "database")
			tc.setup(oc)
			if code, _, body := h.ownPlan(t); code != http.StatusConflict || !strings.Contains(body, tc.says) {
				t.Errorf("plan: %d %s", code, body)
			}
			if code, _, body := h.ownApply(t, `{"plan":"any"}`); code != http.StatusConflict || !strings.Contains(body, tc.says) {
				t.Errorf("click: %d %s", code, body)
			}
			if seen := fa.seen(); len(seen) != 0 || len(fa.executed) != 0 || len(oc.logins) != 0 {
				t.Errorf("a session was opened or something changed: %v, %d statements, %d logins", seen, len(fa.executed), len(oc.logins))
			}
		})
	}
}
