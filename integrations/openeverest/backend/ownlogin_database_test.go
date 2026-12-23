package main

import (
	"net/http"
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
