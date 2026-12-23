//go:build integration

package main

import (
	"context"
	"net"
	"net/http"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
)

// OpenEverest publishes no database name and DBTrail records another
// database than postgres, the one Turn on chose: the own-login button reads,
// grants and checks there, on a real PostgreSQL. The address the harness
// publishes, db-primary.ns.svc, must resolve to the test server.
func TestIntegrationOwnLoginPostgresChosenDatabase(t *testing.T) {
	root := itServer(t, "OE_TEST_PG", "postgres", "OE_TEST_PG_PASSWORD", "postgres")
	if addrs, err := net.LookupHost("db-primary.ns.svc"); err != nil || !slices.Contains(addrs, root.Host) {
		t.Skipf("db-primary.ns.svc does not resolve to %s: %v %v", root.Host, addrs, err)
	}
	ctx := itContext(t)
	const app, pub = "oe_twodb_app", "oe_twodb_pub"
	appConn, shopConn := *root, *root
	appConn.Database, shopConn.Database = app, "shop"
	dropAll := func() {
		itPGTry(t, root, `DROP DATABASE IF EXISTS `+app+` WITH (FORCE)`)
		itPGTry(t, root, `DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dbtrail_db') THEN EXECUTE 'DROP OWNED BY dbtrail_db'; END IF;
END $$`)
		itPGTry(t, &shopConn, `DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dbtrail_db') THEN EXECUTE 'DROP OWNED BY dbtrail_db'; EXECUTE 'DROP ROLE dbtrail_db'; END IF;
END $$`)
	}
	dropAll()
	t.Cleanup(dropAll)
	itPG(t, root, `DROP TABLE IF EXISTS public.orders`, `CREATE TABLE public.orders (id int PRIMARY KEY)`, `CREATE DATABASE `+app)
	t.Cleanup(func() { itPGTry(t, root, `DROP TABLE IF EXISTS public.orders`) })
	itPG(t, &appConn, `CREATE TABLE public.orders (id int PRIMARY KEY)`, `CREATE PUBLICATION `+pub+` FOR TABLE public.orders`)

	h, oc, _ := ownHarness(t, "provider-cloudnative-pg")
	h.srv.openAdmin, verifyOwnLogin, h.srv.skipCAVerify = openAdmin, verifyLogin, true
	h.ev.conn = map[string]string{"host": "db-primary.ns.svc", "port": root.Port, "username": root.Username, "password": root.Password}
	oc.servers[0]["source_port"], oc.servers[0]["source_database"], oc.servers[0]["source_publication"] = root.Port, app, pub

	code, p, body := h.ownPlan(t)
	if code != http.StatusOK || p.Action != ownCreate || p.Database != app || p.Tables != 1 {
		t.Fatalf("plan: %d %s", code, body)
	}
	itLogPlan(t, "PostgreSQL plan, no published name, "+app, p)
	code, res, body := h.ownApply(t, planBody(p))
	if code != http.StatusOK || res.Login != "new" {
		t.Fatalf("apply: %d %s", code, body)
	}
	// The grant is in app; postgres's table of the same name gets none.
	if !itPGBool(t, ctx, &appConn, `SELECT pg_catalog.has_table_privilege('dbtrail_db', 'public.orders', 'SELECT')`) {
		t.Errorf("dbtrail_db cannot read %s's orders", app)
	}
	if itPGBool(t, ctx, root, `SELECT pg_catalog.has_table_privilege('dbtrail_db', 'public.orders', 'SELECT')`) {
		t.Errorf("dbtrail_db was granted postgres's orders")
	}
}

func itPGBool(t *testing.T, ctx context.Context, conn *connection, q string) bool {
	t.Helper()
	cfg, err := pgConfig(conn, true)
	if err != nil {
		t.Fatal(err)
	}
	pg, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close(ctx)
	var v bool
	if err := pg.QueryRow(ctx, q).Scan(&v); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return v
}
