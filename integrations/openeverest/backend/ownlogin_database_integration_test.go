//go:build integration

package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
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

// Both fixes at once, on the pgBouncer testbed (testdata/pgbouncer-testbed.sh):
// a Percona PostgreSQL instance behind pgBouncer that publishes no database
// name, and DBTrail records another database than postgres. The plugin
// creates the role on the primary, grants in the chosen database and checks
// the role there; the pooler still refuses the role.
//
//	OE_TEST_PGBOUNCER_PUBLISHED  db-pgbouncer.ns.svc:<port>, that pgBouncer
func TestIntegrationOwnLoginBehindPgBouncerChosenDatabase(t *testing.T) {
	published := os.Getenv("OE_TEST_PGBOUNCER_PUBLISHED")
	if published == "" {
		t.Skip("OE_TEST_PGBOUNCER_PUBLISHED is not set")
	}
	host, port, err := net.SplitHostPort(published)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := os.ReadFile(os.Getenv("OE_TEST_CA"))
	if err != nil {
		t.Fatalf("OE_TEST_CA: %v", err)
	}
	root := itServer(t, "OE_TEST_PG", "postgres", "OE_TEST_PG_PASSWORD", "shop")
	ctx := itContext(t)
	const app, pub = "oe_pgb_app", "oe_pgb_pub"
	appConn := *root
	appConn.Database = app
	dropAll := func() {
		itPGTry(t, root, `DROP DATABASE IF EXISTS `+app+` WITH (FORCE)`)
		itPGTry(t, root, itPGDropRole("dbtrail_db"))
	}
	dropAll()
	t.Cleanup(dropAll)
	itPG(t, root, `CREATE TABLE IF NOT EXISTS public.orders (id int PRIMARY KEY)`, `CREATE DATABASE `+app)
	itPG(t, &appConn, `CREATE TABLE public.orders (id int PRIMARY KEY)`, `CREATE PUBLICATION `+pub+` FOR TABLE public.orders`)

	h, oc, _ := ownHarness(t, ownPercona)
	h.srv.openAdmin = openAdmin
	verifyOwnLogin = verifyLogin
	h.srv.skipCAVerify = false
	h.ev.conn = map[string]string{"host": host, "port": port, "username": "postgres", "password": root.Password, "ca.crt": string(ca)}
	h.ev.components = ownPGProxy("pgbouncer", 1)
	oc.servers[0]["source_port"], oc.servers[0]["source_database"], oc.servers[0]["source_publication"] = port, app, pub
	fixedPassword(t, testPassword)

	code, p, body := h.ownPlan(t)
	if code != http.StatusOK || p.Action != ownCreate || p.Database != app || p.Tables != 1 {
		t.Fatalf("plan: %d %s", code, body)
	}
	itLogPlan(t, "PostgreSQL behind pgBouncer, no published name, "+app, p)
	code, res, body := h.ownApply(t, planBody(p))
	t.Logf("click: %d %s", code, body)
	if code != http.StatusOK || res.Login != "new" || !res.Created {
		t.Fatalf("click: %d %s", code, body)
	}
	if len(oc.logins) != 1 || oc.logins[0]["user"] != "dbtrail_db" {
		t.Errorf("DBTrail was sent %v", oc.logins)
	}
	// The grant is in app; shop's table of the same name gets none.
	if !itPGBool(t, ctx, &appConn, `SELECT pg_catalog.has_table_privilege('dbtrail_db', 'public.orders', 'SELECT')`) {
		t.Errorf("dbtrail_db cannot read %s's orders", app)
	}
	if itPGBool(t, ctx, root, `SELECT pg_catalog.has_table_privilege('dbtrail_db', 'public.orders', 'SELECT')`) {
		t.Errorf("dbtrail_db was granted shop's orders")
	}
	// The role logs in on the primary, in app.
	direct := connection{Host: "db-primary.ns.svc", Port: port, Username: "dbtrail_db", Password: testPassword, Database: app, CA: string(ca)}
	if cfg, err := pgConfig(&direct, false); err != nil {
		t.Fatal(err)
	} else if c, err := pgx.ConnectConfig(ctx, cfg); err != nil {
		t.Errorf("the new role on the primary, in %s: %v", app, err)
	} else {
		c.Close(context.Background())
	}
	// The pooler refuses it still. Asked in shop: the testbed puts the
	// operator's pgbouncer.get_auth only in postgres and shop, and a role
	// is the same in every database.
	pooled := connection{Host: host, Port: port, Username: "dbtrail_db", Password: testPassword, Database: "shop", CA: string(ca)}
	cfg, err := pgConfig(&pooled, false)
	if err != nil {
		t.Fatal(err)
	}
	if c, err := pgx.ConnectConfig(ctx, cfg); err == nil {
		c.Close(context.Background())
		t.Error("the new role logged in through the pooler: this pgBouncer does not refuse roles with REPLICATION as the operator's does")
	} else if !strings.Contains(err.Error(), "no such user") {
		t.Errorf("through the pooler: %v", err)
	}
}
