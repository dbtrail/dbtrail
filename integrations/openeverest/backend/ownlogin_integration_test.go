//go:build integration

package main

// The own-login button against real servers. Each test runs when its
// variable names a server, host:port, reached over TLS:
//
//	OE_TEST_MYSQL       MySQL 8.0.21 or later, root / OE_TEST_MYSQL_PASSWORD
//	OE_TEST_MYSQL_OLD   MySQL before 8.0.21, root / OE_TEST_MYSQL_PASSWORD
//	OE_TEST_MARIADB     MariaDB, root / OE_TEST_MYSQL_PASSWORD
//	OE_TEST_PG          PostgreSQL 16, postgres / OE_TEST_PG_PASSWORD, database shop
//
// OE_TEST_CA, when set, is the file of the CA that signed the servers'
// certificates: the PostgreSQL test then also logs in verifying it.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func itServer(t *testing.T, env, user, pwEnv, database string) *connection {
	t.Helper()
	addr := os.Getenv(env)
	if addr == "" {
		t.Skip(env + " is not set")
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	return &connection{Host: host, Port: port, Username: user, Password: os.Getenv(pwEnv), Database: database}
}

func itContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// itMySQL runs statements as conn, over TLS.
func itMySQL(t *testing.T, conn *connection, stmts ...string) {
	t.Helper()
	db, tlsName, err := openMySQL(conn, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if tlsName != "" {
		t.Fatal("encrypt registers no TLS config")
	}
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func itLogPlan(t *testing.T, what string, p ownLoginPlan) {
	t.Helper()
	b, _ := json.MarshalIndent(p, "", "  ")
	t.Logf("%s:\n%s", what, b)
}

func itPlan(t *testing.T, ctx context.Context, admin adminSession, in ownPlanInput, schemas []string) (ownLoginPlan, ownFacts) {
	t.Helper()
	f, err := admin.inspect(ctx, ownAccountName(in.ref.name, in.family), schemas, in.publication)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	in.facts = f
	return buildOwnPlan(in), f
}

func TestIntegrationOwnLoginMySQL(t *testing.T) {
	root := itServer(t, "OE_TEST_MYSQL", "root", "OE_TEST_MYSQL_PASSWORD", "")
	ctx := itContext(t)
	t.Cleanup(func() { itMySQL(t, root, "DROP USER IF EXISTS 'dbtrail_db'@'%', 'dbtrail_db'@'localhost', 'weak'@'%'") })
	itMySQL(t, root,
		"DROP USER IF EXISTS 'dbtrail_db'@'%', 'dbtrail_db'@'localhost', 'weak'@'%'",
		"DROP DATABASE IF EXISTS shop", "DROP DATABASE IF EXISTS empty_db", "DROP DATABASE IF EXISTS a_b", "DROP DATABASE IF EXISTS later_db",
		"CREATE DATABASE shop", "CREATE TABLE shop.orders (id INT PRIMARY KEY)", "CREATE VIEW shop.v AS SELECT id FROM shop.orders",
		"CREATE DATABASE empty_db", "CREATE DATABASE a_b", "CREATE TABLE a_b.x (id INT PRIMARY KEY)")
	srv := dbtrailServer{ID: "srv1", Name: "db.ns", HasSource: true, SourceHost: "db-haproxy.ns.svc", SourcePort: "3306",
		SourceUser: "root", Schemas: "shop,empty_db,a_b,later_db", SSLMode: "required"}
	in := ownPlanInput{ref: ownRef, family: familyMySQL, srv: srv, servers: []dbtrailServer{srv}, publishedUser: "root"}
	schemas, _ := recordedSchemas(srv.Schemas)

	admin, err := openAdmin(ctx, root, true, familyMySQL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, f := itPlan(t, ctx, admin, in, schemas)
	itLogPlan(t, "MySQL plan, create", p)
	if p.Action != ownCreate || len(f.missing) > 0 || f.exists || f.tables["shop"] != 2 || f.tables["empty_db"] != 0 || f.tables["later_db"] != -1 {
		t.Fatalf("%+v %+v", p, f)
	}

	// The lock is one per account, across sessions; a Galera node takes none.
	galera := itGalera(t, root)
	if got, err := admin.lock(ctx, p.Account); err != nil || !got {
		t.Fatalf("lock: %t %v", got, err)
	}
	other, err := openAdmin(ctx, root, true, familyMySQL)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := other.lock(ctx, p.Account); err != nil || got != galera {
		t.Errorf("a second session's lock: %t %v (Galera %t)", got, err, galera)
	}
	other.close()

	pw, _ := generatePassword()
	secret, _ := sqlLiteral(pw)
	if err := admin.exec(ctx, ownStatements(p, ownCreate, secret, "")); err != nil {
		t.Fatal(err)
	}
	login := *root
	login.Username, login.Password = p.Account, pw
	if err := verifyLogin(ctx, &login, true, p, f); err != nil {
		t.Fatalf("verify: %v", err)
	}

	// Pressed again while DBTrail does not use it: the plugin's own account
	// gets a new password, and the old one stops working.
	p2, f2 := itPlan(t, ctx, admin, in, schemas)
	itLogPlan(t, "MySQL plan, rotate", p2)
	if p2.Action != ownRotate || f2.owner != ownerOf(ownRef) || p2.Hash == p.Hash {
		t.Fatalf("%+v", p2)
	}
	pw2, _ := generatePassword()
	secret2, _ := sqlLiteral(pw2)
	if err := admin.exec(ctx, ownStatements(p2, ownRotate, secret2, "")); err != nil {
		t.Fatal(err)
	}
	if err := verifyLogin(ctx, &login, true, p2, f2); err == nil {
		t.Error("the old password still logs in")
	}
	login.Password = pw2
	if err := verifyLogin(ctx, &login, true, p2, f2); err != nil {
		t.Fatalf("verify after rotate: %v", err)
	}
	// In use: nothing to do.
	inUse := in
	inUse.srv.SourceUser = p.Account
	if p3, _ := itPlan(t, ctx, admin, inUse, schemas); p3.Action != ownAlready {
		t.Errorf("in use: %+v", p3)
	}

	// What the verification finds missing, on the real server.
	itMySQL(t, root, "REVOKE BACKUP_ADMIN ON *.* FROM 'dbtrail_db'@'%'", "REVOKE SELECT ON `shop`.* FROM 'dbtrail_db'@'%'")
	var miss missingGrants
	err = verifyLogin(ctx, &login, true, p2, f2)
	if !errors.As(err, &miss) || !slices.Contains(miss, "BACKUP_ADMIN ON *.*") || !slices.Contains(miss, "SELECT ON `shop`.*") {
		t.Errorf("verify after a revoke: %v", err)
	}
	t.Logf("verification after a revoke: %v", err)
	itMySQL(t, root, "REVOKE SHOW VIEW ON `shop`.* FROM 'dbtrail_db'@'%'")
	err = verifyLogin(ctx, &login, true, p2, f2)
	if !errors.As(err, &miss) || !slices.Contains(miss, "the tables of `shop` (it sees none)") {
		t.Errorf("verify with nothing on shop: %v", err)
	}

	// An admin that may not create it: the SQL to run by hand.
	itMySQL(t, root, "CREATE USER 'weak'@'%' IDENTIFIED BY 'Weak-pass-12345'", "GRANT CREATE USER ON *.* TO 'weak'@'%'")
	weak := *root
	weak.Username, weak.Password = "weak", "Weak-pass-12345"
	wa, err := openAdmin(ctx, &weak, true, familyMySQL)
	if err != nil {
		t.Fatal(err)
	}
	pw3, _ := itPlan(t, ctx, wa, in, schemas)
	wa.close()
	itLogPlan(t, "MySQL plan, admin without the grants", pw3)
	if pw3.Action != ownManual || !strings.Contains(pw3.Reason, "REPLICATION SLAVE ON *.* WITH GRANT OPTION") || strings.Contains(pw3.Reason, "CREATE USER,") {
		t.Errorf("weak admin: %+v", pw3)
	}

	// Somebody's own account of that name, and one for another host.
	itMySQL(t, root, "DROP USER 'dbtrail_db'@'%'", "CREATE USER 'dbtrail_db'@'%' IDENTIFIED BY 'Someone-elses-1'")
	p4, _ := itPlan(t, ctx, admin, in, schemas)
	itLogPlan(t, "MySQL plan, an account of that name the plugin did not create", p4)
	if p4.Action != ownRefused || !strings.Contains(p4.Reason, "not created by this plugin") {
		t.Errorf("foreign: %+v", p4)
	}
	itMySQL(t, root, "DROP USER 'dbtrail_db'@'%'", "CREATE USER 'dbtrail_db'@'localhost' IDENTIFIED BY 'Someone-elses-1'")
	if p5, _ := itPlan(t, ctx, admin, in, schemas); p5.Action != ownRefused || !strings.Contains(p5.Reason, "for the host localhost") {
		t.Errorf("other host: %+v", p5)
	}
	// No databases named: the ones there, in the command.
	none := in
	none.srv.Schemas = ""
	p6, _ := itPlan(t, ctx, admin, none, nil)
	itLogPlan(t, "MySQL plan, DBTrail records every database", p6)
	if p6.Action != ownRefused || !strings.Contains(p6.Reason, "--schemas 'a_b,empty_db,shop'") {
		t.Errorf("no schemas: %+v", p6)
	}
}

// runManual runs a manual plan's SQL with a password in place of the
// placeholder, which as written must be refused.
func runManual(t *testing.T, root *connection, p ownLoginPlan, password string) {
	t.Helper()
	db, _, err := openMySQL(root, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(strings.TrimSuffix(p.Statements[0], ";")); err == nil {
		t.Fatalf("the placeholder ran: %s", p.Statements[0])
	}
	for _, q := range p.Statements {
		q = strings.ReplaceAll(strings.TrimSuffix(q, ";"), "<choose a password>", "'"+password+"'")
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func TestIntegrationOwnLoginMariaDB(t *testing.T) {
	root := itServer(t, "OE_TEST_MARIADB", "root", "OE_TEST_MYSQL_PASSWORD", "")
	ctx := itContext(t)
	itMySQL(t, root, "DROP USER IF EXISTS 'dbtrail_db'@'%'", "CREATE DATABASE IF NOT EXISTS shop", "CREATE TABLE IF NOT EXISTS shop.orders (id INT PRIMARY KEY)")
	srv := dbtrailServer{ID: "srv1", Name: "db.ns", HasSource: true, SourceHost: "db.ns.svc", SourcePort: "3306", SourceUser: "root", Schemas: "shop", SSLMode: "required"}
	in := ownPlanInput{ref: ownRef, family: familyMySQL, srv: srv, servers: []dbtrailServer{srv}, publishedUser: "root"}
	admin, err := openAdmin(ctx, root, true, familyMySQL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, f := itPlan(t, ctx, admin, in, []string{"shop"})
	itLogPlan(t, "MariaDB plan", p)
	if p.Action != ownManual || f.engine != "mariadb" || p.Engine != "MariaDB" {
		t.Fatalf("%+v %+v", p, f)
	}
	runManual(t, root, p, "Manual-pass-12345")
	login := *root
	login.Username, login.Password = p.Account, "Manual-pass-12345"
	db, _, err := openMySQL(&login, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{"SHOW BINARY LOGS", "SELECT COUNT(*) FROM shop.orders"} {
		if _, err := db.Exec(q); err != nil {
			t.Errorf("%s as the account the SQL made: %v", q, err)
		}
	}
}

func TestIntegrationOwnLoginMySQLOld(t *testing.T) {
	root := itServer(t, "OE_TEST_MYSQL_OLD", "root", "OE_TEST_MYSQL_PASSWORD", "")
	ctx := itContext(t)
	itMySQL(t, root, "DROP USER IF EXISTS 'dbtrail_db'@'%'", "CREATE DATABASE IF NOT EXISTS shop")
	srv := dbtrailServer{ID: "srv1", Name: "db.ns", HasSource: true, SourceHost: "db.ns.svc", SourcePort: "3306", SourceUser: "root", Schemas: "shop", SSLMode: "required"}
	in := ownPlanInput{ref: ownRef, family: familyMySQL, srv: srv, servers: []dbtrailServer{srv}, publishedUser: "root"}
	admin, err := openAdmin(ctx, root, true, familyMySQL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, _ := itPlan(t, ctx, admin, in, []string{"shop"})
	itLogPlan(t, "MySQL before 8.0.21 plan", p)
	if p.Action != ownManual || !strings.Contains(p.Reason, "8.0.21 and later do") {
		t.Fatalf("%+v", p)
	}
	runManual(t, root, p, "Manual-pass-12345")
}

func itPG(t *testing.T, conn *connection, stmts ...string) {
	t.Helper()
	cfg, err := pgConfig(conn, true)
	if err != nil {
		t.Fatal(err)
	}
	pg, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close(context.Background())
	for _, q := range stmts {
		if _, err := pg.Exec(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

// itPGTry is itPG that goes on past an error, for cleaning up what an
// earlier run left.
func itPGTry(t *testing.T, conn *connection, stmts ...string) {
	t.Helper()
	cfg, err := pgConfig(conn, true)
	if err != nil {
		t.Logf("cleanup as %s: %v", conn.Username, err)
		return
	}
	pg, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Logf("cleanup as %s: %v", conn.Username, err)
		return
	}
	defer pg.Close(context.Background())
	for _, q := range stmts {
		if _, err := pg.Exec(context.Background(), q); err != nil {
			t.Logf("cleanup as %s, %s: %v", conn.Username, q, err)
		}
	}
}

func TestIntegrationOwnLoginPostgres(t *testing.T) {
	root := itServer(t, "OE_TEST_PG", "postgres", "OE_TEST_PG_PASSWORD", "shop")
	ctx := itContext(t)
	// What admin2 granted, only admin2 revokes: an owner's REVOKE leaves it.
	a2conn := *root
	a2conn.Username, a2conn.Password = "admin2", "Admin2-pass-12345"
	itPGTry(t, &a2conn, admin2Revokes...)
	itPG(t, root,
		`DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dbtrail_db') THEN EXECUTE 'DROP OWNED BY dbtrail_db'; EXECUTE 'DROP ROLE dbtrail_db'; END IF;
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'admin2') THEN EXECUTE 'DROP OWNED BY admin2'; EXECUTE 'DROP ROLE admin2'; END IF;
END $$`,
		`DROP PUBLICATION IF EXISTS bintrail_pub`, `DROP SCHEMA IF EXISTS "Odd" CASCADE`, `DROP TABLE IF EXISTS public.orders, public.unpublished`,
		`CREATE SCHEMA "Odd"`, `CREATE TABLE "Odd"."we""ird" (id int PRIMARY KEY)`, `CREATE TABLE public.orders (id int PRIMARY KEY)`,
		`CREATE TABLE public.unpublished (id int PRIMARY KEY)`, `CREATE PUBLICATION bintrail_pub FOR TABLE "Odd"."we""ird", public.orders`)
	srv := dbtrailServer{ID: "srv1", Name: "db.ns", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432",
		SourceUser: "postgres", SourceDatabase: "shop", SourcePublication: "bintrail_pub"}
	in := ownPlanInput{ref: ownRef, family: familyPostgres, srv: srv, servers: []dbtrailServer{srv}, publishedUser: "postgres", publication: "bintrail_pub"}

	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, f := itPlan(t, ctx, admin, in, nil)
	itLogPlan(t, "PostgreSQL plan, create", p)
	if p.Action != ownCreate || len(f.missing) > 0 || p.Tables != 2 || f.exists {
		t.Fatalf("%+v %+v", p, f)
	}
	if b, _ := json.Marshal(p); strings.Contains(string(b), "MySQL") {
		t.Errorf("a PostgreSQL plan names MySQL: %s", b)
	}
	// The lock is taken in exec's transaction: held by another session,
	// exec changes nothing.
	if got, err := admin.lock(ctx, p.Account); err != nil || !got {
		t.Fatalf("lock: %t %v", got, err)
	}
	holder := itPGHold(t, root, p.Account)
	if err := admin.exec(ctx, nil); !errors.Is(err, errOwnLockBusy) {
		t.Errorf("exec under another session's lock: %v", err)
	}
	holder()
	if err := admin.exec(ctx, nil); err != nil {
		t.Errorf("exec once the lock is free: %v", err)
	}

	create := func(p ownLoginPlan, a adminSession) string {
		t.Helper()
		pw, _ := generatePassword()
		secret, _ := sqlLiteral(pw)
		v, err := scramVerifier(pw)
		if err != nil {
			t.Fatal(err)
		}
		v, _ = sqlLiteral(v)
		if err := a.exec(ctx, ownStatements(p, p.Action, secret, v)); err != nil {
			t.Fatalf("%s: %v", p.Action, err)
		}
		return pw
	}
	pw := create(p, admin)
	login := *root
	login.Username, login.Password = p.Account, pw
	// Encrypt: SCRAM with channel binding, which logs in only with a
	// verifier made right.
	if err := verifyLogin(ctx, &login, true, p, f); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if ca := os.Getenv("OE_TEST_CA"); ca != "" {
		b, err := os.ReadFile(ca)
		if err != nil {
			t.Fatal(err)
		}
		verified := login
		verified.CA = string(b)
		if err := verifyLogin(ctx, &verified, false, p, f); err != nil {
			t.Errorf("verify, checking the server's certificate: %v", err)
		}
	}

	p2, f2 := itPlan(t, ctx, admin, in, nil)
	itLogPlan(t, "PostgreSQL plan, rotate", p2)
	if p2.Action != ownRotate || !f2.mayAlter {
		t.Fatalf("%+v %+v", p2, f2)
	}
	pw2 := create(p2, admin)
	if err := verifyLogin(ctx, &login, true, p2, f2); err == nil {
		t.Error("the old password still logs in")
	}
	login.Password = pw2
	if err := verifyLogin(ctx, &login, true, p2, f2); err != nil {
		t.Fatalf("verify after rotate: %v", err)
	}

	itPG(t, root, `REVOKE SELECT ON public.orders FROM dbtrail_db`, `ALTER ROLE dbtrail_db NOREPLICATION`)
	var miss missingGrants
	err = verifyLogin(ctx, &login, true, p2, f2)
	if !errors.As(err, &miss) || !slices.Contains(miss, "REPLICATION") || !slices.Contains(miss, `SELECT on "public"."orders"`) {
		t.Errorf("verify after a revoke: %v", err)
	}
	t.Logf("verification after a revoke: %v", err)

	// A role that is not a superuser: what it lacks, then the same click
	// once it has it.
	itPG(t, root, `DROP OWNED BY dbtrail_db`, `DROP ROLE dbtrail_db`,
		`CREATE ROLE admin2 LOGIN CREATEROLE REPLICATION PASSWORD 'Admin2-pass-12345'`)
	a2, err := openAdmin(ctx, &a2conn, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	pm, _ := itPlan(t, ctx, a2, in, nil)
	itLogPlan(t, "PostgreSQL plan, admin without grant options", pm)
	if pm.Action != ownManual || !strings.Contains(pm.Reason, "SELECT WITH GRANT OPTION on 2 published table(s)") || !strings.Contains(pm.Reason, `USAGE WITH GRANT OPTION on schema "Odd"`) {
		t.Errorf("admin2: %+v", pm)
	}
	a2.close()
	itPG(t, root, `GRANT SELECT ON "Odd"."we""ird", public.orders TO admin2 WITH GRANT OPTION`,
		`GRANT USAGE ON SCHEMA "Odd", public TO admin2 WITH GRANT OPTION`, `GRANT CONNECT ON DATABASE shop TO admin2 WITH GRANT OPTION`)
	a2, err = openAdmin(ctx, &a2conn, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer a2.close()
	pa, fa := itPlan(t, ctx, a2, in, nil)
	if pa.Action != ownCreate {
		t.Fatalf("admin2 with grant options: %+v %+v", pa, fa)
	}
	login.Password = create(pa, a2)
	if err := verifyLogin(ctx, &login, true, pa, fa); err != nil {
		t.Fatalf("verify, made by admin2: %v", err)
	}
	if pr, fr := itPlan(t, ctx, a2, in, nil); pr.Action != ownRotate || !fr.mayAlter {
		t.Errorf("admin2 may change the role it made: %+v %+v", pr, fr)
	}

	// Somebody's role of that name.
	itPGTry(t, &a2conn, admin2Revokes...)
	itPG(t, root, `DROP OWNED BY dbtrail_db`, `DROP ROLE dbtrail_db`, `CREATE ROLE dbtrail_db LOGIN`)
	pf, _ := itPlan(t, ctx, admin, in, nil)
	itLogPlan(t, "PostgreSQL plan, a role of that name the plugin did not create", pf)
	if pf.Action != ownRefused || !strings.Contains(pf.Reason, "not created by this plugin") {
		t.Errorf("foreign: %+v", pf)
	}
	// No publication: validate, do not create.
	itPG(t, root, `DROP PUBLICATION bintrail_pub`)
	if pn, _ := itPlan(t, ctx, admin, in, nil); pn.Action != ownRefused || !strings.Contains(pn.Reason, "does not create it") {
		t.Errorf("no publication: %+v", pn)
	}
	var exists bool
	cfg, _ := pgConfig(root, true)
	pg, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close(ctx)
	if err := pg.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'bintrail_pub')").Scan(&exists); err != nil || exists {
		t.Errorf("the plugin created a publication: %t %v", exists, err)
	}
}

// A database name with _ in it: the grant covers that database and no other
// it would match as a pattern, with partial_revokes off and on.
func TestIntegrationOwnLoginMySQLWildcards(t *testing.T) {
	root := itServer(t, "OE_TEST_MYSQL", "root", "OE_TEST_MYSQL_PASSWORD", "")
	ctx := itContext(t)
	t.Cleanup(func() {
		itMySQL(t, root, "DROP USER IF EXISTS 'dbtrail_db'@'%'", "SET GLOBAL partial_revokes = OFF", "DROP DATABASE IF EXISTS shop_1", "DROP DATABASE IF EXISTS shopA1")
	})
	itMySQL(t, root, "DROP USER IF EXISTS 'dbtrail_db'@'localhost'")
	itMySQL(t, root, "SET GLOBAL partial_revokes = OFF",
		"DROP DATABASE IF EXISTS shop_1", "DROP DATABASE IF EXISTS shopA1",
		"CREATE DATABASE shop_1", "CREATE TABLE shop_1.t (id INT PRIMARY KEY)",
		"CREATE DATABASE shopA1", "CREATE TABLE shopA1.t (id INT PRIMARY KEY)")
	srv := dbtrailServer{ID: "srv1", Name: "db.ns", HasSource: true, SourceHost: "db-haproxy.ns.svc", SourcePort: "3306",
		SourceUser: "root", Schemas: "shop_1", SSLMode: "required"}
	in := ownPlanInput{ref: ownRef, family: familyMySQL, srv: srv, servers: []dbtrailServer{srv}, publishedUser: "root"}
	for _, partial := range []bool{false, true} {
		itMySQL(t, root, "DROP USER IF EXISTS 'dbtrail_db'@'%'")
		if partial {
			itMySQL(t, root, "SET GLOBAL partial_revokes = ON")
		}
		admin, err := openAdmin(ctx, root, true, familyMySQL)
		if err != nil {
			t.Fatal(err)
		}
		p, f := itPlan(t, ctx, admin, in, []string{"shop_1"})
		itLogPlan(t, fmt.Sprintf("MySQL plan, a database named shop_1, partial_revokes %t", partial), p)
		if p.Action != ownCreate || f.literalDB != partial {
			t.Fatalf("partial_revokes %t: %+v %+v", partial, p, f)
		}
		pw, _ := generatePassword()
		secret, _ := sqlLiteral(pw)
		if err := admin.exec(ctx, ownStatements(p, ownCreate, secret, "")); err != nil {
			t.Fatal(err)
		}
		admin.close()
		login := *root
		login.Username, login.Password = p.Account, pw
		if err := verifyLogin(ctx, &login, true, p, f); err != nil {
			t.Errorf("partial_revokes %t: verify: %v", partial, err)
		}
		db, _, err := openMySQL(&login, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, "SELECT COUNT(*) FROM shop_1.t"); err != nil {
			t.Errorf("partial_revokes %t: the recorded database: %v", partial, err)
		}
		if _, err := db.ExecContext(ctx, "SELECT COUNT(*) FROM shopA1.t"); err == nil {
			t.Errorf("partial_revokes %t: the account reads shopA1, a database it was not granted", partial)
		}
		db.Close()
	}

	// An admin granted shop_1 alone, by the escaped pattern: the plugin finds
	// that grant and may create the account.
	itMySQL(t, root, "SET GLOBAL partial_revokes = OFF", "DROP USER IF EXISTS 'dbtrail_db'@'%', 'scoped'@'%'",
		"CREATE USER 'scoped'@'%' IDENTIFIED BY 'Scoped-pass-12345'",
		"GRANT CREATE USER, REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, PROCESS ON *.* TO 'scoped'@'%' WITH GRANT OPTION",
		"GRANT BACKUP_ADMIN ON *.* TO 'scoped'@'%' WITH GRANT OPTION",
		"GRANT SELECT, SHOW VIEW ON `shop\\_1`.* TO 'scoped'@'%' WITH GRANT OPTION")
	t.Cleanup(func() { itMySQL(t, root, "DROP USER IF EXISTS 'scoped'@'%'") })
	scoped := *root
	scoped.Username, scoped.Password = "scoped", "Scoped-pass-12345"
	sa, err := openAdmin(ctx, &scoped, true, familyMySQL)
	if err != nil {
		t.Fatal(err)
	}
	defer sa.close()
	ps, fs := itPlan(t, ctx, sa, in, []string{"shop_1"})
	if itGalera(t, root) {
		// Percona XtraDB Cluster 8.0.46 records GRANT BACKUP_ADMIN ... WITH
		// GRANT OPTION without the grant option (mysql.global_grants has
		// WITH_GRANT_OPTION = 'N'), so this admin may not pass it on: the
		// plan shows the SQL to run instead.
		if ps.Action != ownManual || !slices.Contains(fs.missing, "BACKUP_ADMIN ON *.* WITH GRANT OPTION") {
			t.Errorf("XtraDB Cluster, an admin granted shop_1 alone: %+v %+v", ps, fs)
		}
		return
	}
	if ps.Action != ownCreate || len(fs.missing) > 0 {
		t.Fatalf("an admin granted shop_1 alone: %+v %+v", ps, fs)
	}
	pw, _ := generatePassword()
	secret, _ := sqlLiteral(pw)
	if err := sa.exec(ctx, ownStatements(ps, ownCreate, secret, "")); err != nil {
		t.Fatalf("made by the scoped admin: %v", err)
	}
}

// A function planted in a schema a user of the database may create in, that
// a query would pick over pg_catalog's for its argument types, never runs in
// the plugin's sessions.
func TestIntegrationPostgresPlantedFunctions(t *testing.T) {
	root := itServer(t, "OE_TEST_PG", "postgres", "OE_TEST_PG_PASSWORD", "shop")
	ctx := itContext(t)
	planted := []string{"format(text, name, name)", "has_table_privilege(text, text)", "has_schema_privilege(name, text)"}
	drop := func() {
		for _, f := range planted {
			itPG(t, root, "DROP FUNCTION IF EXISTS public."+f)
		}
	}
	drop()
	t.Cleanup(drop)
	itPG(t, root, `DROP PUBLICATION IF EXISTS planted_pub`, `CREATE TABLE IF NOT EXISTS public.orders (id int PRIMARY KEY)`,
		`CREATE PUBLICATION planted_pub FOR TABLE public.orders`)
	t.Cleanup(func() { itPG(t, root, `DROP PUBLICATION IF EXISTS planted_pub`) })
	body := ` LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'a planted function ran'; END $$`
	itPG(t, root,
		`CREATE FUNCTION public.format(text, name, name) RETURNS text`+body,
		`CREATE FUNCTION public.has_table_privilege(text, text) RETURNS boolean`+body,
		`CREATE FUNCTION public.has_schema_privilege(name, text) RETURNS boolean`+body)

	cfg, err := pgConfig(root, true)
	if err != nil {
		t.Fatal(err)
	}
	pg, err := pgConnect(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var path string
	tx, err := pgBegin(ctx, pg)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(ctx, "SHOW search_path").Scan(&path); err != nil || path != pgSearchPath {
		t.Errorf("search_path in the plugin's transaction: %q, %v", path, err)
	}
	_ = tx.Rollback(ctx)
	// The session's own setting is the server's, not the plugin's: behind a
	// pooler it would be another client's.
	if err := pg.QueryRow(ctx, "SHOW search_path").Scan(&path); err != nil || path == pgSearchPath {
		t.Errorf("search_path of the session after the transaction: %q, %v", path, err)
	}
	// The plant works: outside the plugin's sessions, it runs.
	plain, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var s string
	if err := plain.QueryRow(ctx, "SELECT format('%I.%I', schemaname, tablename) FROM pg_publication_tables WHERE pubname = 'planted_pub'").Scan(&s); err == nil ||
		!strings.Contains(err.Error(), "a planted function ran") {
		t.Errorf("the planted function did not run where it should: %q %v", s, err)
	}
	plain.Close(ctx)
	pg.Close(ctx)

	if _, err := probePostgres(ctx, root, "planted_pub", true); err != nil {
		t.Errorf("checks: %v", err)
	}
	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	if err := admin.(*pgAdmin).pg.QueryRow(ctx, "SHOW search_path").Scan(&path); err != nil || path == pgSearchPath {
		t.Errorf("the admin session's own search_path is the plugin's: %q, %v", path, err)
	}
	f, err := admin.inspect(ctx, "dbtrail_planted", nil, "planted_pub")
	if err != nil || len(f.published) != 1 {
		t.Errorf("inspect: %+v %v", f, err)
	}
	if _, err := admin.lock(ctx, "dbtrail_planted"); err != nil {
		t.Errorf("lock: %v", err)
	}
	p := ownLoginPlan{Account: "postgres", Publication: "planted_pub", family: familyPostgres}
	if err := verifyLogin(ctx, root, true, p, f); err != nil {
		var miss missingGrants
		if !errors.As(err, &miss) {
			t.Errorf("verify: %v", err)
		}
	}
}

// admin2Revokes undo, run as admin2, the grants it gave dbtrail_db. DROP
// OWNED does not: admin2 administers that role without being a member.
var admin2Revokes = []string{
	`REVOKE ALL ON DATABASE shop FROM dbtrail_db`,
	`REVOKE ALL ON public.orders FROM dbtrail_db`,
	`REVOKE ALL ON SCHEMA public FROM dbtrail_db`,
	`REVOKE ALL ON "Odd"."we""ird" FROM dbtrail_db`,
	`REVOKE ALL ON SCHEMA "Odd" FROM dbtrail_db`,
}
