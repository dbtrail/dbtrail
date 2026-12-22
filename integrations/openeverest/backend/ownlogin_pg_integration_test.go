//go:build integration

package main

// Round two against real servers: a role made to look like the plugin's, the
// lock and the role read again under it, SQL that fails halfway, and the
// admin session through a pgBouncer in transaction mode.
//
//	OE_TEST_PGBOUNCER  a pgBouncer (pool_mode = transaction, client TLS) in
//	                   front of OE_TEST_PG's database shop, user postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// itGalera says whether the MySQL server at conn is a Galera node.
func itGalera(t *testing.T, conn *connection) bool {
	t.Helper()
	db, _, err := openMySQL(conn, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var name, value string
	if err := db.QueryRow("SHOW GLOBAL VARIABLES LIKE 'wsrep_on'").Scan(&name, &value); err != nil {
		return false
	}
	return strings.EqualFold(value, "ON")
}

// itPGHold holds account's change lock in a transaction of its own until
// the function it returns is called.
func itPGHold(t *testing.T, conn *connection, account string) func() {
	t.Helper()
	cfg, err := pgConfig(conn, true)
	if err != nil {
		t.Fatal(err)
	}
	pg, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pg.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(context.Background(), "SELECT pg_advisory_xact_lock(hashtext($1))", lockName(account)); err != nil {
		t.Fatal(err)
	}
	return func() {
		_ = tx.Rollback(context.Background())
		_ = pg.Close(context.Background())
	}
}

func itPGRoleExists(t *testing.T, conn *connection, role string) (bool, string) {
	t.Helper()
	cfg, _ := pgConfig(conn, true)
	pg, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close(context.Background())
	var comment *string
	err = pg.QueryRow(context.Background(), "SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = $1", role).Scan(&comment)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ""
	}
	if err != nil {
		t.Fatal(err)
	}
	if comment == nil {
		return true, ""
	}
	return true, *comment
}

const itRoundTwoPub = "round2_pub"

func itPGRoundTwo(t *testing.T) (*connection, ownPlanInput) {
	t.Helper()
	root := itServer(t, "OE_TEST_PG", "postgres", "OE_TEST_PG_PASSWORD", "shop")
	drop := func() {
		itPGTry(t, root, `DROP OWNED BY dbtrail_db`, `DROP ROLE IF EXISTS dbtrail_db`, `DROP OWNED BY mallory`, `DROP ROLE IF EXISTS mallory`,
			`DROP PUBLICATION IF EXISTS `+itRoundTwoPub)
	}
	drop()
	t.Cleanup(drop)
	itPG(t, root, `CREATE TABLE IF NOT EXISTS public.orders (id int PRIMARY KEY)`, `CREATE PUBLICATION `+itRoundTwoPub+` FOR TABLE public.orders`)
	srv := dbtrailServer{ID: "srv1", Name: "db.ns", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432",
		SourceUser: "postgres", SourceDatabase: "shop", SourcePublication: itRoundTwoPub}
	return root, ownPlanInput{ref: ownRef, family: familyPostgres, srv: srv, servers: []dbtrailServer{srv}, publishedUser: "postgres", publication: itRoundTwoPub}
}

// A role with CREATEROLE makes dbtrail_db and writes the plugin's mark on it:
// PostgreSQL 16 then makes it a member of that role, with ADMIN OPTION. The
// plugin must not take it for its own.
func TestIntegrationPostgresRoleMadeToLookOurs(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	mark := "'" + pgOwnerPrefix + ownerOf(ownRef) + "'"
	itPG(t, root, `CREATE ROLE mallory LOGIN CREATEROLE PASSWORD 'Mallory-pass-12345'`)
	mallory := *root
	mallory.Username, mallory.Password = "mallory", "Mallory-pass-12345"
	itPG(t, &mallory, `CREATE ROLE dbtrail_db LOGIN`, `COMMENT ON ROLE dbtrail_db IS `+mark)

	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, f := itPlan(t, ctx, admin, in, nil)
	itLogPlan(t, "PostgreSQL plan, a role another CREATEROLE role made with the plugin's mark", p)
	if f.owner != ownerOf(ownRef) || p.Action != ownRefused || !strings.Contains(p.Reason, "other roles are members of it: mallory (granted by ") {
		t.Fatalf("%+v %+v", p, f)
	}

	// The same role as the superuser left it, with one attribute or one
	// membership more than the plugin gives: refused too.
	for _, c := range []struct{ change, says string }{
		{`ALTER ROLE dbtrail_db CREATEDB`, "it has CREATEDB"},
		{`GRANT pg_read_all_data TO dbtrail_db`, "it is a member of pg_read_all_data"},
		{`ALTER ROLE dbtrail_db BYPASSRLS`, "it has BYPASSRLS"},
	} {
		itPG(t, root, `DROP ROLE dbtrail_db`, `CREATE ROLE dbtrail_db LOGIN`, `COMMENT ON ROLE dbtrail_db IS `+mark, c.change)
		if p, _ := itPlan(t, ctx, admin, in, nil); p.Action != ownRefused || !strings.Contains(p.Reason, c.says) {
			t.Errorf("%s: %+v", c.change, p)
		}
	}
	// Made by the superuser alone, as the plugin makes it: its own.
	itPG(t, root, `DROP ROLE dbtrail_db`, `CREATE ROLE dbtrail_db LOGIN`, `COMMENT ON ROLE dbtrail_db IS `+mark)
	if p, f := itPlan(t, ctx, admin, in, nil); p.Action != ownRotate || len(f.unsafe) > 0 {
		t.Errorf("the plugin's own role: %+v %+v", p, f)
	}
}

// What inspect read must still hold under the lock.
func TestIntegrationPostgresRoleChangedBeforeTheLock(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, _ := itPlan(t, ctx, admin, in, nil)
	if p.Action != ownCreate {
		t.Fatalf("%+v", p)
	}
	itPG(t, root, `CREATE ROLE dbtrail_db LOGIN`)
	_, _ = admin.lock(ctx, p.Account)
	if err := admin.exec(ctx, ownStatements(p, ownCreate, "'Unused-pass-12345'", "'Unused-pass-12345'")); !errors.Is(err, errOwnChanged) {
		t.Errorf("exec after the role appeared: %v", err)
	}
	if _, comment := itPGRoleExists(t, root, "dbtrail_db"); comment != "" {
		t.Errorf("the plugin wrote on a role it did not make: %q", comment)
	}
}

// A statement that fails undoes the transaction: no role is left.
func TestIntegrationPostgresFailedGrantLeavesNothing(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, _ := itPlan(t, ctx, admin, in, nil)
	pw, _ := generatePassword()
	v, _ := scramVerifier(pw)
	secret, _ := sqlLiteral(pw)
	v, _ = sqlLiteral(v)
	stmts := append(ownStatements(p, ownCreate, secret, v), `GRANT SELECT ON TABLE public.no_such_table TO "dbtrail_db";`)
	_, _ = admin.lock(ctx, p.Account)
	err = admin.exec(ctx, stmts)
	if err == nil {
		t.Fatal("a grant on a missing table went through")
	}
	if exists, _ := itPGRoleExists(t, root, "dbtrail_db"); exists {
		t.Error("the role stayed after the transaction failed")
	}
	if strings.Contains(ownExecError(err, ctx, p, root.Password, func(s string) string { return s }).Error(), "may exist") {
		t.Errorf("a refusal of the database read as a cut session: %v", err)
	}
}

// On MySQL a failed grant leaves the account, marked: the next plan gives it
// a new password and the grants.
func TestIntegrationMySQLFailedGrantThenRotate(t *testing.T) {
	root := itServer(t, "OE_TEST_MYSQL", "root", "OE_TEST_MYSQL_PASSWORD", "")
	ctx := itContext(t)
	t.Cleanup(func() { itMySQL(t, root, "DROP USER IF EXISTS 'dbtrail_db'@'%'") })
	itMySQL(t, root, "DROP USER IF EXISTS 'dbtrail_db'@'%', 'dbtrail_db'@'localhost'", "CREATE DATABASE IF NOT EXISTS shop",
		"CREATE TABLE IF NOT EXISTS shop.orders (id INT PRIMARY KEY)")
	srv := dbtrailServer{ID: "srv1", Name: "db.ns", HasSource: true, SourceHost: "db-haproxy.ns.svc", SourcePort: "3306", SourceUser: "root", Schemas: "shop", SSLMode: "required"}
	in := ownPlanInput{ref: ownRef, family: familyMySQL, srv: srv, servers: []dbtrailServer{srv}, publishedUser: "root"}
	admin, err := openAdmin(ctx, root, true, familyMySQL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, _ := itPlan(t, ctx, admin, in, []string{"shop"})
	if p.Action != ownCreate {
		t.Fatalf("%+v", p)
	}
	stmts := ownStatements(p, ownCreate, "'Partial-pass-12345'", "")
	stmts = append(stmts[:1], append([]string{"GRANT SELECT ON `shop`.`no_such_table` TO 'dbtrail_db'@'%';"}, stmts[1:]...)...)
	if err := admin.exec(ctx, stmts); err == nil {
		t.Fatal("a grant on a missing table went through")
	}
	if p2, f2 := itPlan(t, ctx, admin, in, []string{"shop"}); p2.Action != ownRotate || f2.owner != ownerOf(ownRef) {
		t.Errorf("after a failed grant: %+v %+v", p2, f2)
	}
}

// Through a pgBouncer in transaction mode: the click works, and leaves no
// lock and no setting on the pool's server connections.
func TestIntegrationPostgresThroughPgBouncer(t *testing.T) {
	root, in := itPGRoundTwo(t)
	bouncer := itServer(t, "OE_TEST_PGBOUNCER", "postgres", "OE_TEST_PG_PASSWORD", "shop")
	ctx := itContext(t)
	if _, err := probePostgres(ctx, bouncer, itRoundTwoPub, true); err != nil {
		t.Errorf("Turn on's checks through pgBouncer: %v", err)
	}
	admin, err := openAdmin(ctx, bouncer, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	p, f := itPlan(t, ctx, admin, in, nil)
	if p.Action != ownCreate {
		t.Fatalf("%+v %+v", p, f)
	}
	pw, _ := generatePassword()
	v, _ := scramVerifier(pw)
	secret, _ := sqlLiteral(pw)
	v, _ = sqlLiteral(v)
	_, _ = admin.lock(ctx, p.Account)
	if err := admin.exec(ctx, ownStatements(p, ownCreate, secret, v)); err != nil {
		t.Fatalf("exec through pgBouncer: %v", err)
	}
	admin.close()
	login := *root
	login.Username, login.Password = p.Account, pw
	if err := verifyLogin(ctx, &login, true, p, f); err != nil {
		t.Errorf("verify: %v", err)
	}

	cfg, _ := pgConfig(root, true)
	direct, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer direct.Close(ctx)
	var locks int
	if err := direct.QueryRow(ctx, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'").Scan(&locks); err != nil || locks != 0 {
		t.Errorf("advisory locks left: %d %v", locks, err)
	}
	// Every server connection of the pool, as the database's own clients
	// get it.
	bcfg, _ := pgConfig(bouncer, true)
	for i := range 3 {
		c, err := pgx.ConnectConfig(ctx, bcfg)
		if err != nil {
			t.Fatal(err)
		}
		var path string
		if err := c.QueryRow(ctx, "SHOW search_path").Scan(&path); err != nil || path == pgSearchPath {
			t.Errorf("client %d through pgBouncer gets the plugin's search_path: %q %v", i, path, err)
		}
		c.Close(ctx)
	}
}

// A role made with the plugin's mark by someone who still has a session open
// as it: the rotation takes LOGIN away, finds the session, grants nothing and
// says so; once the session ends, the button finishes the change.
func TestIntegrationPostgresRotateWithASessionOpen(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	mark := "'" + pgOwnerPrefix + ownerOf(ownRef) + "'"
	itPG(t, root, `CREATE ROLE dbtrail_db LOGIN PASSWORD 'Planted-pass-12345'`, `COMMENT ON ROLE dbtrail_db IS `+mark)
	planted := *root
	planted.Username, planted.Password = "dbtrail_db", "Planted-pass-12345"
	cfg, err := pgConfig(&planted, true)
	if err != nil {
		t.Fatal(err)
	}
	spy, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}

	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	rotate := func() (ownLoginPlan, ownFacts, string, error) {
		t.Helper()
		p, f := itPlan(t, ctx, admin, in, nil)
		if p.Action != ownRotate {
			t.Fatalf("%+v %+v", p, f)
		}
		pw, _ := generatePassword()
		v, _ := scramVerifier(pw)
		secret, _ := sqlLiteral(pw)
		v, _ = sqlLiteral(v)
		_, _ = admin.lock(ctx, p.Account)
		return p, f, pw, admin.exec(ctx, ownStatements(p, ownRotate, secret, v))
	}
	p, _, _, err := rotate()
	var open errOwnSessions
	if !errors.As(err, &open) || open.n != 1 {
		t.Fatalf("rotation with a session open: %v", err)
	}
	t.Log(ownExecError(err, ctx, p, root.Password, func(s string) string { return s }))
	var n int
	if err := spy.QueryRow(ctx, "SELECT count(*) FROM public.orders").Scan(&n); err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Errorf("the open session reads a published table: %v", err)
	}
	var login bool
	direct := itPGConn(t, root)
	if err := direct.QueryRow(ctx, "SELECT rolcanlogin FROM pg_roles WHERE rolname = 'dbtrail_db'").Scan(&login); err != nil || login {
		t.Errorf("LOGIN after the refusal: %t %v", login, err)
	}
	if _, err := pgx.ConnectConfig(ctx, cfg); err == nil {
		t.Error("the old password still logs in")
	}
	spy.Close(ctx)
	waitNoSessions(t, direct, "dbtrail_db")

	// The button again: LOGIN, the grants, the new password.
	p, f, pw, err := rotate()
	if err != nil {
		t.Fatalf("rotation once the session ended: %v", err)
	}
	if err := direct.QueryRow(ctx, "SELECT rolcanlogin FROM pg_roles WHERE rolname = 'dbtrail_db'").Scan(&login); err != nil || !login {
		t.Errorf("no LOGIN after the rotation: %t %v", login, err)
	}
	ok := *root
	ok.Username, ok.Password = p.Account, pw
	if err := verifyLogin(ctx, &ok, true, p, f); err != nil {
		t.Errorf("verify: %v", err)
	}
}

// The second transaction fails: the role stays without LOGIN, and the
// button finishes the change later.
func TestIntegrationPostgresRotateSecondStepFails(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	itPG(t, root, `CREATE ROLE dbtrail_db LOGIN`, `COMMENT ON ROLE dbtrail_db IS '`+pgOwnerPrefix+ownerOf(ownRef)+`'`)
	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, _ := itPlan(t, ctx, admin, in, nil)
	stmts := ownStatements(p, ownRotate, "'Unused-pass-12345'", "'Unused-pass-12345'")
	last := len(stmts) - 1
	stmts = append(stmts[:last:last], `GRANT SELECT ON TABLE public.no_such_table TO "dbtrail_db";`, stmts[last])
	_, _ = admin.lock(ctx, p.Account)
	err = admin.exec(ctx, stmts)
	var second errOwnSecondStep
	if !errors.As(err, &second) {
		t.Fatalf("%v", err)
	}
	if msg := ownExecError(err, ctx, p, root.Password, func(s string) string { return s }).Error(); !strings.Contains(msg, "no LOGIN") {
		t.Errorf("%s", msg)
	}
	var login bool
	if err := itPGConn(t, root).QueryRow(ctx, "SELECT rolcanlogin FROM pg_roles WHERE rolname = 'dbtrail_db'").Scan(&login); err != nil || login {
		t.Errorf("LOGIN after a failed second step: %t %v", login, err)
	}
	if p2, f2 := itPlan(t, ctx, admin, in, nil); p2.Action != ownRotate {
		t.Errorf("the plan after a failed second step: %+v %+v", p2, f2)
	}
}

func itPGConn(t *testing.T, conn *connection) *pgx.Conn {
	t.Helper()
	cfg, _ := pgConfig(conn, true)
	c, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func waitNoSessions(t *testing.T, c *pgx.Conn, role string) {
	t.Helper()
	for range 50 {
		var n int
		_, _ = c.Exec(context.Background(), "SELECT pg_stat_clear_snapshot()")
		if err := c.QueryRow(context.Background(), "SELECT count(*) FROM pg_stat_activity WHERE usename = $1", role).Scan(&n); err == nil && n == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("the session did not end")
}
