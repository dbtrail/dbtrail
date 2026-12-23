//go:build integration

package main

// Round two against real servers: a role made to look like the plugin's, the
// lock and the role read again under it, SQL that fails halfway, and the
// admin session through a pgBouncer in transaction mode.
//
//	OE_TEST_PGBOUNCER  a pgBouncer (pool_mode = transaction, client TLS) in
//	                   front of OE_TEST_PG's database shop, user postgres,
//	                   with max_prepared_statements above 0: pgx prepares
//	                   its statements, and with 0 (the default of
//	                   pgBouncer 1.22) they fail with 42P05
//	OE_TEST_PGBOUNCER_PUBLISHED  the same pgBouncer by a name, with the
//	                   Percona operator's auth_query: see
//	                   TestIntegrationOwnLoginBehindPerconaPgBouncer
//
// testdata/pgbouncer-testbed.sh sets up the PostgreSQL and the pgBouncer
// these need on a disposable machine and writes their variables. GitHub CI
// does not run these tests (it only vets them), and each one skips when its
// variable is not set, so a run that matters shows --- PASS for them, not
// SKIP.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// itGalera says whether the MySQL server at conn is a Galera node.
func itGalera(t *testing.T, conn *connection) bool {
	t.Helper()
	db, _, err := openMySQL(conn, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version string
	if err := db.QueryRow("SELECT @@version_comment").Scan(&version); err != nil {
		t.Fatal(err)
	}
	return strings.Contains(version, "XtraDB Cluster")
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
		itPGTry(t, root, itPGDropRole("dbtrail_db"), itPGDropRole("mallory"),
			`DROP PUBLICATION IF EXISTS `+itRoundTwoPub)
	}
	drop()
	t.Cleanup(drop)
	itPG(t, root, `CREATE TABLE IF NOT EXISTS public.orders (id int PRIMARY KEY)`, `CREATE PUBLICATION `+itRoundTwoPub+` FOR TABLE public.orders`)
	srv := dbtrailServer{ID: "srv1", Name: "db.ns", HasSource: true, SourceHost: "db-primary.ns.svc", SourcePort: "5432",
		SourceUser: "postgres", SourceDatabase: "shop", SourcePublication: itRoundTwoPub}
	return root, ownPlanInput{ref: ownRef, family: familyPostgres, srv: srv, servers: []dbtrailServer{srv}, publishedUser: "postgres", publication: itRoundTwoPub}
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
// lock and no setting on the pool's server connections. With the CA
// (verify-full): with encrypt alone the plugin requires channel binding,
// which pgBouncer does not offer, and handlers.go says so.
func TestIntegrationPostgresThroughPgBouncer(t *testing.T) {
	root, in := itPGRoundTwo(t)
	bouncer := itServer(t, "OE_TEST_PGBOUNCER", "postgres", "OE_TEST_PG_PASSWORD", "shop")
	ca, err := os.ReadFile(os.Getenv("OE_TEST_CA"))
	if err != nil {
		t.Fatalf("OE_TEST_CA: %v", err)
	}
	bouncer.CA = string(ca)
	ctx := itContext(t)
	if _, err := probePostgres(ctx, bouncer, itRoundTwoPub, false); err != nil {
		t.Errorf("Turn on's checks through pgBouncer: %v", err)
	}
	admin, err := openAdmin(ctx, bouncer, false, familyPostgres)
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
	bcfg, _ := pgConfig(bouncer, false)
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

// itPGOID is the oid of role, 0 if there is none.
func itPGOID(t *testing.T, conn *connection, role string) uint32 {
	t.Helper()
	var oid uint32
	err := itPGConn(t, conn).QueryRow(context.Background(), "SELECT oid FROM pg_roles WHERE rolname = $1", role).Scan(&oid)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal(err)
	}
	return oid
}

// itPGReplace runs a click's plan and SQL on an existing role of the plugin.
func itPGReplace(t *testing.T, ctx context.Context, admin adminSession, in ownPlanInput) (ownLoginPlan, ownFacts, string, error) {
	t.Helper()
	p, f := itPlan(t, ctx, admin, in, nil)
	if p.Action != ownRotate {
		return p, f, "", fmt.Errorf("plan %s: %s", p.Action, p.Reason)
	}
	pw, _ := generatePassword()
	v, _ := scramVerifier(pw)
	secret, _ := sqlLiteral(pw)
	v, _ = sqlLiteral(v)
	_, _ = admin.lock(ctx, p.Account)
	return p, f, pw, admin.exec(ctx, ownStatements(p, ownRotate, secret, v))
}

// The whole attack: a role with CREATEROLE makes dbtrail_db with the
// plugin's mark (PostgreSQL 16 makes it a member, with ADMIN OPTION), gives
// itself SET on it, and keeps a session logged in as it and one that did SET
// ROLE to it. The click replaces the role: none of them reads a published
// table, and the new role has no member but what the plugin gave.
func TestIntegrationPostgresRoleMadeToLookOurs(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	mark := "'" + pgOwnerPrefix + ownerOf(ownRef) + "'"
	itPG(t, root, `CREATE ROLE mallory LOGIN CREATEROLE PASSWORD 'Mallory-pass-12345'`)
	mallory := *root
	mallory.Username, mallory.Password = "mallory", "Mallory-pass-12345"
	itPG(t, &mallory, `CREATE ROLE dbtrail_db LOGIN PASSWORD 'Planted-pass-12345'`, `COMMENT ON ROLE dbtrail_db IS `+mark,
		`GRANT dbtrail_db TO mallory WITH SET TRUE, INHERIT TRUE`)
	planted := *root
	planted.Username, planted.Password = "dbtrail_db", "Planted-pass-12345"
	spy := itPGConn(t, &planted)
	asRole := itPGConn(t, &mallory)
	if _, err := asRole.Exec(ctx, "SET ROLE dbtrail_db"); err != nil {
		t.Fatal(err)
	}
	before := itPGOID(t, root, "dbtrail_db")

	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, f, pw, err := itPGReplace(t, ctx, admin, in)
	itLogPlan(t, "PostgreSQL plan, a role another CREATEROLE role made with the plugin's mark", p)
	if err != nil {
		t.Fatalf("replace: %v", err)
	}
	if after := itPGOID(t, root, "dbtrail_db"); after == 0 || after == before {
		t.Errorf("the role was not created again: oid %d, then %d", before, after)
	}
	for name, c := range map[string]*pgx.Conn{"the planted session": spy, "SET ROLE": asRole} {
		var n int
		if err := c.QueryRow(ctx, "SELECT count(*) FROM public.orders").Scan(&n); err == nil {
			t.Errorf("%s reads a published table", name)
		}
		if _, err := c.Exec(ctx, "SELECT pg_create_logical_replication_slot('round2_spy', 'pgoutput')"); err == nil {
			t.Errorf("%s creates a replication slot", name)
			itPGTry(t, root, "SELECT pg_drop_replication_slot('round2_spy')")
		}
	}
	var members []string
	if err := itPGConn(t, root).QueryRow(ctx, `SELECT ARRAY(SELECT m.member::regrole::text FROM pg_auth_members m WHERE m.roleid = 'dbtrail_db'::regrole
UNION ALL SELECT m.roleid::regrole::text FROM pg_auth_members m WHERE m.member = 'dbtrail_db'::regrole)`).Scan(&members); err != nil || len(members) != 0 {
		t.Errorf("memberships of the new role: %q %v", members, err)
	}
	if _, err := pgx.ConnectConfig(ctx, itPGConfig(t, &planted)); err == nil {
		t.Error("the planted password still logs in")
	}
	ok := *root
	ok.Username, ok.Password = p.Account, pw
	if err := verifyLogin(ctx, &ok, true, p, f); err != nil {
		t.Errorf("verify: %v", err)
	}
}

// A replication connection keeps streaming once its role is dropped (seen on
// PostgreSQL 16), so one logged in as the role, or as a role dropped since,
// refuses the plan; and so does a session an admin may not see the kind of.
func TestIntegrationPostgresRoleStreaming(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	drop := func() { itPGTry(t, root, itPGDropRole("admin3")) }
	drop()
	t.Cleanup(drop)
	// An admin as a managed PostgreSQL gives one: CREATEROLE and REPLICATION,
	// not a superuser, without pg_read_all_stats.
	itPG(t, root, `CREATE ROLE admin3 LOGIN CREATEROLE REPLICATION PASSWORD 'Admin3-pass-12345'`, `GRANT CREATE ON DATABASE shop TO admin3`,
		`GRANT USAGE ON SCHEMA public TO admin3 WITH GRANT OPTION`, `GRANT SELECT ON public.orders TO admin3 WITH GRANT OPTION`)
	admin3 := *root
	admin3.Username, admin3.Password = "admin3", "Admin3-pass-12345"
	itPG(t, &admin3, `CREATE ROLE dbtrail_db LOGIN REPLICATION PASSWORD 'Planted-pass-12345'`, `COMMENT ON ROLE dbtrail_db IS '`+pgOwnerPrefix+ownerOf(ownRef)+`'`)
	planted := *root
	planted.Username, planted.Password = "dbtrail_db", "Planted-pass-12345"
	cfg := itPGConfig(t, &planted)
	cfg.RuntimeParams["replication"] = "database"
	walsender, err := pgconn.ConnectConfig(ctx, &cfg.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer walsender.Close(ctx)
	before := itPGOID(t, root, "dbtrail_db")

	plan := func(conn *connection) (ownLoginPlan, ownFacts) {
		t.Helper()
		admin, err := openAdmin(ctx, conn, true, familyPostgres)
		if err != nil {
			t.Fatal(err)
		}
		defer admin.close()
		return itPlan(t, ctx, admin, in, nil)
	}
	if p, f := plan(root); p.Action != ownRefused || f.senders != (pgSenders{n: 1}) || !strings.Contains(p.Reason, "1 replication connection(s) are logged in as the role dbtrail_db") {
		t.Errorf("as a superuser: %+v %+v", p, f)
	}
	p, f := plan(&admin3)
	itLogPlan(t, "PostgreSQL plan by an admin without pg_read_all_stats, a replication connection open", p)
	if p.Action != ownRefused || !f.senders.any() {
		t.Errorf("as an admin without pg_read_all_stats: %+v %+v", p, f)
	}
	t.Logf("what admin3 sees: %+v", f.senders)
	if itPGOID(t, root, "dbtrail_db") != before {
		t.Error("the role changed")
	}

	// The role dropped with the connection open: the next plan, which would
	// create the role, is refused too, by either admin.
	itPG(t, root, `DROP ROLE dbtrail_db`)
	for name, c := range map[string]*connection{"superuser": root, "admin3": &admin3} {
		if p, f := plan(c); p.Action != ownRefused || !f.senders.any() || f.exists {
			t.Errorf("%s, a dropped role's connection: %+v %+v", name, p, f)
		}
	}
	walsender.Close(ctx)
	waitNoOrphans(t, root)
	if p, _ := plan(root); p.Action != ownCreate {
		t.Errorf("once the connection ended: %+v", p)
	}
}

func waitNoOrphans(t *testing.T, conn *connection) {
	t.Helper()
	c := itPGConn(t, conn)
	for range 50 {
		var n int
		if err := c.QueryRow(context.Background(), "SELECT count(*) FROM pg_stat_activity a WHERE a.usesysid IS NOT NULL AND NOT EXISTS (SELECT 1 FROM pg_roles r WHERE r.oid = a.usesysid)").Scan(&n); err == nil && n == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("a session of a dropped role is still there")
}

// A role that owns something is not dropped: refused, nothing changes.
func TestIntegrationPostgresRoleOwnsATable(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	itPG(t, root, `CREATE ROLE dbtrail_db LOGIN`, `COMMENT ON ROLE dbtrail_db IS '`+pgOwnerPrefix+ownerOf(ownRef)+`'`,
		`CREATE TABLE public.round2_owned (id int)`, `ALTER TABLE public.round2_owned OWNER TO dbtrail_db`)
	t.Cleanup(func() { itPGTry(t, root, `DROP TABLE IF EXISTS public.round2_owned`) })
	before := itPGOID(t, root, "dbtrail_db")
	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, f := itPlan(t, ctx, admin, in, nil)
	if p.Action != ownRefused || f.owns != 1 || !strings.Contains(p.Reason, "owns 1 object(s)") || !strings.Contains(p.Reason, "pg_shdepend") {
		t.Errorf("%+v %+v", p, f)
	}
	var owner string
	if err := itPGConn(t, root).QueryRow(ctx, "SELECT tableowner FROM pg_tables WHERE tablename = 'round2_owned'").Scan(&owner); err != nil || owner != "dbtrail_db" || itPGOID(t, root, "dbtrail_db") != before {
		t.Errorf("something changed: owner %q %v", owner, err)
	}
}

// A grant in another database: DROP ROLE refuses, the transaction is undone.
func TestIntegrationPostgresDropRefused(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	itPGTry(t, root, `DROP DATABASE IF EXISTS round2_other`)
	itPG(t, root, `CREATE ROLE dbtrail_db LOGIN`, `COMMENT ON ROLE dbtrail_db IS '`+pgOwnerPrefix+ownerOf(ownRef)+`'`, `CREATE DATABASE round2_other`)
	other := *root
	other.Database = "round2_other"
	itPG(t, &other, `CREATE TABLE t (id int)`, `GRANT SELECT ON t TO dbtrail_db`)
	t.Cleanup(func() { itPGTry(t, root, `DROP DATABASE IF EXISTS round2_other WITH (FORCE)`) })
	before := itPGOID(t, root, "dbtrail_db")
	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, _, _, err := itPGReplace(t, ctx, admin, in)
	msg := ""
	if err != nil {
		msg = ownExecError(err, ctx, p, root.Password, func(s string) string { return s }).Error()
	}
	if !strings.Contains(msg, "refused to drop the role dbtrail_db") || !strings.Contains(msg, "nothing changed") {
		t.Errorf("%v: %s", err, msg)
	}
	var comment *string
	if err := itPGConn(t, root).QueryRow(ctx, "SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = 'dbtrail_db'").Scan(&comment); err != nil ||
		itPGOID(t, root, "dbtrail_db") != before || comment == nil {
		t.Errorf("something changed: %v", err)
	}
	var grants int
	if err := itPGConn(t, &other).QueryRow(ctx, "SELECT count(*) FROM information_schema.role_table_grants WHERE grantee = 'dbtrail_db'").Scan(&grants); err != nil || grants != 1 {
		t.Errorf("the grant in the other database: %d %v", grants, err)
	}
}

// The plain case: the plugin's role, no session, replaced with LOGIN and the
// grants.
func TestIntegrationPostgresReplaceOwnRole(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	itPG(t, root, `CREATE ROLE dbtrail_db LOGIN`, `COMMENT ON ROLE dbtrail_db IS '`+pgOwnerPrefix+ownerOf(ownRef)+`'`)
	before := itPGOID(t, root, "dbtrail_db")
	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, f, pw, err := itPGReplace(t, ctx, admin, in)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(p.Statements, `DROP ROLE "dbtrail_db";`) || slices.ContainsFunc(p.Statements, func(s string) bool { return strings.HasPrefix(s, "DROP OWNED") }) {
		t.Errorf("%q", p.Statements)
	}
	if after := itPGOID(t, root, "dbtrail_db"); after == before || after == 0 {
		t.Errorf("oid %d, then %d", before, after)
	}
	ok := *root
	ok.Username, ok.Password = p.Account, pw
	if err := verifyLogin(ctx, &ok, true, p, f); err != nil {
		t.Errorf("verify: %v", err)
	}
	if p2, _ := itPlan(t, ctx, admin, in, nil); p2.Action != ownRotate {
		t.Errorf("the plan after: %+v", p2)
	}
}

func itPGConfig(t *testing.T, conn *connection) *pgx.ConnConfig {
	t.Helper()
	cfg, err := pgConfig(conn, true)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func itPGConn(t *testing.T, conn *connection) *pgx.Conn {
	t.Helper()
	c, err := pgx.ConnectConfig(context.Background(), itPGConfig(t, conn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// itPGDropRole drops role and what it owns here, if there is one.
func itPGDropRole(role string) string {
	return `DO $$ BEGIN IF EXISTS (SELECT FROM pg_roles WHERE rolname = '` + role + `') THEN EXECUTE 'DROP OWNED BY ` + role + `'; EXECUTE 'DROP ROLE ` + role + `'; END IF; END $$`
}

// A replication connection that logs in as the old role while the change
// runs, before the commit, is found after it.
func TestIntegrationPostgresStreamingDuringTheChange(t *testing.T) {
	root, in := itPGRoundTwo(t)
	ctx := itContext(t)
	itPG(t, root, `CREATE ROLE dbtrail_db LOGIN REPLICATION PASSWORD 'Planted-pass-12345'`, `COMMENT ON ROLE dbtrail_db IS '`+pgOwnerPrefix+ownerOf(ownRef)+`'`)
	planted := *root
	planted.Username, planted.Password = "dbtrail_db", "Planted-pass-12345"
	cfg := itPGConfig(t, &planted)
	cfg.RuntimeParams["replication"] = "database"
	var walsender *pgconn.PgConn
	var connectErr error
	pgBeforeCommit = func() {
		c, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		walsender, connectErr = pgconn.ConnectConfig(c, &cfg.Config)
	}
	t.Cleanup(func() {
		pgBeforeCommit = func() {}
		if walsender != nil {
			_ = walsender.Close(context.Background())
		}
		waitNoOrphans(t, root)
	})
	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	p, _, _, err := itPGReplace(t, ctx, admin, in)
	if connectErr != nil {
		t.Fatalf("a replication connection could not log in during the change: %v", connectErr)
	}
	var s errOwnStreaming
	if !errors.As(err, &s) || s.senders.n != 1 || s.err != nil {
		t.Fatalf("exec with a replication connection opened during the change: %v", err)
	}
	msg := ownExecError(err, ctx, p, root.Password, func(s string) string { return s }).Error()
	t.Log(msg)
	if !strings.Contains(msg, "replaced the role dbtrail_db") || !strings.Contains(msg, "1 replication connection(s) are logged in") {
		t.Errorf("%s", msg)
	}
	// The next plan refuses until it ends.
	if p2, f2 := itPlan(t, ctx, admin, in, nil); p2.Action != ownRefused || f2.senders.n != 1 {
		t.Errorf("the next plan: %+v %+v", p2, f2)
	}
}

// A role with something the plugin never gives, a row security policy that
// names it or a privilege it passed on, is not replaced: the transaction is
// undone and both stay, on the same role.
func TestIntegrationPostgresReplaceKeepsWhatIsNotOurs(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup []string
		check string
	}{
		{"a policy", []string{`CREATE POLICY round2_policy ON public.orders AS RESTRICTIVE TO dbtrail_db USING (true)`},
			`SELECT count(*) FROM pg_policies WHERE policyname = 'round2_policy'`},
		{"a privilege passed on", []string{`CREATE ROLE round2_third`, `GRANT SELECT ON public.orders TO dbtrail_db WITH GRANT OPTION`,
			`SET ROLE dbtrail_db; GRANT SELECT ON public.orders TO round2_third; RESET ROLE`},
			`SELECT count(*) FROM information_schema.role_table_grants WHERE grantee = 'round2_third' AND table_name = 'orders'`},
	} {
		t.Run(c.name, func(t *testing.T) {
			root, in := itPGRoundTwo(t)
			ctx := itContext(t)
			clean := func() {
				itPGTry(t, root, `DROP POLICY IF EXISTS round2_policy ON public.orders`,
					`DO $$ BEGIN IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'round2_third') THEN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'dbtrail_db') THEN EXECUTE 'REVOKE ALL ON public.orders FROM dbtrail_db CASCADE'; END IF;
  EXECUTE 'REVOKE ALL ON public.orders FROM round2_third'; EXECUTE 'DROP ROLE round2_third'; END IF; END $$`)
			}
			clean()
			t.Cleanup(clean)
			itPG(t, root, append([]string{`CREATE ROLE dbtrail_db LOGIN`, `COMMENT ON ROLE dbtrail_db IS '` + pgOwnerPrefix + ownerOf(ownRef) + `'`}, c.setup...)...)
			before := itPGOID(t, root, "dbtrail_db")
			admin, err := openAdmin(ctx, root, true, familyPostgres)
			if err != nil {
				t.Fatal(err)
			}
			defer admin.close()
			p, _, _, err := itPGReplace(t, ctx, admin, in)
			if err == nil {
				t.Fatal("replaced a role with something the plugin did not give")
			}
			msg := ownExecError(err, ctx, p, root.Password, func(s string) string { return s }).Error()
			t.Log(msg)
			if !strings.Contains(msg, "nothing changed") || statusOf(ownExecError(err, ctx, p, root.Password, func(s string) string { return s })) != http.StatusConflict {
				t.Errorf("%s", msg)
			}
			var n int
			if err := itPGConn(t, root).QueryRow(ctx, c.check).Scan(&n); err != nil || n != 1 {
				t.Errorf("what the role had is gone: %d %v", n, err)
			}
			if itPGOID(t, root, "dbtrail_db") != before {
				t.Error("the role changed")
			}
		})
	}
}

// Another transaction holds what the change needs: the change stops at its
// own limit, the transaction is undone, and nothing changed.
func TestIntegrationPostgresChangeWaitsBounded(t *testing.T) {
	for _, c := range []struct{ name, hold string }{
		{"the role", `ALTER ROLE dbtrail_db CONNECTION LIMIT 5`},
		// A table lock alone does not hold a GRANT up (PostgreSQL 16): an
		// uncommitted change of the same table's privileges does.
		{"the table", `GRANT SELECT ON public.orders TO PUBLIC`},
	} {
		t.Run(c.name, func(t *testing.T) {
			root, in := itPGRoundTwo(t)
			ctx := itContext(t)
			itPG(t, root, `CREATE ROLE dbtrail_db LOGIN`, `COMMENT ON ROLE dbtrail_db IS '`+pgOwnerPrefix+ownerOf(ownRef)+`'`)
			before := itPGOID(t, root, "dbtrail_db")
			admin, err := openAdmin(ctx, root, true, familyPostgres)
			if err != nil {
				t.Fatal(err)
			}
			defer admin.close()
			p, _ := itPlan(t, ctx, admin, in, nil)
			holder := itPGConn(t, root)
			tx, err := holder.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, c.hold); err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			_, _ = admin.lock(ctx, p.Account)
			err = admin.exec(ctx, ownStatements(p, ownRotate, "'Unused-pass-12345'", "'Unused-pass-12345'"))
			took := time.Since(start)
			_ = tx.Rollback(ctx)
			msg := ""
			if err != nil {
				msg = ownExecError(err, ctx, p, root.Password, func(s string) string { return s }).Error()
			}
			t.Logf("after %s: %s", took.Round(time.Millisecond), msg)
			if err == nil || !strings.Contains(msg, "waited 5s for a lock") || took > pgLockWait+time.Second {
				t.Errorf("%v (%s)", err, took)
			}
			if itPGOID(t, root, "dbtrail_db") != before {
				t.Error("the role changed")
			}
		})
	}
}

// The role changes between the plan and the click in a way the plan refuses:
// it comes to own a table, or a replication connection logs in as it. Read
// again under the lock, the role is not the planned one: nothing changes.
func TestIntegrationPostgresRoleChangedAfterThePlan(t *testing.T) {
	for _, c := range []string{"owns a table", "streams"} {
		t.Run(c, func(t *testing.T) {
			root, in := itPGRoundTwo(t)
			ctx := itContext(t)
			drop := func() { itPGTry(t, root, `DROP TABLE IF EXISTS public.round2_owned`) }
			drop()
			t.Cleanup(drop)
			itPG(t, root, `CREATE TABLE public.round2_owned (id int)`, `CREATE ROLE dbtrail_db LOGIN REPLICATION PASSWORD 'Planted-pass-12345'`,
				`COMMENT ON ROLE dbtrail_db IS '`+pgOwnerPrefix+ownerOf(ownRef)+`'`)
			before := itPGOID(t, root, "dbtrail_db")
			admin, err := openAdmin(ctx, root, true, familyPostgres)
			if err != nil {
				t.Fatal(err)
			}
			defer admin.close()
			p, _ := itPlan(t, ctx, admin, in, nil)
			if p.Action != ownRotate {
				t.Fatalf("%s: %s", p.Action, p.Reason)
			}
			if c == "owns a table" {
				itPG(t, root, `ALTER TABLE public.round2_owned OWNER TO dbtrail_db`)
			} else {
				planted := *root
				planted.Username, planted.Password = "dbtrail_db", "Planted-pass-12345"
				cfg := itPGConfig(t, &planted)
				cfg.RuntimeParams["replication"] = "database"
				walsender, err := pgconn.ConnectConfig(ctx, &cfg.Config)
				if err != nil {
					t.Fatal(err)
				}
				defer walsender.Close(ctx)
			}
			_, _ = admin.lock(ctx, p.Account)
			if err := admin.exec(ctx, ownStatements(p, ownRotate, "'Unused-pass-12345'", "'Unused-pass-12345'")); !errors.Is(err, errOwnChanged) {
				t.Errorf("exec after the role changed: %v", err)
			}
			if itPGOID(t, root, "dbtrail_db") != before {
				t.Error("the role was replaced")
			}
			var owner string
			if err := itPGConn(t, root).QueryRow(ctx, `SELECT tableowner FROM pg_tables WHERE schemaname = 'public' AND tablename = 'round2_owned'`).Scan(&owner); err != nil {
				t.Errorf("the table is gone: %v", err)
			} else if c == "owns a table" && owner != "dbtrail_db" {
				t.Errorf("table owner %s", owner)
			}
		})
	}
}

// A statement of the change that runs long is cut by the server, at the
// change's own limit, before the click's context cuts the session.
func TestIntegrationPostgresChangeStatementBounded(t *testing.T) {
	root, _ := itPGRoundTwo(t)
	ctx := itContext(t)
	admin, err := openAdmin(ctx, root, true, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.close()
	start := time.Now()
	err = admin.exec(ctx, []string{"SELECT pg_catalog.pg_sleep(9.5);"})
	took := time.Since(start)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "57014" || took >= ownLoginDBTimeout {
		t.Errorf("%v after %s", err, took)
	}
}

// The whole click on a Percona instance with pgBouncer (#3761): OpenEverest
// publishes the pooler, a pgBouncer that looks roles up the way the Percona
// operator's does (auth_query pgbouncer.get_auth, which leaves out every
// role with REPLICATION except postgres), so the new role cannot log in
// through it. The plugin reads the plan, creates the role and checks it on
// the primary. In this test's /etc/hosts, db-primary.ns.svc must lead to
// OE_TEST_PG's server and the published name to the pgBouncer, on the same
// port, each with a certificate for its name signed by OE_TEST_CA:
//
//	OE_TEST_PGBOUNCER_PUBLISHED  db-pgbouncer.ns.svc:<port>, that pgBouncer
func TestIntegrationOwnLoginBehindPerconaPgBouncer(t *testing.T) {
	published := os.Getenv("OE_TEST_PGBOUNCER_PUBLISHED")
	if published == "" {
		t.Skip("OE_TEST_PGBOUNCER_PUBLISHED is not set")
	}
	root, in := itPGRoundTwo(t)
	host, port, err := net.SplitHostPort(published)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := os.ReadFile(os.Getenv("OE_TEST_CA"))
	if err != nil {
		t.Fatalf("OE_TEST_CA: %v", err)
	}
	h, oc, _ := ownHarness(t, "provider-percona-postgresql")
	h.srv.openAdmin = openAdmin
	verifyOwnLogin = verifyLogin
	h.srv.skipCAVerify = false
	h.ev.conn = map[string]string{"host": host, "port": port, "username": "postgres", "password": root.Password, "database": "shop", "ca.crt": string(ca)}
	h.ev.components = ownPGProxy("pgbouncer", 1)
	oc.registrationCore.servers[0]["source_port"] = port
	oc.registrationCore.servers[0]["source_publication"] = itRoundTwoPub
	fixedPassword(t, testPassword)

	code, p, body := h.ownPlan(t)
	if code != http.StatusOK || p.Action != ownCreate {
		t.Fatalf("plan: %d %s", code, body)
	}
	code, res, body := h.ownApply(t, planBody(p))
	t.Logf("click: %d %s", code, body)
	if code != http.StatusOK || res.Login != "new" || !res.Created {
		t.Fatalf("click: %d %s", code, body)
	}
	if len(oc.logins) != 1 || oc.logins[0]["user"] != "dbtrail_db" {
		t.Errorf("DBTrail was sent %v", oc.logins)
	}
	if ok, comment := itPGRoleExists(t, root, "dbtrail_db"); !ok || comment == "" {
		t.Errorf("the role: %t %q", ok, comment)
	}
	// The pooler refuses the role still: the check passed only because it
	// ran on the primary.
	cfg, err := pgConfig(&connection{Host: host, Port: port, Username: "dbtrail_db", Password: testPassword, Database: "shop", CA: string(ca)}, false)
	if err != nil {
		t.Fatal(err)
	}
	if c, err := pgx.ConnectConfig(itContext(t), cfg); err == nil {
		c.Close(context.Background())
		t.Error("the new role logged in through the pooler: this pgBouncer does not refuse roles with REPLICATION as the operator's does")
	} else if !strings.Contains(err.Error(), "no such user") {
		t.Errorf("through the pooler: %v", err)
	}

	// The role #3761 left behind: a click before this fix made the role
	// through the pooler, failed its check there, and DBTrail kept
	// postgres. Pressed again, the plugin replaces that role on the primary
	// and DBTrail ends on it.
	itPGTry(t, root, itPGDropRole("dbtrail_db"))
	oc.registrationCore.mu.Lock()
	oc.registrationCore.servers[0]["source_user"] = "postgres"
	oc.registrationCore.mu.Unlock()
	ctx := itContext(t)
	pooler := &connection{Host: host, Port: port, Username: "postgres", Password: root.Password, Database: "shop", CA: string(ca)}
	old, err := openAdmin(ctx, pooler, false, familyPostgres)
	if err != nil {
		t.Fatal(err)
	}
	p0, f0 := itPlan(t, ctx, old, in, nil)
	if p0.Action != ownCreate {
		t.Fatalf("the old click's plan: %+v", p0)
	}
	// Another password than the click's, and the role's oid read: a replace
	// that did nothing would keep both.
	const oldPassword = "Old-click-pass.word_0123456789"
	secret, _ := sqlLiteral(oldPassword)
	verifier, _ := scramVerifier(oldPassword)
	verifier, _ = sqlLiteral(verifier)
	_, _ = old.lock(ctx, p0.Account)
	if err := old.exec(ctx, ownStatements(p0, ownCreate, secret, verifier)); err != nil {
		t.Fatalf("the old click's statements through the pooler: %v", err)
	}
	old.close()
	oldOID := itPGOID(t, root, "dbtrail_db")
	oldLogin := *pooler
	oldLogin.Username, oldLogin.Password = p0.Account, oldPassword
	if err := verifyLogin(ctx, &oldLogin, false, p0, f0); err == nil || !strings.Contains(err.Error(), "no such user") {
		t.Fatalf("the old click's check through the pooler: %v", err)
	}

	code, p, body = h.ownPlan(t)
	if code != http.StatusOK || p.Action != ownRotate {
		t.Fatalf("plan after the old click: %d %s", code, body)
	}
	code, res, body = h.ownApply(t, planBody(p))
	t.Logf("click after the old click: %d %s", code, body)
	if code != http.StatusOK || res.Login != "new" || res.Created {
		t.Fatalf("click after the old click: %d %s", code, body)
	}
	oc.registrationCore.mu.Lock()
	user := oc.registrationCore.servers[0]["source_user"]
	oc.registrationCore.mu.Unlock()
	if user != "dbtrail_db" || len(oc.logins) != 2 || oc.logins[1]["user"] != "dbtrail_db" {
		t.Errorf("DBTrail ends on %v, sent %v", user, oc.logins)
	}
	if ok, comment := itPGRoleExists(t, root, "dbtrail_db"); !ok || comment == "" {
		t.Errorf("the role after the replace: %t %q", ok, comment)
	}
	if oid := itPGOID(t, root, "dbtrail_db"); oid == 0 || oid == oldOID {
		t.Errorf("the role was not replaced: oid %d before, %d after", oldOID, oid)
	}
	direct := func(pw string) error {
		cfg, err := pgConfig(&connection{Host: "db-primary.ns.svc", Port: port, Username: "dbtrail_db", Password: pw, Database: "shop", CA: string(ca)}, false)
		if err != nil {
			return err
		}
		c, err := pgx.ConnectConfig(ctx, cfg)
		if err == nil {
			c.Close(context.Background())
		}
		return err
	}
	if err := direct(testPassword); err != nil {
		t.Errorf("the new password on the primary: %v", err)
	}
	if direct(oldPassword) == nil {
		t.Error("the old click's password still logs in on the primary")
	}
}
