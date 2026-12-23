//go:build integration

package main

// The button against a real bintrail-console watch, which captures the
// database under writes while the login changes:
//
//	OE_E2E_DBTRAIL_URL      the console, e.g. http://127.0.0.1:8090
//	OE_E2E_MONITOR_TOKEN    its monitoring token
//	OE_E2E_REGISTER_TOKEN   its registration token
//	OE_E2E_FAMILY           mysql or postgres
//	OE_E2E_SOURCE           host:port of the source, as this test reaches it
//	OE_E2E_INDEX            DSN of the index server
//	OE_E2E_ROLLBACK         set: the account loses its replication grant after
//	                        the plugin checked it: on PostgreSQL DBTrail's checks
//	                        pass and the capture's start is refused (rolled_back),
//	                        on MySQL its checks fail (checks_failed)
//	OE_E2E_PG_NO_NAME       set, on PostgreSQL: OpenEverest publishes no database
//	                        name; the tab offers oe_e2e_app, the click adds it,
//	                        and the settings checks and the own login go there
//	OE_E2E_ODD_NAMES        set, on MySQL: databases named with a space, a
//	                        backtick, a % and an apostrophe are chosen too, and
//	                        a row written in each is captured
//
// The names OpenEverest publishes (db-haproxy.ns.svc.cluster.local, db-rw)
// must lead to the source, in this test's /etc/hosts and the console's.

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestE2EOwnLogin(t *testing.T) {
	url := os.Getenv("OE_E2E_DBTRAIL_URL")
	if url == "" {
		t.Skip("OE_E2E_DBTRAIL_URL is not set")
	}
	family := os.Getenv("OE_E2E_FAMILY")
	srcHost, srcPort, err := net.SplitHostPort(os.Getenv("OE_E2E_SOURCE"))
	if err != nil {
		t.Fatal(err)
	}
	provider, published := "percona-xtradb-cluster", map[string]string{"host": "db-haproxy.ns.svc.cluster.local", "port": srcPort, "username": "root", "password": "testroot"}
	if family == familyPostgres {
		provider = "provider-cloudnative-pg"
		published = map[string]string{"host": "db-rw", "port": srcPort, "username": "postgres", "password": "testpg", "database": "shop"}
	}
	noName := family == familyPostgres && os.Getenv("OE_E2E_PG_NO_NAME") != ""
	choose := []string{"shop"}
	if noName {
		// What Percona PostgreSQL publishes: no database name, its primary.
		provider = "provider-percona-postgresql"
		published["host"] = "db-primary.ns.svc"
		delete(published, "database")
		choose = []string{"oe_e2e_app"}
		pg := &connection{Host: srcHost, Port: srcPort, Username: "postgres", Password: published["password"], Database: "postgres"}
		itPGTry(t, &connection{Host: srcHost, Port: srcPort, Username: "postgres", Password: published["password"], Database: "shop"}, itPGDropRole("dbtrail_db"))
		itPGTry(t, pg, `SELECT pg_catalog.pg_drop_replication_slot(slot_name) FROM pg_catalog.pg_replication_slots WHERE slot_name = 'bintrail_oe_e2e_app' AND NOT active`)
		itPGTry(t, pg, `DROP DATABASE IF EXISTS oe_e2e_app WITH (FORCE)`)
		itPG(t, pg, `CREATE DATABASE oe_e2e_app`)
	}
	odd := []string{"oe odd sp", "oe_odd`bt", "oe_odd%", "oe_odd'ap"}
	oddNames := family == familyMySQL && os.Getenv("OE_E2E_ODD_NAMES") != ""
	if oddNames {
		choose = append(choose, odd...)
	}
	direct := &connection{Host: srcHost, Port: srcPort, Username: published["username"], Password: published["password"], Database: published["database"]}
	if noName {
		direct.Database = "oe_e2e_app"
	}

	// The table the writes go to, published for PostgreSQL.
	if family == familyPostgres {
		itPGTry(t, direct, itPGDropRole("dbtrail_db"), `DROP PUBLICATION IF EXISTS bintrail_pub`, `DROP TABLE IF EXISTS public.e2e_t`)
		itPG(t, direct, `CREATE TABLE public.e2e_t (id bigint PRIMARY KEY)`, `ALTER TABLE public.e2e_t REPLICA IDENTITY FULL`, `CREATE PUBLICATION bintrail_pub FOR TABLE public.e2e_t`)
	} else {
		itMySQL(t, direct, "DROP USER IF EXISTS 'dbtrail_db'@'%'", "CREATE DATABASE IF NOT EXISTS shop", "DROP TABLE IF EXISTS shop.e2e_t", "CREATE TABLE shop.e2e_t (id BIGINT PRIMARY KEY)")
		for _, d := range odd {
			q := "`" + strings.ReplaceAll(d, "`", "``") + "`"
			itMySQL(t, direct, "DROP DATABASE IF EXISTS "+q)
			if oddNames {
				itMySQL(t, direct, "CREATE DATABASE "+q, "CREATE TABLE "+q+".e2e_t (id BIGINT PRIMARY KEY)")
			}
		}
	}

	h := newHarness(t, provider)
	h.ev.conn = published
	h.srv.family = family
	h.srv.skipCAVerify = true
	h.srv.probeMySQL, h.srv.probePostgres, h.srv.listDatabases, h.srv.openAdmin = probeMySQL, probePostgres, listDatabases, openAdmin
	h.srv.dbtrail = newDBTrailClient(url, os.Getenv("OE_E2E_MONITOR_TOKEN"))
	h.srv.registration = newRegistrationClient(url, os.Getenv("OE_E2E_REGISTER_TOKEN"))
	h.srv.dbtrail.namespace, h.srv.dbtrail.release = "dbtrail", "dbtrail"
	h.srv.registration.namespace, h.srv.registration.release = "dbtrail", "dbtrail"

	// The tab offers the databases the instance has, and the click names
	// shop: on MySQL DBTrail saves it as the server's list, which the plan
	// then grants on, with no edit by hand in between.
	_, st, body := h.status(t, instanceQuery, "tok")
	t.Logf("status before: databases %+v, left out %+v, refusal %q", st.TurnOn.Databases, st.TurnOn.LeftOut, st.TurnOn.Refusal)
	if family == familyMySQL || noName {
		for _, want := range choose {
			if !slices.ContainsFunc(st.TurnOn.Databases, func(d offeredDatabase) bool { return d.Name == want }) {
				t.Fatalf("status offers no %q: %s", want, body)
			}
		}
	}
	if code, resp, body := h.turnOn(t, instanceQuery, "tok", pick(choose...)); code != 200 || !(resp.Started || resp.AlreadyOn) {
		t.Fatalf("turn on: %d %s", code, body)
	}
	waitCapturing(t, h, "root", "postgres")
	servers, err := h.srv.dbtrail.servers(context.Background())
	if err != nil || len(servers) != 1 {
		t.Fatalf("saved: %+v %v", servers, err)
	}
	t.Logf("saved: schemas %q, database %q", servers[0].Schemas, servers[0].SourceDatabase)
	switch {
	case family == familyMySQL:
		if got := sortedCopy(consoleSplitSchemas(servers[0].Schemas)); !slices.Equal(got, sortedCopy(choose)) {
			t.Fatalf("saved schemas %q, want %q", got, sortedCopy(choose))
		}
	case noName:
		if servers[0].SourceDatabase != "oe_e2e_app" {
			t.Fatalf("saved database %q", servers[0].SourceDatabase)
		}
		var slot string
		if err := itPGQuery(direct, `SELECT slot_name FROM pg_catalog.pg_replication_slots WHERE database = 'oe_e2e_app'`, &slot); err != nil || slot != "bintrail_oe_e2e_app" {
			t.Fatalf("slot in oe_e2e_app: %q %v", slot, err)
		}
		// The tab finds the server it added, and checks its database.
		_, st, body = h.status(t, instanceQuery, "tok")
		if st.DBTrail.Server == nil || st.Capture.Database != "oe_e2e_app" || st.Capture.DatabaseAssumed || !st.Capture.Checked {
			t.Fatalf("status after: %s", body)
		}
		t.Logf("status after: server %s, settings read in %s", st.DBTrail.Server.Name, st.Capture.Database)
	}

	// Writes, one row every 10 ms, through the whole change.
	var inserted atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		write := writer(t, family, direct)
		defer write(0)
		for id := int64(1); ; id++ {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
			}
			if err := write(id); err != nil {
				t.Errorf("write %d: %v", id, err)
				return
			}
			inserted.Store(id)
		}
	}()
	time.Sleep(3 * time.Second)

	if os.Getenv("OE_E2E_ROLLBACK") != "" {
		// After the plugin's own check, take away what the capture needs and
		// DBTrail's checks do not ask: its start is refused, DBTrail goes back.
		verifyOwnLogin = func(ctx context.Context, conn *connection, encrypt bool, p ownLoginPlan, f ownFacts) error {
			if err := verifyLogin(ctx, conn, encrypt, p, f); err != nil {
				return err
			}
			if family == familyPostgres {
				itPG(t, direct, `ALTER ROLE dbtrail_db NOREPLICATION`)
			} else {
				itMySQL(t, direct, "REVOKE REPLICATION SLAVE ON *.* FROM 'dbtrail_db'@'%'")
			}
			return nil
		}
		t.Cleanup(func() { verifyOwnLogin = verifyLogin })
	}
	_, p, body := h.ownPlan(t)
	if p.Action != ownCreate || (noName && p.Database != "oe_e2e_app") {
		t.Fatalf("plan: %s", body)
	}
	t.Logf("plan: %s", body)
	start := time.Now()
	code, res, body := h.ownApply(t, planBody(p))
	took := time.Since(start)
	t.Logf("the click took %s: %d %s", took.Round(time.Millisecond), code, body)
	if code != 200 {
		t.Fatalf("apply: %d %s", code, body)
	}
	wantUser := "dbtrail_db"
	if os.Getenv("OE_E2E_ROLLBACK") != "" {
		wantUser = published["username"]
		// PostgreSQL: the checks pass without REPLICATION and the start is
		// refused; MySQL's checks ask for REPLICATION SLAVE.
		want := map[string]string{familyPostgres: "rolled_back", familyMySQL: "checks_failed"}[family]
		if res.ErrorCode != want || res.Login != "old" {
			t.Errorf("rollback: %+v", res)
		}
	} else if res.Login != "new" || res.ErrorCode != "" {
		t.Errorf("result: %+v", res)
	}
	waitCapturing(t, h, wantUser)

	time.Sleep(5 * time.Second)
	close(stop)
	wg.Wait()
	n := inserted.Load()
	got, distinct := waitIndexed(t, family, n)
	t.Logf("%d rows written, %d INSERT events indexed, %d distinct keys", n, got, distinct)
	if got != n || distinct != n {
		t.Errorf("lost or doubled: %d written, %d events, %d keys", n, got, distinct)
	}
	if noName {
		var granted bool
		if err := itPGQuery(direct, `SELECT pg_catalog.has_table_privilege('dbtrail_db', 'public.e2e_t', 'SELECT')`, &granted); err != nil || !granted {
			t.Errorf("dbtrail_db cannot read oe_e2e_app's table: %t %v", granted, err)
		}
	}
	// A row in each oddly named database, captured as the new login.
	for i, d := range odd {
		if !oddNames {
			break
		}
		itMySQL(t, direct, fmt.Sprintf("INSERT INTO `%s`.e2e_t VALUES (%d)", strings.ReplaceAll(d, "`", "``"), i+1))
		if got, _ := waitIndexedIn(t, d, 1); got != 1 {
			t.Errorf("%q: %d events indexed", d, got)
		} else {
			t.Logf("%q: its row is captured", d)
		}
	}
}

func sortedCopy(s []string) []string {
	c := slices.Clone(s)
	slices.Sort(c)
	return c
}

// itPGQuery reads one value as conn, over TLS.
func itPGQuery(conn *connection, q string, into any) error {
	ctx := context.Background()
	cfg, err := pgConfig(conn, true)
	if err != nil {
		return err
	}
	pg, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pg.Close(ctx)
	return pg.QueryRow(ctx, q).Scan(into)
}

// waitCapturing waits until DBTrail lists the server captured with one of
// users and its monitor running.
func waitCapturing(t *testing.T, h *harness, users ...string) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		var raw struct {
			Servers []struct {
				Name         string `json:"name"`
				SourceUser   string `json:"source_user"`
				MonitorState string `json:"monitor_state"`
			} `json:"servers"`
		}
		err := h.srv.dbtrail.get(context.Background(), "/api/servers", &raw)
		for _, s := range raw.Servers {
			if s.Name != "db.ns" {
				continue
			}
			last = s.SourceUser + " " + s.MonitorState
			for _, u := range users {
				if s.SourceUser == u && s.MonitorState == "running" {
					t.Logf("DBTrail captures as %s", u)
					return
				}
			}
		}
		if err != nil {
			last = fmt.Sprint(err, len(raw.Servers))
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("not capturing as %v: %s", users, last)
}

func writer(t *testing.T, family string, conn *connection) func(int64) error {
	t.Helper()
	ctx := context.Background()
	if family == familyPostgres {
		cfg, err := pgConfig(conn, true)
		if err != nil {
			t.Fatal(err)
		}
		pg, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		return func(id int64) error {
			if id == 0 {
				return pg.Close(ctx)
			}
			_, err := pg.Exec(ctx, "INSERT INTO public.e2e_t VALUES ($1)", id)
			return err
		}
	}
	db, _, err := openMySQL(conn, true)
	if err != nil {
		t.Fatal(err)
	}
	return func(id int64) error {
		if id == 0 {
			return db.Close()
		}
		_, err := db.Exec("INSERT INTO shop.e2e_t VALUES (?)", id)
		return err
	}
}

// waitIndexed counts the INSERT events of e2e_t in every index database of
// the index server, until there are want or a minute passed.
func waitIndexed(t *testing.T, family string, want int64) (int64, int64) {
	t.Helper()
	schema := "shop"
	if family == familyPostgres {
		schema = "public"
	}
	return waitIndexedIn(t, schema, want)
}

// waitIndexedIn is waitIndexed for e2e_t of one schema.
func waitIndexedIn(t *testing.T, schema string, want int64) (int64, int64) {
	t.Helper()
	db, err := sql.Open("mysql", os.Getenv("OE_E2E_INDEX"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var got, distinct int64
	for range 60 {
		got, distinct = 0, 0
		rows, err := db.Query("SELECT TABLE_SCHEMA FROM information_schema.TABLES WHERE TABLE_NAME = 'binlog_events'")
		if err != nil {
			t.Fatal(err)
		}
		var dbs []string
		for rows.Next() {
			var s string
			_ = rows.Scan(&s)
			dbs = append(dbs, s)
		}
		rows.Close()
		for _, d := range dbs {
			var g, k int64
			q := "SELECT COUNT(*), COUNT(DISTINCT pk_values) FROM `" + strings.ReplaceAll(d, "`", "``") + "`.binlog_events WHERE schema_name = ? AND table_name = 'e2e_t' AND event_type = 1"
			if err := db.QueryRow(q, schema).Scan(&g, &k); err != nil {
				t.Fatal(err)
			}
			got, distinct = got+g, distinct+k
		}
		if got >= want {
			return got, distinct
		}
		time.Sleep(time.Second)
	}
	return got, distinct
}
