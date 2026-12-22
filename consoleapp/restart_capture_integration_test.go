//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/streamrun"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

func setSource(t *testing.T, reg *console.Registry, id, dsn string) {
	t.Helper()
	if err := reg.UpdateWith(id, func(e console.ServerEntry) (console.ServerEntry, bool) { e.SourceDSN = dsn; return e, true }); err != nil {
		t.Fatal(err)
	}
}

func waitRestart(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// Against a real MySQL: capture goes on as the new user from where it was,
// with every change once and the same identity; a recorded loss nobody
// acknowledged stays so; a login that is refused shows as a failed capture,
// and the previous one brings it back.
func TestIntegrationRestartCaptureMySQL(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, bootName := testutil.CreateTestDB(t)
	src, err := sql.Open("mysql", testutil.BaseDSN()+"/?parseTime=true")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() }) // after the cleanups that use it
	n := time.Now().UnixNano() % 1e9
	schema, user := fmt.Sprintf("relogin_%d", n), fmt.Sprintf("relogin%d", n)
	t.Cleanup(func() {
		_, _ = src.Exec("DROP DATABASE IF EXISTS " + schema)
		_, _ = src.Exec("DROP USER IF EXISTS '" + user + "'@'%'")
	})
	for _, q := range []string{
		"CREATE DATABASE " + schema,
		"CREATE TABLE " + schema + ".items (id INT PRIMARY KEY, qty INT)",
		"CREATE USER '" + user + "'@'%' IDENTIFIED BY 'Min1-pass'",
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '" + user + "'@'%'",
		"GRANT SELECT ON " + schema + ".* TO '" + user + "'@'%'",
	} {
		testutil.MustExec(t, src, q)
	}
	rootDSN := testutil.BaseDSN() + "/"
	minDSN := user + ":Min1-pass" + rootDSN[strings.LastIndex(rootDSN, "@"):]

	reg := testRegistryWithEntries(t, console.ServerEntry{Name: "relogin", DSN: "u:p@tcp(127.0.0.1:1)/x", SourceDSN: rootDSN, Schemas: schema, MonitorDesired: true})
	id := reg.List()[0].ID
	sup := newMonitorSupervisor(ctx, testutil.IntegrationDSN(bootName), reg, nil)
	derived, err := sup.DeriveIndexDSN(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.UpdateWith(id, func(e console.ServerEntry) (console.ServerEntry, bool) { e.DSN = derived; return e, true }); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = src.Exec("DROP DATABASE IF EXISTS bintrail_idx_" + id) })
	entry, _ := reg.Get(id)
	if err := sup.Start(ctx, entry); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sup.Stop(context.Background(), id) })
	idx, err := sql.Open("mysql", derived)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	waitStreamLive(t, src, idx, schema, "items", "id")
	str := func(q string, args ...any) string {
		t.Helper()
		var s sql.NullString
		if err := idx.QueryRow(q, args...).Scan(&s); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return s.String
	}
	identity := str("SELECT GROUP_CONCAT(DISTINCT bintrail_id) FROM bintrail_servers")
	testutil.MustExec(t, idx, "UPDATE stream_state SET gap_lost_at = UTC_TIMESTAMP(), gap_lost_detail = 'lost for the test', gap_acked_at = NULL WHERE id = 1")

	testutil.MustExec(t, src, "INSERT INTO "+schema+".items VALUES (1, 1)")
	setSource(t, reg, id, minDSN)
	if err := sup.RestartCapture(ctx, id); err != nil {
		t.Fatal(err)
	}
	testutil.MustExec(t, src, "INSERT INTO "+schema+".items VALUES (2, 1)")
	once := func(pk string) bool {
		return str("SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND pk_values = ?", schema, pk) == "1"
	}
	waitRestart(t, "the changes around the restart", func() bool { return once("1") && once("2") })
	var dumps int
	if err := src.QueryRow("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE USER = ? AND COMMAND LIKE 'Binlog Dump%'", user).Scan(&dumps); err != nil || dumps != 1 {
		t.Errorf("binary log readers of the new user = %d, %v; want 1", dumps, err)
	}
	if st := sup.Status(id); st.State != "lost_position" || st.LastError != "lost for the test" || !st.SourceConnected || !st.CaptureConnected {
		t.Errorf("status = %+v, want the recorded loss still raised", st)
	}
	if got := str("SELECT gap_acked_at FROM stream_state WHERE id = 1"); got != "" {
		t.Errorf("the restart acknowledged the loss at %s", got)
	}
	if got := str("SELECT GROUP_CONCAT(DISTINCT bintrail_id) FROM bintrail_servers"); got != identity {
		t.Errorf("identity %s became %s", identity, got)
	}
	if got := str("SELECT GROUP_CONCAT(field_changed) FROM bintrail_server_changes"); got != "username" {
		t.Errorf("recorded changes of server = %q, want username alone (internal/console serverChangesSince leaves that one out)", got)
	}

	// A reload of the schema asked for with the entry read before the change
	// runs with the login saved now.
	if reloaded, err := sup.ReloadSchema(ctx, entry); err != nil || !reloaded {
		t.Fatalf("ReloadSchema: %v %v", reloaded, err)
	}
	waitRestart(t, "the reload to read as the new user", func() bool {
		_ = src.QueryRow("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE USER = ? AND COMMAND LIKE 'Binlog Dump%'", user).Scan(&dumps)
		return dumps == 1 && sup.Status(id).SourceConnected
	})

	// A login the server refuses, then the one before.
	setSource(t, reg, id, strings.Replace(minDSN, "Min1-pass", "wr0ng", 1))
	if err := sup.RestartCapture(ctx, id); err != nil {
		t.Fatal(err)
	}
	waitRestart(t, "the refused login to show", func() bool { return sup.Status(id).State == "failed" })
	if got := sup.Status(id).ErrorCode; got != console.MonitorErrSourceLogin {
		t.Errorf("a password the source refuses: error code %q, want %q", got, console.MonitorErrSourceLogin)
	}
	if st := sup.Status(id); !strings.Contains(st.LastError, "Access denied") || strings.Contains(st.LastError, "wr0ng") || st.SourceConnected || st.CaptureConnected {
		t.Errorf("status = %+v", st)
	}
	setSource(t, reg, id, minDSN)
	if err := sup.RestartCapture(ctx, id); err != nil {
		t.Fatal(err)
	}
	testutil.MustExec(t, src, "INSERT INTO "+schema+".items VALUES (3, 1)")
	waitRestart(t, "a change after going back", func() bool { return once("3") })
	for _, pk := range []string{"1", "2", "3"} {
		if !once(pk) {
			t.Errorf("change %s is not in the index exactly once", pk)
		}
	}

	// Through POST /api/servers/{id}/source-login with the real supervisor: a
	// user that passes the checks loses REPLICATION SLAVE before the capture
	// starts (the controller below takes it away once the checks ran), so
	// the helper connection opens and the source refuses the binlog stream.
	// The change goes back to the login before, inside the answer's wait.
	lose := fmt.Sprintf("relogin_lose%d", n)
	t.Cleanup(func() { _, _ = src.Exec("DROP USER IF EXISTS '" + lose + "'@'%'") })
	for _, q := range []string{
		"CREATE USER '" + lose + "'@'%' IDENTIFIED BY 'Lose1-pass'",
		"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '" + lose + "'@'%'",
		"GRANT SELECT ON " + schema + ".* TO '" + lose + "'@'%'",
	} {
		testutil.MustExec(t, src, q)
	}
	ctrl := doctorThen{MonitorController: sup, after: func() {
		testutil.MustExec(t, src, "REVOKE REPLICATION SLAVE ON *.* FROM '"+lose+"'@'%'")
	}}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:18095", Token: "t", Registry: reg, MonitorCtrl: ctrl})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "http://127.0.0.1:18095/api/servers/"+id+"/source-login", strings.NewReader(`{"user":"`+lose+`","password":"Lose1-pass"}`))
	req.Host = "127.0.0.1:18095"
	req.Header.Set("Authorization", "Bearer t")
	rec := httptest.NewRecorder()
	began := time.Now()
	srv.Handler().ServeHTTP(rec, req)
	took := time.Since(began)
	var out struct {
		Login, Error string
		ErrorCode    string `json:"error_code"`
		Capturing    bool
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || rec.Code != 200 {
		t.Fatalf("source-login = %d %s", rec.Code, rec.Body)
	}
	t.Logf("source-login losing REPLICATION SLAVE, in %s: %s", took.Round(time.Millisecond), out.Error)
	if out.Login != "old" || out.ErrorCode != "rolled_back" || !out.Capturing {
		t.Errorf("answer = %s, want the previous login back and capturing", rec.Body)
	}
	if e, _ := reg.Get(id); e.SourceDSN != minDSN {
		t.Errorf("saved source %q, want the previous login", e.SourceDSN)
	}
	testutil.MustExec(t, src, "INSERT INTO "+schema+".items VALUES (4, 1)")
	waitRestart(t, "a change after the way back", func() bool { return once("4") })
	if !once("3") {
		t.Error("change 3 is not in the index exactly once after the way back")
	}
}

// Against a real PostgreSQL: the same slot is read as the new role, several
// times in a row, with every change once; a role that may not replicate shows
// as a failed capture.
func TestIntegrationRestartCapturePostgres(t *testing.T) {
	adminDSN := testutil.SkipIfNoPostgres(t)
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, bootName := testutil.CreateTestDB(t)
	pg, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	// Closed after the cleanups that use it.
	t.Cleanup(func() { pg.Close(context.Background()) })
	const slot, pub, tbl = "relogin_3465", "relogin_3465_pub", "relogin_3465_t"
	exec := func(q string) {
		t.Helper()
		if _, err := pg.Exec(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	dropAll := func() {
		waitRestart(t, "the slot to be free", func() bool {
			_, err := pg.Exec(context.Background(), "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '"+slot+"'")
			return err == nil
		})
		exec("DROP PUBLICATION IF EXISTS " + pub)
		exec("DROP TABLE IF EXISTS " + tbl)
		exec("DROP ROLE IF EXISTS relogin_min")
		exec("DROP ROLE IF EXISTS relogin_norepl")
	}
	dropAll()
	t.Cleanup(dropAll)
	for _, q := range []string{
		"CREATE TABLE " + tbl + " (id int PRIMARY KEY, v text)",
		"ALTER TABLE " + tbl + " REPLICA IDENTITY FULL",
		"CREATE PUBLICATION " + pub + " FOR TABLE " + tbl,
		"CREATE ROLE relogin_min LOGIN REPLICATION PASSWORD 'p@ss:/?#% ñ'",
		"CREATE ROLE relogin_norepl LOGIN PASSWORD 'x'",
		"GRANT SELECT ON " + tbl + " TO relogin_min, relogin_norepl",
	} {
		exec(q)
	}
	as := func(user, pw string) string {
		u, err := url.Parse(adminDSN)
		if err != nil {
			t.Fatal(err)
		}
		u.User = url.UserPassword(user, pw)
		return u.String()
	}
	minDSN := as("relogin_min", "p@ss:/?#% ñ")

	reg := testRegistryWithEntries(t, console.ServerEntry{Name: "relogin-pg", DSN: "u:p@tcp(127.0.0.1:1)/x", SourceDSN: adminDSN,
		Flavor: console.FlavorPostgres, SourceSlot: slot, SourcePublication: pub, Schemas: "public", MonitorDesired: true})
	id := reg.List()[0].ID
	sup := newMonitorSupervisor(ctx, testutil.IntegrationDSN(bootName), reg, nil)
	derived, err := sup.DeriveIndexDSN(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.UpdateWith(id, func(e console.ServerEntry) (console.ServerEntry, bool) { e.DSN = derived; return e, true }); err != nil {
		t.Fatal(err)
	}
	idx, err := sql.Open("mysql", derived)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = sup.Stop(context.Background(), id)
		_, _ = idx.Exec("DROP DATABASE IF EXISTS bintrail_idx_" + id)
		idx.Close()
	})
	entry, _ := reg.Get(id)
	if err := sup.Start(ctx, entry); err != nil {
		t.Fatal(err)
	}
	connected := func() bool { return sup.Status(id).SourceConnected }
	waitRestart(t, "the first start", connected)
	next := 0
	insert := func() {
		next++
		exec(fmt.Sprintf("INSERT INTO %s VALUES (%d, 'x')", tbl, next))
	}
	count := func(id int) (n int) {
		_ = idx.QueryRow("SELECT COUNT(*) FROM binlog_events WHERE table_name = ? AND pk_values = ?", tbl, fmt.Sprint(id)).Scan(&n)
		return n
	}
	insert()
	for i, dsn := range []string{minDSN, adminDSN, minDSN, minDSN} {
		setSource(t, reg, id, dsn)
		if err := sup.RestartCapture(ctx, id); err != nil {
			t.Fatal(err)
		}
		insert()
		waitRestart(t, "the restarted capture", func() bool {
			st := sup.Status(id)
			if st.State == "failed" {
				t.Fatalf("restart %d: %+v", i, st)
			}
			return st.SourceConnected
		})
		insert()
	}
	var user string
	if err := pg.QueryRow(ctx, "SELECT a.usename FROM pg_replication_slots s JOIN pg_stat_activity a ON a.pid = s.active_pid WHERE s.slot_name = $1", slot).Scan(&user); err != nil || user != "relogin_min" {
		t.Errorf("the slot is read as %q, %v; want relogin_min", user, err)
	}

	// Through POST /api/servers/{id}/source-login: a role that may not
	// replicate passes the checks, the source refuses it when capture starts,
	// and the change goes back to the role before, inside the answer's wait.
	srv, err := console.New(console.Config{Listen: "127.0.0.1:18094", Token: "t", Registry: reg, MonitorCtrl: sup})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "http://127.0.0.1:18094/api/servers/"+id+"/source-login", strings.NewReader(`{"user":"relogin_norepl","password":"x"}`))
	req.Host = "127.0.0.1:18094"
	req.Header.Set("Authorization", "Bearer t")
	rec := httptest.NewRecorder()
	began := time.Now()
	srv.Handler().ServeHTTP(rec, req)
	took := time.Since(began)
	var out struct {
		Login, Error string
		ErrorCode    string `json:"error_code"`
		Capturing    bool
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || rec.Code != 200 {
		t.Fatalf("source-login = %d %s", rec.Code, rec.Body)
	}
	t.Logf("source-login without REPLICATION, in %s: %s", took.Round(time.Millisecond), rec.Body)
	if now, _ := reg.Get(id); out.Login != "old" || out.ErrorCode != "rolled_back" || !out.Capturing || now.SourceDSN != minDSN {
		t.Errorf("answer %+v, saved %q; want the previous login back and capturing", out, now.SourceDSN)
	}
	insert()
	waitRestart(t, "a change after the way back", func() bool { return count(next) > 0 })
	if err := pg.QueryRow(ctx, "SELECT a.usename FROM pg_replication_slots s JOIN pg_stat_activity a ON a.pid = s.active_pid WHERE s.slot_name = $1", slot).Scan(&user); err != nil || user != "relogin_min" {
		t.Errorf("after the way back the slot is read as %q, %v; want relogin_min", user, err)
	}

	setSource(t, reg, id, as("relogin_norepl", "x"))
	if err := sup.RestartCapture(ctx, id); err != nil {
		t.Fatal(err)
	}
	insert()
	waitRestart(t, "the role that may not replicate to show", func() bool { return sup.Status(id).State == "failed" })
	t.Logf("without REPLICATION: %s", sup.Status(id).LastError)
	if st := sup.Status(id); st.ErrorCode != console.MonitorErrSourceLogin {
		t.Errorf("error code = %q, want %q", st.ErrorCode, console.MonitorErrSourceLogin)
	}
	setSource(t, reg, id, minDSN)
	if err := sup.RestartCapture(ctx, id); err != nil {
		t.Fatal(err)
	}
	waitRestart(t, "the last change", func() bool { return count(next) > 0 })
	for i := 1; i <= next; i++ {
		if n := count(i); n != 1 {
			t.Errorf("change %d is in the index %d times, want once", i, n)
		}
	}
}

// doctorThen runs after once the checks ran, before the change is saved: it
// changes the source the way a password rotation or a revoked privilege does
// between the checks and the capture.
type doctorThen struct {
	console.MonitorController
	after func()
}

func (d doctorThen) Doctor(ctx context.Context, e console.ServerEntry) (*console.DoctorReport, error) {
	r, err := d.MonitorController.Doctor(ctx, e)
	d.after()
	return r, err
}

// A process that waits for the capture lock starts, once it takes it, with
// the server as saved then: a login changed meanwhile in another process is
// the one it captures with, and a server stopped meanwhile is not started.
func TestIntegrationLockWaiterReadsTheServerAgain(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	shortCaptureLockTimings(t)
	for _, c := range []struct {
		name      string
		meanwhile func(reg *console.Registry, id string)
		want      string // the source the stream starts with; "" none
	}{
		{"login changed", func(reg *console.Registry, id string) {
			setSource(t, reg, id, "new_login:New1-pass@tcp(127.0.0.1:1)/")
		}, "new_login:New1-pass@tcp(127.0.0.1:1)/"},
		{"stopped", func(reg *console.Registry, id string) { setDesired(t, reg, id, false) }, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			bootDB, bootName := testutil.CreateTestDB(t)
			reg := testRegistryWithEntries(t, console.ServerEntry{Name: "waiter", DSN: "u:p@tcp(127.0.0.1:1)/x",
				SourceDSN: "old_login:Old1-pass@tcp(127.0.0.1:1)/", MonitorDesired: true})
			id := reg.List()[0].ID
			sup := newMonitorSupervisor(ctx, testutil.IntegrationDSN(bootName), reg, nil)
			derived, err := sup.DeriveIndexDSN(id)
			if err != nil {
				t.Fatal(err)
			}
			if err := reg.UpdateWith(id, func(e console.ServerEntry) (console.ServerEntry, bool) {
				e.DSN, e.SourceServerID = derived, 4242
				return e, true
			}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _, _ = bootDB.Exec("DROP DATABASE IF EXISTS bintrail_idx_" + id) })
			started := make(chan string, 4)
			sup.streamFn = func(c context.Context, cfg streamrun.Config) error {
				started <- cfg.SourceDSN
				<-c.Done()
				return c.Err()
			}
			// GET_LOCK is the server's: another connection to it holds the name.
			held, err := tryCaptureLock(ctx, testutil.IntegrationDSN(bootName), monitorLockName(id))
			if err != nil || held == nil {
				t.Fatalf("the other process's lock: %v %v", held, err)
			}
			entry, _ := reg.Get(id)
			if err := sup.Start(ctx, entry); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = sup.Stop(context.Background(), id) })
			waitRestart(t, "the wait for the lock", func() bool { return sup.Status(id).Phase == monitorPhaseLockWaiting })
			c.meanwhile(reg, id)
			held.Release()
			wait := 20 * time.Second
			if c.want == "" {
				wait = 6 * time.Second // the takeover delay is 2 s here
			}
			select {
			case got := <-started:
				if got != c.want {
					t.Errorf("the stream started with %q, want %q", got, c.want)
				}
			case <-time.After(wait):
				if c.want != "" {
					t.Fatalf("the stream never started; status %+v", sup.Status(id))
				}
				if st := sup.Status(id); st.State != "stopped" {
					t.Errorf("a server stopped meanwhile: %+v, want stopped", st)
				}
			}
		})
	}
}
