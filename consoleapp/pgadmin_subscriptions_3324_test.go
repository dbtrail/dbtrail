package consoleapp

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/shim"
)

// #3324 views: the admin's connection lists the PostgreSQL servers as
// subscriptions, read from the web interface with its own console session.

// The real console's server list, read over the real port: one row per
// PostgreSQL server with a source, none for a MySQL one, and no password of
// any source anywhere (rows, errors, log).
func TestPGAdminSubscriptions_realConsole(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	dir := t.TempDir()
	if err := console.SetAuthPassword(dir+"/auth.yaml", "admin", pgAdminPassword); err != nil {
		t.Fatal(err)
	}
	reg, err := console.LoadRegistry(dir + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []console.ServerEntry{
		{Name: "Shop Main", DSN: "root:pw@tcp(idx:3306)/bintrail_idx_a", Flavor: "postgres",
			SourceDSN: "postgres://repl:PGMARK3324@pg.internal:5433/appdb", SourceSlot: "bintrail_appdb", SourcePublication: "bintrail_pub", MonitorDesired: true},
		// An installation holds one family, so a MySQL server is left out by
		// TestPGAdminSubscriptions_consoleAnswers, on a mixed list.
		{Name: "pg-no-source", DSN: "root:pw@tcp(idx:3306)/bintrail_idx_c", Flavor: "postgres"},
	} {
		if _, err := reg.Add(e); err != nil {
			t.Fatal(err)
		}
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Registry: reg, AuthPath: dir + "/auth.yaml", Token: "tok"})
	if err != nil {
		t.Fatal(err)
	}
	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Serve(ctx, hl) }()
	a := newPGAdminLogin(srv, "http://"+hl.Addr().String(), nil)
	madeUp, err := shim.MadeUpPortTLS()
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- servePGPortAdmin(ctx, srv, ln, 0, newPGPortResultBudget(), madeUp.Config, newPGSourceSlots(defaultPGRouterMaxSourceConns), nil, nil, nil, nil, a)
	}()
	defer func() { cancel(); <-done }()
	host, port, _ := net.SplitHostPort(ln.Addr().String())
	cfg, err := pgx.ParseConfig(fmt.Sprintf("host=%s port=%s user=admin dbname=postgres sslmode=require connect_timeout=10", host, port))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Password = pgAdminPassword
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())

	read := func(q string) (rows [][]string) {
		t.Helper()
		r, err := conn.Query(ctx, q, pgx.QueryExecModeSimpleProtocol)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer r.Close()
		for r.Next() {
			var row []string
			for _, v := range r.RawValues() {
				row = append(row, string(v))
			}
			rows = append(rows, row)
		}
		if err := r.Err(); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return rows
	}
	subs := read("SELECT * FROM pg_subscription")
	if len(subs) != 1 {
		t.Fatalf("pg_subscription: %v, want the one PostgreSQL server with a source", subs)
	}
	s := subs[0]
	if s[3] != "Shop Main" || s[5] != "t" || s[10] != "host=pg.internal port=5433 user=repl dbname=appdb" || s[11] != "bintrail_appdb" || s[13] != "{bintrail_pub}" {
		t.Errorf("pg_subscription row %q", s)
	}
	if got := read("SHOW dbtrail.subscription_status"); len(got) != 1 || got[0][0] != "Shop Main" || got[0][2] != "unknown" {
		t.Errorf("subscription_status %q, want Shop Main unknown (this console runs no capture, so it does not know)", got)
	}
	if got := read(`SELECT subname AS "Name"
,  pg_catalog.pg_get_userbyid(subowner) AS "Owner"
,  subenabled AS "Enabled"
,  subpublications AS "Publication"
FROM pg_catalog.pg_subscription
WHERE subdbid = (SELECT oid
                 FROM pg_catalog.pg_database
                 WHERE datname = pg_catalog.current_database())ORDER BY 1;`); len(got) != 1 || got[0][1] != "admin" {
		t.Errorf(`\dRs %q, want the server owned by the admin's login`, got)
	}
	all := fmt.Sprint(subs, read("SELECT * FROM pg_stat_subscription"))
	for _, secret := range []string{"PGMARK3324", pgAdminPassword} {
		if strings.Contains(all, secret) || strings.Contains(logs.String(), secret) {
			t.Errorf("%q is in the rows or the log", secret)
		}
	}
	if strings.Contains(all, "pg-no-source") {
		t.Error("a server with no source is listed")
	}

	// psql's own \dRs and \dRs+, where docker is there to run it.
	if _, err := exec.LookPath("docker"); err == nil {
		for _, major := range []string{"15", "16", "17", "18"} {
			for _, cmd := range []string{`\dRs`, `\dRs+`} {
				out, err := exec.Command("docker", "run", "--rm", "--network", "host", "-e", "PGPASSWORD="+pgAdminPassword, "postgres:"+major, "psql",
					fmt.Sprintf("host=127.0.0.1 port=%s user=admin dbname=postgres sslmode=require", port), "-X", "-c", cmd).CombinedOutput()
				if err != nil || !strings.Contains(string(out), "Shop Main") || strings.Contains(string(out), "PGMARK3324") {
					t.Errorf("psql %s %s: %v\n%s", major, cmd, err, out)
				}
				t.Logf("psql %s %s:\n%s", major, cmd, out)
			}
		}
	} else {
		t.Log("no docker: psql is not tried")
	}
}

// What the router tells the client when the web interface cannot be read:
// a session that ended, a refusal, no answer; and the last error of a
// failed capture, read from its monitor.
func TestPGAdminSubscriptions_consoleAnswers(t *testing.T) {
	status := http.StatusOK
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/servers", func(w http.ResponseWriter, r *http.Request) {
		if c, err := r.Cookie(consoleSessionCookie); err != nil || c.Value != "sess-1" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"servers": []map[string]any{
			{"id": "p1", "name": "pg1", "flavor": "postgres", "has_source": true, "monitor_desired": true, "monitor_state": "failed"},
			{"id": "m1", "name": "my1", "flavor": "mysql", "has_source": true, "monitor_state": "failed"},
			{"id": "p2", "name": "pg2", "flavor": "postgres", "has_source": true, "monitor_state": "running"},
			{"id": "p3", "name": "pg3", "flavor": "postgres"},
		}, "mixed": map[string]any{}})
	})
	monitorAsked := map[string]bool{}
	mux.HandleFunc("GET /api/servers/{id}/monitor", func(w http.ResponseWriter, r *http.Request) {
		monitorAsked[r.PathValue("id")] = true
		_ = json.NewEncoder(w).Encode(map[string]any{"monitor": map[string]any{"state": "failed", "last_error": "slot is invalidated"}})
	})
	ts := httptest.NewServer(mux)
	a := newPGAdminLogin(nil, ts.URL, nil)
	sess := &pgAdminSession{user: "admin", remote: "10.0.0.1", cookie: &http.Cookie{Name: consoleSessionCookie, Value: "sess-1"}}
	ctx := context.Background()

	got, perr := a.subscriptions(ctx, sess)
	if perr != nil || len(got) != 2 || got[0].Name != "pg1" || got[1].Name != "pg2" {
		t.Fatalf("got %+v, %v; want pg1 and pg2 (not the MySQL server, not one with no source)", got, perr)
	}
	if monitorAsked["m1"] {
		t.Error("the MySQL server's monitor was read")
	}
	if got[0].State != "failed" || got[0].LastError != "slot is invalidated" || got[0].Owner != "admin" || !got[0].Enabled {
		t.Errorf("failed server: %+v", got[0])
	}
	if got[1].LastError != "" || monitorAsked["p2"] {
		t.Errorf("a running server's monitor was read: %+v", got[1])
	}

	ended := &pgAdminSession{user: "admin", cookie: &http.Cookie{Name: consoleSessionCookie, Value: "old"}}
	if _, perr := a.subscriptions(ctx, ended); perr != pgAdminSessionEnded {
		t.Errorf("an ended session: %v, want %v", perr, pgAdminSessionEnded)
	}
	status = http.StatusForbidden
	if _, perr := a.subscriptions(ctx, sess); perr != pgAdminSubscriptionsUnreadable {
		t.Errorf("a refusal: %v", perr)
	}
	ts.Close()
	if _, perr := a.subscriptions(ctx, sess); perr != pgAdminSubscriptionsUnreadable || strings.Contains(perr.Message, ts.URL) {
		t.Errorf("no answer: %v; the client is told nothing of where the console is", perr)
	}
}
