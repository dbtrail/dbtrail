//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// changeRig is a watch daemon's web interface with a real capture
// supervisor, the MySQL port with the console's login, the port turned on
// (token "tok"), and no server yet.
type changeRig struct {
	addr, consoleURL string
	reg              *console.Registry
	sup              *monitorSupervisor
	bootDSN          string
	admin            *sql.DB
}

func newChangeRig(t *testing.T) *changeRig {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	_, bootName := testutil.CreateTestDB(t)
	bootDSN := testutil.IntegrationDSN(bootName)
	sup := newMonitorSupervisor(ctx, bootDSN, nil, nil)
	t.Cleanup(sup.Shutdown)
	dir := t.TempDir()
	authPath := dir + "/console-auth.yaml"
	const pw = "Adm1n-pass"
	if err := console.SetAuthPassword(authPath, "admin", pw); err != nil {
		t.Fatal(err)
	}
	reg, err := console.LoadRegistry(dir + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Registry: reg, AuthPath: authPath, MonitorCtrl: sup, Token: "tok"})
	if err != nil {
		t.Fatal(err)
	}
	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ctx, hl) }()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + hl.Addr().String()
	done := make(chan error, 1)
	go func() {
		done <- serveFlashback(ctx, srv, ln, flashbackConfig{Admin: newAdminLogin(srv, url), RouteMaxCopyAge: 24 * time.Hour})
	}()
	t.Cleanup(func() { cancel(); <-done })
	t.Cleanup(func() {
		db, err := sql.Open("mysql", bootDSN)
		if err != nil {
			return
		}
		defer db.Close()
		for _, e := range reg.List() {
			_, _ = db.Exec("DROP DATABASE IF EXISTS bintrail_idx_" + e.ID)
		}
	})
	return &changeRig{addr: ln.Addr().String(), consoleURL: url, reg: reg, sup: sup, bootDSN: bootDSN, admin: openAdmin(t, ln.Addr().String(), pw)}
}

func (r *changeRig) server(name string) (console.ServerEntry, bool) {
	for _, e := range r.reg.List() {
		if strings.EqualFold(e.Name, name) {
			return e, true
		}
	}
	return console.ServerEntry{}, false
}

func hostPortOf(t *testing.T, dsn string) (string, string) {
	t.Helper()
	cfg, err := mysql.ParseDSN(strings.TrimSuffix(dsn, "/") + "/")
	if err != nil {
		t.Fatal(err)
	}
	h, p, err := net.SplitHostPort(cfg.Addr)
	if err != nil {
		t.Fatal(err)
	}
	return h, p
}

// TestIntegrationChangeReplicationSource_3257: CHANGE REPLICATION SOURCE TO
// on the console login's connection adds a real source, stopped; START
// REPLICA starts its capture; a row written on the source is then read on
// the port, as the server, through time travel. A CHANGE on the running
// channel is refused as MySQL (or MariaDB) refuses it, and a password
// changed while stopped is the one the next START checks. The sources are
// BINTRAIL_TEST_CHANGE_SOURCES: space-separated name=flavor=dsn, each a
// server of its own (CHANGE adds every schema of it). With docker, the
// mysql 8.0 and 8.4 and mariadb clients add a channel each, and PyMySQL
// with BINTRAIL_TEST_PY_CLIENTS=1.
func TestIntegrationChangeReplicationSource_3257(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	shortCaptureLockTimings(t)
	spec := strings.Fields(os.Getenv("BINTRAIL_TEST_CHANGE_SOURCES"))
	if len(spec) == 0 {
		t.Skip("BINTRAIL_TEST_CHANGE_SOURCES is not set")
	}
	for i, s := range spec {
		parts := strings.SplitN(s, "=", 3)
		if len(parts) != 3 {
			t.Fatalf("BINTRAIL_TEST_CHANGE_SOURCES: %q is not name=flavor=dsn", s)
		}
		t.Run(parts[0], func(t *testing.T) { changeEndToEnd(t, parts[1], parts[2], i == 0) })
	}
}

func changeEndToEnd(t *testing.T, flavor, dsn string, clients bool) {
	dsn = strings.TrimSuffix(dsn, "/")
	srcDB, err := sql.Open("mysql", dsn+"/?parseTime=true")
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatalf("the source: %v", err)
	}
	t.Logf("source: %s", version)
	schema := fmt.Sprintf("chg_%d", time.Now().UnixNano()%1e9)
	mustExec := func(q string) {
		t.Helper()
		if _, err := srcDB.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	mustExec("CREATE DATABASE " + schema)
	t.Cleanup(func() { _, _ = srcDB.Exec("DROP DATABASE IF EXISTS " + schema) })
	mustExec("CREATE TABLE " + schema + ".items (id INT PRIMARY KEY, qty INT)")

	r := newChangeRig(t)
	host, port := hostPortOf(t, dsn)
	cfg, _ := mysql.ParseDSN(dsn + "/")
	maria := flavor == console.FlavorMariaDB
	change := func(channel, opts string) string {
		if maria {
			return fmt.Sprintf("CHANGE MASTER '%s' TO %s", channel, strings.NewReplacer("SOURCE_", "MASTER_").Replace(opts))
		}
		return fmt.Sprintf("CHANGE REPLICATION SOURCE TO %s FOR CHANNEL '%s'", opts, channel)
	}
	login := fmt.Sprintf("SOURCE_HOST='%s', SOURCE_PORT=%s, SOURCE_USER='%s', SOURCE_PASSWORD='%s'", host, port, cfg.User, cfg.Passwd)

	q := change("Shop", login+", SOURCE_HEARTBEAT_PERIOD=10")
	if code, msg := execErr(r.admin, q); code != 0 {
		t.Fatalf("CHANGE on a new channel: %d %s", code, msg)
	}
	w := warnings(t, r.admin)
	t.Logf("CHANGE on a new channel, SHOW WARNINGS:\n%s", strings.Join(w, "\n"))
	shop, ok := r.server("shop")
	if !ok {
		t.Fatalf("no server 'shop' after the CHANGE: %+v", r.reg.List())
	}
	if st := r.sup.Status(shop.ID); st.State != "stopped" || shop.MonitorDesired {
		t.Errorf("after CHANGE the capture is %+v (intent %v); want stopped until START", st, shop.MonitorDesired)
	}
	if strings.Contains(strings.Join(w, "\n"), cfg.Passwd) {
		t.Error("SHOW WARNINGS holds the source's password")
	}

	startCmd, stopCmd := "START REPLICA FOR CHANNEL 'shop'", "STOP REPLICA FOR CHANNEL 'shop'"
	if maria {
		startCmd, stopCmd = "START SLAVE 'shop'", "STOP SLAVE 'shop'"
	}
	if code, msg := execErr(r.admin, startCmd); code != 0 {
		t.Fatalf("START: %d %s", code, msg)
	}
	waitIO := func(want string) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for time.Now().Before(deadline) {
			if ioRunningOf(t, r.admin, "shop") == want {
				return
			}
			time.Sleep(300 * time.Millisecond)
		}
		t.Fatalf("Replica_IO_Running is %q, want %q; capture: %+v", ioRunningOf(t, r.admin, "shop"), want, r.sup.Status(shop.ID))
	}
	waitIO("Yes")
	shop, _ = r.server("shop")
	idx, err := sql.Open("mysql", shop.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	waitStreamLive(t, srcDB, idx, schema, "items", "id")

	// A running channel: refused as the source's own kind refuses it.
	code, msg := execErr(r.admin, change("shop", "SOURCE_PASSWORD='x'"))
	t.Logf("CHANGE on the running channel: %d %s", code, msg)
	if (maria && code != 1198) || (!maria && code != 3021) {
		t.Errorf("CHANGE on the running channel: %d %s", code, msg)
	}

	// A row written on the source, read on the port as the server.
	mustExec("INSERT INTO " + schema + ".items VALUES (1, 7)")
	deadline := time.Now().Add(45 * time.Second)
	var n int
	for time.Now().Before(deadline) {
		_ = idx.QueryRow("SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = 'items' AND pk_values = '1'", schema).Scan(&n)
		if n > 0 {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if n == 0 {
		t.Fatal("the row written on the source was not captured")
	}
	asServer, err := sql.Open("mysql", fmt.Sprintf("shop:tok@tcp(%s)/%s?timeout=5s", r.addr, schema))
	if err != nil {
		t.Fatal(err)
	}
	defer asServer.Close()
	asServer.SetMaxOpenConns(1)
	at := time.Now().UTC().Add(2 * time.Second).Format("2006-01-02 15:04:05")
	var qty int
	if err := asServer.QueryRow("SELECT qty FROM _flashback.items AS OF '"+at+"' WHERE id = 1").Scan(&qty); err != nil || qty != 7 {
		t.Errorf("the row on the port, as server shop: qty %d, %v; want 7", qty, err)
	} else {
		t.Logf("on the port as shop: SELECT qty FROM _flashback.items AS OF '%s' WHERE id = 1 -> %d", at, qty)
	}

	// And on the copy: a snapshot of the table taken before the row was
	// written (empty), and the copy answers with the captured row over it.
	baseDir := t.TempDir()
	// Through the API, as the Snapshots page sets it (an empty folder: it
	// will not adopt one that holds snapshots), then the snapshot in it.
	req, err := http.NewRequest(http.MethodPatch, r.consoleURL+"/api/servers/"+shop.ID, strings.NewReader(`{"baseline_dir":`+strconv.Quote(baseDir)+`}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("setting the snapshot folder: %d %s", resp.StatusCode, body)
	}
	writeOrderSnapshot(t, baseDir, schema, []orderTable{{name: "items",
		ddl:    "CREATE TABLE `items` (\n  `id` int NOT NULL,\n  `qty` int DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB;\n",
		footer: true}})
	onCopy, err := sql.Open("mysql", fmt.Sprintf("shop@copy:tok@tcp(%s)/%s?timeout=5s", r.addr, schema))
	if err != nil {
		t.Fatal(err)
	}
	defer onCopy.Close()
	var copyQty int
	deadline = time.Now().Add(30 * time.Second)
	for {
		err = onCopy.QueryRow("SELECT qty FROM items WHERE id = 1").Scan(&copyQty)
		if (err == nil && copyQty == 7) || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil || copyQty != 7 {
		t.Errorf("the row on the copy, as shop@copy: qty %d, %v; want 7", copyQty, err)
	} else {
		t.Logf("on the port as shop@copy: SELECT qty FROM items WHERE id = 1 -> %d", copyQty)
	}

	// Stopped, a wrong password is saved, and START's checks refuse it.
	if code, msg := execErr(r.admin, stopCmd); code != 0 {
		t.Fatalf("STOP: %d %s", code, msg)
	}
	waitIO("No")
	if code, msg := execErr(r.admin, change("shop", "SOURCE_PASSWORD='Wr0ng-pw-1'")); code != 0 {
		t.Fatalf("CHANGE of the password while stopped: %d %s", code, msg)
	}
	code, msg = execErr(r.admin, startCmd)
	t.Logf("START with the wrong password: %d %s", code, msg)
	if code != 1593 || strings.Contains(msg, "Wr0ng-pw-1") {
		t.Errorf("START with a wrong password: %d %s, want 1593 without the password", code, msg)
	}
	if code, msg := execErr(r.admin, change("shop", "SOURCE_PASSWORD='"+cfg.Passwd+"'")); code != 0 {
		t.Fatalf("CHANGE back: %d %s", code, msg)
	}
	if code, msg := execErr(r.admin, startCmd); code != 0 {
		t.Fatalf("START again: %d %s", code, msg)
	}
	waitIO("Yes")
	if code, msg := execErr(r.admin, stopCmd); code != 0 {
		t.Fatalf("STOP: %d %s", code, msg)
	}
	if !maria {
		// GTIDs asked of a source captured by position: MySQL's 1777.
		var gtidMode string
		_ = srcDB.QueryRow("SELECT @@GLOBAL.gtid_mode").Scan(&gtidMode)
		code, msg := execErr(r.admin, change("shop", "SOURCE_AUTO_POSITION=1"))
		t.Logf("SOURCE_AUTO_POSITION=1, the source's gtid_mode %s: %d %s %q", gtidMode, code, msg, warnings(t, r.admin))
		if want := uint16(0); gtidMode == "OFF" {
			if code != 1777 {
				t.Errorf("SOURCE_AUTO_POSITION=1 on a source captured by position: %d %s, want 1777", code, msg)
			}
		} else if code != want {
			t.Errorf("SOURCE_AUTO_POSITION=1 on a source captured by GTID: %d %s, want it taken", code, msg)
		}
	}
	if !clients {
		return
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Log("no docker: the mysql, mariadb and Python clients are not tried")
		return
	}
	_, p, _ := net.SplitHostPort(r.addr)
	for _, c := range []struct {
		name string
		args []string
		sql  string
		want []string
	}{
		{"mysql 8.4", []string{"mysql:8.4", "mysql", "--ssl-mode=REQUIRED"},
			fmt.Sprintf("CHANGE REPLICATION SOURCE TO %s, SOURCE_CONNECT_RETRY=5 FOR CHANNEL 'c1'; SHOW WARNINGS; CHANGE REPLICATION SOURCE TO SOURCE_PORT=70000 FOR CHANNEL 'c1'", login),
			[]string{"SOURCE_CONNECT_RETRY is ignored", "ERROR 1210", "Incorrect arguments to SOURCE_PORT"}},
		{"mysql 8.0", []string{"mysql:8.0", "mysql", "--ssl-mode=REQUIRED"},
			fmt.Sprintf("CHANGE MASTER TO %s FOR CHANNEL 'c2'; CHANGE REPLICATION SOURCE TO SOURCE_HOST='h', MASTER_PORT=1 FOR CHANNEL 'c2'",
				strings.NewReplacer("SOURCE_", "MASTER_").Replace(login)),
			[]string{"ERROR 1064", "MASTER_ name"}},
		{"mariadb 11.4", []string{"mariadb:11.4", "mariadb", "--ssl", "--skip-ssl-verify-server-cert"},
			fmt.Sprintf("CHANGE MASTER 'c3' TO %s; SHOW WARNINGS; CHANGE MASTER 'c3' TO MASTER_USE_GTID=slave_pos",
				strings.NewReplacer("SOURCE_", "MASTER_").Replace(login)),
			[]string{"ERROR 1235", "is not supported: DBTrail does not start from a position you give"}},
	} {
		args := append([]string{"run", "--rm", "--network", "host"}, c.args...)
		args = append(args, "-h127.0.0.1", "-P"+p, "-uadmin", "-pAdm1n-pass", "-vvv", "-e", c.sql)
		out, _ := exec.Command("docker", args...).CombinedOutput()
		t.Logf("%s:\n%s", c.name, out)
		for _, w := range c.want {
			if !strings.Contains(string(out), w) {
				t.Errorf("%s: want %q", c.name, w)
			}
		}
		if strings.Contains(string(out), cfg.Passwd) && cfg.Passwd != "" && !strings.Contains(c.sql, cfg.Passwd) {
			t.Errorf("%s: the output holds the source's password", c.name)
		}
	}
	if _, ok := r.server("c1"); !ok {
		t.Error("the mysql 8.4 client's CHANGE added no channel c1")
	}
	if _, ok := r.server("c3"); !ok {
		t.Error("the mariadb client's CHANGE added no channel c3")
	}
	if os.Getenv("BINTRAIL_TEST_PY_CLIENTS") == "1" {
		script := fmt.Sprintf(`
import pymysql, ssl
c = pymysql.connect(host="127.0.0.1", port=%s, user="admin", password="Adm1n-pass", ssl={"cert_reqs": ssl.CERT_NONE, "check_hostname": False})
cur = c.cursor()
cur.execute("CHANGE REPLICATION SOURCE TO %s, SOURCE_DELAY=3 FOR CHANNEL 'c4'")
print("warnings", c.show_warnings())
try:
    cur.execute("CHANGE REPLICATION SOURCE TO SOURCE_LOG_FILE='b.000001' FOR CHANNEL 'c4'")
except pymysql.err.MySQLError as e:
    print("position", e.args)
print("pymysql ok")
`, p, login)
		out, err := exec.Command("docker", "run", "--rm", "--network", "host", "python:3.12-slim", "sh", "-c",
			"pip install -q pymysql cryptography >/dev/null 2>&1 && python -c \"$0\"", script).CombinedOutput()
		t.Logf("PyMySQL:\n%s", out)
		if err != nil || !strings.Contains(string(out), "SOURCE_DELAY is ignored") || !strings.Contains(string(out), "(1235,") || !strings.Contains(string(out), "pymysql ok") {
			t.Errorf("PyMySQL: %v", err)
		}
	} else {
		t.Log("BINTRAIL_TEST_PY_CLIENTS is not 1: PyMySQL is not tried")
	}
}

// TestIntegrationChangeFailedChecks_3257: a new channel whose source fails
// the startup checks is refused with 1593 naming the first one and its fix,
// SHOW WARNINGS lists each, and nothing is saved. The source is
// BINTRAIL_TEST_CHANGE_BAD_DSN, a MySQL of its own whose settings this test
// changes and puts back.
func TestIntegrationChangeFailedChecks_3257(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	dsn := strings.TrimSuffix(os.Getenv("BINTRAIL_TEST_CHANGE_BAD_DSN"), "/")
	if dsn == "" {
		t.Skip("BINTRAIL_TEST_CHANGE_BAD_DSN is not set")
	}
	src, err := sql.Open("mysql", dsn+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	host, port := hostPortOf(t, dsn)
	cfg, _ := mysql.ParseDSN(dsn + "/")
	exec1 := func(q string) {
		t.Helper()
		if _, err := src.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec1("DROP USER IF EXISTS 'norepl'@'%'")
	exec1("CREATE USER 'norepl'@'%' IDENTIFIED BY 'N0repl-pw'")
	exec1("GRANT SELECT ON *.* TO 'norepl'@'%'")
	t.Cleanup(func() { _, _ = src.Exec("DROP USER IF EXISTS 'norepl'@'%'") })
	r := newChangeRig(t)
	login := func(user, pw, h, p string) string {
		return fmt.Sprintf("SOURCE_HOST='%s', SOURCE_PORT=%s, SOURCE_USER='%s', SOURCE_PASSWORD='%s'", h, p, user, pw)
	}
	for _, c := range []struct {
		name, set, reset string
		opts             string
		want             []string
		rows             int
	}{
		{"binlog_format STATEMENT", "SET GLOBAL binlog_format='STATEMENT'", "SET GLOBAL binlog_format='ROW'", login(cfg.User, cfg.Passwd, host, port), []string{"binlog_format"}, 1},
		{"binlog_row_image MINIMAL", "SET GLOBAL binlog_row_image='MINIMAL'", "SET GLOBAL binlog_row_image='FULL'", login(cfg.User, cfg.Passwd, host, port), []string{"binlog_row_image"}, 1},
		{"both", "SET GLOBAL binlog_format='STATEMENT'; ", "", login(cfg.User, cfg.Passwd, host, port), []string{"binlog_format"}, 2},
		{"no REPLICATION SLAVE", "", "", login("norepl", "N0repl-pw", host, port), []string{"REPLICATION"}, 0},
		{"wrong password", "", "", login(cfg.User, "Wr0ng-pw-2", host, port), []string{"1045"}, 0},
		{"nothing answers", "", "", login(cfg.User, cfg.Passwd, "127.0.0.1", "1"), []string{"127.0.0.1:1"}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.name == "both" {
				exec1("SET GLOBAL binlog_format='STATEMENT'")
				exec1("SET GLOBAL binlog_row_image='MINIMAL'")
				defer src.Exec("SET GLOBAL binlog_format='ROW'")
				defer src.Exec("SET GLOBAL binlog_row_image='FULL'")
			} else if c.set != "" {
				exec1(c.set)
				defer src.Exec(c.reset)
			}
			code, msg := execErr(r.admin, "CHANGE REPLICATION SOURCE TO "+c.opts+" FOR CHANNEL 'bad'")
			w := warnings(t, r.admin)
			t.Logf("the client reads: %d %s\nSHOW WARNINGS:\n%s", code, msg, strings.Join(w, "\n"))
			if code != 1593 || !strings.Contains(msg, "channel 'bad' was not added") {
				t.Errorf("%d %s, want 1593", code, msg)
			}
			for _, want := range c.want {
				if !strings.Contains(msg, want) {
					t.Errorf("the error does not name %q", want)
				}
			}
			if c.rows > 0 && len(w) < c.rows+1 {
				t.Errorf("SHOW WARNINGS lists %d rows, want the error and %d checks", len(w), c.rows)
			}
			for _, s := range []string{cfg.Passwd, "N0repl-pw", "Wr0ng-pw-2"} {
				if s != "" && strings.Contains(msg+strings.Join(w, ""), s) {
					t.Errorf("a password is in the answer")
				}
			}
			if _, ok := r.server("bad"); ok {
				t.Error("a server was saved after failed checks")
			}
		})
	}
}
