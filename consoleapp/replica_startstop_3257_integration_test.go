//go:build integration

package consoleapp

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// ioRunningOf is Replica_IO_Running in the port's SHOW REPLICA STATUS for
// channel.
func ioRunningOf(t *testing.T, db *sql.DB, channel string) string {
	t.Helper()
	rows, err := db.Query("SHOW REPLICA STATUS FOR CHANNEL '" + channel + "'")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	if !rows.Next() {
		t.Fatalf("no row for %s", channel)
	}
	var io string
	dest := make([]any, len(cols))
	for i, c := range cols {
		if c == "Replica_IO_Running" {
			dest[i] = &io
		} else {
			dest[i] = new(sql.RawBytes)
		}
	}
	if err := rows.Scan(dest...); err != nil {
		t.Fatal(err)
	}
	return io
}

// TestIntegrationStartStopReplica_3257: START and STOP REPLICA on the
// console login's connection drive the real capture of a real source
// through the web interface's API: what was captured before STOP stays in
// the index, nothing is captured while stopped, and START picks up from
// where capture stopped, the changes made while it was stopped included,
// none twice. The source is the test MySQL, and a MySQL 8.4 and a MariaDB
// when BINTRAIL_TEST_MYSQL84_DSN / BINTRAIL_TEST_MARIADB_DSN are set. With
// docker the mysql 8.0 and 8.4 and mariadb clients run the statements too,
// and PyMySQL with BINTRAIL_TEST_PY_CLIENTS=1.
func TestIntegrationStartStopReplica_3257(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	shortCaptureLockTimings(t)
	type src struct {
		name, base, flavor string
	}
	srcs := []src{{"mysql 8.0", testutil.BaseDSN(), console.FlavorMySQL}}
	if d := os.Getenv("BINTRAIL_TEST_MYSQL84_DSN"); d != "" {
		srcs = append(srcs, src{"mysql 8.4", d, console.FlavorMySQL})
	}
	if d := os.Getenv("BINTRAIL_TEST_MARIADB_DSN"); d != "" {
		srcs = append(srcs, src{"mariadb", d, console.FlavorMariaDB})
	}
	for i, s := range srcs {
		t.Run(s.name, func(t *testing.T) { startStopRealCapture(t, s.base, s.flavor, i == 0) })
	}
}

func startStopRealCapture(t *testing.T, base, flavor string, clients bool) {
	base = strings.TrimSuffix(base, "/")
	srcDB, err := sql.Open("mysql", base+"/?parseTime=true")
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()
	var version string
	if err := srcDB.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatalf("the source: %v", err)
	}
	t.Logf("source: %s", version)
	schema := fmt.Sprintf("ss_src_%d", time.Now().UnixNano()%1e9)
	mustExec := func(q string) {
		t.Helper()
		if _, err := srcDB.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	mustExec("CREATE DATABASE " + schema)
	t.Cleanup(func() { _, _ = srcDB.Exec("DROP DATABASE IF EXISTS " + schema) })
	mustExec("CREATE TABLE " + schema + ".items (id INT PRIMARY KEY, qty INT)")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, bootName := testutil.CreateTestDB(t)
	bootDSN := testutil.IntegrationDSN(bootName)
	sup := newMonitorSupervisor(ctx, bootDSN, nil, nil)
	t.Cleanup(sup.Shutdown)

	const pw = "Adm1n-pass"
	addr, reg, added := replicaConsoleCtrl(t, pw, []console.ServerEntry{
		{Name: "shop", DSN: bootDSN, SourceDSN: base + "/", Schemas: schema, Flavor: flavor},
	}, sup, true, nil)
	id := added[0].ID
	derived, err := sup.DeriveIndexDSN(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.UpdateWith(id, func(e console.ServerEntry) (console.ServerEntry, bool) {
		e.DSN = derived
		return e, true
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db, err := sql.Open("mysql", bootDSN); err == nil {
			_, _ = db.Exec("DROP DATABASE IF EXISTS bintrail_idx_" + id)
			_ = db.Close()
		}
	})
	port := openAdmin(t, addr, pw)

	waitIO := func(want string) {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
		for time.Now().Before(deadline) {
			if ioRunningOf(t, port, "shop") == want {
				return
			}
			time.Sleep(300 * time.Millisecond)
		}
		t.Fatalf("Replica_IO_Running is %q after a minute, want %q; capture: %+v", ioRunningOf(t, port, "shop"), want, sup.Status(id))
	}
	count := func(idx *sql.DB, where string) int {
		var n int
		if err := idx.QueryRow("SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND "+where, schema).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	waitCount := func(idx *sql.DB, where string, want int) {
		t.Helper()
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			if count(idx, where) >= want {
				return
			}
			time.Sleep(300 * time.Millisecond)
		}
		t.Fatalf("%s: %d events indexed, want %d", where, count(idx, where), want)
	}

	if code, msg := execErr(port, "START REPLICA FOR CHANNEL 'shop'"); code != 0 {
		t.Fatalf("START REPLICA: %d %s", code, msg)
	}
	if w := warnings(t, port); len(w) != 0 {
		t.Errorf("START REPLICA's warnings: %q", w)
	}
	if e, _ := reg.Get(id); !e.MonitorDesired {
		t.Error("START did not record the intent to capture")
	}
	waitIO("Yes")
	idx, err := sql.Open("mysql", derived)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	waitStreamLive(t, srcDB, idx, schema, "items", "id")
	execErr(port, "START REPLICA")
	if w := warnings(t, port); len(w) != 1 || w[0] != "Note 3083 Replication thread(s) for channel 'shop' are already runnning." {
		t.Errorf("START on a running capture: %q", w)
	}

	// Captured before STOP.
	mustExec("INSERT INTO " + schema + ".items VALUES (1, 10), (2, 5)")
	mustExec("UPDATE " + schema + ".items SET qty = 99 WHERE id = 1")
	waitCount(idx, "pk_values IN ('1','2')", 3)
	before := count(idx, "1=1")

	if code, msg := execErr(port, "STOP REPLICA"); code != 0 {
		t.Fatalf("STOP REPLICA: %d %s", code, msg)
	}
	if w := warnings(t, port); len(w) != 0 {
		t.Errorf("STOP REPLICA with no loss of events: %q", w)
	}
	if io := ioRunningOf(t, port, "shop"); io != "No" {
		t.Errorf("after STOP, Replica_IO_Running %q", io)
	}
	if e, _ := reg.Get(id); e.MonitorDesired {
		t.Error("STOP left the intent to capture on")
	}
	if n := count(idx, "1=1"); n != before {
		t.Errorf("STOP changed what was captured: %d events, %d before", n, before)
	}
	execErr(port, "STOP SLAVE")
	if w := warnings(t, port); len(w) != 1 || w[0] != "Note 3084 Replication thread(s) for channel 'shop' are already stopped." {
		t.Errorf("STOP on a stopped capture: %q", w)
	}

	// Changed while stopped: not captured until START, then captured once.
	mustExec("INSERT INTO " + schema + ".items VALUES (3, 1), (4, 2)")
	mustExec("DELETE FROM " + schema + ".items WHERE id = 2")
	time.Sleep(2 * time.Second)
	if n := count(idx, "pk_values IN ('3','4') OR (pk_values = '2' AND event_type = 3)"); n != 0 {
		t.Errorf("%d events captured while stopped", n)
	}
	if code, msg := execErr(port, "START REPLICA"); code != 0 {
		t.Fatalf("START REPLICA again: %d %s", code, msg)
	}
	waitIO("Yes")
	waitCount(idx, "pk_values IN ('3','4')", 2)
	waitCount(idx, "pk_values = '2' AND event_type = 3", 1)
	if n := count(idx, "pk_values IN ('1','2')"); n != 4 {
		t.Errorf("rows 1 and 2: %d events after the second START, want 4 (3 before STOP, the DELETE after)", n)
	}
	var dups int
	if err := idx.QueryRow(`SELECT COUNT(*) FROM (SELECT 1 FROM binlog_events WHERE schema_name = ?
		GROUP BY pk_values, event_type, binlog_file, start_pos HAVING COUNT(*) > 1) d`, schema).Scan(&dups); err != nil {
		t.Fatal(err)
	}
	if dups != 0 {
		t.Errorf("%d events indexed twice across STOP and START", dups)
	}

	// A loss on record, the intent on and no capture to stop: STOP clears
	// the intent, acknowledges nothing and says so. Started, the same STOP
	// acknowledges it and says that.
	if code, msg := execErr(port, "STOP REPLICA"); code != 0 {
		t.Fatalf("STOP REPLICA: %d %s", code, msg)
	}
	if _, err := idx.Exec(`UPDATE stream_state SET gap_lost_at = UTC_TIMESTAMP(), gap_lost_detail = 'test loss', gap_acked_at = NULL WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if err := reg.UpdateWith(id, func(e console.ServerEntry) (console.ServerEntry, bool) {
		e.MonitorDesired = true
		return e, true
	}); err != nil {
		t.Fatal(err)
	}
	acked := func() bool {
		var at sql.NullTime
		if err := idx.QueryRow("SELECT gap_acked_at FROM stream_state WHERE id = 1").Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at.Valid
	}
	execErr(port, "STOP REPLICA")
	w := warnings(t, port)
	t.Logf("STOP REPLICA, a loss, nothing running: %q", w)
	if len(w) != 2 || !strings.Contains(w[1], "had lost events (test loss), and that loss is still not acknowledged") || acked() {
		t.Errorf("STOP with nothing to stop over a loss: %q, acknowledged %v", w, acked())
	}
	if e, _ := reg.Get(id); e.MonitorDesired {
		t.Error("STOP left the intent on")
	}
	if code, msg := execErr(port, "START REPLICA"); code != 0 {
		t.Fatalf("START REPLICA over a loss: %d %s", code, msg)
	}
	waitIO("Yes")
	execErr(port, "STOP REPLICA")
	w = warnings(t, port)
	t.Logf("STOP REPLICA, a loss, capture running: %q", w)
	if len(w) != 1 || !strings.Contains(w[0], "had lost events (test loss); stopping it acknowledged that loss") || !acked() {
		t.Errorf("STOP over a loss: %q, acknowledged %v", w, acked())
	}
	if code, msg := execErr(port, "START REPLICA"); code != 0 {
		t.Fatalf("START REPLICA again: %d %s", code, msg)
	}
	waitIO("Yes")
	if !clients {
		return
	}

	// The clients.
	if _, err := exec.LookPath("docker"); err != nil {
		t.Log("no docker: the mysql, mariadb and Python clients are not tried")
		return
	}
	_, p, _ := net.SplitHostPort(addr)
	for _, c := range []struct {
		name string
		args []string
		want []string
	}{
		{"mysql 8.4", []string{"mysql:8.4", "mysql", "-h127.0.0.1", "-P" + p, "-uadmin", "-p" + pw, "-vvv", "-e",
			"STOP REPLICA FOR CHANNEL 'shop'; STOP REPLICA; SHOW WARNINGS; START REPLICA FOR CHANNEL 'nope'"},
			[]string{"Query OK, 0 rows affected, 1 warning", "Note  | 3084 | Replication thread(s) for channel 'shop' are already stopped.", "ERROR 3074", "Replica channel 'nope' does not exist."}},
		{"mysql 8.0", []string{"mysql:8.0", "mysql", "-h127.0.0.1", "-P" + p, "-uadmin", "-p" + pw, "-vvv", "-e",
			"START SLAVE; START SLAVE IO_THREAD; SHOW WARNINGS"},
			[]string{"Note    | 3083 | Replication thread(s) for channel 'shop' are already runnning.", "Warning | 1235 | DBTrail reads and records in one step"}},
		{"mariadb 11.4", []string{"mariadb:11.4", "mariadb", "-h127.0.0.1", "-P" + p, "-uadmin", "-p" + pw, "--ssl", "--skip-ssl-verify-server-cert", "-vvv", "-e",
			"STOP SLAVE 'shop'; STOP SLAVE 'shop'; SHOW WARNINGS; START ALL SLAVES; SHOW WARNINGS; STOP SLAVE 'nope'"},
			[]string{"Note  | 1255 | Slave already has been stopped", "Note  | 1937 | SLAVE 'shop' started", "ERROR 1617", "There is no master connection 'nope'"}},
	} {
		// The two streams are read apart (#3835): as one, the client's error
		// on stderr can land in the middle of what it echoes on stdout, and
		// "ERROR 1617" is then not there in one piece.
		var stdout, stderr bytes.Buffer
		cmd := exec.Command("docker", append([]string{"run", "--rm", "--network", "host"}, c.args...)...)
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		_ = cmd.Run()
		t.Logf("%s, stdout:\n%s\n%s, stderr:\n%s", c.name, stdout.String(), c.name, stderr.String())
		for _, w := range c.want {
			if !strings.Contains(stdout.String(), w) && !strings.Contains(stderr.String(), w) {
				t.Errorf("%s: want %q", c.name, w)
			}
		}
	}
	waitIO("Yes")
	if os.Getenv("BINTRAIL_TEST_PY_CLIENTS") != "1" {
		t.Log("BINTRAIL_TEST_PY_CLIENTS is not 1: PyMySQL is not tried")
		return
	}
	script := fmt.Sprintf(`
import pymysql, ssl
c = pymysql.connect(host="127.0.0.1", port=%s, user="admin", password=%q, ssl={"cert_reqs": ssl.CERT_NONE, "check_hostname": False})
cur = c.cursor()
cur.execute("START REPLICA")
print("warning_count", c.warning_count if hasattr(c, "warning_count") else "n/a")
print("warnings", c.show_warnings())
cur.execute("STOP REPLICA")
print("stopped", c.show_warnings())
try:
    cur.execute("START REPLICA UNTIL SOURCE_LOG_FILE='b', SOURCE_LOG_POS=4")
except pymysql.err.MySQLError as e:
    print("until", e.args)
cur.execute("START REPLICA")
print("pymysql ok")
`, p, pw)
	out, err := exec.Command("docker", "run", "--rm", "--network", "host", "python:3.12-slim", "sh", "-c",
		"pip install -q pymysql cryptography >/dev/null 2>&1 && python -c \"$0\"", script).CombinedOutput()
	t.Logf("PyMySQL:\n%s", out)
	if err != nil || !strings.Contains(string(out), "pymysql ok") || !strings.Contains(string(out), "3083") || !strings.Contains(string(out), "(1235,") {
		t.Errorf("PyMySQL: %v", err)
	}
	waitIO("Yes")
}
