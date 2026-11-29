//go:build integration

package consoleapp

import (
	"database/sql"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// columnsOf is the columns db answers query with, name and type, one per
// line; "" and the error when it refuses it.
func columnsOf(t *testing.T, db *sql.DB, query string) (string, error) {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	cts, err := rows.ColumnTypes()
	if err != nil {
		return "", err
	}
	var out []string
	for _, c := range cts {
		out = append(out, c.Name()+" "+c.DatabaseTypeName())
	}
	for rows.Next() {
	}
	return strings.Join(out, "\n"), rows.Err()
}

// TestIntegrationReplicaStatus_3257: DBTrail's answer to SHOW REPLICA STATUS
// and its spellings, over the wire, has the columns a real server sends for
// the same statement, name, order and type: the test MySQL always, and
// BINTRAIL_TEST_MYSQL84_DSN / BINTRAIL_TEST_MARIADB_DSN when set (a MySQL
// 8.4 and a MariaDB). The row reads a real index's checkpoint. The mysql
// and mariadb clients read it too when docker is there, and PyMySQL and
// mysql-connector-python with BINTRAIL_TEST_PY_CLIENTS=1 (they are fetched
// with pip).
func TestIntegrationReplicaStatus_3257(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.MustExec(t, db, `INSERT INTO stream_state
		(id, mode, binlog_file, binlog_position, last_checkpoint, server_id, source_identity, binlog_file_identity, caught_up_at)
		VALUES (1, 'position', 'binlog.000042', 1234, UTC_TIMESTAMP(), 99,
		        '3e11fa47-71ca-11e1-9e33-c80aa9429562', 'fde:1732900000:12', UTC_TIMESTAMP(6) - INTERVAL 3 SECOND)`)

	const pw = "Adm1n-pass;'x"
	mon := &stubMonitor{states: map[string]console.MonitorStatus{}}
	addr, _, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "shop", DSN: testutil.IntegrationDSN(dbName), SourceDSN: "dbtrail:Src-pass@tcp(db1:3307)/"},
	}, mon, true)
	mon.mu.Lock()
	mon.states[added[0].ID] = console.MonitorStatus{State: "running"}
	mon.mu.Unlock()
	port := openAdmin(t, addr, pw)

	// The row, read by name.
	var file, uuid, io string
	var pos uint64
	var behind sql.NullInt64
	var serverID uint32
	rows, err := port.Query("SHOW REPLICA STATUS FOR CHANNEL 'shop'")
	if err != nil {
		t.Fatal(err)
	}
	cols, _ := rows.Columns()
	if !rows.Next() {
		t.Fatal("no row for shop")
	}
	dest := make([]any, len(cols))
	for i, c := range cols {
		switch c {
		case "Source_Log_File":
			dest[i] = &file
		case "Read_Source_Log_Pos":
			dest[i] = &pos
		case "Source_UUID":
			dest[i] = &uuid
		case "Replica_IO_Running":
			dest[i] = &io
		case "Seconds_Behind_Source":
			dest[i] = &behind
		case "Source_Server_Id":
			dest[i] = &serverID
		default:
			dest[i] = new(sql.RawBytes)
		}
	}
	if err := rows.Scan(dest...); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if file != "binlog.000042" || pos != 1234 || uuid != "3e11fa47-71ca-11e1-9e33-c80aa9429562" || serverID != 12 || io != "Yes" || !behind.Valid || behind.Int64 != 0 {
		t.Errorf("shop's row: file %q pos %d uuid %q server_id %d io %q behind %+v", file, pos, uuid, serverID, io, behind)
	}

	// The columns, against real servers.
	type ref struct{ env, dsn string }
	// Each address as the CI and the test box give them, without the slash
	// before the database name.
	slash := func(d string) string {
		if !strings.Contains(d, "/") {
			d += "/"
		}
		return d
	}
	refs := []ref{{env: "BINTRAIL_TEST_DSN", dsn: slash(testutil.BaseDSN())}}
	for _, env := range []string{"BINTRAIL_TEST_MYSQL84_DSN", "BINTRAIL_TEST_MARIADB_DSN"} {
		if d := os.Getenv(env); d != "" {
			refs = append(refs, ref{env: env, dsn: slash(d)})
		}
	}
	for _, r := range refs {
		real, err := sql.Open("mysql", r.dsn)
		if err != nil {
			t.Fatal(err)
		}
		var version string
		if err := real.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
			t.Fatalf("%s: %v", r.env, err)
		}
		// What the server is, by what it says, not by the variable's name.
		queries := []string{"SHOW REPLICA STATUS"}
		switch {
		case strings.Contains(strings.ToLower(version), "mariadb"):
			queries = []string{"SHOW SLAVE '' STATUS", "SHOW REPLICA '' STATUS", "SHOW ALL SLAVES STATUS"}
		case !strings.HasPrefix(version, "8.4") && !strings.HasPrefix(version, "9."):
			queries = append(queries, "SHOW SLAVE STATUS")
		}
		for _, q := range queries {
			want, err := columnsOf(t, real, q)
			if err != nil {
				t.Errorf("%s (%s) %s: %v", r.env, version, q, err)
				continue
			}
			got, err := columnsOf(t, port, q)
			if err != nil {
				t.Errorf("DBTrail %s: %v", q, err)
				continue
			}
			if got != want {
				t.Errorf("%s: DBTrail's columns differ from %s's (%s):\nDBTrail:\n%s\n\nreal:\n%s", q, version, r.env, got, want)
			} else {
				t.Logf("%s: the same %d columns as %s", q, strings.Count(want, "\n")+1, version)
			}
		}
		real.Close()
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
		{"mysql 8.4", []string{"mysql:8.4", "mysql", "-h127.0.0.1", "-P" + p, "-uadmin", "-p" + pw, "-e", `SHOW REPLICA STATUS\G`},
			[]string{"Source_Log_File: binlog.000042", "Seconds_Behind_Source: 0", "Channel_Name: shop"}},
		{"mysql 8.0", []string{"mysql:8.0", "mysql", "-h127.0.0.1", "-P" + p, "-uadmin", "-p" + pw, "-e", `SHOW SLAVE STATUS\G`},
			[]string{"Master_Log_File: binlog.000042", "Read_Master_Log_Pos: 1234", "Slave_IO_Running: Yes"}},
		{"mariadb 11.4", []string{"mariadb:11.4", "mariadb", "-h127.0.0.1", "-P" + p, "-uadmin", "-p" + pw, "--ssl", "--skip-ssl-verify-server-cert", "-e", `SHOW ALL SLAVES STATUS\G`},
			[]string{"Connection_name: shop", "Master_Log_File: binlog.000042", "Using_Gtid: No"}},
	} {
		out, _ := exec.Command("docker", append([]string{"run", "--rm", "--network", "host"}, c.args...)...).CombinedOutput()
		for _, w := range c.want {
			if !strings.Contains(string(out), w) {
				t.Errorf("%s: %s\nwant %q", c.name, out, w)
			}
		}
	}
	if os.Getenv("BINTRAIL_TEST_PY_CLIENTS") != "1" {
		t.Log("BINTRAIL_TEST_PY_CLIENTS is not 1: the Python clients are not tried")
		return
	}
	script := fmt.Sprintf(`
import pymysql, pymysql.cursors, mysql.connector, ssl
pw = %q
c = pymysql.connect(host="127.0.0.1", port=%s, user="admin", password=pw, ssl={"cert_reqs": ssl.CERT_NONE, "check_hostname": False}, cursorclass=pymysql.cursors.DictCursor)
cur = c.cursor(); cur.execute("SHOW REPLICA STATUS"); r = cur.fetchone()
assert r["Read_Source_Log_Pos"] == 1234 and type(r["Read_Source_Log_Pos"]) is int, r
assert r["Seconds_Behind_Source"] == 0 and r["SQL_Remaining_Delay"] is None, r
assert r["Source_Log_File"] == "binlog.000042", r
print("pymysql ok")
m = mysql.connector.connect(host="127.0.0.1", port=%s, user="admin", password=pw, ssl_verify_cert=False, ssl_disabled=False)
cur = m.cursor(dictionary=True); cur.execute("SHOW SLAVE STATUS"); r = cur.fetchone()
assert r["Read_Master_Log_Pos"] == 1234 and type(r["Read_Master_Log_Pos"]) is int, r
assert r["Seconds_Behind_Master"] == 0 and r["SQL_Remaining_Delay"] is None, r
print("mysql-connector ok")
`, pw, p, p)
	out, err := exec.Command("docker", "run", "--rm", "--network", "host", "python:3.12-slim", "sh", "-c",
		"pip install -q pymysql cryptography mysql-connector-python >/dev/null 2>&1 && python -c \"$0\"", script).CombinedOutput()
	if err != nil || !strings.Contains(string(out), "pymysql ok") || !strings.Contains(string(out), "mysql-connector ok") {
		t.Errorf("Python clients: %v\n%s", err, out)
	}
}
