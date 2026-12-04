//go:build integration

package consoleapp

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestIntegrationAddWithoutSchemasRecordsReadable: a MySQL or MariaDB added
// with no schemas named, by the API `server add` and the Connect screen
// call and by CHANGE REPLICATION SOURCE TO + START REPLICA on the MySQL
// port, records and copies only the databases its capture user can read.
// The user has the Quick Start's grants, SELECT on one database (shop);
// another database (otra) exists beside it. The server is saved with shop
// as its schemas, a change in otra is not recorded, and the first copy
// reads shop alone and finishes. A user that reads no whole database is
// refused. The sources are the test MySQL, and a MySQL 8.4 when
// BINTRAIL_TEST_MYSQL84_DSN is set; the MariaDB has a test of its own.
func TestIntegrationAddWithoutSchemasRecordsReadable(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	addWithoutSchemasOn(t, "mysql", testutil.BaseDSN(), console.FlavorMySQL)
	if d := os.Getenv("BINTRAIL_TEST_MYSQL84_DSN"); d != "" {
		addWithoutSchemasOn(t, "mysql 8.4", d, console.FlavorMySQL)
	}
}

// TestIntegrationAddWithoutSchemasRecordsReadable_MariaDB is the same on
// the test MariaDB (the CI's MariaDB job runs it by name).
func TestIntegrationAddWithoutSchemasRecordsReadable_MariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	testutil.SkipIfNoMariaDB(t)
	addWithoutSchemasOn(t, "mariadb", testutil.MariaDBBaseDSN(), console.FlavorMariaDB)
}

func addWithoutSchemasOn(t *testing.T, name, base, flavor string) {
	shortCaptureLockTimings(t)
	for _, path := range []string{"api", "change"} {
		t.Run(name+"/"+path, func(t *testing.T) { addWithoutSchemas(t, base, flavor, path, false) })
	}
	// The same user, also granted INSERT on otra: otra is then listed in
	// information_schema for it, and still cannot be read.
	t.Run(name+"/api-insert-elsewhere", func(t *testing.T) { addWithoutSchemas(t, base, flavor, "api", true) })
	t.Run(name+"/refused", func(t *testing.T) { refusedWithoutReadable(t, base, flavor) })
}

func addWithoutSchemas(t *testing.T, base, flavor, path string, insertOtra bool) {
	base = strings.TrimSuffix(base, "/")
	root, err := sql.Open("mysql", base+"/?parseTime=true")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var version string
	if err := root.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatalf("the source: %v", err)
	}
	t.Logf("source: %s", version)
	n := time.Now().UnixNano() % 1e9
	shop, otra, user := fmt.Sprintf("ds_shop_%d", n), fmt.Sprintf("ds_otra_%d", n), fmt.Sprintf("ds_u_%d", n)
	const pass = "Ds-pass-1"
	mustExec := func(q string) {
		t.Helper()
		if _, err := root.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	t.Cleanup(func() {
		_, _ = root.Exec("DROP DATABASE IF EXISTS " + shop)
		_, _ = root.Exec("DROP DATABASE IF EXISTS " + otra)
		_, _ = root.Exec("DROP USER IF EXISTS '" + user + "'@'%'")
	})
	mustExec("CREATE DATABASE " + shop)
	mustExec("CREATE TABLE " + shop + ".items (id INT PRIMARY KEY, qty INT)")
	mustExec("INSERT INTO " + shop + ".items VALUES (1, 1), (2, 2)")
	mustExec("CREATE DATABASE " + otra)
	mustExec("CREATE TABLE " + otra + ".t (id INT PRIMARY KEY, qty INT)")
	mustExec("INSERT INTO " + otra + ".t VALUES (1, 1)")
	// The Quick Start's grants: the replication and lock privileges on
	// everything, SELECT and SHOW VIEW on the one database.
	mustExec("CREATE USER '" + user + "'@'%' IDENTIFIED BY '" + pass + "'")
	global := "REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, PROCESS"
	if flavor == console.FlavorMySQL {
		global += ", BACKUP_ADMIN"
	}
	mustExec("GRANT " + global + " ON *.* TO '" + user + "'@'%'")
	mustExec("GRANT SELECT, SHOW VIEW ON `" + shop + "`.* TO '" + user + "'@'%'")
	if insertOtra {
		mustExec("GRANT INSERT ON `" + otra + "`.* TO '" + user + "'@'%'")
	}

	r := newChangeRig(t)
	host, port := hostPortOf(t, base)
	switch path {
	case "api":
		body, _ := json.Marshal(map[string]any{
			"flavor": flavor, "name": "ds", "source_host": host, "source_port": port,
			"source_user": user, "source_password": pass, "no_draft": true,
		})
		req, _ := http.NewRequest(http.MethodPost, r.consoleURL+"/api/servers/check", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var res struct {
			OK      bool     `json:"ok"`
			Started bool     `json:"started"`
			Error   string   `json:"error"`
			Picked  []string `json:"schemas_readable"`
			Doctor  *console.DoctorReport
		}
		_ = json.NewDecoder(resp.Body).Decode(&res)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !res.OK || !res.Started {
			t.Fatalf("server add: %d %+v %+v", resp.StatusCode, res, res.Doctor)
		}
		t.Logf("server add answered schemas_readable=%v", res.Picked)
		if strings.Join(res.Picked, ",") != shop {
			t.Errorf("the answer names %v as the databases read, want [%s]", res.Picked, shop)
		}
	case "change":
		maria := flavor == console.FlavorMariaDB
		login := fmt.Sprintf("SOURCE_HOST='%s', SOURCE_PORT=%s, SOURCE_USER='%s', SOURCE_PASSWORD='%s'", host, port, user, pass)
		change, start := fmt.Sprintf("CHANGE REPLICATION SOURCE TO %s FOR CHANNEL 'ds'", login), "START REPLICA FOR CHANNEL 'ds'"
		if maria {
			change = fmt.Sprintf("CHANGE MASTER 'ds' TO %s", strings.NewReplacer("SOURCE_", "MASTER_").Replace(login))
			start = "START SLAVE 'ds'"
		}
		if code, msg := execErr(r.admin, change); code != 0 {
			t.Fatalf("CHANGE: %d %s", code, msg)
		}
		w := strings.Join(warnings(t, r.admin), "\n")
		t.Logf("CHANGE, SHOW WARNINGS:\n%s", w)
		if !strings.Contains(w, "records only the databases "+user+" can read: "+shop) {
			t.Errorf("SHOW WARNINGS does not say which databases are recorded:\n%s", w)
		}
		if code, msg := execErr(r.admin, start); code != 0 {
			t.Fatalf("START: %d %s", code, msg)
		}
	}
	e, ok := r.server("ds")
	if !ok {
		t.Fatalf("no server ds: %+v", r.reg.List())
	}
	if e.Schemas != shop {
		t.Errorf("the server was saved with schemas %q, want %q (the one its user can read)", e.Schemas, shop)
	}
	deadline := time.Now().Add(60 * time.Second)
	for e.DSN == "" && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
		e, _ = r.server("ds")
	}
	idx, err := sql.Open("mysql", e.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	waitStreamLive(t, root, idx, shop, "items", "id")

	// A change in otra, then one in shop: once shop's is in the index, otra's
	// has gone through capture before it.
	mustExec("INSERT INTO " + otra + ".t VALUES (2, 2)")
	mustExec("INSERT INTO " + shop + ".items VALUES (3, 3)")
	count := func(schema, table, pk string) int {
		var c int
		_ = idx.QueryRow("SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = ? AND pk_values = ?", schema, table, pk).Scan(&c)
		return c
	}
	deadline = time.Now().Add(45 * time.Second)
	for count(shop, "items", "3") == 0 && time.Now().Before(deadline) {
		time.Sleep(300 * time.Millisecond)
	}
	if count(shop, "items", "3") == 0 {
		t.Fatalf("the change in %s was not recorded; capture: %+v", shop, r.sup.Status(e.ID))
	}
	var otraRows int
	_ = idx.QueryRow("SELECT COUNT(*) FROM binlog_events WHERE schema_name = ?", otra).Scan(&otraRows)
	if otraRows != 0 {
		t.Errorf("%d change(s) of %s were recorded; its user cannot read it", otraRows, otra)
	}

	// A table made in otra and one changed there: capture goes on.
	mustExec("CREATE TABLE " + otra + ".t2 (id INT PRIMARY KEY)")
	mustExec("ALTER TABLE " + otra + ".t ADD COLUMN note VARCHAR(10)")
	mustExec("INSERT INTO " + shop + ".items VALUES (4, 4)")
	deadline = time.Now().Add(45 * time.Second)
	for count(shop, "items", "4") == 0 && time.Now().Before(deadline) {
		time.Sleep(300 * time.Millisecond)
	}
	if st := r.sup.Status(e.ID); count(shop, "items", "4") == 0 || st.LastError != "" {
		t.Errorf("after DDL in %s capture is %+v", otra, st)
	}

	// The first copy, as the console asks for it from this server.
	if _, err := exec.LookPath("mydumper"); err != nil {
		if os.Getenv(requireMydumperEnv) == "1" {
			t.Fatalf("%s=1 and mydumper is not on PATH", requireMydumperEnv)
		}
		t.Log("mydumper is not on PATH: the copy is not tried")
		return
	}
	breq := console.BaselineRequestFor(e)
	breq.LocalDir = t.TempDir()
	bs := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.LockModeFTWRL)
	out, err := bs.execute(breq)
	if err != nil {
		t.Fatalf("the first copy: %v", err)
	}
	t.Logf("the first copy: %d table(s), %d row(s)", out.stats.TablesProcessed, out.stats.RowsWritten)
	if out.stats.TablesProcessed != 1 {
		t.Errorf("the first copy read %d tables, want 1 (%s.items)", out.stats.TablesProcessed, shop)
	}
}

// refusedWithoutReadable: a user that reads no whole database (no SELECT at
// all, or SELECT on one table) is refused by the API and by CHANGE, with
// the Readable databases check among the failed ones, and nothing is saved.
func refusedWithoutReadable(t *testing.T, base, flavor string) {
	base = strings.TrimSuffix(base, "/")
	root, err := sql.Open("mysql", base+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	n := time.Now().UnixNano() % 1e9
	shop := fmt.Sprintf("dr_shop_%d", n)
	mustExec := func(q string) {
		t.Helper()
		if _, err := root.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var users []string
	t.Cleanup(func() {
		_, _ = root.Exec("DROP DATABASE IF EXISTS " + shop)
		for _, u := range users {
			_, _ = root.Exec("DROP USER IF EXISTS '" + u + "'@'%'")
		}
	})
	mustExec("CREATE DATABASE " + shop)
	mustExec("CREATE TABLE " + shop + ".t (id INT PRIMARY KEY)")
	global := "REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, PROCESS"
	if flavor == console.FlavorMySQL {
		global += ", BACKUP_ADMIN"
	}
	host, port := hostPortOf(t, base)
	r := newChangeRig(t)
	for _, c := range []struct{ name, extra string }{
		{"no SELECT", ""},
		{"SELECT on one table", "GRANT SELECT ON `" + shop + "`.t TO "},
	} {
		user := fmt.Sprintf("dr_%s_%d", strings.ReplaceAll(c.name, " ", ""), n)
		users = append(users, user)
		mustExec("CREATE USER '" + user + "'@'%' IDENTIFIED BY 'Dr-pass-1'")
		mustExec("GRANT " + global + " ON *.* TO '" + user + "'@'%'")
		if c.extra != "" {
			mustExec(c.extra + "'" + user + "'@'%'")
		}
		body, _ := json.Marshal(map[string]any{
			"flavor": flavor, "name": "dr", "source_host": host, "source_port": port,
			"source_user": user, "source_password": "Dr-pass-1", "no_draft": true,
		})
		req, _ := http.NewRequest(http.MethodPost, r.consoleURL+"/api/servers/check", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var res struct {
			OK     bool `json:"ok"`
			Doctor *console.DoctorReport
		}
		_ = json.NewDecoder(resp.Body).Decode(&res)
		resp.Body.Close()
		var failed []string
		found := false
		if res.Doctor != nil {
			for _, ch := range res.Doctor.Checks {
				if ch.Status == "fail" {
					failed = append(failed, ch.Name+": "+ch.Detail)
					found = found || ch.Name == console.ReadableSchemasCheckName
				}
			}
		}
		t.Logf("%s, the API's failed checks:\n  %s", c.name, strings.Join(failed, "\n  "))
		if res.OK || !found {
			t.Errorf("%s: the API answered ok=%v without the %s check failing", c.name, res.OK, console.ReadableSchemasCheckName)
		}
		login := fmt.Sprintf("SOURCE_HOST='%s', SOURCE_PORT=%s, SOURCE_USER='%s', SOURCE_PASSWORD='Dr-pass-1'", host, port, user)
		change := fmt.Sprintf("CHANGE REPLICATION SOURCE TO %s FOR CHANNEL 'dr'", login)
		if flavor == console.FlavorMariaDB {
			change = fmt.Sprintf("CHANGE MASTER 'dr' TO %s", strings.NewReplacer("SOURCE_", "MASTER_").Replace(login))
		}
		code, msg := execErr(r.admin, change)
		w := warnings(t, r.admin)
		t.Logf("%s, CHANGE: %d %s\nSHOW WARNINGS:\n  %s", c.name, code, msg, strings.Join(w, "\n  "))
		if code != 1593 || !strings.Contains(strings.Join(w, "\n"), console.ReadableSchemasCheckName) {
			t.Errorf("%s: CHANGE answered %d without the %s check in SHOW WARNINGS", c.name, code, console.ReadableSchemasCheckName)
		}
		if _, ok := r.server("dr"); ok {
			t.Errorf("%s: a server was saved", c.name)
		}
	}
}
