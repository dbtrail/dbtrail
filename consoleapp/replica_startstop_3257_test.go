package consoleapp

import (
	"crypto/tls"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
)

// START and STOP REPLICA on the console login's connection (#3257): the web
// interface's own Start and Stop, through its API, with MySQL's and
// MariaDB's answers (read on real servers on the test box).

// warnings is what SHOW WARNINGS lists on db's one connection, a row a line.
func warnings(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query("SHOW WARNINGS")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var level, msg string
		var code int
		if err := rows.Scan(&level, &code, &msg); err != nil {
			t.Fatal(err)
		}
		out = append(out, level+" "+strconv.Itoa(code)+" "+msg)
	}
	return out
}

func execErr(db *sql.DB, q string) (uint16, string) {
	_, err := db.Exec(q)
	var me *drivermysql.MySQLError
	if errors.As(err, &me) {
		return me.Number, me.Message
	}
	if err != nil {
		return 1, err.Error()
	}
	return 0, ""
}

func TestStartStopNoSource(t *testing.T) {
	const pw = "Adm1n-pass"
	addr, _, _ := replicaConsole(t, pw, nil, &stubMonitor{}, true)
	db := openAdmin(t, addr, pw)
	if code, msg := execErr(db, "START REPLICA"); code != 1200 || msg != replicaNotConfiguredText {
		t.Errorf("START REPLICA with no source: %d %q", code, msg)
	}
	if code, msg := execErr(db, "stop  replica ;"); code != 0 {
		t.Errorf("STOP REPLICA with no source: %d %q, want OK", code, msg)
	}
	if w := warnings(t, db); len(w) != 1 || w[0] != "Note 3084 Replication thread(s) for channel '' are already stopped." {
		t.Errorf("its warnings: %q", w)
	}
	// The OK packet says how many rows SHOW WARNINGS lists.
	c, err := client.Connect(addr, "admin", pw, "", func(c *client.Conn) error {
		c.SetTLSConfig(&tls.Config{InsecureSkipVerify: true})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if res, err := c.Execute("STOP REPLICA"); err != nil || res.Warnings != 1 {
		t.Errorf("STOP REPLICA over go-mysql's client: %+v %v, want 1 warning in the OK packet", res, err)
	}
	if code, _ := execErr(db, "START ALL SLAVES"); code != 0 {
		t.Errorf("START ALL SLAVES with no source: %d, want OK", code)
	}
	for q, want := range map[string]uint16{
		"START REPLICA FOR CHANNEL 'nope'": 3074,
		"STOP SLAVE 'nope'":                1617,
		"START REPLICA FOR CHANNEL ' x '":  3076,
	} {
		if code, msg := execErr(db, q); code != want {
			t.Errorf("%s: %d %q, want %d", q, code, msg, want)
		}
	}
}

func TestStartStopOneSource(t *testing.T) {
	const pw = "Adm1n-pass"
	mon := &stubMonitor{}
	addr, reg, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "Shop", DSN: "root:x@tcp(127.0.0.1:1)/idx_shop", SourceDSN: "dbtrail:Src-pass@tcp(db1:3306)/"},
	}, mon, true)
	id := added[0].ID
	db := openAdmin(t, addr, pw)

	if code, msg := execErr(db, "START REPLICA FOR CHANNEL 'shop'"); code != 0 {
		t.Fatalf("START REPLICA FOR CHANNEL 'shop': %d %q", code, msg)
	}
	if w := warnings(t, db); len(w) != 0 {
		t.Errorf("a start that worked left warnings %q", w)
	}
	if starts, _ := mon.counts(id); starts != 1 {
		t.Errorf("Start called %d times", starts)
	}
	if e, _ := reg.Get(id); !e.MonitorDesired {
		t.Error("the start did not record the intent, as the Start button does")
	}
	// Already running: MySQL's note, MariaDB's for MariaDB's syntax.
	for q, want := range map[string]string{
		"START REPLICA":                  "Note 3083 Replication thread(s) for channel 'Shop' are already runnning.",
		"START SLAVE FOR CHANNEL 'SHOP'": "Note 3083 Replication thread(s) for channel 'Shop' are already runnning.",
		"START SLAVE 'shop'":             "Note 1254 Slave is already running",
		"START REPLICA IO_THREAD":        "Warning 1235 DBTrail reads and records in one step, so START REPLICA IO_THREAD starts its capture whole",
	} {
		if code, msg := execErr(db, q); code != 0 {
			t.Errorf("%s: %d %q", q, code, msg)
			continue
		}
		if w := warnings(t, db); len(w) == 0 || w[0] != want {
			t.Errorf("%s: warnings %q, want first %q", q, w, want)
		}
	}
	if starts, _ := mon.counts(id); starts != 1 {
		t.Errorf("a running source was started again (%d)", starts)
	}
	// A capture failing and retrying is running, as an IO thread connecting.
	mon.set(id, console.MonitorStatus{State: "failed", Retrying: true})
	execErr(db, "START REPLICA")
	if s, _ := mon.counts(id); s != 1 {
		t.Error("a retrying capture was started again")
	}

	// STOP, then again.
	if code, msg := execErr(db, "STOP REPLICA"); code != 0 {
		t.Fatalf("STOP REPLICA: %d %q", code, msg)
	}
	if _, stops := mon.counts(id); stops != 1 {
		t.Errorf("Stop called %d times", stops)
	}
	if e, _ := reg.Get(id); e.MonitorDesired {
		t.Error("the stop did not clear the intent")
	}
	for q, want := range map[string]string{
		"STOP REPLICA":      "Note 3084 Replication thread(s) for channel 'Shop' are already stopped.",
		"STOP SLAVE 'Shop'": "Note 1255 Slave already has been stopped",
	} {
		execErr(db, q)
		if w := warnings(t, db); len(w) != 1 || w[0] != want {
			t.Errorf("%s again: %q, want %q", q, w, want)
		}
	}
	// A capture that gave up is not running: START starts it again.
	mon.set(id, console.MonitorStatus{State: "failed", LastError: "gave up"})
	execErr(db, "START REPLICA")
	if s, _ := mon.counts(id); s != 2 {
		t.Errorf("a capture that gave up: starts %d, want 2", s)
	}
	// STOP over a loss of events says that it acknowledged it.
	mon.set(id, console.MonitorStatus{State: "lost_position", LastError: "events lost between binlog.000003:4 and binlog.000005:4"})
	execErr(db, "STOP REPLICA")
	if w := warnings(t, db); len(w) != 1 || !strings.Contains(w[0], "had lost events (events lost between") || !strings.Contains(w[0], "acknowledged that loss") {
		t.Errorf("STOP over a loss: %q", w)
	}

	// Not supported, and the password never repeated.
	if code, msg := execErr(db, "START REPLICA UNTIL SQL_AFTER_MTS_GAPS"); code != 1235 || !strings.Contains(msg, "UNTIL is not supported") {
		t.Errorf("UNTIL: %d %q", code, msg)
	}
	if code, msg := execErr(db, "START REPLICA USER='rep' PASSWORD='S3cret-x' FOR CHANNEL 'shop'"); code != 1235 || strings.Contains(msg, "S3cret-x") || !strings.Contains(msg, "USER, PASSWORD") {
		t.Errorf("connection options: %d %q", code, msg)
	}
	if w := warnings(t, db); len(w) != 1 || strings.Contains(w[0], "S3cret-x") {
		t.Errorf("their warnings: %q", w)
	}
}

// TestStartChecksFail: a START the startup checks refuse names the first
// failed check and its fix; SHOW WARNINGS lists every one; nothing starts.
func TestStartChecksFail(t *testing.T) {
	const pw = "Adm1n-pass"
	mon := &stubMonitor{report: &console.DoctorReport{Failed: 2, Checks: []console.DoctorCheck{
		{Name: "Binlog format", Status: "fail", Detail: "binlog_format is STATEMENT; DBTrail needs ROW", Remediation: "SET PERSIST binlog_format='ROW'"},
		{Name: "Source connection", Status: "pass"},
		{Name: "Row image", Status: "fail", Detail: "binlog_row_image is MINIMAL", Remediation: "SET PERSIST binlog_row_image='FULL'"},
	}}}
	addr, _, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "shop", DSN: "root:x@tcp(127.0.0.1:1)/idx_shop", SourceDSN: "dbtrail:Src-pass@tcp(db1:3306)/"},
	}, mon, true)
	db := openAdmin(t, addr, pw)
	code, msg := execErr(db, "START REPLICA")
	t.Logf("START REPLICA, checks failing -> ERROR %d: %s", code, msg)
	if code != 1593 || !strings.Contains(msg, "binlog_format is STATEMENT") || !strings.Contains(msg, "SET PERSIST binlog_format='ROW'") || !strings.Contains(msg, "2 checks failed") {
		t.Errorf("checks failing: %d %q", code, msg)
	}
	w := warnings(t, db)
	t.Logf("SHOW WARNINGS: %q", w)
	if len(w) != 3 || !strings.HasPrefix(w[0], "Error 1593 Fatal error") || !strings.Contains(w[1], "Binlog format") || !strings.Contains(w[2], "binlog_row_image is MINIMAL") {
		t.Errorf("SHOW WARNINGS: %q", w)
	}
	if s, _ := mon.counts(added[0].ID); s != 0 {
		t.Errorf("Start called %d times after failed checks", s)
	}
	for _, line := range w {
		if strings.Contains(line, "Src-pass") {
			t.Errorf("a warning holds the source password: %q", line)
		}
	}
}

// TestStartStopEveryChannel: with no channel every source; MariaDB's ALL
// forms say each one started or stopped; one source's failure leaves the
// others done and is named.
func TestStartStopEveryChannel(t *testing.T) {
	const pw = "Adm1n-pass"
	mon := &stubMonitor{}
	addr, _, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "a1", DSN: "root:x@tcp(127.0.0.1:1)/idx_a", SourceDSN: "dbtrail:p@tcp(db1:3306)/"},
		{Name: "b2", DSN: "root:x@tcp(127.0.0.1:1)/idx_b", SourceDSN: "dbtrail:p@tcp(db2:3306)/"},
	}, mon, true)
	a, b := added[0].ID, added[1].ID
	db := openAdmin(t, addr, pw)
	mon.set(a, console.MonitorStatus{State: "running"})
	if code, msg := execErr(db, "START REPLICA"); code != 0 {
		t.Fatalf("START REPLICA: %d %q", code, msg)
	}
	if w := warnings(t, db); len(w) != 1 || !strings.Contains(w[0], "3083 Replication thread(s) for channel 'a1'") {
		t.Errorf("one running, one started: %q", w)
	}
	if sa, _ := mon.counts(a); sa != 0 {
		t.Error("the running one was started")
	}
	if sb, _ := mon.counts(b); sb != 1 {
		t.Error("the stopped one was not started")
	}
	execErr(db, "STOP ALL SLAVES")
	if w := warnings(t, db); len(w) != 2 || w[0] != "Note 1938 SLAVE 'a1' stopped" || w[1] != "Note 1938 SLAVE 'b2' stopped" {
		t.Errorf("STOP ALL SLAVES: %q", w)
	}
	execErr(db, "STOP ALL SLAVES")
	if w := warnings(t, db); len(w) != 0 {
		t.Errorf("STOP ALL SLAVES again: %q, want nothing, as MariaDB", w)
	}
	execErr(db, "START ALL SLAVES")
	if w := warnings(t, db); len(w) != 2 || w[0] != "Note 1937 SLAVE 'a1' started" {
		t.Errorf("START ALL SLAVES: %q", w)
	}
	execErr(db, "STOP REPLICA")
	// One source's checks fail: the other starts, the error names it.
	mon.mu.Lock()
	mon.report = &console.DoctorReport{Failed: 1, Checks: []console.DoctorCheck{{Name: "Grants", Status: "fail", Detail: "no REPLICATION SLAVE"}}}
	mon.mu.Unlock()
	mon.set(a, console.MonitorStatus{State: "stopped"})
	mon.set(b, console.MonitorStatus{State: "stopped"})
	code, msg := execErr(db, "START REPLICA")
	if code != 1593 || !strings.Contains(msg, "2 of 2 channels failed") {
		t.Errorf("both failing: %d %q", code, msg)
	}
	if w := warnings(t, db); len(w) != 3 {
		t.Errorf("SHOW WARNINGS: %q", w)
	}
}

// TestStartConcurrent: two admin connections starting the same channel at
// once start it once; the second says it is already running.
func TestStartConcurrent(t *testing.T) {
	const pw = "Adm1n-pass"
	mon := &stubMonitor{startIn: 200 * time.Millisecond}
	addr, _, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "shop", DSN: "root:x@tcp(127.0.0.1:1)/idx_shop", SourceDSN: "dbtrail:p@tcp(db1:3306)/"},
	}, mon, true)
	dbs := []*sql.DB{openAdmin(t, addr, pw), openAdmin(t, addr, pw)}
	var wg sync.WaitGroup
	codes := make([]uint16, 2)
	for i, db := range dbs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i], _ = execErr(db, "START REPLICA FOR CHANNEL 'shop'")
		}()
	}
	wg.Wait()
	if s, _ := mon.counts(added[0].ID); s != 1 || codes[0] != 0 || codes[1] != 0 {
		t.Errorf("two STARTs at once: Start called %d times, codes %v; want once, both OK", s, codes)
	}
}

// TestAdminWarningCount: the OK packet carries how many rows SHOW WARNINGS
// will list.
func TestAdminWarningCount(t *testing.T) {
	r := &routingHandler{admin: &adminSession{user: "admin"}}
	r.adminDiag = []adminNote{{"Note", 1, "x"}}
	if res, err := r.HandleQuery("SHOW WARNINGS"); err != nil || len(res.RowDatas) != 1 {
		t.Fatalf("SHOW WARNINGS: %+v %v", res, err)
	}
	if res, err := r.HandleQuery("SHOW WARNINGS"); err != nil || len(res.RowDatas) != 0 {
		t.Errorf("a second SHOW WARNINGS: %+v %v", res, err)
	}
	f := &adminFailure{MyError: gomysql.NewError(1593, "main"), more: []adminNote{{"Error", 1593, "one"}}}
	var me *gomysql.MyError
	if !errors.As(error(f), &me) || me.Message != "main" {
		t.Error("an adminFailure is not read as its MySQL error")
	}
}
