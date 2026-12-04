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
	if w := warnings(t, db); len(w) != 0 {
		t.Errorf("START ALL SLAVES with no source: warnings %q, want none, as MariaDB", w)
	}
	// MariaDB's syntax gets MariaDB's answers (MariaDB 11.4.14).
	if code, msg := execErr(db, "START SLAVE ''"); code != 1200 || msg != "Misconfigured slave: MASTER_HOST was not set; Fix in config file or with CHANGE MASTER TO" {
		t.Errorf("START SLAVE '' with no source: %d %q", code, msg)
	}
	if code, _ := execErr(db, "STOP SLAVE ''"); code != 0 {
		t.Errorf("STOP SLAVE '' with no source: %d, want OK", code)
	}
	if w := warnings(t, db); len(w) != 1 || w[0] != "Note 1255 Slave already has been stopped" {
		t.Errorf("STOP SLAVE '' with no source: %q", w)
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
	mon.mu.Lock()
	mon.losses = map[string]console.ReplicaLoss{id: {Lost: true, Detail: "events lost between binlog.000003:4 and binlog.000005:4"}}
	mon.mu.Unlock()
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

// TestStopClearsTheIntent: STOP on a capture that is not running but is
// meant to (one that gave up, or one the web interface would start at its
// next boot) makes the web interface's Stop call, which clears that intent,
// and still says what MySQL says of a stopped channel. A source stopped and
// not meant to run is left alone.
func TestStopClearsTheIntent(t *testing.T) {
	const pw = "Adm1n-pass"
	mon := &stubMonitor{}
	addr, reg, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "gaveup", DSN: "root:x@tcp(127.0.0.1:1)/idx_g", SourceDSN: "dbtrail:p@tcp(db1:3306)/", MonitorDesired: true},
		{Name: "boot", DSN: "root:x@tcp(127.0.0.1:1)/idx_b", SourceDSN: "dbtrail:p@tcp(db2:3306)/", MonitorDesired: true},
		{Name: "idle", DSN: "root:x@tcp(127.0.0.1:1)/idx_i", SourceDSN: "dbtrail:p@tcp(db3:3306)/"},
	}, mon, true)
	g, b, i := added[0].ID, added[1].ID, added[2].ID
	mon.set(g, console.MonitorStatus{State: "failed", LastError: "gave up after 6h of failures"})
	db := openAdmin(t, addr, pw)
	for _, c := range []struct {
		q, id, want string
		stops       int
	}{
		{"STOP REPLICA FOR CHANNEL 'gaveup'", g, "Note 3084 Replication thread(s) for channel 'gaveup' are already stopped.", 1},
		{"STOP SLAVE 'boot'", b, "Note 1255 Slave already has been stopped", 1},
		{"STOP REPLICA FOR CHANNEL 'idle'", i, "Note 3084 Replication thread(s) for channel 'idle' are already stopped.", 0},
	} {
		if code, msg := execErr(db, c.q); code != 0 {
			t.Errorf("%s: %d %q", c.q, code, msg)
		}
		w := warnings(t, db)
		t.Logf("%s -> OK; SHOW WARNINGS: %q", c.q, w)
		if len(w) != 1 || w[0] != c.want {
			t.Errorf("%s: warnings %q, want %q", c.q, w, c.want)
		}
		if _, stops := mon.counts(c.id); stops != c.stops {
			t.Errorf("%s: Stop called %d times, want %d", c.q, stops, c.stops)
		}
		if e, _ := reg.Get(c.id); e.MonitorDesired {
			t.Errorf("%s: the intent to capture is still on; the web interface would start it at its next boot", c.q)
		}
	}
}

// TestStopSaysItAcknowledgedALoss (#3257, B9): STOP acknowledges a loss of
// events on record, as the web interface's Stop does, and says so with a
// note, read from the index in every state: a stalled capture shows
// "stalled" over a loss, and a failed one never shows lost_position. No loss,
// or one already acknowledged, says nothing; a loss that cannot be read is a
// warning.
func TestStopSaysItAcknowledgedALoss(t *testing.T) {
	const pw = "Adm1n-pass"
	const detail = "events lost between binlog.000003:4 and binlog.000005:4"
	mon := &stubMonitor{}
	addr, _, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "shop", DSN: "root:x@tcp(127.0.0.1:1)/idx_shop", SourceDSN: "dbtrail:p@tcp(db1:3306)/", MonitorDesired: true},
	}, mon, true)
	id := added[0].ID
	db := openAdmin(t, addr, pw)
	for _, c := range []struct {
		name    string
		state   console.MonitorStatus
		loss    console.ReplicaLoss
		lossErr error
		want    []string // substrings, one per warning row
	}{
		{"running, no loss", console.MonitorStatus{State: "running"}, console.ReplicaLoss{}, nil, nil},
		{"lost_position", console.MonitorStatus{State: "lost_position", LastError: detail}, console.ReplicaLoss{Lost: true, Detail: detail}, nil,
			[]string{"Note 1105 channel 'shop' had lost events (" + detail + "); stopping it acknowledged that loss"}},
		{"stalled over a loss", console.MonitorStatus{State: "stalled", LastError: "no progress for 6m0s"}, console.ReplicaLoss{Lost: true, Detail: detail}, nil,
			[]string{"Note 1105 channel 'shop' had lost events (" + detail + ")"}},
		{"gave up after a loss", console.MonitorStatus{State: "failed", LastError: "gave up"}, console.ReplicaLoss{Lost: true}, nil,
			[]string{"Note 3084 Replication thread(s) for channel 'shop' are already stopped.", "Note 1105 channel 'shop' had lost events; stopping it acknowledged"}},
		{"loss unreadable, lost_position", console.MonitorStatus{State: "lost_position", LastError: detail}, console.ReplicaLoss{}, errors.New("index down"),
			[]string{"Warning 1105 channel 'shop' had lost events (" + detail + ") that nobody had acknowledged; could not read whether stopping it acknowledged that loss (index down)"}},
		// Meant to run, no capture to stop: the web interface's Stop clears
		// the intent and acknowledges nothing, and STOP says the loss stands.
		{"stopped, meant to run, a loss", console.MonitorStatus{State: "stopped"}, console.ReplicaLoss{Lost: true, Detail: detail}, nil,
			[]string{"Note 3084 Replication thread(s) for channel 'shop' are already stopped.", "Warning 1105 channel 'shop' had lost events (" + detail + "), and that loss is still not acknowledged: no capture was running to stop"}},
		{"loss unreadable", console.MonitorStatus{State: "running"}, console.ReplicaLoss{}, errors.New("index down"),
			[]string{"Warning 1105 could not read whether channel 'shop' had lost events (index down); if it had, stopping it may have acknowledged that loss"}},
	} {
		mon.set(id, c.state)
		mon.mu.Lock()
		mon.losses = map[string]console.ReplicaLoss{id: c.loss}
		mon.lossErr = c.lossErr
		mon.mu.Unlock()
		_, before := mon.counts(id)
		if code, msg := execErr(db, "STOP REPLICA"); code != 0 {
			t.Errorf("%s: STOP REPLICA: %d %q", c.name, code, msg)
			continue
		}
		w := warnings(t, db)
		t.Logf("%s: STOP REPLICA -> OK; SHOW WARNINGS: %q", c.name, w)
		if _, after := mon.counts(id); after != before+1 {
			t.Errorf("%s: Stop not called", c.name)
		}
		if len(w) != len(c.want) {
			t.Errorf("%s: warnings %q, want %d rows", c.name, w, len(c.want))
			continue
		}
		for k, want := range c.want {
			if !strings.Contains(w[k], want) {
				t.Errorf("%s: row %d %q, want it to hold %q", c.name, k, w[k], want)
			}
		}
		mon.mu.Lock()
		_, stillLost := mon.losses[id]
		mon.mu.Unlock()
		for _, row := range w {
			if stillLost && strings.Contains(row, "stopping it acknowledged that loss") {
				t.Errorf("%s: %q, and the loss is not acknowledged", c.name, row)
			}
		}
		// Meant to run again for the next case.
		execErr(db, "START REPLICA")
	}
}

// TestStartStopPortOff (#3257, B11): with the MySQL port turned off the
// admin still starts and stops capture, and a server's login is refused.
func TestStartStopPortOff(t *testing.T) {
	const pw = "Adm1n-pass"
	mon := &stubMonitor{}
	addr, _, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "shop", DSN: "root:x@tcp(127.0.0.1:1)/idx_shop", SourceDSN: "dbtrail:p@tcp(db1:3306)/"},
	}, mon, true)
	other, err := sql.Open("mysql", "shop:whatever@tcp("+addr+")/?tls=skip-verify&timeout=5s")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	var me *drivermysql.MySQLError
	if err := other.Ping(); !errors.As(err, &me) || me.Number != 1045 {
		t.Fatalf("a server's login with the port off: %v, want 1045", err)
	}
	db := openAdmin(t, addr, pw)
	if code, msg := execErr(db, "START REPLICA"); code != 0 {
		t.Fatalf("START REPLICA with the port off: %d %q", code, msg)
	}
	if code, msg := execErr(db, "STOP REPLICA"); code != 0 {
		t.Fatalf("STOP REPLICA with the port off: %d %q", code, msg)
	}
	if s, st := mon.counts(added[0].ID); s != 1 || st != 1 {
		t.Errorf("starts %d stops %d, want 1 and 1", s, st)
	}
}

// TestStartStopNeverForOthers: on a connection that is not the console
// login's, START and STOP are refused with 1227 and reach no web interface,
// even on a port whose console login is ready.
func TestStartStopNeverForOthers(t *testing.T) {
	const pw = "Adm1n-pass"
	mon := &stubMonitor{}
	var admin *adminLogin
	_, _, added := replicaConsoleCtrl(t, pw, []console.ServerEntry{
		{Name: "shop", DSN: "root:x@tcp(127.0.0.1:1)/idx_shop", SourceDSN: "dbtrail:p@tcp(db1:3306)/"},
	}, mon, true, func(a *adminLogin) { admin = a; a.readLoss = mon.loss })
	for name, r := range map[string]*routingHandler{
		"monitor":    {monitor: true, adminVia: admin},
		"unbound":    {fail: errors.New("bind failed"), adminVia: admin},
		"terminal":   {terminal: true, adminVia: admin},
		"no session": {adminVia: admin},
	} {
		for _, q := range []string{"START REPLICA", "STOP SLAVE", "START ALL SLAVES", "STOP REPLICA FOR CHANNEL 'shop'", "START SLAVE 'shop'"} {
			_, err := r.HandleQuery(q)
			wantDenied(t, name+": "+q, err)
		}
	}
	if s, st := mon.counts(added[0].ID); s != 0 || st != 0 {
		t.Errorf("a connection that is not the admin's started %d and stopped %d", s, st)
	}
}

// TestStopErrorKeepsTheLossNote: a Stop the web interface answers with an
// error (capture slow to close) may still have acknowledged the loss of
// events, so SHOW WARNINGS says it beside the error; over several channels
// each channel's error has its own row.
func TestStopErrorKeepsTheLossNote(t *testing.T) {
	const pw = "Adm1n-pass"
	mon := &stubMonitor{stopErr: errors.New("stream did not stop within 15s; it will finish shutting down in the background")}
	addr, _, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "a1", DSN: "root:x@tcp(127.0.0.1:1)/idx_a", SourceDSN: "dbtrail:p@tcp(db1:3306)/"},
		{Name: "b2", DSN: "root:x@tcp(127.0.0.1:1)/idx_b", SourceDSN: "dbtrail:p@tcp(db2:3306)/"},
	}, mon, true)
	a, b := added[0].ID, added[1].ID
	mon.mu.Lock()
	mon.losses = map[string]console.ReplicaLoss{a: {Lost: true, Detail: "gap A"}, b: {Lost: true, Detail: "gap B"}}
	mon.mu.Unlock()
	db := openAdmin(t, addr, pw)

	mon.set(a, console.MonitorStatus{State: "running"})
	code, msg := execErr(db, "STOP REPLICA FOR CHANNEL 'a1'")
	w := warnings(t, db)
	t.Logf("STOP REPLICA FOR CHANNEL 'a1' -> ERROR %d: %s; SHOW WARNINGS: %q", code, msg, w)
	if code != 1593 || !strings.Contains(msg, "did not stop within 15s") {
		t.Errorf("one channel: %d %q", code, msg)
	}
	if len(w) != 2 || !strings.HasPrefix(w[0], "Error 1593") || !strings.Contains(w[1], "had lost events (gap A)") || !strings.Contains(w[1], "may have acknowledged") {
		t.Errorf("one channel's warnings: %q", w)
	}
	for _, row := range w {
		if strings.Contains(row, "stopping it acknowledged") {
			t.Errorf("a Stop that answered an error, and STOP says the loss was acknowledged: %q", row)
		}
	}


	mon.set(a, console.MonitorStatus{State: "running"})
	mon.set(b, console.MonitorStatus{State: "running"})
	mon.mu.Lock()
	mon.losses = map[string]console.ReplicaLoss{a: {Lost: true, Detail: "gap A"}, b: {Lost: true, Detail: "gap B"}}
	mon.mu.Unlock()
	code, msg = execErr(db, "STOP REPLICA")
	w = warnings(t, db)
	t.Logf("STOP REPLICA -> ERROR %d: %s; SHOW WARNINGS: %q", code, msg, w)
	if code != 1593 || !strings.Contains(msg, "2 of 2 channels failed") {
		t.Errorf("two channels: %d %q", code, msg)
	}
	if len(w) != 5 || !strings.Contains(w[1], "channel 'a1'") || !strings.Contains(w[2], "gap A") || !strings.Contains(w[3], "channel 'b2'") || !strings.Contains(w[4], "gap B") {
		t.Errorf("two channels' warnings: %q", w)
	}
	// A capture that gave up: the error keeps MySQL's note too.
	mon.set(a, console.MonitorStatus{State: "failed", LastError: "gave up"})
	code, _ = execErr(db, "STOP REPLICA FOR CHANNEL 'a1'")
	w = warnings(t, db)
	t.Logf("STOP REPLICA FOR CHANNEL 'a1' on one that gave up -> ERROR %d; SHOW WARNINGS: %q", code, w)
	if code != 1593 || len(w) < 2 || w[1] != "Note 3084 Replication thread(s) for channel 'a1' are already stopped." {
		t.Errorf("the error path of one that gave up: %d %q", code, w)
	}
}

// TestStartStopTimeAfterTheTurn: a channel's time starts once its turn
// comes, so a STOP waiting behind another connection's slow START still
// has all of it.
func TestStartStopTimeAfterTheTurn(t *testing.T) {
	old := adminStartTimeout
	adminStartTimeout = time.Second
	t.Cleanup(func() { adminStartTimeout = old })
	const pw = "Adm1n-pass"
	mon := &stubMonitor{startIn: 800 * time.Millisecond, stopIn: 500 * time.Millisecond}
	addr, _, added := replicaConsole(t, pw, []console.ServerEntry{
		{Name: "shop", DSN: "root:x@tcp(127.0.0.1:1)/idx_shop", SourceDSN: "dbtrail:p@tcp(db1:3306)/"},
	}, mon, true)
	one, two := openAdmin(t, addr, pw), openAdmin(t, addr, pw)
	if err := two.Ping(); err != nil {
		t.Fatal(err)
	}
	done := make(chan uint16, 1)
	go func() { c, _ := execErr(one, "START REPLICA"); done <- c }()
	time.Sleep(150 * time.Millisecond)
	code, msg := execErr(two, "STOP REPLICA")
	if c := <-done; c != 0 {
		t.Fatalf("START: %d", c)
	}
	if code != 0 {
		t.Errorf("STOP behind a slow START: %d %q, want OK", code, msg)
	}
	if s, st := mon.counts(added[0].ID); s != 1 || st != 1 {
		t.Errorf("starts %d stops %d", s, st)
	}
}

// TestStartNotCutAtTheLoginTimeout: START asks the web interface with the
// client that has no timeout of its own (the startup checks can take longer
// than a login), bounded by the statement's time only.
func TestStartNotCutAtTheLoginTimeout(t *testing.T) {
	const pw = "Adm1n-pass"
	mon := &stubMonitor{startIn: 2 * time.Second}
	addr, _, added := replicaConsoleCtrl(t, pw, []console.ServerEntry{
		{Name: "shop", DSN: "root:x@tcp(127.0.0.1:1)/idx_shop", SourceDSN: "dbtrail:p@tcp(db1:3306)/"},
	}, mon, true, func(a *adminLogin) { a.readLoss = mon.loss; a.hc.Timeout = time.Second })
	db := openAdmin(t, addr, pw)
	if code, msg := execErr(db, "START REPLICA"); code != 0 {
		t.Errorf("a START longer than the login client's timeout: %d %q", code, msg)
	}
	if s, _ := mon.counts(added[0].ID); s != 1 {
		t.Errorf("starts %d", s)
	}
}
