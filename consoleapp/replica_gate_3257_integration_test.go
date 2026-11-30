//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/readrouter"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestIntegrationReplicationStatementsNeverReachTheSource (#3257): on a port
// that forwards writes (--route-read-only=false), with a forwarding account
// that holds every privilege, a replication statement used to go to the
// source as written and run there. Now each one is answered 1227 by the port
// and the SOURCE ITSELF, read without the port, holds no channel. The first
// check sends the same statement to the source directly, so the test can tell
// "not forwarded" from "forwarded and without effect".
func TestIntegrationReplicationStatementsNeverReachTheSource(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)
	srcDB, srcName := testutil.CreateTestDB(t)
	for _, q := range []string{
		"CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, status VARCHAR(32))",
		"INSERT INTO orders VALUES (1,'live'),(2,'live'),(3,'live')",
		"ANALYZE TABLE orders",
	} {
		if _, err := srcDB.Exec(q); err != nil {
			t.Fatalf("%.80s: %v", q, err)
		}
	}
	const channel = "gate3257"
	channels := func() int {
		t.Helper()
		var n int
		if err := srcDB.QueryRow("SELECT count(*) FROM performance_schema.replication_connection_configuration WHERE channel_name = ?", channel).Scan(&n); err != nil {
			t.Fatalf("read the source's channels: %v", err)
		}
		return n
	}
	cleanChannel := func() { _, _ = srcDB.Exec("RESET REPLICA ALL FOR CHANNEL '" + channel + "'") }
	cleanChannel()
	t.Cleanup(cleanChannel)

	// The control: sent to the source directly, the statement does make the
	// channel, so a zero below means the port did not send it.
	if _, err := srcDB.Exec("CHANGE REPLICATION SOURCE TO SOURCE_HOST='leaked.invalid' FOR CHANNEL '" + channel + "'"); err != nil {
		t.Fatalf("the control statement on the source: %v", err)
	}
	if n := channels(); n != 1 {
		t.Fatalf("the control made %d channels on the source, want 1", n)
	}
	cleanChannel()
	if n := channels(); n != 0 {
		t.Fatalf("the source keeps %d channels after RESET REPLICA ALL", n)
	}

	baseDir := t.TempDir()
	writeRoutingBaseline(t, baseDir, srcName, time.Minute, 2)
	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: testutil.IntegrationDSN(srcName), RouteDSN: routeAccountDSN(t, testutil.IntegrationDSN(srcName)), BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg, FlashbackListen: "127.0.0.1:3308",
		ReadRouting: console.ReadRoutingConfig{MaxCopyAge: time.Hour, ScanRows: 2}})
	if err != nil {
		t.Fatal(err)
	}
	serve := func(cfg flashbackConfig) string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		served := make(chan struct{})
		go func() { _ = serveFlashback(ctx, srv, ln, cfg); close(served) }()
		t.Cleanup(func() { cancel(); <-served })
		return ln.Addr().String()
	}
	policy := readrouter.Policy{ScanRows: 2}
	rwAddr := serve(flashbackConfig{RouteMaxCopyAge: time.Hour, RoutePolicy: policy})
	roAddr := serve(flashbackConfig{RouteMaxCopyAge: time.Hour, RoutePolicy: policy, RouteReadOnly: true})

	// A write still goes through the read-write port: it does forward.
	rw := openFlashback(t, rwAddr, ent.ID, "tok", srcName)
	defer rw.Close()
	rw.SetMaxOpenConns(1)
	if _, err := rw.Exec("UPDATE orders SET status = 'via port' WHERE id = 3"); err != nil {
		t.Fatalf("a write on the read-write port: %v", err)
	}
	var status string
	if err := srcDB.QueryRow("SELECT status FROM orders WHERE id = 3").Scan(&status); err != nil || status != "via port" {
		t.Fatalf("the read-write port did not forward the write: %q, %v", status, err)
	}

	ro := openFlashback(t, roAddr, ent.ID, "tok", srcName)
	defer ro.Close()
	ch := "FOR CHANNEL '" + channel + "'"
	statements := []string{
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST='leaked.invalid', SOURCE_PASSWORD='pw-3257' " + ch,
		"change master to master_host='leaked.invalid' " + ch,
		"/*!80000 CHANGE REPLICATION SOURCE TO SOURCE_HOST='leaked.invalid' " + ch + " */",
		"/* note */ CHANGE REPLICATION SOURCE TO SOURCE_HOST='leaked.invalid' " + ch,
		"PREPARE s FROM 'CHANGE REPLICATION SOURCE TO SOURCE_HOST=''leaked.invalid'' " + strings.ReplaceAll(ch, "'", "''") + "'",
		"CHANGE REPLICATION FILTER REPLICATE_DO_DB = (d) " + ch,
		"START REPLICA " + ch,
		"STOP REPLICA " + ch,
		"START SLAVE",
		"STOP SLAVE",
		"RESET REPLICA ALL " + ch,
		"RESET SLAVE",
	}
	denied := func(q string, err error) {
		t.Helper()
		var me *drivermysql.MySQLError
		if !errors.As(err, &me) || me.Number != 1227 || !strings.Contains(me.Message, "REPLICATION_SLAVE_ADMIN") {
			t.Errorf("%q: got %v, want error 1227 from the port", q, err)
		}
		if strings.Contains(fmt.Sprint(err), "pw-3257") {
			t.Errorf("%q: the error repeats the password: %v", q, err)
		}
		if n := channels(); n != 0 {
			cleanChannel()
			t.Fatalf("%q made a channel on the source through the port", q)
		}
	}
	for _, port := range []struct {
		name string
		db   *sql.DB
	}{
		{"read-write", rw},
		{"read-only", ro},
	} {
		port.db.SetMaxOpenConns(1)
		for _, q := range statements {
			_, err := port.db.Exec(q)
			denied(port.name+": "+q, err)
		}
		// The binary protocol: a statement with an argument is prepared.
		_, err := port.db.Exec("CHANGE REPLICATION SOURCE TO SOURCE_HOST=? "+ch, "leaked.invalid")
		denied(port.name+": prepared CHANGE", err)
	}

	// Several statements in one packet, the way a driver sends them with
	// multiStatements on: the first runs, the replication one is refused, and
	// nothing reaches the source.
	multi, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s)/%s?multiStatements=true&timeout=5s", ent.ID, "tok", rwAddr, srcName))
	if err != nil {
		t.Fatal(err)
	}
	defer multi.Close()
	_, err = multi.Exec("UPDATE orders SET status = 'multi' WHERE id = 2; CHANGE REPLICATION SOURCE TO SOURCE_HOST='leaked.invalid' " + ch)
	denied("multi-statement", err)
	if err := srcDB.QueryRow("SELECT status FROM orders WHERE id = 2").Scan(&status); err != nil || status != "live" {
		t.Errorf("the packet holding a replication statement ran part of it on the source: id 2 is %q, %v", status, err)
	}

	// The rule is conservative: a row's text that holds the words is refused
	// too, says why, and never reaches the source.
	_, err = rw.Exec("INSERT INTO orders VALUES (9, 'remember to stop slave first')")
	denied("a row's text", err)
	var rows9 int
	if err := srcDB.QueryRow("SELECT count(*) FROM orders WHERE id = 9").Scan(&rows9); err != nil || rows9 != 0 {
		t.Errorf("the refused INSERT reached the source: %d rows, %v", rows9, err)
	}

	// SQL built at run time (security review): the read-write port refuses a
	// PREPARE FROM a variable, which it cannot read; the read-only port keeps
	// its own refusal of every PREPARE (1290).
	for _, p := range []struct {
		db   *sql.DB
		code uint16
	}{{rw, 1235}, {ro, 1290}} {
		_, err := p.db.Exec("PREPARE p FROM @s")
		var me *drivermysql.MySQLError
		if !errors.As(err, &me) || me.Number != p.code {
			t.Errorf("PREPARE p FROM @s: got %v, want error %d", err, p.code)
		}
	}

	// SHOW WARNINGS after the refusal reads it again, as on MySQL; one
	// statement later it is gone.
	conn, err := rw.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.ExecContext(context.Background(), "START REPLICA")
	denied("START REPLICA before SHOW WARNINGS", err)
	var level, msg string
	var code int
	if err := conn.QueryRowContext(context.Background(), "SHOW WARNINGS").Scan(&level, &code, &msg); err != nil || code != 1227 || level != "Error" {
		t.Errorf("SHOW WARNINGS after the refusal = %s %d %q, %v; want Error 1227", level, code, msg, err)
	}
	// Given back: the pool holds one connection.
	conn.Close()

	// SHOW REPLICA STATUS changes nothing and goes on to the source as
	// before: the port answers what the source answers (no channel, so no
	// row; MySQL 8.4 and later answer SHOW SLAVE STATUS with 1064).
	for _, q := range []string{"SHOW REPLICA STATUS", "SHOW SLAVE STATUS"} {
		_, direct := srcDB.Exec(q)
		rows, err := rw.Query(q)
		if direct != nil {
			if mysqlCode(err) != mysqlCode(direct) {
				t.Errorf("%q on the port: %v; the source itself answers %v", q, err, direct)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q on the port: %v, want the source's answer", q, err)
			continue
		}
		n := 0
		for rows.Next() {
			n++
		}
		rows.Close()
		if n != 0 {
			t.Errorf("%q on the port = %d rows, want the source's (none)", q, n)
		}
	}
	// Reads work as before.
	if got := scanStrings(t, rw, "SELECT status FROM orders WHERE id = 1"); len(got) != 1 || got[0] != "live" {
		t.Errorf("point lookup = %v", got)
	}
}
