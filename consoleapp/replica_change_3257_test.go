package consoleapp

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/replicastmt"
)

// CHANGE REPLICATION SOURCE TO on the admin connection (#3257). The cases,
// written before the code:
//
//   - the options: each one DBTrail uses, each one it ignores with a
//     warning, each one it refuses (with a value, and the empty value that
//     asks for nothing), and every starting point;
//   - an option given twice (the last counts, as on MySQL), MASTER_ and
//     SOURCE_ names mixed (1064, as MySQL 8.4), the old names alone;
//   - values: an empty host or user, one with a space at an edge, a port
//     that is 0, 70000 or 3306.5, and 3306.0;
//   - the channel: none with 0, 1 and 2 sources, one that exists in another
//     case, one that does not, two names that differ by case, a PostgreSQL
//     one, 'default';
//   - a channel whose capture is live in every state that is live (running,
//     starting, stalled, lost position, failed and retrying), with MySQL's
//     and MariaDB's syntax; and with only ignored options;
//   - a source that fails the startup checks, one or two of them;
//   - the source's password: never in the router's log, an error, a
//     warning, SHOW REPLICA STATUS, even when the web interface repeats it;
//   - the first source turning the port on: a warning, and the port's
//     password nowhere.

func changeErr(t *testing.T, q string) (*changePlan, error) {
	t.Helper()
	st, err := replicastmt.Parse(q)
	if err != nil {
		t.Fatalf("Parse(%q): %v", q, err)
	}
	return readChange(st)
}

// msgOf is a MySQL error's message alone.
func msgOf(err error) string {
	var me *gomysql.MyError
	if errors.As(err, &me) {
		return me.Message
	}
	return fmt.Sprint(err)
}

func codeOf(err error) uint16 {
	var me *gomysql.MyError
	if errors.As(err, &me) {
		return me.Code
	}
	return 0
}

const markPW = "S3cr3t-MARK"

func TestReadChangeOptions(t *testing.T) {
	// Used.
	p, err := changeErr(t, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='db1', SOURCE_PORT=3307.0, SOURCE_USER='repl', SOURCE_PASSWORD='"+markPW+"', SOURCE_HOST='db2'")
	if err != nil || *p.host != "db2" || *p.port != "3307" || *p.user != "repl" || *p.password != markPW || len(p.notes) != 0 {
		t.Fatalf("used options: %+v %v", p, err)
	}
	if strings.Join(p.names, ",") != "SOURCE_HOST,SOURCE_PORT,SOURCE_USER,SOURCE_PASSWORD" {
		t.Errorf("names for the log: %q", p.names)
	}
	// The old names alone.
	if p, err := changeErr(t, "CHANGE MASTER TO MASTER_HOST='h', MASTER_USER='u', MASTER_PASSWORD='x'"); err != nil || *p.host != "h" || !p.spellingOldest {
		t.Errorf("old names: %+v %v", p, err)
	}
	// Mixed: 1064, the positions said, no value.
	for _, q := range []string{
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST='h', MASTER_PASSWORD='" + markPW + "'",
		"CHANGE MASTER TO MASTER_HOST='h', SOURCE_PASSWORD='" + markPW + "'",
	} {
		_, err := changeErr(t, q)
		if codeOf(err) != 1064 || !strings.Contains(err.Error(), "option 1") || !strings.Contains(err.Error(), "option 2") || strings.Contains(err.Error(), markPW) {
			t.Errorf("%s: %v, want 1064 naming the options", q, err)
		}
	}
	// Ignored, with one warning each in the order given.
	p, err = changeErr(t, "CHANGE REPLICATION SOURCE TO SOURCE_HEARTBEAT_PERIOD=10, SOURCE_CONNECT_RETRY=5, SOURCE_RETRY_COUNT=2, SOURCE_DELAY=60, "+
		"SOURCE_COMPRESSION_ALGORITHMS='zstd', SOURCE_ZSTD_COMPRESSION_LEVEL=3, GET_SOURCE_PUBLIC_KEY=1, PRIVILEGE_CHECKS_USER='a'@'h', "+
		"REQUIRE_ROW_FORMAT=1, REQUIRE_TABLE_PRIMARY_KEY_CHECK=ON, ASSIGN_GTIDS_TO_ANONYMOUS_TRANSACTIONS=OFF, IGNORE_SERVER_IDS=(1,2), SOURCE_AUTO_POSITION=0, SOURCE_HEARTBEAT_PERIOD=20")
	if err != nil || p.changes() {
		t.Fatalf("ignored options: %+v %v", p, err)
	}
	wantOrder := []string{"SOURCE_HEARTBEAT_PERIOD", "SOURCE_CONNECT_RETRY", "SOURCE_RETRY_COUNT", "SOURCE_DELAY", "SOURCE_COMPRESSION_ALGORITHMS",
		"SOURCE_ZSTD_COMPRESSION_LEVEL", "GET_SOURCE_PUBLIC_KEY", "PRIVILEGE_CHECKS_USER", "REQUIRE_ROW_FORMAT", "REQUIRE_TABLE_PRIMARY_KEY_CHECK",
		"ASSIGN_GTIDS_TO_ANONYMOUS_TRANSACTIONS", "IGNORE_SERVER_IDS", "SOURCE_AUTO_POSITION"}
	if len(p.notes) != len(wantOrder) {
		t.Fatalf("%d warnings, want %d: %+v", len(p.notes), len(wantOrder), p.notes)
	}
	for i, n := range p.notes {
		if n.level != "Warning" || !strings.HasPrefix(n.msg, wantOrder[i]+" is ignored: ") {
			t.Errorf("warning %d: %+v, want %s first", i, n, wantOrder[i])
		}
	}
	p, err = changeErr(t, "CHANGE MASTER 'c' TO MASTER_USE_GTID=no, DO_DOMAIN_IDS=(1), IGNORE_DOMAIN_IDS=(2)")
	if err != nil || len(p.notes) != 3 {
		t.Errorf("MariaDB's ignored options: %+v %v", p, err)
	}
	// Refused with a value, and taken without a word when empty.
	for _, o := range []string{"SOURCE_SSL_CAPATH='/c'", "SOURCE_SSL_CRL='/c'", "SOURCE_SSL_CRLPATH='/c'", "SOURCE_SSL_CIPHER='AES'",
		"SOURCE_TLS_VERSION='TLSv1.3'", "SOURCE_TLS_CIPHERSUITES='x'", "SOURCE_PUBLIC_KEY_PATH='/k'", "SOURCE_BIND='eth0'",
		"NETWORK_NAMESPACE='n'", "SOURCE_CONNECTION_AUTO_FAILOVER=1"} {
		_, err := changeErr(t, "CHANGE REPLICATION SOURCE TO SOURCE_PASSWORD='"+markPW+"', "+o)
		if codeOf(err) != 1235 || !strings.Contains(err.Error(), "is not supported: ") || strings.Contains(err.Error(), markPW) {
			t.Errorf("%s: %v, want 1235", o, err)
		}
	}
	for _, o := range []string{"SOURCE_SSL_CAPATH=''", "SOURCE_SSL_CRL=''", "SOURCE_TLS_VERSION=''", "SOURCE_TLS_CIPHERSUITES=NULL",
		"SOURCE_PUBLIC_KEY_PATH=''", "SOURCE_BIND=''", "NETWORK_NAMESPACE=''", "SOURCE_CONNECTION_AUTO_FAILOVER=0", "GTID_ONLY=0"} {
		if p, err := changeErr(t, "CHANGE REPLICATION SOURCE TO "+o); err != nil || len(p.notes) != 0 {
			t.Errorf("%s: %+v %v, want taken without a word", o, p, err)
		}
	}
	if _, err := changeErr(t, "CHANGE MASTER 'c' TO MASTER_DEMOTE_TO_SLAVE=1"); codeOf(err) != 1235 {
		t.Errorf("MASTER_DEMOTE_TO_SLAVE=1: %v", err)
	}
	// Every starting point: refused, saying DBTrail starts at START.
	for _, o := range []string{"SOURCE_LOG_FILE='b.000001'", "SOURCE_LOG_POS=4", "RELAY_LOG_FILE='r'", "RELAY_LOG_POS=4", "GTID_ONLY=1",
		"SOURCE_AUTO_POSITION=1, SOURCE_LOG_FILE='b'"} {
		_, err := changeErr(t, "CHANGE REPLICATION SOURCE TO "+o)
		if codeOf(err) != 1235 || !strings.Contains(err.Error(), "from the moment START REPLICA starts it") {
			t.Errorf("%s: %v, want the starting point refused", o, err)
		}
	}
	for _, v := range []string{"slave_pos", "current_pos"} {
		if _, err := changeErr(t, "CHANGE MASTER 'c' TO MASTER_USE_GTID="+v); codeOf(err) != 1235 {
			t.Errorf("MASTER_USE_GTID=%s: %v", v, err)
		}
	}
	if p, err := changeErr(t, "CHANGE REPLICATION SOURCE TO SOURCE_AUTO_POSITION=2"); err != nil || !p.autoPosition {
		t.Errorf("SOURCE_AUTO_POSITION=2 (MySQL takes it as 1): %+v %v", p, err)
	}
	// Values.
	for q, want := range map[string]string{
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST=''":       "Incorrect arguments to SOURCE_HOST",
		"CHANGE MASTER TO MASTER_HOST=''":                   "Incorrect arguments to MASTER_HOST",
		"CHANGE REPLICATION SOURCE TO SOURCE_USER=''":       "Incorrect arguments to SOURCE_USER",
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST=' db1 '":  "Incorrect arguments to SOURCE_HOST: it starts or ends with a space",
		"CHANGE REPLICATION SOURCE TO SOURCE_PORT=0":        "Incorrect arguments to SOURCE_PORT: a TCP port",
		"CHANGE REPLICATION SOURCE TO SOURCE_PORT=70000":    "Incorrect arguments to SOURCE_PORT: a TCP port",
		"CHANGE REPLICATION SOURCE TO SOURCE_PORT=3306.5":   "Incorrect arguments to SOURCE_PORT: a TCP port",
		"CHANGE REPLICATION SOURCE TO SOURCE_SSL_CA=' /c '": "Incorrect arguments to SOURCE_SSL_CA: it starts or ends with a space",
	} {
		_, err := changeErr(t, q)
		if codeOf(err) != 1210 || !strings.HasPrefix(msgOf(err), want) {
			t.Errorf("%s: %v, want 1210 %q", q, err, want)
		}
	}
}

func TestSSLModeFor(t *testing.T) {
	b := func(v bool) *bool { return &v }
	s := func(v string) *string { return &v }
	for _, c := range []struct {
		p              changePlan
		curMode, curCA string
		want           string
	}{
		{changePlan{}, "verify-ca", "/ca", ""},
		{changePlan{ssl: b(true)}, "", "", "required"},
		{changePlan{ssl: b(false)}, "", "", "preferred"},
		{changePlan{ssl: b(false)}, "disabled", "", "preferred"},
		{changePlan{verify: b(false)}, "disabled", "", "disabled"},
		{changePlan{ca: s("/ca")}, "", "", "verify-ca"},
		{changePlan{ca: s("/ca")}, "verify-identity", "", "verify-identity"},
		{changePlan{verify: b(true)}, "", "", "verify-identity"},
		{changePlan{verify: b(false)}, "verify-identity", "/ca", "verify-ca"},
		{changePlan{ca: s("")}, "verify-ca", "/ca", "required"},
		{changePlan{ssl: b(false), ca: s("")}, "verify-ca", "/ca", "preferred"},
	} {
		if got := sslModeFor(&c.p, c.curMode, c.curCA); got != c.want {
			t.Errorf("ssl=%v verify=%v ca=%v over %q/%q: %q, want %q", c.p.ssl != nil && *c.p.ssl, c.p.verify, c.p.ca, c.curMode, c.curCA, got, c.want)
		}
	}
}

func TestChangeTarget(t *testing.T) {
	src := func(name, flavor string) apiServer {
		return apiServer{ID: "id-" + name, Name: name, Kind: "registry", HasSource: true, Flavor: flavor}
	}
	parse := func(q string) *replicastmt.Statement {
		st, err := replicastmt.Parse(q)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	none := parse("CHANGE REPLICATION SOURCE TO SOURCE_HOST='h'")
	if got, err := changeTarget(none, nil); got != nil || err != nil {
		t.Errorf("no channel, no source: %v %v, want an add", got, err)
	}
	if got, err := changeTarget(none, []apiServer{src("shop", ""), src("pg", console.FlavorPostgres), {Name: "default", Kind: "ephemeral"}}); err != nil || got == nil || got.Name != "shop" {
		t.Errorf("no channel, one MySQL source: %v %v", got, err)
	}
	if _, err := changeTarget(none, []apiServer{src("a", ""), src("b", "")}); codeOf(err) != 3079 || msgOf(err) != "Multiple channels exist on the replica. Please provide channel name as an argument." {
		t.Errorf("no channel, two sources: %v", err)
	}
	if got, err := changeTarget(parse("CHANGE REPLICATION SOURCE TO SOURCE_HOST='h' FOR CHANNEL ''"), []apiServer{src("a", "")}); err != nil || got == nil {
		t.Errorf("FOR CHANNEL '': %v %v, want the one source", got, err)
	}
	if got, err := changeTarget(parse("CHANGE REPLICATION SOURCE TO SOURCE_HOST='h' FOR CHANNEL 'SHOP'"), []apiServer{src("Shop", "")}); err != nil || got == nil || got.Name != "Shop" {
		t.Errorf("a channel in another case: %v %v", got, err)
	}
	if got, err := changeTarget(parse("CHANGE MASTER 'new' TO MASTER_HOST='h'"), []apiServer{src("shop", "")}); got != nil || err != nil {
		t.Errorf("a channel that does not exist: %v %v, want an add", got, err)
	}
	if _, err := changeTarget(parse("CHANGE REPLICATION SOURCE TO SOURCE_HOST='h' FOR CHANNEL 'shop'"), []apiServer{src("shop", ""), src("SHOP", "")}); codeOf(err) != 1235 || !strings.Contains(err.Error(), "'shop' and 'SHOP'") {
		t.Errorf("two names that differ by case: %v", err)
	}
	if _, err := changeTarget(parse("CHANGE REPLICATION SOURCE TO SOURCE_HOST='h' FOR CHANNEL 'pg'"), []apiServer{src("pg", console.FlavorPostgres)}); codeOf(err) != 1235 || !strings.Contains(err.Error(), "PostgreSQL") {
		t.Errorf("a PostgreSQL channel: %v", err)
	}
}

func TestCaptureLive(t *testing.T) {
	for st, want := range map[console.MonitorStatus]bool{
		{State: "running"}: true, {State: "pending"}: true, {State: "stalled"}: true, {State: "lost_position"}: true,
		{State: "failed", Retrying: true}: true, {State: "failed"}: false, {State: "stopped"}: false, {}: false,
	} {
		if captureLive(st) != want {
			t.Errorf("%+v: live = %v, want %v", st, !want, want)
		}
	}
}

// deriveMonitor is stubMonitor that gives a new server its index, as the
// supervisor does when one is added.
type deriveMonitor struct{ *stubMonitor }

func (deriveMonitor) DeriveIndexDSN(id string) (string, error) {
	return "u:p@tcp(127.0.0.1:1)/bintrail_idx_" + id, nil
}

// changePort is the console's real API with a stub capture and the port,
// the admin logged in.
func changePort(t *testing.T, mon *stubMonitor, entries ...console.ServerEntry) (*sql.DB, *console.Registry, []console.ServerEntry) {
	t.Helper()
	const pw = "Adm1n-pass"
	addr, reg, added := replicaConsoleCtrl(t, pw, entries, deriveMonitor{mon}, true, func(a *adminLogin) { a.readLoss = mon.loss })
	return openAdmin(t, addr, pw), reg, added
}

func TestChangeAddsAStoppedSource(t *testing.T) {
	var logs lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)
	mon := &stubMonitor{}
	db, reg, _ := changePort(t, mon)
	q := "CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=1, SOURCE_USER='repl', SOURCE_PASSWORD='" + markPW + "', SOURCE_SSL=1, SOURCE_HEARTBEAT_PERIOD=5 FOR CHANNEL 'Shop'"
	if code, msg := execErr(db, q); code != 0 {
		t.Fatalf("CHANGE on a new channel: %d %s", code, msg)
	}
	w := warnings(t, db)
	t.Logf("SHOW WARNINGS after the add:\n%s", strings.Join(w, "\n"))
	if len(w) != 2 || !strings.HasPrefix(w[0], "Warning 1235 SOURCE_HEARTBEAT_PERIOD is ignored") || !strings.Contains(w[1], "has no forwarding user") {
		t.Errorf("warnings: %q", w)
	}
	var shop console.ServerEntry
	for _, e := range reg.List() {
		if e.Name == "shop" {
			shop = e
		}
	}
	if shop.ID == "" || !strings.Contains(shop.SourceDSN, "repl:"+markPW+"@tcp(127.0.0.1:1)") || shop.SSLMode != "required" || shop.MonitorDesired {
		t.Fatalf("the new server: %+v (want shop, its source, required TLS, not meant to capture)", shop)
	}
	mon.mu.Lock()
	started := mon.starts[shop.ID]
	mon.mu.Unlock()
	if started != 0 {
		t.Errorf("CHANGE started the capture %d times; MySQL keeps a new channel stopped until START REPLICA", started)
	}
	// The same name again (another case): an edit, not a second server.
	if code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_PORT=3307 FOR CHANNEL 'SHOP'"); code != 0 {
		t.Fatalf("CHANGE on the channel just added: %d %s", code, msg)
	}
	if n := len(reg.List()); n != 1 {
		t.Errorf("%d servers, want 1", n)
	}
	if e, _ := reg.Get(shop.ID); !strings.Contains(e.SourceDSN, "repl:"+markPW+"@tcp(127.0.0.1:3307)") {
		t.Errorf("after the edit: %q, want the port changed and the user and password kept", e.SourceDSN)
	}
	if rows, err := db.Query("SHOW REPLICA STATUS"); err == nil {
		var all bytes.Buffer
		cols, _ := rows.Columns()
		for rows.Next() {
			vals := make([]sql.RawBytes, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			_ = rows.Scan(ptrs...)
			for _, v := range vals {
				all.Write(v)
			}
		}
		rows.Close()
		if strings.Contains(all.String(), markPW) {
			t.Error("SHOW REPLICA STATUS shows the source's password")
		}
	}
	if strings.Contains(logs.String(), markPW) {
		t.Errorf("the router's log holds the source's password:\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), "options=SOURCE_HOST,SOURCE_PORT,SOURCE_USER,SOURCE_PASSWORD,SOURCE_SSL,SOURCE_HEARTBEAT_PERIOD") {
		t.Errorf("the log does not name the options:\n%s", logs.String())
	}
	// A new channel without its login: refused before anything is sent.
	if code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='db9' FOR CHANNEL 'other'"); code != 1210 || !strings.Contains(msg, "needs SOURCE_USER, SOURCE_PASSWORD") {
		t.Errorf("a new channel with a host alone: %d %s", code, msg)
	}
	if code, msg := execErr(db, "CHANGE MASTER 'other' TO MASTER_HOST='db9'"); code != 1210 || !strings.Contains(msg, "needs MASTER_USER, MASTER_PASSWORD") {
		t.Errorf("MariaDB's form with a host alone: %d %s", code, msg)
	}
	if code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='h', SOURCE_USER='u', SOURCE_PASSWORD='p' FOR CHANNEL 'default'"); code != 1235 {
		t.Errorf("channel 'default': %d %s", code, msg)
	}
}

func TestChangeOnALiveCapture(t *testing.T) {
	mon := &stubMonitor{}
	db, reg, added := changePort(t, mon, console.ServerEntry{Name: "shop", DSN: "u:p@tcp(127.0.0.1:1)/i", SourceDSN: "repl:old@tcp(db1:3306)/"})
	id := added[0].ID
	for _, st := range []console.MonitorStatus{
		{State: "running"}, {State: "pending"}, {State: "stalled"}, {State: "lost_position"}, {State: "failed", Retrying: true},
	} {
		mon.set(id, st)
		code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='db2' FOR CHANNEL 'shop'")
		if code != 3021 || msg != "This operation cannot be performed with a running replica io thread; run STOP REPLICA IO_THREAD FOR CHANNEL 'shop' first." {
			t.Errorf("%+v: %d %q, want MySQL's 3021", st, code, msg)
		}
		code, msg = execErr(db, "CHANGE MASTER 'shop' TO MASTER_PASSWORD='x'")
		if code != 1198 || msg != "This operation cannot be performed as you have a running slave 'shop'; run STOP SLAVE 'shop' first" {
			t.Errorf("%+v, MariaDB's form: %d %q, want MariaDB's 1198", st, code, msg)
		}
		// The same host it has: MySQL refuses it on a running channel too,
		// though the web interface would see nothing to refuse.
		if code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='db1' FOR CHANNEL 'shop'"); code != 3021 {
			t.Errorf("%+v, the same host again: %d %q, want 3021", st, code, msg)
		}
		// Ignored options only: taken, with their warnings, nothing changed.
		if code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HEARTBEAT_PERIOD=5 FOR CHANNEL 'shop'"); code != 0 || len(warnings(t, db)) != 1 {
			t.Errorf("%+v, an ignored option alone: %d %s", st, code, msg)
		}
	}
	if e, _ := reg.Get(id); !strings.Contains(e.SourceDSN, "@tcp(db1:3306)") {
		t.Fatalf("a refused CHANGE changed the source: %q", e.SourceDSN)
	}
	// Failed with no retry, or stopped: edited.
	for _, st := range []console.MonitorStatus{{State: "failed"}, {State: "stopped"}} {
		mon.set(id, st)
		if code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='db3', SOURCE_SSL_CA='/etc/ca.pem'"); code != 0 {
			t.Errorf("%+v: %d %s, want edited", st, code, msg)
		}
	}
	if e, _ := reg.Get(id); !strings.Contains(e.SourceDSN, "repl:old@tcp(db3:3306)") || e.SSLMode != "verify-ca" || e.SSLCA != "/etc/ca.pem" {
		t.Errorf("after the edit: %+v", e)
	}
}

func TestChangeChecksFail(t *testing.T) {
	mon := &stubMonitor{report: &console.DoctorReport{Failed: 2, Checks: []console.DoctorCheck{
		{Name: "binlog_format is ROW", Status: "fail", Detail: "STATEMENT", Remediation: "SET PERSIST binlog_format='ROW'"},
		{Name: "binlog_row_image is FULL", Status: "fail", Detail: "MINIMAL", Remediation: "SET PERSIST binlog_row_image='FULL'"},
		{Name: "log_bin enabled", Status: "pass"},
	}}}
	db, reg, _ := changePort(t, mon)
	code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=1, SOURCE_USER='repl', SOURCE_PASSWORD='"+markPW+"' FOR CHANNEL 'shop'")
	t.Logf("the client reads: %d %s", code, msg)
	if code != 1593 || !strings.Contains(msg, "channel 'shop' was not added, a startup check failed: binlog_format is ROW: STATEMENT. Fix: SET PERSIST binlog_format='ROW' (2 checks failed; SHOW WARNINGS lists each)") {
		t.Errorf("failed checks: %d %q", code, msg)
	}
	w := warnings(t, db)
	t.Logf("SHOW WARNINGS:\n%s", strings.Join(w, "\n"))
	if len(w) != 3 || !strings.HasPrefix(w[1], "Error 1593 binlog_format is ROW") || !strings.HasPrefix(w[2], "Error 1593 binlog_row_image is FULL") {
		t.Errorf("warnings: %q", w)
	}
	if n := len(reg.List()); n != 0 {
		t.Errorf("%d servers saved after failed checks, want none", n)
	}
	if code, msg := execErr(db, "SHOW REPLICA STATUS FOR CHANNEL 'shop'"); code != 3074 {
		t.Errorf("SHOW for the channel that was not added: %d %s", code, msg)
	}
}

func TestChangeChannels(t *testing.T) {
	mon := &stubMonitor{}
	db, _, _ := changePort(t, mon,
		console.ServerEntry{Name: "a", DSN: "u:p@tcp(127.0.0.1:1)/i", SourceDSN: "repl:x@tcp(db1:3306)/"},
		console.ServerEntry{Name: "b", DSN: "u:p@tcp(127.0.0.1:1)/j", SourceDSN: "repl:x@tcp(db2:3306)/"})
	if code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='h'"); code != 3079 {
		t.Errorf("no channel, two sources: %d %s", code, msg)
	}
	if code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='h' FOR CHANNEL ' a '"); code != 3076 {
		t.Errorf("a channel with spaces: %d %s", code, msg)
	}
	if code, msg := execErr(db, "CHANGE REPLICATION FILTER REPLICATE_DO_DB=(d1), REPLICATE_IGNORE_TABLE=(d.t) FOR CHANNEL 'a'"); code != 0 {
		t.Errorf("CHANGE REPLICATION FILTER: %d %s", code, msg)
	}
	w := warnings(t, db)
	if len(w) != 2 || !strings.Contains(w[0], "REPLICATE_DO_DB is ignored: to record some schemas only") || !strings.Contains(w[1], "REPLICATE_IGNORE_TABLE is ignored") {
		t.Errorf("CHANGE REPLICATION FILTER's warnings: %q", w)
	}
	if code, _ := execErr(db, "CHANGE REPLICATION FILTER REPLICATE_DO_DB=(d1) FOR CHANNEL 'nope'"); code != 3074 {
		t.Errorf("CHANGE REPLICATION FILTER on a channel that does not exist: %d", code)
	}
	for q, want := range map[string]string{
		"RESET REPLICA ALL":             "server remove",
		"RESET SLAVE 'a' ALL":           "server remove",
		"RESET REPLICA FOR CHANNEL 'a'": "starting it over leaves a gap",
	} {
		if code, msg := execErr(db, q); code != 1235 || !strings.Contains(msg, want) {
			t.Errorf("%s: %d %s", q, code, msg)
		}
	}
}

// TestChangeScrubsWhatTheConsoleRepeats: a web interface that repeats the
// source's password in its error (it should not) does not get it to the
// client; the first source turning the port on says so, and the port's
// password in that answer goes nowhere.
func TestChangeScrubsWhatTheConsoleRepeats(t *testing.T) {
	var logs lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)
	const portPW = "PORT-PW-MARK"
	mode := "echo"
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/auth/login", func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: consoleSessionCookie, Value: "s"})
	})
	mux.HandleFunc("POST /api/auth/logout", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /api/servers", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"servers":[]}`))
	})
	mux.HandleFunc("POST /api/servers/identify", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"flavor":"mysql"}`))
	})
	mux.HandleFunc("POST /api/servers/check", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		pw, _ := body["source_password"].(string)
		switch mode {
		case "echo":
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "bad dsn repl:" + pw + "@tcp(h)"})
		case "doctor":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "name": "shop", "doctor": map[string]any{"failed": 1, "checks": []map[string]string{
				{"name": "login", "status": "fail", "detail": "Access denied for user 'repl' using " + pw}}}})
		default:
			_, _ = w.Write([]byte(`{"ok":true,"name":"shop","server":{"has_route":true},"port":{"turned_on":true,"password":"` + portPW + `"}}`))
		}
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()
	srv, _ := adminConsole(t, "admin", "Adm1n-pass", "")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serveFlashback(ctx, srv, ln, flashbackConfig{Admin: newAdminLogin(srv, ts.URL)}) }()
	defer func() { cancel(); <-done }()
	db := openAdmin(t, ln.Addr().String(), "Adm1n-pass")
	q := "CHANGE REPLICATION SOURCE TO SOURCE_HOST='h', SOURCE_USER='repl', SOURCE_PASSWORD='" + markPW + "' FOR CHANNEL 'shop'"
	_, msg := execErr(db, q)
	t.Logf("echo: %s", msg)
	if strings.Contains(msg, markPW) || !strings.Contains(msg, "<the password>") {
		t.Errorf("the client read the password the web interface repeated: %s", msg)
	}
	mode = "doctor"
	_, msg = execErr(db, q)
	all := msg + strings.Join(warnings(t, db), "\n")
	t.Logf("doctor: %s", all)
	if strings.Contains(all, markPW) {
		t.Errorf("a failed check repeated the password: %s", all)
	}
	mode = "ok"
	if code, msg := execErr(db, q); code != 0 {
		t.Fatalf("the first source: %d %s", code, msg)
	}
	w := warnings(t, db)
	t.Logf("first source: %q", w)
	if len(w) != 1 || w[0] != "Warning 1105 "+portTurnedOnNote || strings.Contains(strings.Join(w, ""), portPW) {
		t.Errorf("the first source's warnings: %q", w)
	}
	if strings.Contains(logs.String(), markPW) || strings.Contains(logs.String(), portPW) {
		t.Errorf("the router's log holds a password:\n%s", logs.String())
	}
}

// TestChangeStartedBetweenTheReadings: capture started by someone else
// between the router's reading (stopped) and the save: the web interface's
// own refusal (409) reads as MySQL's 3021 too, and MariaDB's 1198 for its
// syntax.
func TestChangeStartedBetweenTheReadings(t *testing.T) {
	patches := 0
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/auth/login", func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: consoleSessionCookie, Value: "s"})
	})
	mux.HandleFunc("POST /api/auth/logout", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /api/servers", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"servers":[{"id":"s1","name":"shop","kind":"registry","has_source":true,"flavor":"mysql"}]}`))
	})
	mux.HandleFunc("GET /api/servers/s1/monitor", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"monitor":{"state":"stopped"}}`))
	})
	mux.HandleFunc("PATCH /api/servers/s1", func(w http.ResponseWriter, r *http.Request) {
		patches++
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":"this server is being monitored; stop monitoring before changing its source"}`))
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()
	srv, _ := adminConsole(t, "admin", "Adm1n-pass", "")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serveFlashback(ctx, srv, ln, flashbackConfig{Admin: newAdminLogin(srv, ts.URL)}) }()
	defer func() { cancel(); <-done }()
	db := openAdmin(t, ln.Addr().String(), "Adm1n-pass")
	if code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='db2' FOR CHANNEL 'shop'"); code != 3021 {
		t.Errorf("started between the readings: %d %s, want 3021", code, msg)
	}
	if code, msg := execErr(db, "CHANGE MASTER 'shop' TO MASTER_HOST='db2'"); code != 1198 {
		t.Errorf("started between the readings, MariaDB's syntax: %d %s, want 1198", code, msg)
	}
	if patches != 2 {
		t.Errorf("%d saves asked, want 2 (the router read the capture stopped)", patches)
	}
}

// TestChangeConcurrentAddsNoChannel: several CHANGEs with no channel at once
// on an installation with no source add one server; the others edit it, as
// they read the list after the one before them added it.
func TestChangeConcurrentAddsNoChannel(t *testing.T) {
	const pw = "Adm1n-pass"
	mon := &stubMonitor{}
	addr, reg, _ := replicaConsoleCtrl(t, pw, nil, deriveMonitor{mon}, true, func(a *adminLogin) { a.readLoss = mon.loss })
	const n = 4
	dbs := make([]*sql.DB, n)
	for i := range dbs {
		dbs[i] = openAdmin(t, addr, pw)
		if err := dbs[i].Ping(); err != nil {
			t.Fatal(err)
		}
	}
	errs := make(chan string, n)
	start := make(chan struct{})
	for i := range dbs {
		go func(db *sql.DB) {
			<-start
			code, msg := execErr(db, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=1, SOURCE_USER='repl', SOURCE_PASSWORD='pw'")
			if code != 0 {
				errs <- fmt.Sprintf("%d %s", code, msg)
				return
			}
			errs <- ""
		}(dbs[i])
	}
	close(start)
	for range dbs {
		if e := <-errs; e != "" {
			t.Errorf("a CHANGE with no channel: %s", e)
		}
	}
	if got := reg.List(); len(got) != 1 {
		names := make([]string, len(got))
		for i, e := range got {
			names[i] = e.Name
		}
		t.Errorf("%d CHANGEs with no channel at once added %d servers %q, want 1", n, len(got), names)
	}
}
