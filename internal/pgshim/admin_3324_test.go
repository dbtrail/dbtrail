package pgshim

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3324: the web console's login on the port, asked for its password in
// clear text over TLS only, bound to no server.

// adminPassword holds what breaks a password written into SQL or a
// connection string: ; ' " \ comment markers, spaces and non-ASCII.
const adminPassword = "Pa;'\"\\ñ€ -- /* x"

// adminFake is the host's admin login: it records every password it is
// handed, and accepts adminPassword for the username "console".
type adminFake struct {
	mu        sync.Mutex
	passwords []string
	remotes   []net.Addr
	asked     []string // usernames IsAdmin was asked about
	closed    int
	// notAdmin makes Login return a binding without Admin: a host's bug.
	notAdmin bool
}

func (f *adminFake) admin() *AdminLogin {
	return &AdminLogin{
		IsAdmin: func(user string) bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.asked = append(f.asked, user)
			return user == "console"
		},
		Login: func(_ context.Context, remote net.Addr, user, _, password string, _ func()) (*Binding, *Error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.passwords = append(f.passwords, password)
			f.remotes = append(f.remotes, remote)
			if password != adminPassword {
				return nil, &Error{Code: "28P01", Message: fmt.Sprintf("password authentication failed for user %q", user)}
			}
			return &Binding{Admin: !f.notAdmin, Actor: "console:" + user, Schema: "public", Close: func() {
				f.mu.Lock()
				defer f.mu.Unlock()
				f.closed++
			}}, nil
		},
	}
}

func (f *adminFake) got() (passwords []string, closed int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.passwords...), f.closed
}

// adminPort serves a port whose SCRAM logins are portLogin's and whose admin
// is f, with TLS cfg (nil: none), logging at debug level to logs (nil:
// nowhere).
func adminPort(t *testing.T, f *adminFake, cfg *tls.Config, logs io.Writer) string {
	t.Helper()
	if logs == nil {
		logs = io.Discard
	}
	return serveAddrCfg(t, Config{Login: (&portLogin{run: one}).login, Admin: f.admin(), TLS: cfg,
		Logger: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))})
}

// adminConnect connects pgx to addr as user with password and the DSN's
// extra parameters.
func adminConnect(t *testing.T, addr, user, password, params string, runtime map[string]string) (*pgx.Conn, error) {
	t.Helper()
	host, port, _ := net.SplitHostPort(addr)
	cfg, err := pgx.ParseConfig(fmt.Sprintf("host=%s port=%s user=%s dbname=postgres connect_timeout=10 %s", host, port, user, params))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Password = password
	for k, v := range runtime {
		cfg.RuntimeParams[k] = v
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err == nil {
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
	}
	return conn, err
}

// The admin logs in over TLS with a password the port asked for in clear
// text, handed to the host as typed, and gets a connection that opens no
// server: the session's own statements answer, a query is refused, and the
// connection outlives every refusal.
func TestAdminLogin_overTLS(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	f := &adminFake{}
	addr := adminPort(t, f, cfg, nil)
	conn, err := adminConnect(t, addr, "console", adminPassword, "sslmode=require", nil)
	if err != nil {
		t.Fatal(err)
	}
	if pw, _ := f.got(); len(pw) != 1 || pw[0] != adminPassword {
		t.Fatalf("the host was handed %q, want the password as typed", pw)
	}
	ctx := context.Background()
	var v string
	if err := conn.QueryRow(ctx, "SHOW server_version").Scan(&v); err != nil {
		t.Fatalf("SHOW server_version: %v", err)
	}
	for _, q := range []string{"SET TimeZone = 'America/Bogota'", "SET search_path = nosuch", "SET application_name = 'x'"} {
		if _, err := conn.Exec(ctx, q, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	for q, code := range map[string]string{
		"SELECT 1":                     "42501",
		"SELECT * FROM orders":         "42501",
		"SHOW TABLES":                  "42704",
		"SELECT relname FROM pg_class": "0A000",
	} {
		if _, err := conn.Exec(ctx, q, pgx.QueryExecModeSimpleProtocol); pgCode(err) != code {
			t.Errorf("%s: %v, want %s", q, err, code)
		}
	}
	// The extended protocol, as pgx sends a statement with an argument.
	if _, err := conn.Exec(ctx, "SELECT $1::int", 1); pgCode(err) != "42501" {
		t.Errorf("extended SELECT: %v, want 42501", err)
	}
	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("the connection did not outlive the refusals: %v", err)
	}
	_ = conn.Close(ctx)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, closed := f.got(); closed == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the admin's binding was not closed with its connection")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A subscription statement on the admin's connection is not run yet, and
// says so (0A000), simple and extended; every other connection still gets
// the privilege's refusal (42501).
func TestAdminLogin_subscriptionNotRunYet(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	addr := adminPort(t, &adminFake{}, cfg, nil)
	admin, err := adminConnect(t, addr, "console", adminPassword, "sslmode=require", nil)
	if err != nil {
		t.Fatal(err)
	}
	other, err := adminConnect(t, addr, "app", portPassword, "sslmode=require", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		"CREATE SUBSCRIPTION s CONNECTION 'host=h password=MARK3324' PUBLICATION p",
		"ALTER SUBSCRIPTION s DISABLE",
		"DROP SUBSCRIPTION s",
	} {
		for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeSimpleProtocol, pgx.QueryExecModeExec} {
			_, err := admin.Exec(ctx, q, mode)
			var pe *pgconn.PgError
			if !errors.As(err, &pe) || pe.Code != "0A000" || pe.Message != adminSubscriptionMessage || pe.Hint == "" {
				t.Errorf("admin, %s (mode %v): %v, want 0A000 %q with a hint", q, mode, err, adminSubscriptionMessage)
			}
			if strings.Contains(fmt.Sprint(err), "MARK3324") {
				t.Errorf("the refusal repeats the password: %v", err)
			}
			if _, err := other.Exec(ctx, q, mode); pgCode(err) != "42501" {
				t.Errorf("another login, %s (mode %v): %v, want 42501", q, mode, err)
			}
		}
	}
}

// Without TLS the admin is refused before any password is asked for: the
// client never sends it unencrypted, and the host is never asked.
func TestAdminLogin_noTLSAsksNoPassword(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	for _, withTLS := range []*tls.Config{cfg, nil} {
		f := &adminFake{}
		addr := adminPort(t, f, withTLS, nil)
		conn := rawStart(t, addr)
		fe := pgproto3.NewFrontend(conn, conn)
		fe.Send(&pgproto3.StartupMessage{ProtocolVersion: pgproto3.ProtocolVersionNumber,
			Parameters: map[string]string{"user": "console", "database": "postgres"}})
		if err := fe.Flush(); err != nil {
			t.Fatal(err)
		}
		msg, err := fe.Receive()
		if err != nil {
			t.Fatal(err)
		}
		e, ok := msg.(*pgproto3.ErrorResponse)
		if !ok || e.Severity != "FATAL" || e.Code != "28000" || e.Message != adminNeedsTLS {
			t.Fatalf("port with TLS %v: first answer %#v, want FATAL 28000 %q", withTLS != nil, msg, adminNeedsTLS)
		}
		if _, err := adminConnect(t, addr, "console", adminPassword, "sslmode=disable", nil); pgCode(err) != "28000" {
			t.Fatalf("pgx with sslmode=disable: %v, want 28000", err)
		}
		if pw, _ := f.got(); len(pw) != 0 {
			t.Fatalf("the host was asked about a password sent without TLS: %d times", len(pw))
		}
	}
}

// The host's Allow is asked on a connection with TLS before the password:
// a refusal is the client's first answer, and no password is asked for or
// checked. An Allow that lets it through leaves the login as it was.
func TestAdminLogin_allowBeforeThePassword(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	for _, refuse := range []bool{true, false} {
		f := &adminFake{}
		admin := f.admin()
		var mu sync.Mutex
		var asked []net.Addr
		admin.Allow = func(remote net.Addr) *Error {
			mu.Lock()
			defer mu.Unlock()
			asked = append(asked, remote)
			if refuse {
				return &Error{Code: "28000", Message: "not from there"}
			}
			return nil
		}
		addr := serveAddrCfg(t, Config{Login: (&portLogin{run: one}).login, Admin: admin, TLS: cfg})
		var conn net.Conn = rawStart(t, addr)
		if b := request(t, conn, sslRequestCode); b != 'S' {
			t.Fatalf("SSLRequest answered %q", b)
		}
		tc := tls.Client(conn, &tls.Config{InsecureSkipVerify: true})
		if err := tc.Handshake(); err != nil {
			t.Fatal(err)
		}
		fe := pgproto3.NewFrontend(tc, tc)
		fe.Send(&pgproto3.StartupMessage{ProtocolVersion: pgproto3.ProtocolVersionNumber,
			Parameters: map[string]string{"user": "console", "database": "postgres"}})
		if err := fe.Flush(); err != nil {
			t.Fatal(err)
		}
		msg, err := fe.Receive()
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		n := len(asked)
		mu.Unlock()
		if n != 1 {
			t.Fatalf("refuse=%v: Allow was asked %d times, want once", refuse, n)
		}
		if refuse {
			if e, ok := msg.(*pgproto3.ErrorResponse); !ok || e.Severity != "FATAL" || e.Code != "28000" || e.Message != "not from there" {
				t.Fatalf("refused: first answer %#v, want the host's FATAL 28000", msg)
			}
			if pw, _ := f.got(); len(pw) != 0 {
				t.Fatal("the host checked a password Allow refused")
			}
			continue
		}
		if _, ok := msg.(*pgproto3.AuthenticationCleartextPassword); !ok {
			t.Fatalf("let through: first answer %#v, want the password asked for", msg)
		}
		// The other usernames are not asked: Allow is the admin's.
		if _, err := adminConnect(t, addr, "app", portPassword, "sslmode=require", nil); err != nil {
			t.Fatalf("another username: %v", err)
		}
		mu.Lock()
		n = len(asked)
		mu.Unlock()
		if n != 1 {
			t.Fatalf("Allow was asked about another username")
		}
	}
}

// A client that will not send a clear-text password (libpq's
// require_auth=scram-sha-256, channel_binding=require) leaves when asked for
// one: nothing is checked, and nothing is counted. One that answers with
// something else than a password is told why.
func TestAdminLogin_clientThatSendsNoPassword(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	f := &adminFake{}
	addr := adminPort(t, f, cfg, nil)
	start := func() *pgproto3.Frontend {
		var conn net.Conn = rawStart(t, addr)
		if b := request(t, conn, sslRequestCode); b != 'S' {
			t.Fatalf("SSLRequest answered %q", b)
		}
		tc := tls.Client(conn, &tls.Config{InsecureSkipVerify: true})
		if err := tc.Handshake(); err != nil {
			t.Fatal(err)
		}
		fe := pgproto3.NewFrontend(tc, tc)
		fe.Send(&pgproto3.StartupMessage{ProtocolVersion: pgproto3.ProtocolVersionNumber,
			Parameters: map[string]string{"user": "console", "database": "postgres"}})
		if err := fe.Flush(); err != nil {
			t.Fatal(err)
		}
		msg, err := fe.Receive()
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := msg.(*pgproto3.AuthenticationCleartextPassword); !ok {
			t.Fatalf("first answer %#v, want AuthenticationCleartextPassword", msg)
		}
		return fe
	}
	_ = start() // and leaves (the connection is closed at cleanup)
	fe := start()
	fe.Send(&pgproto3.Query{String: "SELECT 1"})
	if err := fe.Flush(); err != nil {
		t.Fatal(err)
	}
	msg, err := fe.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if e, ok := msg.(*pgproto3.ErrorResponse); !ok || e.Code != "08P01" {
		t.Fatalf("a query instead of a password: %#v, want 08P01", msg)
	}
	if pw, _ := f.got(); len(pw) != 0 {
		t.Fatalf("the host was asked %d times for a client that sent no password", len(pw))
	}
}

// A wrong password is the host's refusal, sent as it is.
func TestAdminLogin_wrongPassword(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	f := &adminFake{}
	addr := adminPort(t, f, cfg, nil)
	_, err := adminConnect(t, addr, "console", "nope", "sslmode=require", nil)
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || pe.Code != "28P01" || pe.Message != `password authentication failed for user "console"` {
		t.Fatalf("err = %v, want 28P01", err)
	}
}

// The admin's path binds the admin's connection only: a binding the host
// returned without Admin is a bug, refused and closed. And SCRAM's path
// never binds it: the admin's password is not one SCRAM checks.
func TestAdminLogin_bindingsStayOnTheirPath(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	t.Run("the admin's path returns another binding", func(t *testing.T) {
		f := &adminFake{notAdmin: true}
		addr := adminPort(t, f, cfg, nil)
		if _, err := adminConnect(t, addr, "console", adminPassword, "sslmode=require", nil); pgCode(err) != "28P01" {
			t.Fatalf("err = %v, want 28P01", err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, closed := f.got(); closed == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the binding refused was not closed")
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	t.Run("SCRAM's path returns the admin's binding", func(t *testing.T) {
		closed := make(chan struct{}, 1)
		login := func(_ context.Context, _, _ string, password *Password, _ func()) (*Binding, *Error) {
			if !password.Matches([]string{portPassword}) {
				return nil, &Error{Code: "28P01", Message: "no"}
			}
			return &Binding{Admin: true, Close: func() { closed <- struct{}{} }}, nil
		}
		addr := serveAddrCfg(t, Config{Login: login, TLS: cfg})
		if _, err := adminConnect(t, addr, "app", portPassword, "sslmode=require", nil); pgCode(err) != "28P01" {
			t.Fatalf("err = %v, want 28P01", err)
		}
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("the binding refused was not closed")
		}
	})
}

// Every other username logs in with SCRAM as before, with and without TLS,
// on a port that has an admin.
func TestAdminLogin_otherUsersUnchanged(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	f := &adminFake{}
	addr := adminPort(t, f, cfg, nil)
	for _, mode := range []string{"sslmode=disable", "sslmode=require", "sslmode=require channel_binding=require"} {
		conn, err := adminConnect(t, addr, "app", portPassword, mode, nil)
		if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		var n int
		if err := conn.QueryRow(context.Background(), "SELECT 1", pgx.QueryExecModeSimpleProtocol).Scan(&n); err != nil || n != 1 {
			t.Fatalf("%s: SELECT 1 = %d, %v", mode, n, err)
		}
	}
	if pw, _ := f.got(); len(pw) != 0 {
		t.Fatalf("the admin's login was asked about another username's password")
	}
	f.mu.Lock()
	asked := append([]string(nil), f.asked...)
	f.mu.Unlock()
	if len(asked) == 0 || asked[0] != "app" {
		t.Fatalf("IsAdmin asked about %q, want the start-up message's username", asked)
	}
	// The admin's username with the port's password is the admin's: it is
	// asked for the console's password, and the port's does not open it.
	if _, err := adminConnect(t, addr, "console", portPassword, "sslmode=require", nil); pgCode(err) != "28P01" {
		t.Fatalf("the admin's username with the port's password: %v, want 28P01", err)
	}
}

// A driver that sets the session's time zone at start-up (JDBC sends the
// JVM's) logs in as the admin: there is no copy to ask about the zone.
func TestAdminLogin_startupTimeZone(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	addr := adminPort(t, &adminFake{}, cfg, nil)
	conn, err := adminConnect(t, addr, "console", adminPassword, "sslmode=require", map[string]string{"TimeZone": "America/Bogota"})
	if err != nil {
		t.Fatal(err)
	}
	var z string
	if err := conn.QueryRow(context.Background(), "SHOW TimeZone", pgx.QueryExecModeSimpleProtocol).Scan(&z); err != nil || z != "America/Bogota" {
		t.Fatalf("SHOW TimeZone = %q, %v", z, err)
	}
}

// The admin's password never reaches the port's log: not on a login that
// worked, a wrong one, or one refused for having no TLS.
func TestAdminLogin_passwordNeverLogged(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	var buf strings.Builder
	logs := &lockedWriter{w: &buf}
	addr := adminPort(t, &adminFake{}, cfg, logs)
	const wrong = "wrong-ñ€-W8K2"
	conn, err := adminConnect(t, addr, "console", adminPassword, "sslmode=require", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = conn.Exec(context.Background(), "SELECT 1", pgx.QueryExecModeSimpleProtocol)
	_ = conn.Close(context.Background())
	_, _ = adminConnect(t, addr, "console", wrong, "sslmode=require", nil)
	_, _ = adminConnect(t, addr, "console", adminPassword, "sslmode=disable", nil)
	time.Sleep(200 * time.Millisecond)
	logs.mu.Lock()
	out := buf.String()
	logs.mu.Unlock()
	if !strings.Contains(out, "user=console") {
		t.Fatalf("nothing was logged about the logins; the check proves nothing:\n%s", out)
	}
	for _, secret := range []string{adminPassword, "ñ€", wrong, "W8K2"} {
		if strings.Contains(out, secret) {
			t.Fatalf("the log holds %q:\n%s", secret, out)
		}
	}
}

// psycopg's type lookup, which SQLAlchemy sends at connect (its text as
// psycopg 3.3.9 sends it), is answered on the admin's connection with no row
// and its five columns, whatever its argument's type. On a server's
// connection it is not the admin's answer.
func TestAdminCatalog_psycopgTypeInfo(t *testing.T) {
	const typeInfo = "SELECT\n\t    typname AS name, oid, typarray AS array_oid,\n\t    oid::regtype::text AS regtype, typdelim AS delimiter\n\tFROM pg_type t\n\tWHERE t.oid = to_regtype($1)\n\tORDER BY t.oid\n\t"
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	addr := adminPort(t, &adminFake{}, cfg, nil)
	conn, err := adminConnect(t, addr, "console", adminPassword, "sslmode=require", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	wantCols := []string{"name", "oid", "array_oid", "regtype", "delimiter"}
	for _, oid := range []uint32{0, 25, 1043} {
		rr := conn.PgConn().ExecParams(ctx, typeInfo, [][]byte{[]byte("hstore")}, []uint32{oid}, nil, nil)
		n := 0
		for rr.NextRow() {
			n++
		}
		var cols []string
		for _, fd := range rr.FieldDescriptions() {
			cols = append(cols, fd.Name)
		}
		if _, err := rr.Close(); err != nil {
			t.Fatalf("argument of type %d: %v", oid, err)
		}
		if fmt.Sprint(cols) != fmt.Sprint(wantCols) || n != 0 {
			t.Fatalf("argument of type %d: columns %v, %d rows; want %v and none", oid, cols, n, wantCols)
		}
	}
	simple := strings.Replace(typeInfo, "$1", "'hstore'", 1)
	rows, err := conn.Query(ctx, simple, pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	if rows.Err() != nil || n != 0 {
		t.Fatalf("simple protocol: %d rows, %v", n, rows.Err())
	}
	// Inside psycopg's block and savepoint, as it sends it.
	for _, q := range []string{"BEGIN", "SAVEPOINT \"_pg3_1\"", simple, "RELEASE \"_pg3_1\"", "ROLLBACK"} {
		if _, err := conn.Exec(ctx, q, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// A server's connection is not answered with the admin's: with a source
	// to ask, the statement is the source's, which knows its own types; with
	// none, only a type the copy has none of is (#3958, copyTypeInfo).
	s := testCatalogView().s
	if c := s.classify(simple); c.cat != copyTypeInfo {
		t.Errorf("with no forwarding account: kind %v, %v", c.kind, c.perr)
	}
	s.bound.Forward = &Forward{DSN: "postgres://fw@source/orders"}
	if c := s.classify(simple); c.kind == kindCatalog {
		t.Error("answered here, with a source to ask")
	}
	// Not one to ask about it: the capture account's gate lets no statement
	// read the system catalog there, and nothing goes to the source of a
	// server that hides tables (#3967).
	for name, f := range map[string]*Forward{
		"the capture account": {DSN: "postgres://cap@source/orders", CaptureAccount: true},
		"hidden tables":       {DSN: "postgres://fw@source/orders", Barred: func() string { return "it hides tables" }},
	} {
		s.bound.Forward = f
		if c := s.classify(simple); c.cat != copyTypeInfo {
			t.Errorf("%s: kind %v, %v", name, c.kind, c.perr)
		}
	}
}

// On the admin's connection a savepoint is the port's own, with
// PostgreSQL's answers: outside a block, unknown, in a failed block, and a
// rollback to one that undoes what was set after it and brings the block
// back from its error.
func TestAdminLogin_savepoints(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	addr := adminPort(t, &adminFake{}, cfg, nil)
	conn, err := adminConnect(t, addr, "console", adminPassword, "sslmode=require", nil)
	if err != nil {
		t.Fatal(err)
	}
	checkLocalSavepoints(t, conn)
}

// So are they on a connection that reads a copy and has no forwarding
// account (a group's, #3958), where a statement that failed on the copy is
// undone the same way.
func TestCopyOnly_savepoints(t *testing.T) {
	login := &catalogLogin{}
	conn, err := adminConnect(t, serveAddrCfg(t, Config{Login: login.login}), "app", portPassword, "sslmode=disable", nil)
	if err != nil {
		t.Fatal(err)
	}
	checkLocalSavepoints(t, conn)
	ctx := context.Background()
	// The lookup psycopg wraps in one: a type the copy does not have is no
	// row, and one it has is not denied.
	for name, code := range map[string]string{"hstore": "", "int4": "0A000"} {
		rows, err := conn.Query(ctx, strings.Replace(typeInfoText, "$w", "$1", 1), name)
		n := 0
		for err == nil && rows.Next() {
			n++
		}
		if err == nil {
			err = rows.Err()
		}
		if n != 0 || pgCode(err) != code || (code == "" && err != nil) {
			t.Errorf("TypeInfo of %s: %d rows, %v, want %q", name, n, err, code)
		}
	}
	for _, st := range []struct{ q, code string }{
		{"BEGIN", ""}, {"SAVEPOINT a", ""}, {"SELECT * FROM pg_proc", "0A000"}, {"SELECT 1 FROM orders", "25P02"},
		{"ROLLBACK TO a", ""}, {"SELECT 1 FROM orders", ""}, {"COMMIT", ""}, {"SAVEPOINT a", "25P01"},
	} {
		if _, err := conn.Exec(ctx, st.q, pgx.QueryExecModeSimpleProtocol); pgCode(err) != st.code || (st.code == "" && err != nil) {
			t.Fatalf("%s: %v, want %q", st.q, err, st.code)
		}
	}
}

// And on a server whose source nothing is sent to, because it hides tables
// or columns, forwarding account or not (#3967).
func TestBarredSource_savepoints(t *testing.T) {
	login := &fallbackLogin{barred: true}
	conn, err := adminConnect(t, serveAddrCfg(t, Config{Login: login.login}), "orders", portPassword, "sslmode=disable", nil)
	if err != nil {
		t.Fatal(err)
	}
	checkLocalSavepoints(t, conn)
}

func checkLocalSavepoints(t *testing.T, conn *pgx.Conn) {
	t.Helper()
	ctx := context.Background()
	exec := func(q string) error {
		_, err := conn.Exec(ctx, q, pgx.QueryExecModeSimpleProtocol)
		return err
	}
	for q, code := range map[string]string{"SAVEPOINT a": "25P01", "RELEASE a": "25P01", "ROLLBACK TO a": "25P01"} {
		if err := exec(q); pgCode(err) != code {
			t.Errorf("%s outside a block: %v, want %s", q, err, code)
		}
	}
	steps := []struct{ q, code string }{
		{"BEGIN", ""},
		{"SET application_name = 'before'", ""},
		{"SAVEPOINT a", ""},
		{"SET application_name = 'after'", ""},
		{"RELEASE nosuch", "3B001"},     // fails the block
		{"SAVEPOINT b", "25P02"},        // nothing but a rollback runs now
		{"ROLLBACK TO SAVEPOINT a", ""}, // back, and the block with it
		{"SHOW application_name", ""},
		{"RELEASE SAVEPOINT a", ""},
		{"ROLLBACK TO a", "3B001"},
		{"ROLLBACK", ""},
	}
	for _, st := range steps {
		if err := exec(st.q); pgCode(err) != st.code || (st.code == "" && err != nil) {
			t.Fatalf("%s: %v, want %q", st.q, err, st.code)
		}
		if st.q == "SHOW application_name" {
			var v string
			if err := conn.QueryRow(ctx, "SHOW application_name", pgx.QueryExecModeSimpleProtocol).Scan(&v); err != nil || v != "before" {
				t.Fatalf("after ROLLBACK TO: application_name = %q, %v; want before", v, err)
			}
		}
	}
}

// The monitor's connection opens no copy either: a statement that would run
// on one is refused, and a setting that would be checked on one is taken,
// without ending the connection.
func TestMonitorLogin_noCopyToAsk(t *testing.T) {
	login := func(_ context.Context, _, _ string, password *Password, _ func()) (*Binding, *Error) {
		if !password.Matches([]string{portPassword}) {
			return nil, &Error{Code: "28P01", Message: "no"}
		}
		return &Binding{Actor: "monitor", Schema: "public", Monitor: true}, nil
	}
	addr := serveAddrCfg(t, Config{Login: login})
	conn, err := adminConnect(t, addr, "monitor", portPassword, "sslmode=disable", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for q, code := range map[string]string{
		"SHOW TABLES":                       "42704",
		"SET TimeZone = 'America/Bogota'":   "",
		"SET search_path = nosuch":          "",
		"SELECT current_setting('foo.bar')": "42704",
	} {
		_, err := conn.Exec(ctx, q, pgx.QueryExecModeSimpleProtocol)
		if pgCode(err) != code || (code == "" && err != nil) {
			t.Errorf("%s: %v, want %q", q, err, code)
		}
		if err := conn.PgConn().Exec(ctx, "").Close(); err != nil {
			t.Fatalf("after %s the connection is gone: %v", q, err)
		}
	}
	// A text of comments is an empty query, as on PostgreSQL (pgx's Ping);
	// one whose comment is not closed is not.
	for _, q := range []string{"-- ping", "/* a */ ; -- b\n", "/* a /* nested */ */"} {
		if err := conn.PgConn().Exec(ctx, q).Close(); err != nil {
			t.Errorf("%q: %v, want an empty query", q, err)
		}
	}
	if err := conn.PgConn().Exec(ctx, "/* never closed").Close(); err == nil {
		t.Error("a comment that is not closed was answered as an empty query")
	}
}
