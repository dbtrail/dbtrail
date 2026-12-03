package shim

import (
	"bytes"
	"errors"
	"log"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
)

// #3437: the mysql client sends SELECT DATABASE() before every USE and takes
// an answer without a row as a lost connection. The port answered it, and
// SELECT VERSION() and SELECT 1, with an empty OK.
func TestConnInfoSelect(t *testing.T) {
	null := "NULL"
	cases := []struct {
		stmt, db  string
		col, want string // want "NULL" for a NULL cell
		typ       byte
	}{
		{"SELECT DATABASE()", "shop", "DATABASE()", "shop", mysql.MYSQL_TYPE_VAR_STRING},
		{"select database()", "shop", "database()", "shop", mysql.MYSQL_TYPE_VAR_STRING},
		{"SELECT DATABASE()", "", "DATABASE()", null, mysql.MYSQL_TYPE_VAR_STRING},
		{"  SELECT DATABASE() ;  ", "shop", "DATABASE()", "shop", mysql.MYSQL_TYPE_VAR_STRING},
		{"SELECT\n  DATABASE()", "shop", "DATABASE()", "shop", mysql.MYSQL_TYPE_VAR_STRING},
		{"/* client */ SELECT DATABASE()", "shop", "DATABASE()", "shop", mysql.MYSQL_TYPE_VAR_STRING},
		{"SELECT DATABASE()", "ñandú `x`", "DATABASE()", "ñandú `x`", mysql.MYSQL_TYPE_VAR_STRING},
		{"SELECT VERSION()", "", "VERSION()", portServerVersion, mysql.MYSQL_TYPE_VAR_STRING},
		{"select version();", "shop", "version()", portServerVersion, mysql.MYSQL_TYPE_VAR_STRING},
		{"SELECT 1", "", "1", "1", mysql.MYSQL_TYPE_LONGLONG},
		{"select 1;", "shop", "1", "1", mysql.MYSQL_TYPE_LONGLONG},
	}
	for _, c := range cases {
		res, ok := connInfoSelect(c.stmt, c.db)
		if !ok || res == nil || res.Resultset == nil {
			t.Errorf("%q: not answered with a row (%+v, %v)", c.stmt, res, ok)
			continue
		}
		rs := res.Resultset
		if len(rs.Fields) != 1 || string(rs.Fields[0].Name) != c.col || rs.Fields[0].Type != c.typ {
			t.Errorf("%q: columns %+v, want one %q of type %d", c.stmt, rs.Fields, c.col, c.typ)
		}
		if len(rs.RowDatas) != 1 {
			t.Fatalf("%q: %d rows, want 1", c.stmt, len(rs.RowDatas))
		}
		// The text row as it goes on the wire: 0xfb is a NULL, else a
		// length byte (every value here is shorter than 251) and the text.
		got := null
		if rd := rs.RowDatas[0]; rd[0] != 0xfb {
			got = string(rd[1 : 1+int(rd[0])])
		}
		if got != c.want {
			t.Errorf("%q on %q: %q, want %q", c.stmt, c.db, got, c.want)
		}
	}
	// Anything more than the bare statement takes the path it took before.
	for _, stmt := range []string{"SELECT DATABASE() AS db", "SELECT DATABASE(), 1", "SELECT DATABASES()",
		"SELECT DATABASE()x", "SELECT 10", "SELECT 1+1", "SELECT 1 FROM t", "SELECT USER()", "", "DATABASE()",
		"SELECT DATABASE(); SELECT 1"} {
		if res, ok := connInfoSelect(stmt, "shop"); ok {
			t.Errorf("%q answered here: %+v", stmt, res)
		}
	}
}

// captureStdLog routes the standard log package, where the client library's
// EmptyHandler writes, into a buffer for the test.
func captureStdLog(t *testing.T) *syncBuf {
	t.Helper()
	b := &syncBuf{}
	prev := log.Writer()
	log.SetOutput(b)
	t.Cleanup(func() { log.SetOutput(prev) })
	return b
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// Over the wire, on a connection the copy answers: SELECT DATABASE() follows
// each USE, a USE the port refuses keeps the connection and the database it
// was on, and COM_FIELD_LIST is refused without a line at INFO. The copy is
// never asked for any of it.
func TestHandler_connInfoAndFieldListOverTheWire(t *testing.T) {
	std := captureStdLog(t)
	var logs syncBuf
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f := &fakeFreeSQL{res: oneCell("x", "INTEGER", 1)}
	addr := servePort(t, "", func() server.Handler {
		h := NewHandler(nil, logger)
		h.BindFreeSQL(f)
		h.BindAllowedSchemas([]string{"shop", "other"})
		return h
	})
	c, err := client.Connect(addr, "u", "p", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	database := func(what string) string {
		t.Helper()
		r, err := c.Execute("SELECT DATABASE()")
		if err != nil {
			t.Fatalf("%s: SELECT DATABASE(): %v", what, err)
		}
		defer r.Close()
		if r.Resultset == nil || r.RowNumber() != 1 {
			t.Fatalf("%s: SELECT DATABASE() answered without a row: %+v", what, r)
		}
		if v, _ := r.GetValue(0, 0); v == nil {
			return "NULL"
		}
		s, _ := r.GetString(0, 0)
		return s
	}
	if got := database("before any USE"); got != "NULL" {
		t.Errorf("before any USE: %q, want NULL", got)
	}
	for _, db := range []string{"shop", "other", "shop"} {
		if err := c.UseDB(db); err != nil {
			t.Fatalf("USE %s: %v", db, err)
		}
		if got := database("after USE " + db); got != db {
			t.Errorf("after USE %s: %q", db, got)
		}
	}
	// A schema outside the allowlist: refused with MySQL's 1044, and the
	// connection stays where it was.
	err = c.UseDB("secret")
	var me *mysql.MyError
	if !errors.As(err, &me) || me.Code != mysql.ER_DBACCESS_DENIED_ERROR {
		t.Errorf("USE secret: %v, want error %d", err, mysql.ER_DBACCESS_DENIED_ERROR)
	}
	if got := database("after the refused USE"); got != "shop" {
		t.Errorf("after the refused USE: %q, want shop", got)
	}
	for _, q := range []string{"SELECT VERSION()", "SELECT 1"} {
		r, err := c.Execute(q)
		if err != nil || r.Resultset == nil || r.RowNumber() != 1 {
			t.Errorf("%s: %+v, %v, want one row", q, r, err)
		}
	}
	// COM_FIELD_LIST, once per table as the mysql client sends it.
	for _, tbl := range []string{"orders", "customers"} {
		_, err := c.FieldList(tbl, "")
		if !errors.As(err, &me) || me.Code != mysql.ER_UNKNOWN_ERROR || !strings.Contains(me.Message, "COM_FIELD_LIST is not supported") {
			t.Errorf("COM_FIELD_LIST %s: %v, want the port's refusal", tbl, err)
		}
	}
	if err := c.Ping(); err != nil {
		t.Errorf("PING after COM_FIELD_LIST: %v", err)
	}
	if got := database("after COM_FIELD_LIST"); got != "shop" {
		t.Errorf("after COM_FIELD_LIST: %q, want shop", got)
	}
	if f.calls != 0 {
		t.Errorf("the copy was asked %d times", f.calls)
	}
	if out := std.String(); strings.Contains(out, "Received:") {
		t.Errorf("the client library's log line was written:\n%s", out)
	}
	if out := logs.String(); !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, "COM_FIELD_LIST refused") || !strings.Contains(out, "table=customers") {
		t.Errorf("no Debug line for COM_FIELD_LIST:\n%s", out)
	}
}

// Under read routing MySQL answers SELECT DATABASE(): it is forwarded, as
// before.
func TestHandler_connInfoSelectForwardedUnderRouting(t *testing.T) {
	r := &fakeRouter{}
	f := &fakeFreeSQL{res: oneCell("x", "INTEGER", 1), updatedAt: time.Now()}
	h := routingHandler(t, r, f, time.Hour)
	if _, err := h.HandleQuery("SELECT DATABASE()"); err != nil {
		t.Fatal(err)
	}
	if len(r.forwarded) != 1 || r.forwarded[0] != "SELECT DATABASE()" {
		t.Errorf("forwarded %q, want SELECT DATABASE()", r.forwarded)
	}
}

// ClientEnded tells the client ending a connection from the port closing it.
// The errors are the ones a real session returns.
func TestSession_clientEnded(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	srv, err := NewMySQLServer("")
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 3)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				wc, _, stop := WatchConn(t.Context(), c)
				defer stop()
				auth, _ := NewTenantAuth(map[string]string{"u": "p"})
				h := NewHandler(nil, nil)
				mc, err := NewConn(wc, srv, auth, h)
				if err != nil {
					ended <- err
					return
				}
				s := NewSession(mc, h)
				for {
					if err := s.HandleCommand(); err != nil {
						ended <- err
						return
					}
				}
			}()
		}
	}()
	next := func(what string) error {
		t.Helper()
		select {
		case err := <-ended:
			return err
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: the session did not end", what)
			return nil
		}
	}
	connect := func() *client.Conn {
		t.Helper()
		c, err := client.Connect(ln.Addr().String(), "u", "p", "")
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	// The client quits.
	c := connect()
	_ = c.Quit()
	if err := next("quit"); !ClientEnded(err) || !errors.Is(err, ErrConnClosed) {
		t.Errorf("after COM_QUIT: %v, ClientEnded = %v, want true", err, ClientEnded(err))
	}
	// The client hangs up without a word.
	c = connect()
	_ = c.Conn.Conn.Close()
	if err := next("hang up"); !ClientEnded(err) {
		t.Errorf("after a hang-up: %v, ClientEnded = false, want true", err)
	}
	// A packet out of sequence: the port ends the connection on its own.
	c = connect()
	defer c.Close()
	c.Conn.Sequence = 9
	if err := c.WritePacket(append([]byte{0, 0, 0, 0, mysql.COM_QUERY}, "SELECT 1"...)); err != nil {
		t.Fatal(err)
	}
	if err := next("out of sequence"); err == nil || ClientEnded(err) {
		t.Errorf("after a packet out of sequence: %v, ClientEnded = true, want false", err)
	}
}
