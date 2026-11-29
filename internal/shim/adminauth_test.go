package shim

import (
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
	drivermysql "github.com/go-sql-driver/mysql"
)

type adminTestCreds struct{}

func (adminTestCreds) GetCredential(u string) (server.Credential, bool, error) {
	if u == "admin" {
		return AdminCredential(), true, nil
	}
	return server.Credential{Passwords: []string{"apppw"}, AuthPluginName: mysql.AUTH_NATIVE_PASSWORD}, true, nil
}
func (adminTestCreds) OnAuthSuccess(*server.Conn) error  { return nil }
func (adminTestCreds) OnAuthFailure(*server.Conn, error) {}

type adminTestHandler struct{ server.EmptyHandler }

func (adminTestHandler) HandleQuery(string) (*mysql.Result, error) {
	rs, err := mysql.BuildSimpleTextResultset([]string{"ok"}, [][]any{{"yes"}})
	if err != nil {
		return nil, err
	}
	return mysql.NewResult(rs), nil
}

// adminPort serves a port with auth on 127.0.0.1 and returns its address and
// the tickets each admin connection took.
func adminPort(t *testing.T, auth *AdminAuth) (string, func() []any) {
	t.Helper()
	srv, err := NewMySQLServerWithAdmin("", nil, auth)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	var mu sync.Mutex
	var taken []any
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				conn, err := NewConn(c, srv, adminTestCreds{}, adminTestHandler{})
				if err != nil {
					return
				}
				if tk, ok := auth.Take(conn); ok {
					mu.Lock()
					taken = append(taken, tk)
					mu.Unlock()
				}
				sess := NewSession(conn, adminTestHandler{})
				for sess.HandleCommand() == nil {
				}
			}()
		}
	}()
	return ln.Addr().String(), func() []any {
		mu.Lock()
		defer mu.Unlock()
		return append([]any(nil), taken...)
	}
}

func adminQuery(addr, user, pw, tlsParam string) error {
	db, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s)/?tls=%s&timeout=5s", user, pw, addr, tlsParam))
	if err != nil {
		return err
	}
	defer db.Close()
	var v string
	return db.QueryRow("SELECT 1").Scan(&v)
}

// TestAdminAuth (#3257): the console's login is checked by Verify, over TLS
// only, and everyone else as before.
func TestAdminAuth(t *testing.T) {
	const pw = `Adm1n;pw'"\x`
	var seen []string
	var mu sync.Mutex
	auth := &AdminAuth{
		IsAdmin: func(u string) bool { return u == "admin" },
		Verify: func(remote net.Addr, user, password string) (any, error) {
			mu.Lock()
			seen = append(seen, password)
			mu.Unlock()
			if password != pw {
				return nil, mysql.NewDefaultError(mysql.ER_ACCESS_DENIED_ERROR, user, remote.String(), "YES")
			}
			return "session-" + user, nil
		},
	}
	addr, taken := adminPort(t, auth)

	if err := adminQuery(addr, "admin", pw, "skip-verify"); err != nil {
		t.Fatalf("the admin over TLS: %v", err)
	}
	var me *drivermysql.MySQLError
	err := adminQuery(addr, "admin", pw, "false")
	if !errors.As(err, &me) || me.Number != 1045 || !strings.Contains(me.Message, "encrypted connection") {
		t.Errorf("the admin without TLS: %v, want 1045 asking for encryption", err)
	}
	if err := adminQuery(addr, "admin", "nope", "skip-verify"); !errors.As(err, &me) || me.Number != 1045 {
		t.Errorf("the admin with a wrong password: %v, want 1045", err)
	}
	if err := adminQuery(addr, "app", "apppw", "false"); err != nil {
		t.Errorf("another user, native password, no TLS: %v", err)
	}
	if err := adminQuery(addr, "app", "nope", "false"); err == nil {
		t.Error("another user with a wrong password got in")
	}
	mu.Lock()
	defer mu.Unlock()
	// Verify saw the password as typed, and only over TLS: the connection
	// without TLS was refused before any password was read.
	if len(seen) != 2 || seen[0] != pw || seen[1] != "nope" {
		t.Errorf("Verify saw %q, want the TLS logins' passwords only", seen)
	}
	time.Sleep(50 * time.Millisecond)
	if got := taken(); len(got) != 1 || got[0] != "session-admin" {
		t.Errorf("tickets taken = %v, want the one admin login's", got)
	}
}

// TestAdminAuthNeedsBothReadings: a user taken as the admin by IsAdmin but
// offered a native credential (the login changed between the two readings)
// is refused, never let in.
func TestAdminAuthNeedsBothReadings(t *testing.T) {
	called := false
	auth := &AdminAuth{
		IsAdmin: func(u string) bool { return u == "app" },
		Verify:  func(net.Addr, string, string) (any, error) { called = true; return "x", nil },
	}
	addr, _ := adminPort(t, auth)
	if err := adminQuery(addr, "app", "wrong", "skip-verify"); err == nil {
		t.Error("a user with a native credential that IsAdmin names got in with a wrong password")
	}
	if called {
		t.Error("Verify was asked about a user offered a native credential")
	}
}

// TestAdminTicketsExpire: a ticket no connection took is released past its
// age, when the next one is stored.
func TestAdminTicketsExpire(t *testing.T) {
	var released []any
	a := &AdminAuth{Release: func(t any) { released = append(released, t) }}
	now := time.Now()
	a.store(1, "old", now)
	a.store(2, "new", now.Add(adminTicketTTL+time.Second))
	if len(released) != 1 || released[0] != "old" {
		t.Errorf("released = %v, want the stale ticket", released)
	}
	if len(a.tickets) != 1 {
		t.Errorf("%d tickets kept, want 1", len(a.tickets))
	}
}
