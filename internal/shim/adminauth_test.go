package shim

import (
	"database/sql"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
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
	return adminPortWith(t, auth, adminTestCreds{})
}

func adminPortWith(t *testing.T, auth *AdminAuth, creds server.AuthenticationHandler) (string, func() []any) {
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
				conn, err := NewConnWithLogin(c, srv, creds, adminTestHandler{}, &Login{})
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
// only; everyone else is checked against their own passwords, over TLS too.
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
				return nil, server.ErrAccessDenied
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
	if !errors.As(err, &me) || me.Number != 1045 || !strings.Contains(me.Message, "Access denied for user 'admin'") {
		t.Errorf("the admin without TLS: %v, want the generic 1045", err)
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
	if err := adminQuery(addr, "app", "apppw", "skip-verify"); err != nil {
		t.Errorf("another user over TLS, with its own password: %v", err)
	}
	if err := adminQuery(addr, "app", "nope", "skip-verify"); err == nil {
		t.Error("another user over TLS with a wrong password got in")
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
// offered another credential (the login changed between the two readings)
// is checked against that credential's passwords, never by Verify.
func TestAdminAuthNeedsBothReadings(t *testing.T) {
	called := false
	auth := &AdminAuth{
		IsAdmin: func(u string) bool { return u == "app" },
		Verify:  func(net.Addr, string, string) (any, error) { called = true; return "x", nil },
	}
	addr, _ := adminPort(t, auth)
	// Checked as a native user: its own password opens it.
	if err := adminQuery(addr, "app", "apppw", "skip-verify"); err != nil {
		t.Errorf("a native user that IsAdmin names, with its own password: %v", err)
	}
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

// TestAdminAuthSameAnswers (#3257): the admin's username and any other get
// the same answer to a wrong password, over TLS and without it, and the
// same after an address used up its attempts (Fail); Verify is asked about
// the admin's TLS logins only; and no failure over TLS is answered before
// FailFloor.
func TestAdminAuthSameAnswers(t *testing.T) {
	prev := FailFloor
	FailFloor = 80 * time.Millisecond
	defer func() { FailFloor = prev }()
	var verified []string
	var mu sync.Mutex
	var locked atomic.Bool
	refusal := mysql.NewError(mysql.ER_ACCESS_DENIED_ERROR, "too many failed logins from this address; try again in 9s")
	auth := &AdminAuth{
		IsAdmin: func(u string) bool { return u == "admin" },
		Verify: func(remote net.Addr, user, _ string) (any, error) {
			mu.Lock()
			verified = append(verified, user)
			mu.Unlock()
			if locked.Load() {
				return nil, refusal
			}
			return nil, server.ErrAccessDenied
		},
		Fail: func(net.Addr, string) error {
			if locked.Load() {
				return refusal
			}
			return server.ErrAccessDenied
		},
	}
	addr, _ := adminPortWith(t, auth, offCreds{})
	norm := func(err error) string {
		var me *drivermysql.MySQLError
		if !errors.As(err, &me) {
			return fmt.Sprintf("not a MySQL error: %v", err)
		}
		return fmt.Sprintf("%d %s", me.Number, hostPortRE.ReplaceAllString(strings.NewReplacer("'admin'", "'U'", "'ghost'", "'U'", "'app'", "'U'").Replace(me.Message), "@'H'"))
	}
	for _, lock := range []bool{false, true} {
		locked.Store(lock)
		for _, tlsParam := range []string{"skip-verify", "false"} {
			t0 := time.Now()
			a := norm(adminQuery(addr, "admin", "wrong", tlsParam))
			da := time.Since(t0)
			t0 = time.Now()
			g := norm(adminQuery(addr, "ghost", "wrong", tlsParam))
			dg := time.Since(t0)
			p := norm(adminQuery(addr, "app", "wrong", tlsParam))
			if a != g || a != p || !strings.HasPrefix(a, "1045 ") {
				t.Errorf("locked=%v tls=%s: the admin answers %q, an unknown user %q, a user with a password %q; want the same 1045", lock, tlsParam, a, g, p)
			}
			if tlsParam != "false" && (da < FailFloor || dg < FailFloor) {
				t.Errorf("locked=%v: over TLS a failure was answered in %s (admin) and %s (unknown), under the floor %s", lock, da, dg, FailFloor)
			}
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(verified) != 2 || verified[0] != "admin" || verified[1] != "admin" {
		t.Errorf("Verify was asked about %v, want the admin's two TLS logins only", verified)
	}
}

// TestLoginTLSRequested: the first packet's length says whether the client
// asked for TLS, however the bytes arrive.
func TestLoginTLSRequested(t *testing.T) {
	var nilLogin *Login
	if nilLogin.TLSRequested() {
		t.Error("a nil Login says TLS")
	}
	for _, c := range []struct {
		chunks [][]byte
		want   bool
	}{
		{[][]byte{{32, 0, 0, 1}}, true},
		{[][]byte{{32}, {0, 0}, {1, 9, 9}}, true},
		{[][]byte{{33, 0, 0, 1}}, false},
		{[][]byte{{32, 0, 1, 1}}, false},
		{[][]byte{{32, 0}}, false},
		{nil, false},
	} {
		l := &Login{}
		for _, ch := range c.chunks {
			l.observe(ch)
		}
		if got := l.TLSRequested(); got != c.want {
			t.Errorf("%v: TLSRequested = %v, want %v", c.chunks, got, c.want)
		}
	}
}

// hostPortRE is the client's address in an access-denied message: its port
// changes with every connection.
var hostPortRE = regexp.MustCompile(`@'[^']*'`)

// offCreds: the admin's credential for "admin", a password for "app", and
// nothing for anyone else (the port turned off).
type offCreds struct{ adminTestCreds }

func (offCreds) GetCredential(u string) (server.Credential, bool, error) {
	switch u {
	case "admin":
		return AdminCredential(), true, nil
	case "app":
		return server.Credential{Passwords: []string{"apppw"}, AuthPluginName: mysql.AUTH_NATIVE_PASSWORD}, true, nil
	}
	return server.Credential{}, false, nil
}
