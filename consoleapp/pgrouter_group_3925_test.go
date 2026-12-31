package consoleapp

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/console"
)

// A group's name is a database on the PostgreSQL port (#3925): with the
// port's password only, after every server's name, and only when its servers
// are PostgreSQL. No server of it needs a forwarding user: nothing is sent.
func TestPGRouter_groupAsDatabase(t *testing.T) {
	f := newRouterFiles(t)
	pga, err := addServedPG(t, f.owner, console.ServerEntry{Name: "pga", DSN: "u:p@tcp(127.0.0.1:1)/idx_a"})
	if err != nil {
		t.Fatal(err)
	}
	pgb, err := f.owner.Add(console.ServerEntry{Name: "pgb", Flavor: console.FlavorPostgres, DSN: "u:p@tcp(127.0.0.1:1)/idx_b"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.owner.SetGroup("shards", []string{pga.ID, pgb.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.owner.SetPortLogin(pga.ID, "app1", "pw-one"); err != nil {
		t.Fatal(err)
	}
	f.savePortFile(t, true, "port-pw")
	srv, runner, err := newRouterConsole(f.settings(""), console.SQLPool{Workers: 1, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	srv.RefreshFollowedFiles()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- servePGPort(ctx, srv, ln, 0) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the PostgreSQL port did not stop with its context")
		}
	})
	addr := ln.Addr().String()
	for _, c := range []struct{ user, pw, want, why string }{
		{"anyone", "port-pw", "", "the port's password opens the group"},
		{"anyone", "wrong", "28P01", "a wrong password says nothing of it"},
		{"anyone", "pw-one", "28P01", "nor does an application login's under another name"},
	} {
		if got := pgLoginCode(t, addr, c.user, c.pw, "shards"); got != c.want {
			t.Errorf("%s: SQLSTATE %q, want %q", c.why, got, c.want)
		}
	}
	if got := pgLoginCode(t, addr, "anyone", "port-pw", "pgb"); got != "08004" {
		t.Errorf("a server with no forwarding user on its own: SQLSTATE %q, want it refused as before", got)
	}
	cctx, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	conn, err := pgconn.Connect(cctx, fmt.Sprintf("postgres://anyone:port-pw@%s/shards?sslmode=disable", addr))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(cctx)
	status := map[string]string{}
	res, err := conn.Exec(cctx, "SHOW dbtrail.router_status").ReadAll()
	if err != nil || len(res) != 1 {
		t.Fatalf("status: %v %v", res, err)
	}
	for _, r := range res[0].Rows {
		status[string(r[0])] = string(r[1])
	}
	if status["group"] != "shards" || status["servers"] != "pga, pgb" || status["forwarding"] != "off" {
		t.Errorf("status = %v", status)
	}
	// The indexes are not there: the first server that cannot answer is
	// named, and nothing is answered from the others.
	for _, stmt := range []string{"SELECT count(*) FROM orders", "SELECT * FROM _snapshot.orders AS OF '5 minutes ago' WHERE id = 1"} {
		if _, err := conn.Exec(cctx, stmt).ReadAll(); err == nil || !strings.Contains(err.Error(), "pga") {
			t.Errorf("%s: %v", stmt, err)
		}
	}
	if err := f.owner.DeleteGroup("shards"); err != nil {
		t.Fatal(err)
	}
	srv.RefreshFollowedFiles()
	if _, err := conn.Exec(cctx, "SELECT count(*) FROM orders").ReadAll(); err == nil || !strings.Contains(err.Error(), "was removed") {
		t.Errorf("a group removed while connected: %v", err)
	}
	if got := pgLoginCode(t, addr, "anyone", "port-pw", "shards"); got != "3D000" {
		t.Errorf("a removed group: SQLSTATE %q", got)
	}
}
