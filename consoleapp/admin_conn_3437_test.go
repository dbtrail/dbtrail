package consoleapp

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
)

// #3437 on the web console's login: the mysql client sends SELECT DATABASE()
// before each USE there too, and the connection must answer it with a row.
// A connection of that login the port closes on its own says why, as every
// other connection of the port does.
func TestAdminConnection_selectDatabaseAndPortClose(t *testing.T) {
	logs := captureLog(t, slog.LevelDebug)
	const pw = "Adm1n-pass"
	srv, _ := adminConsole(t, "admin", pw, "shop")
	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Serve(ctx, hl) }()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- serveFlashback(ctx, srv, ln, flashbackConfig{Admin: newAdminLogin(srv, "http://"+hl.Addr().String())}) }()
	defer func() { cancel(); <-done }()

	c, err := client.Connect(ln.Addr().String(), "admin", pw, "", func(c *client.Conn) error {
		c.SetTLSConfig(&tls.Config{InsecureSkipVerify: true})
		return nil
	})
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
			t.Fatalf("%s: SELECT DATABASE() answered without a row", what)
		}
		if v, _ := r.GetValue(0, 0); v == nil {
			return "NULL"
		}
		s, _ := r.GetString(0, 0)
		return s
	}
	if got := database("after login"); got != "NULL" {
		t.Errorf("after login: %q, want NULL", got)
	}
	if err := c.UseDB("shop"); err != nil {
		t.Fatal(err)
	}
	if got := database("after USE shop"); got != "shop" {
		t.Errorf("after USE shop: %q, want shop", got)
	}

	// A packet out of sequence: the port closes the connection and says why.
	c.Conn.Sequence = 9
	if err := c.WritePacket(append([]byte{0, 0, 0, 0, gomysql.COM_QUERY}, "SELECT 1"...)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(logs.String(), "the port closed a client connection") && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	out := logs.String()
	for _, want := range []string{"level=WARN", "flashback: the port closed a client connection", "invalid sequence", "user=admin"} {
		if !strings.Contains(out, want) {
			t.Errorf("the log does not have %q:\n%s", want, out)
		}
	}
}
