package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/shim"
)

// stdLogTo routes the standard log package, where the client library's
// EmptyHandler writes its "Received: ..." lines, into b for the test.
func stdLogTo(t *testing.T, b *syncBuffer) {
	t.Helper()
	prev := log.Writer()
	log.SetOutput(b)
	t.Cleanup(func() { log.SetOutput(prev) })
}

// #3437: COM_FIELD_LIST and the commands the port does not serve reach the
// bound handler, which refuses them as the client library does, with a Debug
// line instead of the library's line at INFO per command. With nothing bound
// the refusal is the same and nothing is written.
func TestRoutingHandler_fieldListAndOtherCommands(t *testing.T) {
	var std, logs syncBuffer
	stdLogTo(t, &std)
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	for _, r := range []*routingHandler{{inner: shim.NewHandler(nil, logger)}, {}} {
		bound := r.inner != nil
		_, err := r.HandleFieldList("orders", "")
		var me *gomysql.MyError
		if !errors.As(err, &me) || me.Code != gomysql.ER_UNKNOWN_ERROR || me.Message != "COM_FIELD_LIST is not supported on this port" {
			t.Errorf("bound=%v: COM_FIELD_LIST answered %v", bound, err)
		}
		err = r.HandleOtherCommand(gomysql.COM_STATISTICS, nil)
		if !errors.As(err, &me) || me.Code != gomysql.ER_UNKNOWN_ERROR || me.Message != fmt.Sprintf("command %d is not supported now", gomysql.COM_STATISTICS) {
			t.Errorf("bound=%v: COM_STATISTICS answered %v", bound, err)
		}
	}
	if out := std.String(); strings.Contains(out, "Received:") {
		t.Errorf("written to the standard log:\n%s", out)
	}
	out := logs.String()
	for _, want := range []string{"level=DEBUG", "COM_FIELD_LIST refused", "table=orders", "command not supported"} {
		if !strings.Contains(out, want) {
			t.Errorf("the bound handler's log does not have %q:\n%s", want, out)
		}
	}
}

// How a connection ended decides the line: the client quitting or hanging up
// is Debug, the port closing it on its own is a WARN with the reason, a
// refused change of user stays a WARN, and a socket closed under the
// connection (shutdown, or the console closing it, which says so itself)
// writes nothing.
func TestLogFlashbackConnEnd(t *testing.T) {
	cases := []struct {
		err  error
		want string // "" = no line
	}{
		{net.ErrClosed, ""},
		{fmt.Errorf("read: %w", net.ErrClosed), ""},
		{shim.ErrConnClosed, "level=DEBUG msg=\"flashback connection ended\""},
		{fmt.Errorf("io.ReadFull(header) failed: %w", gomysql.ErrBadConn), "level=DEBUG msg=\"flashback connection ended\""},
		{fmt.Errorf("%w (wrong password): denied", shim.ErrChangeUserRefused), "level=WARN msg=\"flashback connection ended\""},
		{errors.New("invalid sequence 9 != 0"), "level=WARN msg=\"flashback: the port closed a client connection\" reason=\"invalid sequence 9 != 0\" user=u"},
	}
	for _, c := range cases {
		var b lockedBuffer
		logFlashbackConnEnd(slog.New(slog.NewTextHandler(&b, &slog.HandlerOptions{Level: slog.LevelDebug})), "flashback connection ended", c.err, "user", "u")
		out := b.String()
		if c.want == "" {
			if out != "" {
				t.Errorf("%v: logged %q, want nothing", c.err, out)
			}
			continue
		}
		if !strings.Contains(out, c.want) {
			t.Errorf("%v: logged %q, want %q", c.err, out, c.want)
		}
	}
}

// End to end on the port's own connection loop: a connection the port
// closes because the client broke the protocol leaves a WARN with the
// reason; one the client quits leaves none. COM_FIELD_LIST on the way gets
// the refusal and writes nothing to the standard log.
func TestFlashbackConn_portClosingAConnectionSaysWhy(t *testing.T) {
	var std, logs syncBuffer
	stdLogTo(t, &std)
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	srv := newFlashbackConsole(t, "tok")
	mysrv, err := shim.NewMySQLServer("")
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				handleFlashbackConn(ctx, srv, c, mysrv, flashbackCreds{srv: srv}, shim.NewGate(0), flashbackConfig{}.withDefaults(), logger)
			}()
		}
	}()
	defer func() {
		cancel()
		ln.Close()
		wg.Wait()
	}()
	waitFor := func(want string) string {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !strings.Contains(logs.String(), want) && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		return logs.String()
	}

	// A client that quits: Debug, no WARN.
	c, err := client.Connect(ln.Addr().String(), "no-such-server", "tok", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.FieldList("orders", ""); err == nil {
		t.Error("COM_FIELD_LIST answered with columns")
	}
	if err := c.Ping(); err != nil {
		t.Errorf("PING after COM_FIELD_LIST: %v", err)
	}
	_ = c.Quit()
	out := waitFor("flashback connection ended")
	if !strings.Contains(out, "level=DEBUG msg=\"flashback connection ended\"") || strings.Contains(out, "level=WARN") {
		t.Errorf("a client that quit:\n%s", out)
	}

	// A packet out of sequence: the port closes the connection and says why.
	c, err = client.Connect(ln.Addr().String(), "no-such-server", "tok", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.Conn.Sequence = 9
	if err := c.WritePacket(append([]byte{0, 0, 0, 0, gomysql.COM_QUERY}, "SELECT 1"...)); err != nil {
		t.Fatal(err)
	}
	out = waitFor("the port closed a client connection")
	for _, want := range []string{"level=WARN", "flashback: the port closed a client connection", "reason=", "invalid sequence", "user=no-such-server"} {
		if !strings.Contains(out, want) {
			t.Errorf("the log does not have %q:\n%s", want, out)
		}
	}
	if s := std.String(); strings.Contains(s, "Received:") {
		t.Errorf("the client library's log line was written:\n%s", s)
	}
}
