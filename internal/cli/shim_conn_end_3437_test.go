package cli

import (
	"bytes"
	"context"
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

type lockedLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// #3437 on the standalone shim: a connection the port closes on its own (the
// client broke the protocol) leaves a WARN with the reason; a client that
// quits leaves only the Debug line it always did.
func TestShimConnEndSaysWhyThePortClosedIt(t *testing.T) {
	logs := &lockedLog{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	srv, err := shim.NewMySQLServer("")
	if err != nil {
		t.Fatal(err)
	}
	auth, err := shim.NewTenantAuth(map[string]string{"u": "p"})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go handleConn(context.Background(), c, nil, srv, auth, shim.Config{}, nil, nil)
		}
	}()
	waitFor := func(want string) string {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !strings.Contains(logs.String(), want) && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		return logs.String()
	}

	c, err := client.Connect(ln.Addr().String(), "u", "p", "")
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Quit()
	if out := waitFor("connection ended"); !strings.Contains(out, "level=DEBUG msg=\"connection ended\"") || strings.Contains(out, "the port closed a client connection") {
		t.Errorf("a client that quit:\n%s", out)
	}

	c, err = client.Connect(ln.Addr().String(), "u", "p", "")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.Conn.Sequence = 9
	if err := c.WritePacket(append([]byte{0, 0, 0, 0, gomysql.COM_QUERY}, "SELECT 1"...)); err != nil {
		t.Fatal(err)
	}
	out := waitFor("the port closed a client connection")
	for _, want := range []string{"level=WARN", "shim: the port closed a client connection", "reason=", "invalid sequence"} {
		if !strings.Contains(out, want) {
			t.Errorf("the log does not have %q:\n%s", want, out)
		}
	}
}
