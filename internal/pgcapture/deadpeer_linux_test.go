package pgcapture

import (
	"context"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// dialWatched opens a connection to a listener of this test the way
// ConnectReplPinned does, and returns both ends.
func dialWatched(t *testing.T, after time.Duration) (client, server net.Conn) {
	t.Helper()
	prev := deadPeerAfter
	deadPeerAfter = after
	t.Cleanup(func() { deadPeerAfter = prev })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	var cfg pgconn.Config
	watchDeadPeer(&cfg)
	client, err = cfg.DialFunc(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server = <-accepted
	t.Cleanup(func() { client.Close(); server.Close() })
	return client, server
}

// dropIncoming makes the kernel drop every packet that arrives for c, the
// acknowledgements included, and says nothing to the sender: what a firewall's
// DROP does to it.
func dropIncoming(t *testing.T, c net.Conn) {
	t.Helper()
	raw, err := c.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var set error
	if err := raw.Control(func(fd uintptr) {
		set = syscall.AttachLsf(int(fd), []syscall.SockFilter{{Code: syscall.BPF_RET | syscall.BPF_K, K: 0}})
	}); err != nil || set != nil {
		t.Fatalf("attach the filter: %v, %v", err, set)
	}
}

// skipIfNoPacketFilter skips where the kernel gives packet filters on TCP
// sockets only to root. The PostgreSQL job of CI runs these tests as root and
// fails unless they passed.
func skipIfNoPacketFilter(t *testing.T) {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err := syscall.AttachLsf(fd, []syscall.SockFilter{{Code: syscall.BPF_RET | syscall.BPF_K, K: 0}}); err == syscall.EPERM {
		t.Skip("this kernel attaches a packet filter to a TCP socket only for root")
	}
}

// endsWithin reads c until it fails, and says whether that took less than d.
func endsWithin(c net.Conn, d time.Duration) (time.Duration, error) {
	began := time.Now()
	_ = c.SetReadDeadline(began.Add(d))
	_, err := c.Read(make([]byte, 1))
	return time.Since(began), err
}

func TestDeadPeer_silentCut_3468(t *testing.T) {
	skipIfNoPacketFilter(t)
	for _, tc := range []struct {
		name  string
		write bool
	}{
		{"data in flight", true},     // TCP_USER_TIMEOUT
		{"nothing in flight", false}, // the keepalive probes
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := dialWatched(t, 4*time.Second)
			dropIncoming(t, client)
			if tc.write {
				if _, err := client.Write([]byte("x")); err != nil {
					t.Fatal(err)
				}
			}
			took, err := endsWithin(client, 20*time.Second)
			if ne, ok := err.(net.Error); ok && ne.Timeout() && took > 19*time.Second {
				t.Fatalf("the connection was still open after %s", took)
			}
			t.Logf("ended after %s: %v", took.Round(100*time.Millisecond), err)
			if took > 12*time.Second {
				t.Errorf("ended after %s, want well under 12s", took)
			}
		})
	}
}

// A process that reads and sends nothing, on a host that answers: a server
// that is busy, or a quiet one.
func TestDeadPeer_silentProcessStaysConnected_3468(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write bool
	}{{"written to", true}, {"idle", false}} {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := dialWatched(t, 2*time.Second)
			for range 5 {
				if tc.write {
					if _, err := client.Write([]byte("x")); err != nil {
						t.Fatalf("the connection was closed: %v", err)
					}
				}
				if _, err := endsWithin(client, 1600*time.Millisecond); err == nil || !isTimeout(err) {
					t.Fatalf("the connection ended: %v", err)
				}
			}
		})
	}
}

// isTimeout is the read deadline and not ETIMEDOUT, which a dead peer is.
func isTimeout(err error) bool {
	ne, ok := err.(net.Error)
	if !ok || !ne.Timeout() {
		return false
	}
	var op *net.OpError
	if o, is := err.(*net.OpError); is {
		op = o
	}
	return op == nil || op.Err.Error() == "i/o timeout"
}

// A unix socket has no such option, and is how a local source may be reached.
func TestDeadPeer_unixSocket_3468(t *testing.T) {
	path := t.TempDir() + "/s"
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var cfg pgconn.Config
	watchDeadPeer(&cfg)
	c, err := cfg.DialFunc(context.Background(), "unix", path)
	if err != nil {
		t.Fatalf("a unix socket could not be opened: %v", err)
	}
	c.Close()
}
