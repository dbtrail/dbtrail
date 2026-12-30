package config

import (
	"context"
	"net"
	"testing"
	"time"
)

// A server that takes the TCP connection and never sends its greeting does
// not hold a query with no deadline for ever: making the connection has a
// limit of its own (#3888).
func TestConnectionMakingIsBounded_3888(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	held := make(chan net.Conn, 8)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			held <- c // accepted, and nothing is ever written
		}
	}()
	defer func() {
		for {
			select {
			case c := <-held:
				c.Close()
			default:
				return
			}
		}
	}()

	db, err := Open("root:pw@tcp(" + ln.Addr().String() + ")/x?timeout=1s")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	done := make(chan error, 1)
	start := time.Now()
	go func() {
		var n int
		done <- db.QueryRowContext(context.Background(), "SELECT 1").Scan(&n)
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a query on a server that never greets returned no error")
		}
		if d := time.Since(start); d > 15*time.Second {
			t.Fatalf("the query gave up after %s", d)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("a query with no deadline still waits, 30 s on, for a server that never greets")
	}
}
