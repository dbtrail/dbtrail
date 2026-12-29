//go:build integration

package consoleapp

import (
	"context"
	"errors"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/statefollow"
)

// standbyRig sets a process up to take turns against the test index: the
// one that runs is an export over src; this process's folder is dst.
func standbyRig(t *testing.T) (dsn, src, dst string) {
	t.Helper()
	shortCaptureLockTimings(t)
	dsn, _, _ = captureLockTestSetup(t)
	src, dst = t.TempDir(), t.TempDir()
	exp := &statefollow.Export{Token: "tok", Dir: func() string { return src }}
	srv := httptest.NewServer(exp.Handler()) // http on this machine is allowed
	t.Cleanup(srv.Close)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	t.Setenv(standbyEnv, "1")
	t.Setenv(followFromEnv, srv.URL)
	t.Setenv(followClientTokenEnv, "tok")
	t.Setenv(followClientTokenFile, "")
	t.Setenv(followCAEnv, "")
	t.Setenv(followEveryEnv, "1s")
	t.Setenv("BINTRAIL_CONSOLE_SERVERS", filepath.Join(dst, "console-servers.yaml"))
	t.Setenv("BINTRAIL_CONSOLE_LISTEN", addr)
	return dsn, src, dst
}

// The first process has the turn at once; the second waits, keeps its folder
// like the first one's meanwhile, and has the turn when the first lets go.
func TestIntegrationWatchTurn_waitsFollowsAndTakesOver_3888(t *testing.T) {
	dsn, src, dst := standbyRig(t)
	if err := os.WriteFile(filepath.Join(src, "console-servers.yaml"), []byte("servers: one"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	lost1, release1, err := takeWatchTurn(ctx, &cobra.Command{}, dsn)
	if err != nil || lost1 == nil {
		t.Fatalf("first: lost=%v err=%v, want the turn", lost1, err)
	}
	defer release1()

	type got struct {
		lost    <-chan struct{}
		release func()
		err     error
	}
	second := make(chan got, 1)
	go func() {
		lost, release, err := takeWatchTurn(ctx, &cobra.Command{}, dsn)
		second <- got{lost, release, err}
	}()
	// While it waits: the first one's file arrives.
	deadline := time.Now().Add(10 * time.Second)
	for {
		if b, err := os.ReadFile(filepath.Join(dst, "console-servers.yaml")); err == nil && string(b) == "servers: one" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the waiting process never brought the first one's server list")
		}
		time.Sleep(50 * time.Millisecond)
	}
	select {
	case g := <-second:
		t.Fatalf("the second process did not wait: %+v", g)
	default:
	}

	release1()
	select {
	case g := <-second:
		if g.err != nil || g.lost == nil {
			t.Fatalf("second: lost=%v err=%v, want the turn", g.lost, g.err)
		}
		defer g.release()
		if chanClosed(g.lost) {
			t.Fatal("the second process's turn is lost as it starts")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the second process never took the turn the first one gave back")
	}
}

// Told to stop while it waits: no turn, no error to report, nothing left on
// the address.
func TestIntegrationWatchTurn_stoppedWhileWaiting_3888(t *testing.T) {
	dsn, _, _ := standbyRig(t)
	_, release1, err := takeWatchTurn(context.Background(), &cobra.Command{}, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer release1()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, err := takeWatchTurn(ctx, &cobra.Command{}, dsn)
		done <- err
	}()
	time.Sleep(500 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, errStoppedWaitingForTurn) {
			t.Fatalf("err = %v, want errStoppedWaitingForTurn", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a stop did not end the wait")
	}
	ln, err := net.Listen("tcp", os.Getenv("BINTRAIL_CONSOLE_LISTEN"))
	if err != nil {
		t.Fatalf("the waiting process left its address taken: %v", err)
	}
	ln.Close()
}

// Without the setting, watch takes no turn and holds nothing.
func TestIntegrationWatchTurn_offByDefault_3888(t *testing.T) {
	dsn, _, _ := standbyRig(t)
	t.Setenv(standbyEnv, "")
	for range 2 {
		lost, release, err := takeWatchTurn(context.Background(), &cobra.Command{}, dsn)
		if err != nil || lost != nil {
			t.Fatalf("lost=%v err=%v, want no turn taken", lost, err)
		}
		release()
	}
}
