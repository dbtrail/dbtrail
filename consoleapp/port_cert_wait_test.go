package consoleapp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
)

// TestRouterServesMadeCertWhenMade: a router that starts before the capture
// service has made the port's certificate (a new Docker installation) serves
// it as soon as it is there, without a restart: a client that checks the
// port against it (VERIFY_CA, by IP address, so no server name in the
// handshake) gets in, and a connection opened before keeps working. Before,
// the router served the certificate it made up at start until it was
// restarted, and such a client got error 2026.
func TestRouterServesMadeCertWhenMade(t *testing.T) {
	prevEvery := madeCertEvery
	madeCertEvery = 20 * time.Millisecond
	defer func() { madeCertEvery = prevEvery }()

	dir := t.TempDir()
	st := routerSettings{ServersFile: filepath.Join(dir, "servers.yaml")}
	line := routerUseMadeCert(&st)
	if st.pendingCert == nil || !strings.Contains(line, "not there yet") {
		t.Fatalf("no certificate made yet: pending %v, line %q", st.pendingCert, line)
	}
	if n := len(st.TLS.Config.Certificates); n != 0 {
		t.Fatalf("%d certificates set beside GetCertificate: a client that names no server would get it for good", n)
	}

	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok"})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serveFlashback(ctx, srv, ln, routerFlashbackConfig(st)) }()
	defer func() { cancel(); <-done }()
	addr := ln.Addr().String()
	// The router's port answers a login to a server it does not know with
	// 1049 once the login is done: the TLS handshake came first and passed.
	// A certificate the client does not trust fails before, with no MySQL
	// error.
	tlsPassed := func(err error) bool {
		var me *drivermysql.MySQLError
		return err == nil || (errors.As(err, &me) && me.Number == 1049)
	}
	open := func(tlsName string) *sql.DB {
		db, err := sql.Open("mysql", fmt.Sprintf("someone:tok@tcp(%s)/?tls=%s&timeout=5s", addr, tlsName))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}

	// A connection over TLS that checks nothing, opened before.
	before := open("skip-verify")
	before.SetMaxOpenConns(1)
	conn, err := before.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.PingContext(ctx); !tlsPassed(err) {
		t.Fatalf("a connection before the certificate is made: %v", err)
	}

	time.Sleep(5 * madeCertEvery) // the port has looked, and found nothing
	if _, err := console.EnsurePortCert(dir); err != nil {
		t.Fatal(err)
	}
	certPath, _ := console.PortCertPaths(dir)
	pemBytes, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatal("the made certificate is not PEM")
	}
	if err := drivermysql.RegisterTLSConfig("dbtrail-port-made-later", &tls.Config{RootCAs: pool}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		db := open("dbtrail-port-made-later")
		err = db.Ping()
		db.Close()
		if tlsPassed(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a client that checks the port against the certificate made after the router started: %v", err)
		}
		time.Sleep(madeCertEvery)
	}
	if err := conn.PingContext(ctx); !tlsPassed(err) {
		t.Errorf("the connection opened before the certificate was made: %v", err)
	}
}

// TestPendingCertKeyMissing: a certificate there whose key is not (copied
// by hand, half of it) is not served, and is served once the key is there.
func TestPendingCertKeyMissing(t *testing.T) {
	made := t.TempDir()
	if _, err := console.EnsurePortCert(made); err != nil {
		t.Fatal(err)
	}
	mc, mk := console.PortCertPaths(made)
	dir := t.TempDir()
	certPath, keyPath := console.PortCertPaths(dir)
	p, _, err := newPendingPortCert(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	first := p.cur.Load()
	if ok, err := p.load(); ok || err != nil {
		t.Errorf("nothing there: %v %v, want not served and no error", ok, err)
	}
	copyFile(t, mc, certPath)
	if ok, err := p.load(); ok || err == nil || p.cur.Load() != first {
		t.Errorf("certificate without its key: served %v, err %v; want the made-up one kept and an error", ok, err)
	}
	copyFile(t, mk, keyPath)
	if ok, err := p.load(); !ok || err != nil || p.cur.Load() == first {
		t.Errorf("both there: served %v, err %v", ok, err)
	}
}

func copyFile(t *testing.T, from, to string) {
	t.Helper()
	data, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestRouterStartupLinesPendingTLS: the startup lines of a router that waits
// for the certificate say so, and do not name the made-up one as the port's.
func TestRouterStartupLinesPendingTLS(t *testing.T) {
	dir := t.TempDir()
	st := routerSettings{ServersFile: filepath.Join(dir, "servers.yaml")}
	certLine := routerUseMadeCert(&st)
	out := certLine + routerStartupLines(routerStartup{Listen: "127.0.0.1:3309", Cfg: routerPortConfig(st, nil), TLS: st.TLS, TLSPending: st.pendingCert != nil})
	t.Logf("startup lines:\n%s", out)
	certPath, _ := console.PortCertPaths(dir)
	for _, want := range []string{"is not there yet", "until the capture service has made the port's own (" + certPath + ")", "without a restart"} {
		if !strings.Contains(out, want) {
			t.Errorf("startup lines lack %q", want)
		}
	}
	if strings.Contains(out, "valid until") {
		t.Error("the startup lines give the made-up certificate's dates as the port's")
	}
}
