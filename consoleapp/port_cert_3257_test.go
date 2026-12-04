package consoleapp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	drivermysql "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/shim"
)

// TestRouterUseMadeCert (#3257): with no certificate of the operator's the
// router serves the one the capture process made, and says its fingerprint;
// with none made it says no client can check the port; the operator's own
// wins.
func TestRouterUseMadeCert(t *testing.T) {
	dir := t.TempDir()
	st := routerSettings{ServersFile: filepath.Join(dir, "servers.yaml")}
	// None made yet: one made up at start until the capture service makes
	// it, and DBTrail's as soon as it is there (TestRouterServesMadeCertWhenMade).
	if line := routerUseMadeCert(&st); st.TLS == nil || st.pendingCert == nil || !strings.Contains(line, "made up at start") || !strings.Contains(line, "without a restart") {
		t.Errorf("no certificate made: TLS %v, pending %v, line %q", st.TLS, st.pendingCert, line)
	}
	if _, err := console.EnsurePortCert(dir); err != nil {
		t.Fatal(err)
	}
	st = routerSettings{ServersFile: filepath.Join(dir, "servers.yaml")}
	certPath, keyPath := console.PortCertPaths(dir)
	pemBytes, _ := os.ReadFile(certPath)
	fp, _ := console.PEMFingerprint(pemBytes)
	line := routerUseMadeCert(&st)
	if st.TLS == nil || st.pendingCert != nil || !strings.Contains(line, fp) || !strings.Contains(line, "the one DBTrail made") {
		t.Errorf("certificate made: TLS %v, line %q; want it served and its fingerprint %s", st.TLS, line, fp)
	}
	if strings.Contains(strings.ToLower(line), "skip-verify") {
		t.Errorf("the line suggests skipping verification: %q", line)
	}

	other := t.TempDir()
	if _, err := console.EnsurePortCert(other); err != nil {
		t.Fatal(err)
	}
	oc, ok := console.PortCertPaths(other)
	own, err := shim.LoadPortTLS(oc, ok)
	if err != nil {
		t.Fatal(err)
	}
	st = routerSettings{ServersFile: filepath.Join(dir, "servers.yaml"), TLS: own}
	if line := routerUseMadeCert(&st); st.TLS != own || st.pendingCert != nil || !strings.Contains(line, "the operator's") {
		t.Errorf("the operator's certificate: %q", line)
	}
	_ = keyPath
}

// TestPortCertClientsVerify (#3257): the certificate DBTrail made is one real
// clients check the port against, and one made elsewhere fails the check:
// the Go driver here, and with docker the mysql 8.4, mariadb 11.4 and PyMySQL
// clients.
func TestPortCertClientsVerify(t *testing.T) {
	dir := t.TempDir()
	if _, err := console.EnsurePortCert(dir); err != nil {
		t.Fatal(err)
	}
	certPath, keyPath := console.PortCertPaths(dir)
	served, err := shim.LoadPortTLS(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	wrong := t.TempDir()
	if _, err := console.EnsurePortCert(wrong); err != nil {
		t.Fatal(err)
	}
	wrongCert, _ := console.PortCertPaths(wrong)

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
	go func() { done <- serveFlashback(ctx, srv, ln, flashbackConfig{TLS: served}) }()
	defer func() { cancel(); <-done }()
	addr := ln.Addr().String()
	_, port, _ := net.SplitHostPort(addr)

	// The Go driver: the file as the only root.
	pool := func(path string) *x509.CertPool {
		p := x509.NewCertPool()
		data, _ := os.ReadFile(path)
		if !p.AppendCertsFromPEM(data) {
			t.Fatalf("%s is not a certificate", path)
		}
		return p
	}
	if err := drivermysql.RegisterTLSConfig("dbtrail-port-3257", &tls.Config{RootCAs: pool(certPath)}); err != nil {
		t.Fatal(err)
	}
	if err := drivermysql.RegisterTLSConfig("dbtrail-port-3257-wrong", &tls.Config{RootCAs: pool(wrongCert)}); err != nil {
		t.Fatal(err)
	}
	ping := func(tlsName string) error {
		db, err := sql.Open("mysql", fmt.Sprintf("someone:tok@tcp(%s)/?tls=%s&timeout=5s", addr, tlsName))
		if err != nil {
			return err
		}
		defer db.Close()
		return db.Ping()
	}
	if err := ping("dbtrail-port-3257"); err != nil {
		t.Errorf("Go with the certificate as its CA: %v", err)
	}
	if err := ping("dbtrail-port-3257-wrong"); err == nil || !strings.Contains(err.Error(), "x509") {
		t.Errorf("Go with another certificate as its CA: %v, want a certificate error", err)
	}

	if _, err := exec.LookPath("docker"); err != nil {
		t.Log("no docker: the mysql, mariadb and PyMySQL clients are not tried")
		return
	}
	// A client that checked the certificate and logged in reaches the
	// statement, which fails for the unknown server: that answer is the
	// sign the TLS check passed. A failed check is an SSL error before it.
	tlsFailed := func(out string) bool {
		l := strings.ToLower(out)
		return strings.Contains(l, "ssl") || strings.Contains(l, "certificate") || strings.Contains(l, "tls") || strings.Contains(out, "2026")
	}
	mount := func(path string) []string { return []string{"-v", path + ":/ca.pem:ro"} }
	for _, c := range []struct {
		name   string
		ca     string
		args   []string
		passes bool
	}{
		{"mysql 8.4 VERIFY_CA", certPath, []string{"mysql:8.4", "mysql", "-h127.0.0.1", "-P" + port, "-usomeone", "-ptok", "--ssl-mode=VERIFY_CA", "--ssl-ca=/ca.pem", "-e", "SELECT 1"}, true},
		{"mysql 8.4 VERIFY_CA, another CA", wrongCert, []string{"mysql:8.4", "mysql", "-h127.0.0.1", "-P" + port, "-usomeone", "-ptok", "--ssl-mode=VERIFY_CA", "--ssl-ca=/ca.pem", "-e", "SELECT 1"}, false},
		{"mariadb 11.4 verify", certPath, []string{"mariadb:11.4", "mariadb", "-h127.0.0.1", "-P" + port, "-usomeone", "-ptok", "--ssl-ca=/ca.pem", "--ssl-verify-server-cert", "-e", "SELECT 1"}, true},
		{"mariadb 11.4 verify, another CA", wrongCert, []string{"mariadb:11.4", "mariadb", "-h127.0.0.1", "-P" + port, "-usomeone", "-ptok", "--ssl-ca=/ca.pem", "--ssl-verify-server-cert", "-e", "SELECT 1"}, false},
		{"PyMySQL with the CA", certPath, []string{"python:3.12-slim", "bash", "-c", "pip -q install pymysql >/dev/null 2>&1 && python -c 'import pymysql; c = pymysql.connect(host=\"127.0.0.1\", port=" + port + ", user=\"someone\", password=\"tok\", ssl={\"ca\": \"/ca.pem\"}); c.cursor().execute(\"SELECT 1\")'"}, true},
		{"PyMySQL, another CA", wrongCert, []string{"python:3.12-slim", "bash", "-c", "pip -q install pymysql >/dev/null 2>&1 && python -c 'import pymysql; c = pymysql.connect(host=\"127.0.0.1\", port=" + port + ", user=\"someone\", password=\"tok\", ssl={\"ca\": \"/ca.pem\"}); c.cursor().execute(\"SELECT 1\")'"}, false},
	} {
		args := append(append([]string{"run", "--rm", "--network", "host"}, mount(c.ca)...), c.args...)
		out, _ := exec.Command("docker", args...).CombinedOutput()
		if got := !tlsFailed(string(out)); got != c.passes {
			t.Errorf("%s: TLS check passed=%v, want %v:\n%s", c.name, got, c.passes, out)
		}
	}
}
