package console

import (
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// TestEnsurePortCert (#3257): made once, 0600, kept across starts, and a
// certificate a client given the file checks the port against.
func TestEnsurePortCert(t *testing.T) {
	dir := t.TempDir()
	made, err := EnsurePortCert(dir)
	if err != nil || !made {
		t.Fatalf("first start: made=%v, %v", made, err)
	}
	certPath, keyPath := PortCertPaths(dir)
	for _, p := range []string{certPath, keyPath} {
		st, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode().Perm() != 0o600 {
			t.Errorf("%s is %v, want 0600", filepath.Base(p), st.Mode().Perm())
		}
	}
	first, _ := os.ReadFile(certPath)
	if made, err := EnsurePortCert(dir); err != nil || made {
		t.Errorf("second start: made=%v, %v; want the same certificate kept", made, err)
	}
	second, _ := os.ReadFile(certPath)
	if string(first) != string(second) {
		t.Error("the certificate changed between two starts")
	}
	fp, err := PEMFingerprint(first)
	if err != nil || !regexp.MustCompile(`^([0-9A-F]{2}:){31}[0-9A-F]{2}$`).MatchString(fp) {
		t.Errorf("fingerprint %q, %v; want 32 upper-case hex pairs joined by colons", fp, err)
	}

	// Given as the CA (--ssl-ca), the file checks the certificate, by name
	// and by address on this machine.
	block, _ := pem.Decode(first)
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	for _, name := range []string{"localhost", "127.0.0.1"} {
		if _, err := cert.Verify(x509.VerifyOptions{Roots: pool, DNSName: name}); err != nil {
			t.Errorf("verify for %s: %v", name, err)
		}
	}
	if _, err := cert.Verify(x509.VerifyOptions{Roots: x509.NewCertPool()}); err == nil {
		t.Error("the certificate verified against an empty pool")
	}

	// Only one of the two files left (a hand edit): both are made again.
	_ = os.Remove(keyPath)
	if made, err := EnsurePortCert(dir); err != nil || !made {
		t.Errorf("with the key gone: made=%v, %v; want both made again", made, err)
	}
	third, _ := os.ReadFile(certPath)
	if string(third) == string(first) {
		t.Error("a certificate whose key is gone was kept")
	}
}

func portCertServer(t *testing.T, create bool) (*Server, string) {
	t.Helper()
	dir := t.TempDir()
	srv, err := New(Config{Listen: "127.0.0.1:0", Token: "tok", FlashbackPath: filepath.Join(dir, FlashbackFileName), PortCertCreate: create})
	if err != nil {
		t.Fatal(err)
	}
	return srv, dir
}

func portCertGet(t *testing.T, srv *Server, path string) *http.Response {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer tok")
	req.Host = "127.0.0.1"
	req.RemoteAddr = net.JoinHostPort("127.0.0.1", "5000")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec.Result()
}

// TestPortCertAPI: the capture process makes the certificate; GET
// /api/flashback names its fingerprint; GET /api/flashback/cert serves the
// file, never the key. A process that does not own the folder (the router)
// makes none.
func TestPortCertAPI(t *testing.T) {
	srv, dir := portCertServer(t, true)
	certPath, keyPath := PortCertPaths(dir)
	want, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatalf("the capture process made no certificate: %v", err)
	}
	fp, _ := PEMFingerprint(want)

	resp := portCertGet(t, srv, "/api/flashback")
	var st struct {
		TLSFingerprint string `json:"tls_fingerprint"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&st)
	if st.TLSFingerprint != fp {
		t.Errorf("GET /api/flashback tls_fingerprint = %q, want %q", st.TLSFingerprint, fp)
	}
	resp = portCertGet(t, srv, "/api/flashback/cert")
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || string(body) != string(want) || resp.Header.Get("X-Dbtrail-Fingerprint") != fp {
		t.Errorf("GET /api/flashback/cert = %d %q (fingerprint %q)", resp.StatusCode, body, resp.Header.Get("X-Dbtrail-Fingerprint"))
	}
	key, _ := os.ReadFile(keyPath)
	if len(key) > 0 && string(body) == string(key) {
		t.Error("the key was served")
	}

	reader, readerDir := portCertServer(t, false)
	if _, err := os.Stat(filepath.Join(readerDir, PortCertFileName)); err == nil {
		t.Error("a process that does not own the folder made a certificate")
	}
	if resp := portCertGet(t, reader, "/api/flashback/cert"); resp.StatusCode != http.StatusNotFound {
		t.Errorf("no certificate: GET /api/flashback/cert = %d, want 404", resp.StatusCode)
	}
}
