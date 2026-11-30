package console

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// The MySQL port's own certificate (#3257). With no certificate of the
// operator's (the router's --tls-cert), the port used to make one up at every
// start, so no client could check it, and a password sent over TLS (the web
// console's login on the port) could be taken by whoever sat in the middle.
// Now the capture process makes one ONCE and keeps it beside the port's
// settings, readable by its own account only (0600); the router, which reads
// that folder and never writes it, serves it. It stays the same across
// restarts, so a client can be given it to check (--ssl-mode=VERIFY_CA
// --ssl-ca=...), and its SHA-256 fingerprint is shown where the port is.

// PortCertFileName and PortKeyFileName are the port's certificate and key,
// beside FlashbackFileName.
const (
	PortCertFileName = "console-mysql-port-cert.pem"
	PortKeyFileName  = "console-mysql-port-key.pem"
)

// portCertValidity is how long the made certificate is valid. A client that
// checks it checks the date too; ten years is past any box's life.
const portCertValidity = 10 * 365 * 24 * time.Hour

// PortCertPaths are the certificate and key files in dir.
func PortCertPaths(dir string) (cert, key string) {
	return filepath.Join(dir, PortCertFileName), filepath.Join(dir, PortKeyFileName)
}

// EnsurePortCert makes the port's certificate in dir unless both files are
// there already, and reports whether it made them. The key is written before
// the certificate, each through a temporary file renamed into place, both
// 0600: a reader that finds the certificate finds its key.
func EnsurePortCert(dir string) (made bool, err error) {
	certPath, keyPath := PortCertPaths(dir)
	_, certErr := os.Stat(certPath)
	_, keyErr := os.Stat(keyPath)
	if certErr == nil && keyErr == nil {
		return false, nil
	}
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return false, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return false, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "DBTrail MySQL port", Organization: []string{"DBTrail"}},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(portCertValidity),
		// Its own authority: a client given this file as its CA
		// (--ssl-ca) checks the port against it.
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
	}
	if h, err := os.Hostname(); err == nil && h != "" && h != "localhost" {
		tmpl.DNSNames = append(tmpl.DNSNames, h)
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		return false, err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)})
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := writeFile0600(keyPath, keyPEM); err != nil {
		return false, err
	}
	if err := writeFile0600(certPath, certPEM); err != nil {
		return false, err
	}
	return true, nil
}

func writeFile0600(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// CertFingerprint is the SHA-256 of a certificate's DER bytes, as MySQL
// clients and openssl print it: upper-case hex pairs joined by colons.
func CertFingerprint(der []byte) string {
	sum := sha256.Sum256(der)
	parts := make([]string, len(sum))
	for i, b := range sum {
		parts[i] = fmt.Sprintf("%02X", b)
	}
	return strings.Join(parts, ":")
}

// PEMFingerprint is CertFingerprint of the first certificate in pemBytes.
func PEMFingerprint(pemBytes []byte) (string, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil || block.Type != "CERTIFICATE" {
		return "", errors.New("no PEM certificate")
	}
	return CertFingerprint(block.Bytes), nil
}

// PortCertificate is the port's certificate this server knows of (the one
// made beside the port's settings) and its fingerprint; os.ErrNotExist when
// there is none.
func (s *Server) PortCertificate() ([]byte, string, error) {
	if s.portCertDir == "" {
		return nil, "", os.ErrNotExist
	}
	certPath, _ := PortCertPaths(s.portCertDir)
	data, err := os.ReadFile(certPath)
	if err != nil {
		return nil, "", err
	}
	fp, err := PEMFingerprint(data)
	if err != nil {
		return nil, "", fmt.Errorf("%s: %w", certPath, err)
	}
	return data, fp, nil
}
