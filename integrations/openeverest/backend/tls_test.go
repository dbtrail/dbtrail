package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"
)

// testCA is a self-signed CA certificate in PEM.
func testCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func TestMySQLDSNTLS(t *testing.T) {
	base := connection{Host: "db-haproxy.ns.svc", Username: "root", Password: "p@ss/word"}

	// Verified, with no CA: no DSN at all.
	if _, _, err := mysqlDSN(&base, false); !errors.Is(err, errNoCA) {
		t.Fatalf("no CA, verify: %v", err)
	}

	// Encrypt: TLS without verification, never "preferred" (which falls back to plain).
	dsn, name, err := mysqlDSN(&base, true)
	if err != nil || name != "" {
		t.Fatalf("encrypt: %v %q", err, name)
	}
	if !strings.Contains(dsn, "tls=skip-verify") || strings.Contains(dsn, "preferred") || strings.Contains(dsn, "allowCleartextPasswords=true") {
		t.Errorf("encrypt dsn = %s", dsn)
	}
	if !strings.Contains(dsn, "tcp(db-haproxy.ns.svc:3306)") {
		t.Errorf("address: %s", dsn)
	}

	// Verified with a CA: a registered config of its own.
	withCA := base
	withCA.CA = testCA(t)
	dsn, name, err = mysqlDSN(&withCA, false)
	if err != nil || !strings.HasPrefix(name, "openeverest-") || !strings.Contains(dsn, "tls="+name) {
		t.Fatalf("verify: %v %q %s", err, name, dsn)
	}
	if strings.Contains(dsn, "preferred") || strings.Contains(dsn, "skip-verify") {
		t.Errorf("verify dsn = %s", dsn)
	}

	// A CA that does not parse.
	bad := base
	bad.CA = "not a pem"
	if _, _, err := mysqlDSN(&bad, false); err == nil {
		t.Error("a CA that does not parse was accepted")
	}
}

func TestPGConfigTLS(t *testing.T) {
	base := connection{Host: "db-primary.ns.svc", Username: "u@x", Password: "p/a:s?s#", Database: "my db"}

	if _, err := pgConfig(&base, false); !errors.Is(err, errNoCA) {
		t.Fatalf("no CA, verify: %v", err)
	}

	enc, err := pgConfig(&base, true)
	if err != nil {
		t.Fatal(err)
	}
	if enc.TLSConfig == nil || len(enc.Fallbacks) != 0 {
		t.Errorf("encrypt: TLS %v, fallbacks %d", enc.TLSConfig != nil, len(enc.Fallbacks))
	}
	if enc.User != "u@x" || enc.Password != "p/a:s?s#" || enc.Database != "my db" || enc.Host != "db-primary.ns.svc" || enc.Port != 5432 {
		t.Errorf("encrypt: %s@%s:%d/%s", enc.User, enc.Host, enc.Port, enc.Database)
	}

	withCA := base
	withCA.CA = testCA(t)
	ver, err := pgConfig(&withCA, false)
	if err != nil {
		t.Fatal(err)
	}
	if ver.TLSConfig == nil || ver.TLSConfig.InsecureSkipVerify || ver.TLSConfig.RootCAs == nil || ver.TLSConfig.ServerName != "db-primary.ns.svc" || len(ver.Fallbacks) != 0 {
		t.Errorf("verify: %+v, fallbacks %d", ver.TLSConfig, len(ver.Fallbacks))
	}

	for _, encrypt := range []bool{false, true} {
		u := pgURL(&withCA, "my db", encrypt)
		if !strings.Contains(u, "require_auth=%21password") {
			t.Errorf("encrypt %v: clear-text password auth not refused: %s", encrypt, u)
		}
		if strings.Contains(u, "prefer") || strings.Contains(u, "disable") || strings.Contains(u, "allow") {
			t.Errorf("encrypt %v: a mode that can fall back to plain: %s", encrypt, u)
		}
	}
}

// A server that refuses TLS: the checks must fail, and never go on to send
// the startup message (with the user) or a password in plain text.
func TestPGNoPlainFallback(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	plain := make(chan int, 8)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(3 * time.Second))
				req := make([]byte, 8)
				if _, err := io.ReadFull(c, req); err != nil {
					return
				}
				_, _ = c.Write([]byte("N")) // no TLS here
				n, _ := c.Read(make([]byte, 512))
				plain <- n
			}(c)
		}
	}()
	host, port, _ := net.SplitHostPort(ln.Addr().String())
	for _, tc := range []struct {
		name    string
		encrypt bool
		ca      string
	}{{"encrypt", true, ""}, {"verify", false, testCA(t)}} {
		conn := &connection{Host: host, Port: port, Username: "u", Password: "secret", CA: tc.ca}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := probePostgres(ctx, conn, "bintrail_pub", tc.encrypt)
		cancel()
		if err == nil {
			t.Fatalf("%s: connected to a server without TLS", tc.name)
		}
		select {
		case n := <-plain:
			if n > 0 {
				t.Fatalf("%s: sent %d bytes in plain text after the server refused TLS", tc.name, n)
			}
		case <-time.After(4 * time.Second):
			t.Fatalf("%s: the server saw no connection", tc.name)
		}
	}
}

// The same for MySQL: a server whose handshake does not offer TLS.
func TestMySQLNoPlainFallback(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	plain := make(chan int, 8)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(3 * time.Second))
				_, _ = c.Write(mysqlHandshakeNoTLS())
				n, _ := c.Read(make([]byte, 512))
				plain <- n
			}(c)
		}
	}()
	host, port, _ := net.SplitHostPort(ln.Addr().String())
	conn := &connection{Host: host, Port: port, Username: "u", Password: "secret"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := probeMySQL(ctx, conn, true); err == nil {
		t.Fatal("connected to a server without TLS")
	}
	select {
	case n := <-plain:
		if n > 0 {
			t.Fatalf("sent %d bytes in plain text to a server without TLS", n)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("the server saw no connection")
	}
}

// mysqlHandshakeNoTLS is a protocol 10 handshake whose capabilities lack
// CLIENT_SSL.
func mysqlHandshakeNoTLS() []byte {
	const (
		clientLongPassword   = 0x00000001
		clientProtocol41     = 0x00000200
		clientSecureConn     = 0x00008000
		clientPluginAuth     = 0x00080000
		clientConnectWithDB  = 0x00000008
		clientTransactions   = 0x00002000
		capabilitiesWithoutS = clientLongPassword | clientProtocol41 | clientSecureConn | clientPluginAuth | clientConnectWithDB | clientTransactions
	)
	caps := uint32(capabilitiesWithoutS)
	var p []byte
	p = append(p, 10)
	p = append(p, []byte("8.4.8-test")...)
	p = append(p, 0)
	p = append(p, 1, 0, 0, 0)            // connection id
	p = append(p, []byte("abcdefgh")...) // auth data part 1
	p = append(p, 0)                     // filler
	p = append(p, byte(caps), byte(caps>>8))
	p = append(p, 33)   // charset
	p = append(p, 2, 0) // status
	p = append(p, byte(caps>>16), byte(caps>>24))
	p = append(p, 21)                        // auth data length
	p = append(p, make([]byte, 10)...)       // reserved
	p = append(p, []byte("ijklmnopqrst")...) // auth data part 2
	p = append(p, 0)
	p = append(p, []byte("mysql_native_password")...)
	p = append(p, 0)
	header := []byte{byte(len(p)), byte(len(p) >> 8), byte(len(p) >> 16), 0}
	return append(header, p...)
}
