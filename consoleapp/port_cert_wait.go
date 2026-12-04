package consoleapp

import (
	"context"
	"crypto/tls"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/shim"
)

// The capture service makes the MySQL port's certificate when it starts
// (console.EnsurePortCert). On a new installation the router can start
// first: before, it then served a certificate made up at start until it was
// restarted, and a client that checks the port (--ssl-mode=VERIFY_CA against
// `bintrail-console port cert`) failed with error 2026 all that time.
//
// Now the router serves the made-up one only until the capture service's is
// there, and DBTrail's from the next connection on: no restart, and no
// connection open at the time is touched, since a certificate is chosen per
// TLS handshake.

// madeCertEvery is how often the router looks for the certificate.
var madeCertEvery = 2 * time.Second

// pendingPortCert is the port's TLS while the certificate DBTrail makes for
// it is not there yet.
//
// cur is the certificate every handshake gets. It is written by wait and
// read by every handshake: an atomic pointer, no lock. A handshake that runs
// as it changes gets the old certificate or the new one, both whole. The
// port runs one wait each time it opens (serveFlashback), so two can overlap
// while it closes and opens again: both store the same files' certificate,
// and served (set once, by compare-and-swap) has the first say so in the log
// and stops the others.
type pendingPortCert struct {
	certPath, keyPath string
	cur               atomic.Pointer[tls.Certificate]
	served            atomic.Bool
}

// newPendingPortCert serves a certificate made up now until the one at
// certPath and keyPath can be loaded.
func newPendingPortCert(certPath, keyPath string) (*pendingPortCert, *shim.PortTLS, error) {
	made, err := shim.MadeUpPortTLS()
	if err != nil {
		return nil, nil, err
	}
	p := &pendingPortCert{certPath: certPath, keyPath: keyPath}
	p.cur.Store(&made.Config.Certificates[0])
	// Certificates stays empty: crypto/tls asks GetCertificate only then, or
	// when the client names a server (SNI), which a client given an IP
	// address (mysql -h 127.0.0.1) does not. One certificate here would be
	// served to those clients for good.
	t := &shim.PortTLS{
		Config:    &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: p.get},
		CertFile:  certPath,
		KeyFile:   keyPath,
		NotBefore: made.NotBefore,
		NotAfter:  made.NotAfter,
	}
	return p, t, nil
}

func (p *pendingPortCert) get(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return p.cur.Load(), nil
}

// load serves the certificate DBTrail made when both of its files are there
// and load, and reports whether it does. The key is written before the
// certificate, each renamed into place (EnsurePortCert), so a certificate
// found has its key beside it.
func (p *pendingPortCert) load() (bool, error) {
	if p.served.Load() {
		return true, nil
	}
	if _, err := os.Stat(p.certPath); err != nil {
		return false, nil
	}
	t, err := shim.LoadPortTLS(p.certPath, p.keyPath)
	if err != nil {
		return false, err
	}
	p.cur.Store(&t.Config.Certificates[0])
	if !p.served.CompareAndSwap(false, true) {
		return true, nil
	}
	slog.Info("router: the MySQL port now serves the certificate DBTrail made for it, from the next connection on, without a restart; a client can check the port against it (bintrail-console port cert)",
		"cert", p.certPath, "sha256", console.CertFingerprint(t.Config.Certificates[0].Certificate[0]))
	return true, nil
}

// wait looks for the certificate every interval until it serves it or ctx
// ends. A certificate there that will not load is said once per different
// error, and looked at again.
func (p *pendingPortCert) wait(ctx context.Context, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	said := ""
	for {
		ok, err := p.load()
		if ok {
			return
		}
		if err != nil && err.Error() != said {
			said = err.Error()
			slog.Warn("router: the certificate DBTrail made for the MySQL port cannot be used yet; the port serves one made up at start until it can", "cert", p.certPath, "error", said)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
