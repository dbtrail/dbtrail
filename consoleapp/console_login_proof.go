package consoleapp

import (
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"

	"github.com/dbtrail/dbtrail/internal/console"
)

// A router hands the console's own login the password a client sent, so the
// console sees every such login come from the router's one address. Without
// more, one client guessing passwords would make the console throttle that
// address, and with it the real admin and a browser on this machine. So the
// router names the client (console.RouterClientHeader) with a proof derived
// from the token of the console's LocalAccess file (console.RouterProof),
// which only an account that can read the console's folder has. When it
// cannot, the login still goes through and the log says, once per reason,
// that failures are counted together.

// consoleLoginKey is the address a client's admin logins are counted under:
// an IPv4 address (also written as IPv6) as itself, an IPv6 address by its
// /64, which one client usually holds whole, its zone (%eth0) dropped.
func consoleLoginKey(remote net.Addr) string {
	host := remoteHost(remote)
	if i := strings.IndexByte(host, '%'); i >= 0 {
		host = host[:i]
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return host
	}
	if v4 := ip.To4(); v4 != nil {
		return v4.String()
	}
	mask := net.CIDRMask(64, 128)
	return (&net.IPNet{IP: ip.Mask(mask), Mask: mask}).String()
}

// routerProofs adds the client and the proof to the logins a router passes
// on. One per port.
type routerProofs struct {
	srv    *console.Server
	prefix string // the log's "router:" or "PostgreSQL router:"

	mu     sync.Mutex
	warned string
}

// set names client on req with this run's proof, or logs (once per reason)
// why it cannot.
func (p *routerProofs) set(req *http.Request, client string) {
	if p == nil || p.srv == nil || client == "" {
		return
	}
	proof, err := p.srv.RouterProof(client)
	if err == nil {
		p.mu.Lock()
		p.warned = ""
		p.mu.Unlock()
		req.Header.Set(console.RouterClientHeader, client)
		req.Header.Set(console.RouterProofHeader, proof)
		return
	}
	why := err.Error()
	if errors.Is(err, fs.ErrNotExist) {
		why = "the web interface has not written " + console.LocalAccessFileName + " beside its login file where this router reads it (it is not running, or the router does not share its folder)"
	}
	p.mu.Lock()
	said := p.warned == why
	p.warned = why
	p.mu.Unlock()
	if !said {
		slog.Warn(p.prefix+" the web interface cannot be told which client a login with the web console's login comes from, so it counts the failed ones of every client together: one client guessing passwords can keep the admin out for up to 15 minutes, and a browser on this machine too",
			"why", why)
	}
}
