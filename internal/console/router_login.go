package console

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	neturl "net/url"
	"strings"
)

// Logins a router passes on (#3257 on the MySQL port, #3324 on the
// PostgreSQL port). The router hands the console's own login (POST
// /api/auth/login) the password a client sent, so every such login reaches
// the console from the router's one address: counted there, the failures of
// any client would throttle every other one, the real admin and a browser on
// the same machine included. A router on this machine therefore names the
// client a login comes from, and proves it is that router with the token of
// this run's LocalAccess file (console-cli.json), which only an account that
// can read the console's folder has. A name without that proof is ignored:
// the login is counted by the address it comes from, as any other.
const (
	// RouterClientHeader names the client address (or IPv6 /64) a login
	// passed on by a router comes from.
	RouterClientHeader = "X-Dbtrail-Router-Client"
	// RouterProofHeader carries the LocalAccess token beside it.
	RouterProofHeader = "X-Dbtrail-Router-Proof"
)

// loginClient is the address a login is counted under (client) and the
// connection's own peer (peer). client is the router's named client only
// with a valid proof.
func (s *Server) loginClient(r *http.Request) (client, peer string) {
	peer = clientIP(r)
	named, proof := r.Header.Get(RouterClientHeader), r.Header.Get(RouterProofHeader)
	if named == "" && proof == "" {
		return peer, peer
	}
	if s.localAccessPath == "" || s.localToken == "" || subtle.ConstantTimeCompare([]byte(proof), []byte(s.localToken)) != 1 {
		slog.Warn("console login: a request named the client it passes on without a valid router proof; it is counted by its own address", "remote", peer)
		return peer, peer
	}
	key, ok := routerClientKey(named)
	if !ok {
		slog.Warn("console login: a router named a client address that is not one; the login is counted by the router's address", "remote", peer)
		return peer, peer
	}
	return key, peer
}

// routerClientKey is the key a named client is counted under: an IP address
// as Go writes it, or an IPv6 /64 network.
func routerClientKey(v string) (string, bool) {
	if ip := net.ParseIP(v); ip != nil {
		return ip.String(), true
	}
	if ip, n, err := net.ParseCIDR(v); err == nil && ip.To4() == nil {
		if ones, bits := n.Mask.Size(); ones == 64 && bits == 128 {
			return n.String(), true
		}
	}
	return "", false
}

// errRouterProofElsewhere: the LocalAccess file is of a console at another
// address than the one the router was given.
var errRouterProofElsewhere = errors.New("the web interface on this machine answers at another address")

// RouterProof is the token a router on this machine sends beside the client
// it names (RouterProofHeader), read now from the LocalAccess file beside
// the console's login file: a console restart makes a new one. It is given
// only for base, the web interface's address the router uses, when it is the
// address that file names (loopback names taken as one), so the token never
// leaves for another host. A missing file wraps os.ErrNotExist.
func (s *Server) RouterProof(base string) (string, error) {
	path := LocalAccessPath(s.authPath)
	acc, err := ReadLocalAccess(path)
	if err != nil {
		return "", err
	}
	if !sameConsoleAddr(acc.URL, base) {
		return "", fmt.Errorf("%s names %s and the router was given %s: %w", path, acc.URL, base, errRouterProofElsewhere)
	}
	return acc.Token, nil
}

// sameConsoleAddr reports whether a and b are the same web interface: the
// same scheme and port, and the same host or two loopback names.
func sameConsoleAddr(a, b string) bool {
	ua, err := neturl.Parse(strings.TrimRight(a, "/"))
	if err != nil {
		return false
	}
	ub, err := neturl.Parse(strings.TrimRight(b, "/"))
	if err != nil {
		return false
	}
	if !strings.EqualFold(ua.Scheme, ub.Scheme) || ua.Port() == "" || ua.Port() != ub.Port() {
		return false
	}
	ha, hb := strings.TrimSuffix(strings.ToLower(ua.Hostname()), "."), strings.TrimSuffix(strings.ToLower(ub.Hostname()), ".")
	if ha == hb {
		return true
	}
	return loopbackName(ha) && loopbackName(hb)
}

func loopbackName(h string) bool {
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}
