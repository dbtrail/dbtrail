package console

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net"
	"net/http"
	"strings"
)

// Logins a router passes on (#3257 on the MySQL port, #3324 on the
// PostgreSQL port). The router hands the console's own login (POST
// /api/auth/login) the password a client sent, so every such login reaches
// the console from the router's one address: counted there, the failures of
// any client would throttle every other one, the real admin and a browser on
// the same machine included. A router that can read the console's folder
// therefore names the client a login comes from, with a proof derived from
// the token of this run's LocalAccess file (console-cli.json), which only an
// account that can read that folder has. A name without that proof is
// ignored: the login is counted by the address it comes from, as any other.
//
// The proof is not the token: the token is full access to /api, while the
// proof only lets its holder name that one client of a login. The router sends it
// to the web interface address it was given, the one it already sends the
// client's password to (in Docker that is the service's name, which the
// LocalAccess file cannot know), so a wrong address loses no more than the
// password it would get anyway.
const (
	// RouterClientHeader names the client address (or IPv6 /64) a login
	// passed on by a router comes from.
	RouterClientHeader = "X-Dbtrail-Router-Client"
	// RouterProofHeader carries RouterProofFor(token, client) beside it.
	RouterProofHeader = "X-Dbtrail-Router-Proof"
)

// loginSource is which global gate a login is counted against.
type loginSource int

const (
	// sourceRemote: a peer that is not this machine (a browser, a script).
	sourceRemote loginSource = iota
	// sourceLocal: a loopback peer naming no client (a browser on this
	// machine): no global gate, as before.
	sourceLocal
	// sourceRouter: a client a router named, with a valid proof: the
	// routers' own global gate, apart from the browsers'.
	sourceRouter
)

// RouterProofFor is the proof a router sends for the LocalAccess token tok and
// the client it names: bound to that client, so a proof seen on the wire
// names nobody else.
func RouterProofFor(tok, client string) string {
	m := hmac.New(sha256.New, []byte(tok))
	m.Write([]byte("dbtrail router client v1|" + client))
	return hex.EncodeToString(m.Sum(nil))
}

// loginClient is the address a login is counted under and the gate it is
// counted against. A router's name counts only with a valid proof.
func (s *Server) loginClient(r *http.Request) (string, loginSource) {
	peer := clientIP(r)
	src := sourceRemote
	if isLoopbackIP(peer) {
		src = sourceLocal
	}
	named, proof := r.Header.Get(RouterClientHeader), r.Header.Get(RouterProofHeader)
	if named == "" && proof == "" {
		return peer, src
	}
	if s.localAccessPath == "" || s.localToken == "" ||
		subtle.ConstantTimeCompare([]byte(proof), []byte(RouterProofFor(s.localToken, named))) != 1 {
		s.loginLimiter.warnRouterName("console login: a request named the client it passes on without a valid router proof; it is counted by its own address", peer)
		return peer, src
	}
	key, ok := routerClientKey(named)
	if !ok {
		s.loginLimiter.warnRouterName("console login: a router named a client address that is not one; the login is counted by the router's address", peer)
		return peer, src
	}
	return key, sourceRouter
}

// routerClientKey is the key a named client is counted under: an IP address
// as Go writes it (an IPv6 zone dropped), or an IPv6 /64 network.
func routerClientKey(v string) (string, bool) {
	if i := strings.IndexByte(v, '%'); i >= 0 && !strings.Contains(v, "/") {
		v = v[:i]
	}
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

// RouterProof is the proof a router on this machine sends beside the client
// it names (RouterProofHeader), from the LocalAccess file beside the
// console's login file read now: a console restart makes a new token. A
// missing file wraps os.ErrNotExist.
func (s *Server) RouterProof(client string) (string, error) {
	acc, err := ReadLocalAccess(LocalAccessPath(s.authPath))
	if err != nil {
		return "", err
	}
	return RouterProofFor(acc.Token, client), nil
}
