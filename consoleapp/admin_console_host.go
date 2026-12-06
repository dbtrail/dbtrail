package consoleapp

import (
	"net"
	"net/http"
	neturl "net/url"
	"strings"
)

// The router is not a browser, and the web interface's Host check is for
// browsers. The check (console's hostGuard) refuses a request whose Host is a
// name the operator did not list, which is what stops DNS rebinding: a page
// on attacker.example whose name now points at the console still sends
// "Host: attacker.example". It lets IP addresses and localhost through.
//
// The Docker stack gives the router the web interface as http://bintrail:8090,
// a name only the stack's own network resolves, and nobody lists it: every
// request the router sent was refused with 403 "forbidden: host not allowed",
// and the web console's login got error 1045, as if its password were wrong.
//
// So on plain http, to an address that is a name, the router says
// "Host: localhost" (with the address's port, which also names the console's
// session cookie) while it connects to the address it was given. The router
// chooses its Host whatever it says, as any program that is not a browser
// can, so nothing is opened that was closed. Over https the Host stays the
// address's own: a proxy in front of the console may pick the site by it, and
// that name is one the operator lists for the browser already.

// consoleRequestHost is the Host the router sends to the web interface at
// base, "" when it sends the address's own.
func consoleRequestHost(base string) string {
	u, err := neturl.Parse(base)
	if err != nil || u.Scheme != "http" {
		return ""
	}
	h := u.Hostname()
	if h == "" || strings.EqualFold(h, "localhost") || net.ParseIP(h) != nil {
		return ""
	}
	if p := u.Port(); p != "" {
		return net.JoinHostPort("localhost", p)
	}
	return "localhost"
}

// consoleHostTransport sends every request with Host host.
type consoleHostTransport struct {
	host string
	next http.RoundTripper
}

func (t consoleHostTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	// A RoundTripper must not change the request it was handed.
	r = r.Clone(r.Context())
	r.Host = t.host
	return t.next.RoundTrip(r)
}

// consoleTransport is the transport of the router's requests to the web
// interface at base, over next (nil: http.DefaultTransport).
func consoleTransport(base string, next http.RoundTripper) http.RoundTripper {
	if next == nil {
		// Never through a proxy from the environment (HTTP_PROXY): the
		// requests carry the client's password and the router's proof.
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.Proxy = nil
		next = t
	}
	if h := consoleRequestHost(base); h != "" {
		return consoleHostTransport{host: h, next: next}
	}
	return next
}
