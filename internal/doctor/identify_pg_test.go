package doctor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// The loopback rule for a PostgreSQL (`server add --flavor postgres`, the
// full form's checks): 127.0.0.1 typed for a DBTrail that runs in a
// container is the container, and when nothing answers there but a
// PostgreSQL answers at the container host's address, that address is
// suggested. A PostgreSQL does not speak first, so the proof is the answer
// to an SSLRequest: eight fixed bytes, no user, no password, no database.

// pgSSLRequest is the only thing the probe may ever send.
var pgSSLRequest = []byte{0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f}

// pgListener answers the first 8 bytes of every connection with reply (nil:
// says nothing), then records everything the client sends until it closes.
type pgListener struct {
	net.Listener
	mu       sync.Mutex
	received []byte
	accepted int
	done     chan struct{}
}

func listenPG(t *testing.T, reply []byte) *pgListener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &pgListener{Listener: l, done: make(chan struct{})}
	go func() {
		defer close(p.done)
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		p.mu.Lock()
		p.accepted++
		p.mu.Unlock()
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		head := make([]byte, 8)
		n, _ := io.ReadFull(c, head)
		if n == 8 && reply != nil {
			_, _ = c.Write(reply)
		}
		rest, _ := io.ReadAll(c)
		p.mu.Lock()
		p.received = append(append(p.received, head[:n]...), rest...)
		p.mu.Unlock()
	}()
	t.Cleanup(func() { l.Close() })
	return p
}

func (p *pgListener) receivedAfterClose(t *testing.T) []byte {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(6 * time.Second):
		t.Fatal("the listener never saw the connection close")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.received
}

func (p *pgListener) port() string {
	_, port, _ := net.SplitHostPort(p.Addr().String())
	return port
}

// hasIPv6Loopback says whether ::1 can be listened on here.
func hasIPv6Loopback() bool {
	l, err := net.Listen("tcp", "[::1]:0")
	if err != nil {
		return false
	}
	l.Close()
	return true
}

// fastPGProbe keeps a silent server from waiting the production budget.
func fastPGProbe(c *identifyConfig) { c.readTimeout = 300 * time.Millisecond }

func retryTo(addr string, calls *int) func(*identifyConfig) {
	return func(c *identifyConfig) {
		c.loopbackRetry = func(string, string) string { *calls++; return addr }
	}
}

// Each spelling of this machine's own address, with nothing listening, is
// moved to the container host when a PostgreSQL answers there. The probe
// sends the SSLRequest and nothing else.
func TestIdentifyPG_loopbackInAContainer(t *testing.T) {
	for _, host := range []string{"127.0.0.1", "localhost", "LocalHost", " 127.0.0.1 ", "127.0.0.2", "::1", "[::1]", "0.0.0.0"} {
		t.Run(host, func(t *testing.T) {
			if strings.Contains(host, "::1") && !hasIPv6Loopback() {
				t.Skip("this machine has no IPv6 loopback")
			}
			for _, reply := range []string{"N", "S"} {
				alt := listenPG(t, []byte(reply))
				calls := 0
				got, err := identifyPG(t.Context(), host, closedPort(t), fastPGProbe, retryTo(alt.Addr().String(), &calls))
				if err != nil {
					t.Fatal(err)
				}
				if got.Kind != KindLoopbackInContainer || got.Suggest != alt.Addr().String() {
					t.Errorf("reply %q: got kind %q suggest %q; want %q %q", reply, got.Kind, got.Suggest, KindLoopbackInContainer, alt.Addr().String())
				}
				if calls != 1 {
					t.Errorf("reply %q: the retry address was asked for %d times, want 1", reply, calls)
				}
				if b := alt.receivedAfterClose(t); !bytes.Equal(b, pgSSLRequest) {
					t.Errorf("reply %q: the probe sent %q, want only the SSLRequest %q", reply, b, pgSSLRequest)
				}
			}
		})
	}
}

// What answers at the retry address must be a PostgreSQL: a MySQL greeting,
// a server that says nothing, one that closes, or nothing at all, proves
// nothing, and the plain cause stands.
func TestIdentifyPG_noProofAtTheRetryAddress(t *testing.T) {
	cases := []struct {
		name  string
		reply []byte
	}{
		{"a MySQL greeting", greetingWithVersion("8.4.3")},
		// 78 bytes of payload: the length byte is an 'N'.
		{"a MySQL greeting whose first byte is N", greetingWithVersion("8.0.40-" + strings.Repeat("x", 78-51-7+5))},
		{"an N followed by more", []byte("Nmore")},
		{"an S followed by more", []byte("S\x16\x03")},
		{"an HTTP answer", []byte("HTTP/1.1 400 Bad Request\r\n\r\n")},
		{"an error packet", []byte("E")},
		{"a silent server", nil},
	}
	if g := cases[1].reply; g[0] != 'N' {
		t.Fatalf("the greeting meant to start with N starts with %q", g[0])
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			alt := listenPG(t, c.reply)
			calls := 0
			got, err := identifyPG(t.Context(), "127.0.0.1", closedPort(t), fastPGProbe, retryTo(alt.Addr().String(), &calls))
			if err != nil {
				t.Fatal(err)
			}
			if got.Kind != KindPortClosed || got.Suggest != "" {
				t.Errorf("got kind %q suggest %q; want %q and no suggestion", got.Kind, got.Suggest, KindPortClosed)
			}
			if b := alt.receivedAfterClose(t); len(b) > len(pgSSLRequest) {
				t.Errorf("the probe sent %q, more than the SSLRequest", b)
			}
		})
	}
	t.Run("nothing at the retry address", func(t *testing.T) {
		closed := closedPort(t)
		calls := 0
		got, err := identifyPG(t.Context(), "127.0.0.1", closed, fastPGProbe, retryTo("127.0.0.1:"+closed, &calls))
		if err != nil {
			t.Fatal(err)
		}
		if got.Kind != KindPortClosed || got.Suggest != "" {
			t.Errorf("got kind %q suggest %q; want %q and no suggestion", got.Kind, got.Suggest, KindPortClosed)
		}
	})
	// Not in a container: host.docker.internal resolves to nothing, as on a
	// plain install.
	t.Run("a retry name that does not resolve", func(t *testing.T) {
		calls := 0
		got, err := identifyPG(t.Context(), "127.0.0.1", closedPort(t), fastPGProbe, retryTo("nothing.invalid:5432", &calls))
		if err != nil {
			t.Fatal(err)
		}
		if got.Kind != KindPortClosed || got.Suggest != "" {
			t.Errorf("got kind %q suggest %q; want %q and no suggestion", got.Kind, got.Suggest, KindPortClosed)
		}
	})
}

// A loopback address where a PostgreSQL does answer (DBTrail and the
// database on one machine, no container): kept, and the retry address is
// never looked at. The typed address is connected to and closed: nothing is
// sent there either.
func TestIdentifyPG_aLoopbackThatAnswersIsKept(t *testing.T) {
	here := listenPG(t, []byte("N"))
	calls := 0
	got, err := identifyPG(t.Context(), "127.0.0.1", here.port(), fastPGProbe, retryTo("host.docker.internal:5432", &calls))
	if err != nil {
		t.Fatal(err)
	}
	if got.Kind != "" || got.Suggest != "" || got.Addr != "127.0.0.1:"+here.port() {
		t.Errorf("got %+v; want the address as typed, no kind, no suggestion", got)
	}
	if calls != 0 {
		t.Errorf("the retry address was asked for %d times for an address that answers", calls)
	}
	if b := here.receivedAfterClose(t); len(b) != 0 {
		t.Errorf("the probe sent %q to the typed address; it must send nothing there", b)
	}
}

// A host that is not this machine is never moved: the retry is not even
// asked for.
func TestIdentifyPG_aRemoteHostIsNeverMoved(t *testing.T) {
	alt := listenPG(t, []byte("N"))
	for _, host := range []string{"nothing.invalid", "db.nothing.invalid", "localhost.nothing.invalid"} {
		calls := 0
		got, err := identifyPG(t.Context(), host, "5432", fastPGProbe, retryTo(alt.Addr().String(), &calls))
		if err != nil {
			t.Fatalf("%s: %v", host, err)
		}
		if calls != 0 || got.Kind == KindLoopbackInContainer || got.Suggest != "" {
			t.Errorf("%s: got %+v after %d retry lookups; a remote host is never moved", host, got, calls)
		}
	}
}

// A host that is not this machine and refuses the connection (an address
// of this machine's network, not its loopback): the kind that would earn a
// loopback its retry, and still never retried.
func TestIdentifyPG_aRefusingRemoteAddressIsNeverMoved(t *testing.T) {
	ip := nonLoopbackIPv4(t)
	alt := listenPG(t, []byte("N"))
	calls := 0
	got, err := identifyPG(t.Context(), ip, closedPort(t), fastPGProbe, retryTo(alt.Addr().String(), &calls))
	if err != nil {
		t.Skipf("%s refused nothing here: %v", ip, err)
	}
	if got.Kind != KindPortClosed && got.Kind != KindTimeout && got.Kind != "" {
		t.Logf("kind %q", got.Kind)
	}
	if calls != 0 || got.Kind == KindLoopbackInContainer || got.Suggest != "" {
		t.Errorf("%s: got %+v after %d retry lookups; a remote address is never moved", ip, got, calls)
	}
}

// nonLoopbackIPv4 is an IPv4 address of this machine that is not loopback.
func nonLoopbackIPv4(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Skip(err)
	}
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil && !n.IP.IsLoopback() {
			return n.IP.String()
		}
	}
	t.Skip("this machine has no IPv4 address but loopback")
	return ""
}

// The port: empty is PostgreSQL's, a port typed with the host is that one,
// and two that disagree are refused before anything is dialed.
func TestIdentifyPG_ports(t *testing.T) {
	alt := listenPG(t, []byte("N"))
	closed := closedPort(t)
	var asked string
	retry := func(c *identifyConfig) {
		c.loopbackRetry = func(_, port string) string { asked = port; return alt.Addr().String() }
	}
	got, err := identifyPG(t.Context(), "127.0.0.1:"+closed, "", fastPGProbe, retry)
	if err != nil {
		t.Fatal(err)
	}
	if asked != closed || got.Addr != "127.0.0.1:"+closed || got.Kind != KindLoopbackInContainer {
		t.Errorf("host with its port: retry asked for port %q, got %+v", asked, got)
	}

	if h, p, err := pgTarget("db1", ""); err != nil || h != "db1" || p != "5432" {
		t.Errorf("pgTarget(db1, \"\") = %q %q %v, want db1 5432", h, p, err)
	}
	if h, p, err := pgTarget("[::1]:6432", ""); err != nil || h != "::1" || p != "6432" {
		t.Errorf("pgTarget([::1]:6432) = %q %q %v, want ::1 6432", h, p, err)
	}
	if addr, err := TargetAddrPG(" DB1. ", ""); err != nil || addr != "db1:5432" {
		t.Errorf("TargetAddrPG = %q %v, want db1:5432", addr, err)
	}
	for _, c := range [][2]string{{"", ""}, {"  ", "5432"}, {"127.0.0.1:5432", "5433"}, {"db 1", ""}, {"db1", "0"}, {"db1", "x"}, {"db1:", ""}} {
		calls := 0
		_, err := identifyPG(t.Context(), c[0], c[1], fastPGProbe, retryTo(alt.Addr().String(), &calls))
		if !errors.Is(err, ErrInvalidAddress) || calls != 0 {
			t.Errorf("identifyPG(%q, %q): err %v after %d retries, want ErrInvalidAddress and none", c[0], c[1], err, calls)
		}
	}
}

func TestDockerHostRetryPG(t *testing.T) {
	for in, want := range map[string]string{"": "host.docker.internal:5432", " ": "host.docker.internal:5432", "5433": "host.docker.internal:5433"} {
		if got := DockerHostRetryPG("127.0.0.1", in); got != want {
			t.Errorf("DockerHostRetryPG(%q) = %q, want %q", in, got, want)
		}
	}
}

// The suggestion a failed connection gets (the full form's checks): only a
// dial failure of a kind worth a retry, on a loopback host.
func TestPGLoopbackSuggest(t *testing.T) {
	alt := listenPG(t, []byte("N"))
	refused := func() error {
		_, err := net.Dial("tcp", "127.0.0.1:"+closedPort(t))
		if err == nil {
			t.Fatal("a closed port accepted")
		}
		return err
	}
	retry := func(string, string) string { return alt.Addr().String() }
	if got := PGLoopbackSuggest("127.0.0.1", "5432", refused(), retry); got != alt.Addr().String() {
		t.Errorf("a refused loopback: %q, want %q", got, alt.Addr().String())
	}
	alt.receivedAfterClose(t)
	if got := PGLoopbackSuggest("db1", "5432", refused(), retry); got != "" {
		t.Errorf("a remote host: %q, want none", got)
	}
	if got := PGLoopbackSuggest("127.0.0.1", "5432", errors.New("password authentication failed"), retry); got != "" {
		t.Errorf("a login refusal: %q, want none (a database answered)", got)
	}
	// A dial error of no kind worth a retry (here, one no kind names).
	// A PostgreSQL of its own answers at the retry address, so only the
	// kind can keep the suggestion away.
	odd := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("something else")}
	other := listenPG(t, []byte("N"))
	if got := PGLoopbackSuggest("127.0.0.1", "5432", odd, func(string, string) string { return other.Addr().String() }); got != "" {
		t.Errorf("a dial error of no named kind: %q, want none", got)
	}
	if got := PGLoopbackSuggest("127.0.0.1", "5432", refused(), nil); got != "" {
		t.Errorf("no retry: %q, want none", got)
	}
}

func TestPGLoopbackRemediation(t *testing.T) {
	got := PGLoopbackRemediation("127.0.0.1:5432", "host.docker.internal:5432")
	for _, want := range []string{
		"Nothing answered at 127.0.0.1:5432, but a PostgreSQL server answered at host.docker.internal:5432.",
		"If DBTrail runs in a container, localhost is the container itself",
		"\n\n  host.docker.internal\n\n",
		"If DBTrail does not run in a container, that address belongs to another machine.",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("remediation lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "MySQL") {
		t.Errorf("a PostgreSQL's remediation names MySQL:\n%s", got)
	}
}

// A request canceled while the retry runs is an error, as for MySQL.
func TestIdentifyPG_aCancelDuringTheRetryIsAnError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	alt := listenPG(t, []byte("N"))
	_, err := identifyPG(ctx, "localhost", closedPort(t), fastPGProbe, func(c *identifyConfig) {
		c.loopbackRetry = func(string, string) string { cancel(); return alt.Addr().String() }
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}
