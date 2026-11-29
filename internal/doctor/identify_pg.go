package doctor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

// PostgreSQL's half of the loopback rule. A DBTrail that runs in a container
// reads 127.0.0.1 as the container itself, so a PostgreSQL typed as
// 127.0.0.1 (or localhost, ::1) is not reached there; the MySQL path finds
// the database at the container host's address and suggests it (Identify,
// proveLoopbackAt). The same is done here for a PostgreSQL, with its own
// proof: a PostgreSQL does not speak first, so where a MySQL greeting is read
// the answer to an SSLRequest is read instead. The SSLRequest is eight fixed
// bytes, the first a PostgreSQL client sends: no user, no password, no
// database name (the reason MySQL's probe sends nothing, #1803, holds: the
// retry address is a name nobody typed, and nothing secret goes to it).

// pgDefaultPort is the port of a PostgreSQL typed with none.
const pgDefaultPort = "5432"

// pgSSLRequestPacket is a PostgreSQL SSLRequest: length 8, code 80877103.
var pgSSLRequestPacket = []byte{0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f}

// DockerHostRetryPG is DockerHostRetry for a PostgreSQL: the same port on
// host.docker.internal, 5432 when none was given.
func DockerHostRetryPG(_ string, port string) string {
	port = strings.TrimSpace(port)
	if port == "" {
		port = pgDefaultPort
	}
	return net.JoinHostPort("host.docker.internal", port)
}

// IsLoopbackHost reports whether host names this machine itself (localhost,
// 127.0.0.0/8, ::1, the unspecified address), in any of the spellings the
// MySQL path accepts.
func IsLoopbackHost(host string) bool { return isLoopbackHost(host) }

// pgTarget is parseTarget with PostgreSQL's port for one left out.
func pgTarget(host, port string) (string, string, error) {
	if strings.TrimSpace(port) == "" {
		if _, _, err := net.SplitHostPort(strings.TrimSpace(host)); err != nil {
			port = pgDefaultPort
		}
	}
	return parseTarget(host, port)
}

// TargetAddrPG is TargetAddr for a PostgreSQL: an empty port is 5432.
func TargetAddrPG(host, port string) (string, error) {
	h, p, err := pgTarget(host, port)
	if err != nil {
		return "", err
	}
	return net.JoinHostPort(strings.TrimSuffix(strings.ToLower(h), "."), p), nil
}

// IdentifyPG connects to host:port, sends nothing there and closes, and says
// why it could not connect, the way Identify does for a MySQL. It names no
// version and no flavor: those take a login. Its one finding beyond the dial
// is KindLoopbackInContainer: the typed address is this machine's own,
// nothing answered there, and a PostgreSQL answered at loopbackRetry(host,
// port), which is then Suggest. An empty port is 5432.
//
// The error is non-nil only for an invalid address (ErrInvalidAddress), a
// canceled ctx, or a dial error none of the kinds describe.
func IdentifyPG(ctx context.Context, host, port string, loopbackRetry func(host, port string) string) (Identification, error) {
	return identifyPG(ctx, host, port, func(c *identifyConfig) { c.loopbackRetry = loopbackRetry })
}

func identifyPG(ctx context.Context, host, port string, opts ...func(*identifyConfig)) (Identification, error) {
	var d net.Dialer
	cfg := identifyConfig{
		dial:        d.DialContext,
		dialTimeout: identifyDialTimeout,
		readTimeout: loopbackRetryTimeout,
	}
	for _, o := range opts {
		o(&cfg)
	}
	host, port, err := pgTarget(host, port)
	if err != nil {
		return Identification{}, err
	}
	id := Identification{Addr: net.JoinHostPort(host, port)}
	dialCtx, cancel := context.WithTimeout(ctx, cfg.dialTimeout)
	conn, err := cfg.dial(dialCtx, "tcp", id.Addr)
	cancel()
	if err == nil {
		conn.Close()
		return id, nil
	}
	if ctx.Err() != nil {
		return Identification{}, ctx.Err()
	}
	kind := classifyDialError(err)
	if kind == "" {
		return Identification{}, fmt.Errorf("connect to %s: %w", id.Addr, err)
	}
	id.Kind = kind
	alt := provePGLoopbackAt(host, port, kind, cfg.loopbackRetry, cfg.readTimeout)
	if ctx.Err() != nil {
		return Identification{}, ctx.Err()
	}
	if alt != "" {
		id.Kind = KindLoopbackInContainer
		id.Suggest = alt
	}
	return id, nil
}

// PGLoopbackSuggest is the retry address a failed connection to a
// PostgreSQL at host:port should be pointed at, "" when there is none: err
// is a dial failure worth a retry (a closed port, no answer, no route), host
// is this machine's own, and a PostgreSQL answers at retry(host, port).
func PGLoopbackSuggest(host, port string, err error, retry func(host, port string) string) string {
	var op *net.OpError
	if err == nil || !errors.As(err, &op) {
		return ""
	}
	return provePGLoopbackAt(host, port, classifyDialError(err), retry, loopbackRetryTimeout)
}

// PGLoopbackRemediation is loopbackRemediation for a PostgreSQL: what the
// probe knows and no more. Whether DBTrail runs in a container is not known,
// so the advice to use alt is conditional on it.
func PGLoopbackRemediation(typed, alt string) string {
	if typed == "" {
		typed = "the address you typed"
	}
	return "Nothing answered at " + typed + ", but a PostgreSQL server answered at " + alt + ".\n\n" +
		"If DBTrail runs in a container, localhost is the container itself, and that server is your machine. Use this as the host:\n\n" +
		"  " + strings.TrimSuffix(alt, portSuffix(alt)) + "\n\n" +
		"If DBTrail does not run in a container, that address belongs to another machine. Check the address of your own database instead."
}

// provePGLoopbackAt is proveLoopbackAt with a PostgreSQL's proof.
func provePGLoopbackAt(host, port, kind string, retry func(host, port string) string, read time.Duration) string {
	if retry == nil || !loopbackRetryAfter(kind) || !isLoopbackHost(host) {
		return ""
	}
	alt := retry(host, port)
	if alt == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), loopbackRetryTimeout)
	defer cancel()
	if pgAnswersAt(ctx, alt, read) {
		return alt
	}
	return ""
}

// pgAnswersAt connects to addr, sends an SSLRequest and nothing else, and
// reports whether the one byte that comes back is a PostgreSQL's answer to
// it: 'S' (it would do TLS) or 'N' (it would not). It closes right after,
// without the TLS handshake or a startup message.
func pgAnswersAt(ctx context.Context, addr string, read time.Duration) bool {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	defer conn.Close()
	dl := time.Now().Add(read)
	if c, ok := ctx.Deadline(); ok && c.Before(dl) {
		dl = c
	}
	_ = conn.SetDeadline(dl)
	if _, err := conn.Write(pgSSLRequestPacket); err != nil {
		return false
	}
	b := make([]byte, 1)
	if _, err := io.ReadFull(conn, b); err != nil {
		return false
	}
	if b[0] != 'S' && b[0] != 'N' {
		return false
	}
	// A PostgreSQL that answered waits for the client's next message (the
	// TLS handshake, the startup message) and says nothing more. A server
	// that speaks first, a MySQL among them, has sent more: its first byte
	// is a length, and 78 is an 'N'.
	_ = conn.SetReadDeadline(time.Now().Add(pgQuietAfterAnswer))
	n, err := conn.Read(b)
	var ne net.Error
	return n == 0 && errors.As(err, &ne) && ne.Timeout()
}

// pgQuietAfterAnswer is how long the probe listens after the answer for a
// byte a PostgreSQL would not send.
const pgQuietAfterAnswer = 200 * time.Millisecond
