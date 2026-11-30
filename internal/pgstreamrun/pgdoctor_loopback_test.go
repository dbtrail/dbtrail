package pgstreamrun

import (
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/doctor"
)

// The console's PostgreSQL checks (the full form's Add server, `server add`
// after its own look) on a 127.0.0.1 that a DBTrail in a container cannot
// reach: when a PostgreSQL answers at the container host's address, the
// failed connection says so with the MySQL check's words, and the address is
// suggested, not used. Without the retry (bintrail-pg doctor), as before.

// pgAnswering accepts one connection, answers its first 8 bytes with 'N' and
// records everything the client sends until it closes.
func pgAnswering(t *testing.T) (addr string, received func() []byte) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	done := make(chan []byte, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			done <- nil
			return
		}
		defer c.Close()
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		head := make([]byte, 8)
		n, _ := io.ReadFull(c, head)
		if n == 8 {
			_, _ = c.Write([]byte("N"))
		}
		rest, _ := io.ReadAll(c)
		done <- append(head[:n], rest...)
	}()
	return l.Addr().String(), func() []byte {
		select {
		case b := <-done:
			return b
		case <-time.After(6 * time.Second):
			t.Fatal("the listener never saw the connection close")
			return nil
		}
	}
}

func closedLoopbackPort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(l.Addr().String())
	l.Close()
	return port
}

func TestBuildPGReport_loopbackInAContainer(t *testing.T) {
	alt, received := pgAnswering(t)
	port := closedLoopbackPort(t)
	var asked []string
	r := BuildPGReport(context.Background(), PGDoctorConfig{
		QueryDSN: "postgres://dbtrail:S3cret-Pass@127.0.0.1:" + port + "/shop?sslmode=disable&connect_timeout=3",
		LoopbackRetry: func(host, p string) string {
			asked = append(asked, host+" "+p)
			return alt
		},
	})
	if len(r.Checks) != 1 {
		t.Fatalf("checks = %+v, want the connection alone", r.Checks)
	}
	c := r.Checks[0]
	t.Logf("detail: %s\nremediation:\n%s", c.Detail, c.Remediation)
	if c.Status != doctor.StatusFail || c.Kind != doctor.KindLoopbackInContainer {
		t.Fatalf("got %+v, want a failed connection of kind %s", c, doctor.KindLoopbackInContainer)
	}
	if len(asked) != 1 || asked[0] != "127.0.0.1 "+port {
		t.Errorf("the retry was asked for %v, want once for 127.0.0.1 %s", asked, port)
	}
	for _, want := range []string{
		"Nothing answered at 127.0.0.1:" + port + ", but a PostgreSQL server answered at " + alt + ".",
		"If DBTrail runs in a container, localhost is the container itself",
	} {
		if !strings.Contains(c.Remediation, want) {
			t.Errorf("remediation lacks %q:\n%s", want, c.Remediation)
		}
	}
	if !strings.Contains(c.Detail, "a PostgreSQL server answered at "+alt+" instead") {
		t.Errorf("detail %q does not name the address that answered", c.Detail)
	}
	// The retry address is a name nobody typed: the SSLRequest only, never
	// the user, the password or the database.
	b := received()
	if !bytes.Equal(b, []byte{0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f}) {
		t.Errorf("the retry address was sent %q, want only the SSLRequest", b)
	}
	for _, secret := range []string{"S3cret", "dbtrail", "shop"} {
		if bytes.Contains(b, []byte(secret)) {
			t.Errorf("the retry address was sent %q", secret)
		}
	}
}

// bintrail-pg doctor passes no retry: the plain failure, word for word.
func TestBuildPGReport_noRetryIsTheOldFailure(t *testing.T) {
	r := BuildPGReport(context.Background(), PGDoctorConfig{
		QueryDSN: "postgres://u:p@127.0.0.1:" + closedLoopbackPort(t) + "/db?sslmode=disable&connect_timeout=3",
	})
	c := r.Checks[0]
	if c.Kind != "" || c.Remediation != "Check --query-dsn (or BINTRAIL_PG_QUERY_DSN) is reachable and the credentials are valid." {
		t.Errorf("got %+v, want the plain failure", c)
	}
}

// A host that is not this machine is never retried, and a retry where
// nothing answers leaves the plain failure.
func TestBuildPGReport_noLoopbackFinding(t *testing.T) {
	closed := closedLoopbackPort(t)
	for name, tc := range map[string]struct {
		dsn   string
		retry string
		calls int
	}{
		"a remote host":              {"postgres://u:p@nothing.invalid:5432/db?sslmode=disable&connect_timeout=3", "127.0.0.1:1", 0},
		"nothing at the retry":       {"postgres://u:p@127.0.0.1:" + closed + "/db?sslmode=disable&connect_timeout=3", "127.0.0.1:" + closed, 1},
		"a retry that won't resolve": {"postgres://u:p@localhost:" + closed + "/db?sslmode=disable&connect_timeout=3", "nothing.invalid:5432", 1},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			r := BuildPGReport(context.Background(), PGDoctorConfig{QueryDSN: tc.dsn,
				LoopbackRetry: func(string, string) string { calls++; return tc.retry }})
			c := r.Checks[0]
			if c.Kind == doctor.KindLoopbackInContainer || strings.Contains(c.Remediation, "container") {
				t.Errorf("got %+v, want no loopback finding", c)
			}
			if calls > tc.calls {
				t.Errorf("the retry was asked for %d times, want at most %d", calls, tc.calls)
			}
		})
	}
}
