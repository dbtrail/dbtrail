package pgshim

import (
	"crypto/tls"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A password message past maxPasswordMessage, from a client nobody has
// authenticated yet, ends the connection before the host is handed anything.
func TestAdminLogin_oversizedPasswordIsRefused(t *testing.T) {
	_, cfg := testCertConfig(t, testutil.TestCertOptions{})
	f := &adminFake{}
	addr := adminPort(t, f, cfg, nil)
	var conn net.Conn = rawStart(t, addr)
	if b := request(t, conn, sslRequestCode); b != 'S' {
		t.Fatalf("SSLRequest answered %q", b)
	}
	tc := tls.Client(conn, &tls.Config{InsecureSkipVerify: true})
	if err := tc.Handshake(); err != nil {
		t.Fatal(err)
	}
	fe := pgproto3.NewFrontend(tc, tc)
	fe.Send(&pgproto3.StartupMessage{ProtocolVersion: pgproto3.ProtocolVersionNumber,
		Parameters: map[string]string{"user": "console", "database": "postgres"}})
	if err := fe.Flush(); err != nil {
		t.Fatal(err)
	}
	msg, err := fe.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := msg.(*pgproto3.AuthenticationCleartextPassword); !ok {
		t.Fatalf("first answer %#v, want AuthenticationCleartextPassword", msg)
	}
	fe.Send(&pgproto3.PasswordMessage{Password: strings.Repeat("x", maxPasswordMessage+1)})
	_ = fe.Flush()
	_ = tc.SetReadDeadline(time.Now().Add(10 * time.Second))
	for {
		msg, err := fe.Receive()
		if err != nil {
			break // the connection was ended
		}
		if _, ok := msg.(*pgproto3.AuthenticationOk); ok {
			t.Fatal("an oversized password logged in")
		}
	}
	if pw, _ := f.got(); len(pw) != 0 {
		t.Fatalf("the host was handed %d passwords; an oversized one must not reach it", len(pw))
	}
}

// A text of comments only is answered as an empty query on a connection with
// no copy (the monitor's, the admin's), and left alone on a server's: that
// one keeps what it did.
func TestEmptyQuery_commentsOnlyOnConnectionsWithNoCopy(t *testing.T) {
	for _, tc := range []struct {
		bound *Binding
		q     string
		empty bool
		why   string
	}{
		{&Binding{Admin: true}, "/* ping */", true, "the admin's connection"},
		{&Binding{Monitor: true}, "-- ping", true, "the monitor's connection"},
		{&Binding{}, "/* ping */", false, "a server's connection"},
		{&Binding{}, "-- ping", false, "a server's connection, line comment"},
		{nil, "/* ping */", false, "a port with no login of its own"},
		{&Binding{}, " ; ", true, "blanks and semicolons, on any"},
		{&Binding{Admin: true}, "/* unclosed", false, "an unclosed comment"},
		{&Binding{Admin: true}, "/* x */ SELECT 1", false, "a statement after a comment"},
	} {
		s := &session{bound: tc.bound}
		if got := s.emptyQuery(tc.q); got != tc.empty {
			t.Errorf("%s, %q: empty %v, want %v", tc.why, tc.q, got, tc.empty)
		}
	}
}
