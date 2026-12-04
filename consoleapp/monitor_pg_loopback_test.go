package consoleapp

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/doctor"
)

// The checks of a PostgreSQL not saved yet (the full form's Add server, and
// `server add` after its own look) carry the supervisor's loopback retry, as
// the MySQL checks do: a 127.0.0.1 nothing answers at, with a PostgreSQL at
// the retry address, is a loopback_in_container finding with the MySQL
// check's advice.
func TestMonitorDoctorUnsavedPGLoopback(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		head := make([]byte, 8)
		if _, err := io.ReadFull(c, head); err == nil {
			_, _ = c.Write([]byte("N"))
		}
		_, _ = io.ReadAll(c)
	}()
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(closed.Addr().String())
	closed.Close()

	var asked []string
	m := &monitorSupervisor{baseCtx: context.Background(), jobs: map[string]*monitorJob{},
		loopbackRetry: func(host, p string) string { asked = append(asked, host+":"+p); return l.Addr().String() }}
	e := console.ServerEntry{ID: "pg1", Name: "shop", Flavor: console.FlavorPostgres,
		SourceDSN: "postgres://dbtrail:pw@127.0.0.1:" + port + "/shop?sslmode=disable&connect_timeout=3"}
	r, err := m.DoctorUnsaved(context.Background(), e)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Checks) == 0 || r.Checks[0].Kind != doctor.KindLoopbackInContainer {
		t.Fatalf("checks %+v, want the connection check of kind %s first", r.Checks, doctor.KindLoopbackInContainer)
	}
	if !strings.Contains(r.Checks[0].Remediation, "a PostgreSQL server answered at "+l.Addr().String()) {
		t.Errorf("remediation %q", r.Checks[0].Remediation)
	}
	if len(asked) != 1 || asked[0] != "127.0.0.1:"+port {
		t.Errorf("the retry was asked for %v, want once for the DSN's address", asked)
	}
	if strings.Contains(r.Checks[0].Detail, "pw@") {
		t.Errorf("the detail carries the DSN's password: %q", r.Checks[0].Detail)
	}
}

// The console's checks ask for what was typed, and name no option of
// bintrail-pg.
func TestDoctorUnsavedPostgresNamesNoBintrailPGOption(t *testing.T) {
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := closed.Addr().String()
	closed.Close()
	m := &monitorSupervisor{baseCtx: context.Background(), jobs: map[string]*monitorJob{}, loopbackRetry: func(string, string) string { return "" }}
	r, err := m.DoctorUnsaved(context.Background(), console.ServerEntry{ID: "pg1", Name: "shop", Flavor: console.FlavorPostgres,
		SourceDSN: "postgres://dbtrail:pw@" + addr + "/shop?sslmode=disable&connect_timeout=3"})
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Checks[0].Remediation; !strings.HasPrefix(got, "Check the host and the port") {
		t.Errorf("remediation %q", got)
	}
}
