package console

import (
	"context"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/doctor"
)

// POST /api/servers/identify-postgres: the PostgreSQL sibling of the MySQL
// route, behind the same tier, refusals and spacing, with a throttle of its
// own and PostgreSQL's port for one left out.

type identifyPGStub struct {
	identifyStub
	hosts, ports []string
}

func (s *identifyPGStub) probe(ctx context.Context, host, port string) (doctor.Identification, error) {
	s.hosts, s.ports = append(s.hosts, host), append(s.ports, port)
	res, err := s.identifyStub.probe(ctx, host, port)
	res.Addr, _ = doctor.TargetAddrPG(host, port)
	return res, err
}

func newIdentifyPGServer(t *testing.T, stub *identifyPGStub) (*Server, *time.Time) {
	t.Helper()
	srv, _ := newSupervisorServer(t)
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	srv.identifyPGFn = stub.probe
	srv.identifyPG.now = func() time.Time { return now }
	srv.identify.now = func() time.Time { return now }
	return srv, &now
}

func TestIdentifyPGSuggestsTheContainerHost(t *testing.T) {
	stub := &identifyPGStub{identifyStub: identifyStub{res: doctor.Identification{Kind: doctor.KindLoopbackInContainer, Suggest: "host.docker.internal:5432"}}}
	srv, _ := newIdentifyPGServer(t, stub)
	rec, body := doServersReq(t, srv, "POST", "/api/servers/identify-postgres", `{"source_host":"127.0.0.1","source_port":"5432"}`)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, body)
	}
	got := decodeIdentify(t, body)
	if got.Kind != doctor.KindLoopbackInContainer || got.Suggest != "host.docker.internal:5432" || got.Addr != "127.0.0.1:5432" {
		t.Errorf("got %+v", got)
	}
	if len(stub.hosts) != 1 || stub.hosts[0] != "127.0.0.1" || stub.ports[0] != "5432" {
		t.Errorf("probed %v %v, want the address as typed", stub.hosts, stub.ports)
	}
}

// A port left out is PostgreSQL's in the key too: "db" and "db:5432" are one
// address, "db:3306" another.
func TestIdentifyPGSpacesOutProbesPerAddress(t *testing.T) {
	stub := &identifyPGStub{}
	srv, now := newIdentifyPGServer(t, stub)
	for i, body := range []string{`{"source_host":"db.example.com"}`, `{"source_host":"DB.Example.com.","source_port":"5432"}`, `{"source_host":"db.example.com:5432"}`} {
		rec, out := doServersReq(t, srv, "POST", "/api/servers/identify-postgres", body)
		if rec.Code != 200 {
			t.Fatalf("call %d: code=%d body=%s", i, rec.Code, out)
		}
		if got := decodeIdentify(t, out); got.Cached != (i > 0) {
			t.Errorf("call %d: cached=%v", i, got.Cached)
		}
	}
	if n := stub.calls.Load(); n != 1 {
		t.Errorf("probed %d times within the interval, want 1", n)
	}
	doServersReq(t, srv, "POST", "/api/servers/identify-postgres", `{"source_host":"db.example.com","source_port":"3306"}`)
	if n := stub.calls.Load(); n != 2 {
		t.Errorf("another port probed %d times in total, want 2", n)
	}
	*now = now.Add(identifyMinInterval)
	_, out := doServersReq(t, srv, "POST", "/api/servers/identify-postgres", `{"source_host":"db.example.com"}`)
	if got := decodeIdentify(t, out); got.Cached || stub.calls.Load() != 3 {
		t.Errorf("after the interval: cached=%v calls=%d, want a fresh probe", got.Cached, stub.calls.Load())
	}
}

// One address probed as a MySQL and then as a PostgreSQL gets two probes: the
// MySQL route's answer (no greeting, port closed) is not the PostgreSQL one.
func TestIdentifyPGDoesNotShareTheMySQLAnswers(t *testing.T) {
	my := &identifyStub{res: doctor.Identification{Kind: doctor.KindPortClosed}}
	pg := &identifyPGStub{identifyStub: identifyStub{res: doctor.Identification{Kind: doctor.KindLoopbackInContainer, Suggest: "host.docker.internal:5432"}}}
	srv, _ := newIdentifyPGServer(t, pg)
	srv.identifyFn = my.probe
	body := `{"source_host":"127.0.0.1","source_port":"5432"}`
	_, out := doServersReq(t, srv, "POST", "/api/servers/identify", body)
	if got := decodeIdentify(t, out); got.Kind != doctor.KindPortClosed {
		t.Fatalf("MySQL route: %+v", got)
	}
	_, out = doServersReq(t, srv, "POST", "/api/servers/identify-postgres", body)
	if got := decodeIdentify(t, out); got.Kind != doctor.KindLoopbackInContainer || got.Cached {
		t.Errorf("PostgreSQL route after the MySQL one: %+v, want its own probe", got)
	}
	if my.calls.Load() != 1 || pg.calls.Load() != 1 {
		t.Errorf("probes: mysql %d, postgres %d; want one each", my.calls.Load(), pg.calls.Load())
	}
}

func TestIdentifyPGRefusesAnInvalidAddressWithoutProbing(t *testing.T) {
	stub := &identifyPGStub{}
	srv, _ := newIdentifyPGServer(t, stub)
	for _, body := range []string{`{"source_host":""}`, `{"source_host":"   "}`, `{"source_host":"db","source_port":"99999"}`, `{"source_host":"a b"}`,
		`{"source_host":"127.0.0.1:5432","source_port":"5433"}`, `not json`} {
		if rec, out := doServersReq(t, srv, "POST", "/api/servers/identify-postgres", body); rec.Code != 400 {
			t.Errorf("%s: code=%d body=%s, want 400", body, rec.Code, out)
		}
	}
	if n := stub.calls.Load(); n != 0 {
		t.Errorf("an invalid address was probed %d times", n)
	}
}

func TestIdentifyPGRefusesOnAConsoleThatCannotCapture(t *testing.T) {
	srv := newRegistryServer(t) // no MonitorCtrl
	stub := &identifyPGStub{}
	srv.identifyPGFn = stub.probe
	if rec, body := doServersReq(t, srv, "POST", "/api/servers/identify-postgres", `{"source_host":"127.0.0.1"}`); rec.Code != 403 {
		t.Errorf("code=%d body=%s, want 403", rec.Code, body)
	}
	if stub.calls.Load() != 0 {
		t.Error("a console that cannot capture probed anyway")
	}
}

func TestIdentifyPGIsWriteTier(t *testing.T) {
	perm, ok := permForRoute("POST", "/api/servers/identify-postgres")
	if !ok || perm != ext.PermServersWrite {
		t.Errorf("POST /api/servers/identify-postgres is %q (classified %v), want %q", perm, ok, ext.PermServersWrite)
	}
}
