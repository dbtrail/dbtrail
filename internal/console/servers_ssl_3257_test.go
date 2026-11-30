package console

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/config"
)

// The API sets a MySQL or MariaDB source's TLS (#3257), which before only a
// hand edit of the registry did, and adds a source with its capture stopped.

func TestResolveSourceSSL(t *testing.T) {
	stored := ServerEntry{SSLMode: "verify-ca", SSLCA: "/etc/ca.pem", SSLCert: "/etc/c.pem", SSLKey: "/etc/k.pem"}
	for _, c := range []struct {
		name   string
		req    serverRequest
		old    ServerEntry
		flavor string
		want   config.SSL
		errHas string
	}{
		{name: "nothing sent on a create", flavor: FlavorMySQL},
		{name: "nothing sent on an edit keeps all", old: stored, flavor: FlavorMySQL, want: config.SSL{Mode: "verify-ca", CA: "/etc/ca.pem", Cert: "/etc/c.pem", Key: "/etc/k.pem"}},
		{name: "mode upper-case and spaced", req: serverRequest{SSLMode: strPtr("  REQUIRED ")}, flavor: FlavorMySQL, want: config.SSL{Mode: "required"}},
		{name: "mode only, the rest kept", req: serverRequest{SSLMode: strPtr("verify-identity")}, old: stored, flavor: FlavorMariaDB,
			want: config.SSL{Mode: "verify-identity", CA: "/etc/ca.pem", Cert: "/etc/c.pem", Key: "/etc/k.pem"}},
		{name: "empty clears", req: serverRequest{SSLMode: strPtr(""), SSLCA: strPtr(" ")}, old: stored, flavor: FlavorMySQL, want: config.SSL{Cert: "/etc/c.pem", Key: "/etc/k.pem"}},
		{name: "a path keeps its case and inner spaces", req: serverRequest{SSLCA: strPtr(" /etc/My CA.pem ")}, flavor: FlavorMySQL, want: config.SSL{CA: "/etc/My CA.pem"}},
		{name: "not a mode", req: serverRequest{SSLMode: strPtr("requird")}, flavor: FlavorMySQL, errHas: `ssl_mode "requird" is not a TLS mode`},
		{name: "a mode with a space inside", req: serverRequest{SSLMode: strPtr("verify ca")}, flavor: FlavorMySQL, errHas: "is not a TLS mode"},
		{name: "certificate without key", req: serverRequest{SSLCert: strPtr("/c.pem")}, flavor: FlavorMySQL, errHas: "set together"},
		{name: "key without certificate", req: serverRequest{SSLKey: strPtr("/k.pem")}, flavor: FlavorMySQL, errHas: "set together"},
		{name: "the stored key cleared alone", req: serverRequest{SSLKey: strPtr("")}, old: stored, flavor: FlavorMySQL, errHas: "set together"},
		{name: "PostgreSQL with a value", req: serverRequest{SSLMode: strPtr("required")}, flavor: FlavorPostgres, errHas: "PostgreSQL source sets its TLS in its URL"},
		{name: "PostgreSQL with empty values", req: serverRequest{SSLMode: strPtr(""), SSLCA: strPtr("")}, flavor: FlavorPostgres},
	} {
		got, err := resolveSourceSSL(c.req, c.old, c.flavor)
		if c.errHas != "" {
			if err == nil || !strings.Contains(err.Error(), c.errHas) {
				t.Errorf("%s: %v, want an error saying %q", c.name, err, c.errHas)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%s: %+v, %v; want %+v", c.name, got, err, c.want)
		}
	}
}

// TestCheckWithTLS: the checks run with the TLS the request sets, and the
// server is saved with it and lists it back.
func TestCheckWithTLS(t *testing.T) {
	srv, ctrl := newSupervisorServer(t)
	rec, body := doServersReq(t, srv, "POST", "/api/servers/check",
		`{"source_host":"db.example.com","source_user":"dbtrail","source_password":"Ab3-xyz","ssl_mode":"VERIFY-CA","ssl_ca":"/etc/ca.pem"}`)
	got := decodeCheck(t, body)
	if rec.Code != 200 || !got.OK || got.Server == nil {
		t.Fatalf("code=%d body=%s", rec.Code, body)
	}
	if len(ctrl.unsaved) != 1 || ctrl.unsaved[0].SourceSSL() != (config.SSL{Mode: "verify-ca", CA: "/etc/ca.pem"}) {
		t.Fatalf("the checks ran with %+v, want the request's TLS", ctrl.unsaved)
	}
	e, _ := srv.cm.reg.Get(got.Server.ID)
	if e.SSLMode != "verify-ca" || e.SSLCA != "/etc/ca.pem" {
		t.Errorf("saved %+v", e)
	}
	if got.Server.SSLMode != "verify-ca" || got.Server.SSLCA != "/etc/ca.pem" {
		t.Errorf("the answer lists %+v", got.Server)
	}
	_, list := doServersReq(t, srv, "GET", "/api/servers", "")
	if !strings.Contains(string(list), `"ssl_mode":"verify-ca"`) || !strings.Contains(string(list), `"ssl_ca":"/etc/ca.pem"`) {
		t.Errorf("GET /api/servers: %s", list)
	}
	if strings.Contains(string(list), "Ab3-xyz") {
		t.Error("the list holds the source password")
	}

	// A bad mode is refused before any check runs, and nothing is saved.
	rec, body = doServersReq(t, srv, "POST", "/api/servers/check",
		`{"source_host":"db2.example.com","source_user":"dbtrail","source_password":"Ab3-xyz","ssl_mode":"strict"}`)
	if rec.Code != 400 || !strings.Contains(string(body), "is not a TLS mode") || len(ctrl.unsaved) != 1 || srv.cm.reg.Len() != 1 {
		t.Errorf("a bad mode: code=%d body=%s checks=%d servers=%d", rec.Code, body, len(ctrl.unsaved), srv.cm.reg.Len())
	}
}

// TestEditTLS: an edit sets, keeps and clears the TLS fields; the edit form,
// which sends none, keeps them; a change while capture runs is refused.
func TestEditTLS(t *testing.T) {
	srv, ctrl := newSupervisorServer(t)
	_, body := doServersReq(t, srv, "POST", "/api/servers/check",
		`{"source_host":"db.example.com","source_user":"dbtrail","source_password":"Ab3-xyz","ssl_mode":"verify-ca","ssl_ca":"/etc/ca.pem","start":false}`)
	id := decodeCheck(t, body).Server.ID
	get := func() ServerEntry { e, _ := srv.cm.reg.Get(id); return e }

	if rec, body := doServersReq(t, srv, "PATCH", "/api/servers/"+id, `{"ssl_mode":"verify-identity"}`); rec.Code != 200 {
		t.Fatalf("PATCH ssl_mode: %d %s", rec.Code, body)
	}
	if e := get(); e.SSLMode != "verify-identity" || e.SSLCA != "/etc/ca.pem" {
		t.Errorf("PATCH ssl_mode alone: %+v, want the CA kept", e)
	}
	// The edit form's PUT names no TLS field.
	if rec, body := doServersReq(t, srv, "PUT", "/api/servers/"+id,
		`{"name":"db.example.com","source_host":"db.example.com","source_user":"dbtrail","schemas":"shop"}`); rec.Code != 200 {
		t.Fatalf("PUT: %d %s", rec.Code, body)
	}
	if e := get(); e.SSLMode != "verify-identity" || e.SSLCA != "/etc/ca.pem" || e.Schemas != "shop" {
		t.Errorf("a PUT with no TLS field: %+v, want the TLS kept", e)
	}
	if rec, body := doServersReq(t, srv, "PATCH", "/api/servers/"+id, `{"ssl_ca":""}`); rec.Code != 200 {
		t.Fatalf("PATCH ssl_ca empty: %d %s", rec.Code, body)
	}
	if e := get(); e.SSLCA != "" || e.SSLMode != "verify-identity" {
		t.Errorf("ssl_ca cleared: %+v", e)
	}
	if rec, body := doServersReq(t, srv, "PATCH", "/api/servers/"+id, `{"ssl_cert":"/c.pem"}`); rec.Code != 400 || !strings.Contains(string(body), "set together") {
		t.Errorf("a certificate without its key: %d %s", rec.Code, body)
	}

	// Capture running: a change is refused, the same values are not a change.
	ctrl.status = MonitorStatus{State: "running"}
	rec, body := doServersReq(t, srv, "PATCH", "/api/servers/"+id, `{"ssl_mode":"required"}`)
	if rec.Code != 409 || !strings.Contains(string(body), "stop monitoring before changing the TLS") {
		t.Errorf("a TLS change while capturing: %d %s, want 409", rec.Code, body)
	}
	if e := get(); e.SSLMode != "verify-identity" {
		t.Errorf("the refused change was saved: %+v", e)
	}
	if rec, body := doServersReq(t, srv, "PATCH", "/api/servers/"+id, `{"ssl_mode":"VERIFY-IDENTITY","schemas":"shop,billing"}`); rec.Code != 200 {
		t.Errorf("the stored mode again while capturing: %d %s, want it taken", rec.Code, body)
	}
	if e := get(); e.Schemas != "shop,billing" {
		t.Errorf("schemas %q", e.Schemas)
	}
}

// TestCheckStartFalse (#3257): with start false the checks run and the
// server is saved with its capture stopped, and nothing records that it is
// to run; monitor/start starts it later.
func TestCheckStartFalse(t *testing.T) {
	srv, ctrl := newSupervisorServer(t)
	rec, body := doServersReq(t, srv, "POST", "/api/servers/check",
		`{"source_host":"db.example.com","source_user":"dbtrail","source_password":"Ab3-xyz","start":false,"no_draft":true}`)
	got := decodeCheck(t, body)
	if rec.Code != 200 || !got.OK || got.Started || got.Server == nil || got.Monitor == nil || got.Monitor.State != "stopped" {
		t.Fatalf("code=%d body=%s; want ok, not started, the server and its stopped state", rec.Code, body)
	}
	if len(ctrl.unsaved) != 1 || len(ctrl.started) != 0 {
		t.Errorf("checks %d, starts %d; want 1 and 0", len(ctrl.unsaved), len(ctrl.started))
	}
	e, ok := srv.cm.reg.Get(got.Server.ID)
	if !ok || e.MonitorDesired || e.SourceDSN == "" || e.DSN == "" {
		t.Fatalf("saved %+v %v; want a server with its source and index, not marked to run", e, ok)
	}
	rec, body = doServersReq(t, srv, "POST", "/api/servers/"+e.ID+"/monitor/start", "")
	if rec.Code != 200 || len(ctrl.started) != 1 {
		t.Fatalf("monitor/start afterwards: %d %s, starts %d", rec.Code, body, len(ctrl.started))
	}
	if e, _ := srv.cm.reg.Get(e.ID); !e.MonitorDesired {
		t.Error("monitor/start did not record the intent")
	}

	// Failed checks save nothing, start false or not.
	ctrl.report = &DoctorReport{Failed: 1, Checks: []DoctorCheck{{Name: "binlog_format", Status: "fail"}}}
	_, body = doServersReq(t, srv, "POST", "/api/servers/check",
		`{"source_host":"db2.example.com","source_user":"dbtrail","source_password":"Ab3-xyz","start":false}`)
	if got := decodeCheck(t, body); got.OK || got.Server != nil || srv.cm.reg.Len() != 1 {
		t.Errorf("failed checks with start false: %s, servers %d", body, srv.cm.reg.Len())
	}
	ctrl.report = nil

	// Explicitly true is today's add.
	_, body = doServersReq(t, srv, "POST", "/api/servers/check",
		`{"source_host":"db3.example.com","source_user":"dbtrail","source_password":"Ab3-xyz","start":true}`)
	if got := decodeCheck(t, body); !got.Started || len(ctrl.started) != 2 {
		t.Errorf("start true: %s, starts %d", body, len(ctrl.started))
	}
	// Not a boolean.
	rec, body = doServersReq(t, srv, "POST", "/api/servers/check",
		`{"source_host":"db4.example.com","source_user":"dbtrail","source_password":"Ab3-xyz","start":"no"}`)
	if rec.Code != 400 || srv.cm.reg.Len() != 2 {
		t.Errorf(`start "no": %d %s, servers %d`, rec.Code, body, srv.cm.reg.Len())
	}
}

// TestForwardChangedTLS: a MySQL server's routed connections are closed when
// its source TLS changes, as when its account does; an unchanged one, and
// the empty mode against its default, are not a change.
func TestForwardChangedTLS(t *testing.T) {
	base := ServerEntry{SourceDSN: "repl:cap@tcp(db:3306)/", RouteDSN: "app:pw@tcp(db:3306)/"}
	tls := base
	tls.SSLMode = "verify-identity"
	def := base
	def.SSLMode = "preferred"
	for _, c := range []struct {
		name      string
		old, next ServerEntry
		want      bool
	}{
		{"unchanged", base, base, false},
		{"empty mode and its default", base, def, false},
		{"mode changed", base, tls, true},
		{"mode taken back", tls, base, true},
	} {
		if got := forwardChanged(c.old, c.next); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	var dto serverDTO
	raw, _ := json.Marshal(serverDTO{})
	if err := json.Unmarshal(raw, &dto); err != nil || strings.Contains(string(raw), "ssl_") {
		t.Errorf("an entry with no TLS saved lists ssl fields: %s", raw)
	}
}
