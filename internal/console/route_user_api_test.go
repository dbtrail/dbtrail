package console

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/config"
)

// addedWithSchemas adds a server through the Connect step, with a schema
// filter, and returns its id.
func addedWithSchemas(t *testing.T, srv *Server) string {
	t.Helper()
	rec, body := doServersReq(t, srv, "POST", "/api/servers/check",
		`{"name":"shop","source_host":"db.example.com","source_user":"dbtrail","source_password":"Ab3-xyz","schemas":"shop,billing"}`)
	got := decodeCheck(t, body)
	if rec.Code != 200 || !got.OK || got.Server == nil {
		t.Fatalf("add: code=%d body=%s", rec.Code, body)
	}
	return got.Server.ID
}

func entryJSON(t *testing.T, e ServerEntry) string {
	t.Helper()
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func entryOf(t *testing.T, srv *Server, id string) ServerEntry {
	t.Helper()
	e, ok := srv.cm.reg.Get(id)
	if !ok {
		t.Fatalf("server %s is gone", id)
	}
	return e
}

// The point of the route: it changes the forwarding account and leaves every
// other field of the server as it was.
func TestRouteUserPutChangesOnlyTheForwardingAccount(t *testing.T) {
	srv, _ := newSupervisorServer(t)
	id := addedWithSchemas(t, srv)
	before := entryOf(t, srv, id)

	rec, body := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/route", `{"user":"shop_fwd","password":"Fw9-abc"}`)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, body)
	}
	var dto serverDTO
	if err := json.Unmarshal(body, &dto); err != nil {
		t.Fatal(err)
	}
	if !dto.HasRoute || dto.RouteUser != "shop_fwd" {
		t.Errorf("answer: has_route=%v route_user=%q", dto.HasRoute, dto.RouteUser)
	}
	if strings.Contains(string(body), "Fw9-abc") {
		t.Errorf("the answer carries the password: %s", body)
	}
	after := entryOf(t, srv, id)
	if !strings.Contains(after.RouteDSN, "shop_fwd:Fw9-abc@") || !strings.Contains(after.RouteDSN, "db.example.com") {
		t.Errorf("stored forwarding account = %q", after.RouteDSN)
	}
	want := before
	want.RouteDSN = after.RouteDSN
	if a, b := entryJSON(t, after), entryJSON(t, want); a != b {
		t.Errorf("something other than the forwarding account changed:\n got %s\nwant %s", a, b)
	}
	if after.Schemas != "shop,billing" {
		t.Errorf("schemas = %q", after.Schemas)
	}
}

// The control, and the reason the route exists: the edit form's route
// replaces the entry, so the same change sent there with nothing else clears
// the schema filter. If this ever stops being true the comment on
// route_user_api.go is out of date, not this test.
func TestServersPutWithOnlyTheForwardingAccountClearsTheSchemaFilter(t *testing.T) {
	srv, _ := newSupervisorServer(t)
	id := addedWithSchemas(t, srv)
	rec, body := doServersReq(t, srv, "PUT", "/api/servers/"+id, `{"name":"shop","route_user":"shop_fwd","route_password":"Fw9-abc"}`)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, body)
	}
	if got := entryOf(t, srv, id).Schemas; got != "" {
		t.Errorf("schemas = %q: the edit route now keeps what it is not sent", got)
	}
}

func TestRouteUserPasswordAloneAndUserAlone(t *testing.T) {
	srv, _ := newSupervisorServer(t)
	id := addedWithSchemas(t, srv)
	put := func(body string) (int, string) {
		rec, b := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/route", body)
		return rec.Code, string(b)
	}
	// A password with no account stored has nothing to be the password of,
	// and a new name with no password must not be saved with none.
	if code, b := put(`{"password":"Fw9-abc"}`); code != 400 {
		t.Errorf("password alone, no account: code=%d %s", code, b)
	}
	if code, b := put(`{"user":"shop_fwd"}`); code != 400 {
		t.Errorf("new user with no password: code=%d %s", code, b)
	}
	if got := entryOf(t, srv, id).RouteDSN; got != "" {
		t.Fatalf("a refused request saved %q", got)
	}
	if code, b := put(`{"user":"shop_fwd","password":"Fw9-abc"}`); code != 200 {
		t.Fatalf("code=%d %s", code, b)
	}
	// Now a password alone replaces that account's password, and the same
	// user alone keeps it.
	if code, b := put(`{"password":"New-pw1"}`); code != 200 {
		t.Fatalf("password alone: code=%d %s", code, b)
	}
	if got := entryOf(t, srv, id).RouteDSN; !strings.Contains(got, "shop_fwd:New-pw1@") {
		t.Errorf("after a new password: %q", got)
	}
	if code, b := put(`{"user":"shop_fwd"}`); code != 200 {
		t.Fatalf("same user alone: code=%d %s", code, b)
	}
	if got := entryOf(t, srv, id).RouteDSN; !strings.Contains(got, "shop_fwd:New-pw1@") {
		t.Errorf("the same user alone changed the password: %q", got)
	}
}

func TestRouteUserDelete(t *testing.T) {
	srv, _ := newSupervisorServer(t)
	id := addedWithSchemas(t, srv)
	doServersReq(t, srv, "PUT", "/api/servers/"+id+"/route", `{"user":"shop_fwd","password":"Fw9-abc"}`)
	rec, body := doServersReq(t, srv, "DELETE", "/api/servers/"+id+"/route", "")
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, body)
	}
	e := entryOf(t, srv, id)
	if e.RouteDSN != "" || e.Schemas != "shop,billing" {
		t.Errorf("after the delete: route=%q schemas=%q", e.RouteDSN, e.Schemas)
	}
	// Removing what is not there is not an error.
	if rec, body := doServersReq(t, srv, "DELETE", "/api/servers/"+id+"/route", ""); rec.Code != 200 {
		t.Errorf("second delete: code=%d body=%s", rec.Code, body)
	}
}

func TestRouteUserRefusals(t *testing.T) {
	srv, _ := newSupervisorServer(t)
	id := addedWithSchemas(t, srv)
	for name, c := range map[string]struct {
		method, path, body string
		want               int
	}{
		"nothing sent":            {"PUT", "/api/servers/" + id + "/route", `{}`, 400},
		"empty user":              {"PUT", "/api/servers/" + id + "/route", `{"user":"  ","password":"x"}`, 400},
		"empty password":          {"PUT", "/api/servers/" + id + "/route", `{"user":"u","password":""}`, 400},
		"a field it does not own": {"PUT", "/api/servers/" + id + "/route", `{"user":"u","password":"p","schemas":"x"}`, 400},
		"not JSON":                {"PUT", "/api/servers/" + id + "/route", `user=u`, 400},
		"two values":              {"PUT", "/api/servers/" + id + "/route", `{"user":"u","password":"p"}{}`, 400},
		"unknown server":          {"PUT", "/api/servers/nope/route", `{"user":"u","password":"p"}`, 404},
		"unknown server, delete":  {"DELETE", "/api/servers/nope/route", ``, 404},
		"the command-line server": {"PUT", "/api/servers/" + bootServerID + "/route", `{"user":"u","password":"p"}`, 409},
	} {
		rec, body := doServersReq(t, srv, c.method, c.path, c.body)
		if rec.Code != c.want {
			t.Errorf("%s: code=%d, want %d: %s", name, rec.Code, c.want, body)
		}
	}
	if got := entryOf(t, srv, id); got.RouteDSN != "" || got.Schemas != "shop,billing" {
		t.Errorf("a refused request changed the server: route=%q schemas=%q", got.RouteDSN, got.Schemas)
	}
}

// routeProbeStub is Config.RouteAccountProbe for these tests: it keeps what it
// was asked with and answers err.
type routeProbeStub struct {
	err    error
	dsns   []string
	ssl    []config.SSL
	during func()
}

func (p *routeProbeStub) probe(_ context.Context, dsn string, ssl config.SSL, _ time.Duration) error {
	p.dsns, p.ssl = append(p.dsns, dsn), append(p.ssl, ssl)
	if p.during != nil {
		p.during()
	}
	return p.err
}

// The login is tried before the account is saved: the port finds a user that
// does not exist only when its first client connects.
func TestRouteUserPutTriesTheLogin(t *testing.T) {
	srv, _ := newSupervisorServer(t)
	p := &routeProbeStub{err: errors.New("Error 1045 (28000): Access denied for user 'shop_fwd'@'10.0.0.5' (using password: YES) [shop_fwd:Fw9-abc@tcp(db.example.com:3306)/]")}
	srv.routeAccountProbe = p.probe
	id := addedWithSchemas(t, srv)
	e := entryOf(t, srv, id)
	e.SSLMode = "required"
	if err := srv.cm.reg.Update(e); err != nil {
		t.Fatal(err)
	}
	put := func(body string) (int, string) {
		t.Helper()
		rec, b := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/route", body)
		return rec.Code, string(b)
	}
	const good = `{"user":"shop_fwd","password":"Fw9-abc"}`

	code, b := put(good)
	if code != 400 || !strings.Contains(b, "could not log in as shop_fwd to db.example.com") || !strings.Contains(b, "Access denied") || !strings.Contains(b, "from the machine this process runs on") || !strings.Contains(b, "save it in the web interface") {
		t.Fatalf("a login that fails: %d %s", code, b)
	}
	if strings.Contains(b, "Fw9-abc") {
		t.Fatalf("the answer carries the password: %s", b)
	}
	t.Log(b)
	if got := entryOf(t, srv, id).RouteDSN; got != "" {
		t.Fatalf("a login that fails was saved: %q", got)
	}
	if len(p.dsns) != 1 || !strings.Contains(p.dsns[0], "shop_fwd:Fw9-abc@tcp(db.example.com:3306)") || p.ssl[0].Mode != "required" {
		t.Fatalf("tried with %q %+v, want the source's address and TLS", p.dsns, p.ssl)
	}

	// Again, once it is fixed.
	p.err = nil
	if code, b = put(good); code != 200 || strings.Contains(b, "route_not_tried") {
		t.Fatalf("the retry: %d %s", code, b)
	}
	saved := entryOf(t, srv, id).RouteDSN
	if saved != p.dsns[1] {
		t.Errorf("saved %q, tried %q", saved, p.dsns[1])
	}
	// The same account again, fixed on the source: what the page said of its
	// refused login is over.
	srv.routing.setAccountRefused(id, "access denied")
	if code, b = put(good); code != 200 {
		t.Fatalf("the same account again: %d %s", code, b)
	}
	srv.routing.mu.Lock()
	refused := srv.routing.accountRefused[id]
	srv.routing.mu.Unlock()
	if refused != "" {
		t.Errorf("still said to be refused: %q", refused)
	}

	// A bad one over a good one keeps the good one.
	p.err = errors.New("access denied")
	if code, _ = put(`{"user":"other","password":"x"}`); code != 400 || entryOf(t, srv, id).RouteDSN != saved {
		t.Errorf("a refused change: %d, stored %q", code, entryOf(t, srv, id).RouteDSN)
	}
	// Removing it asks nothing.
	n := len(p.dsns)
	if rec, b := doServersReq(t, srv, "DELETE", "/api/servers/"+id+"/route", ""); rec.Code != 200 || len(p.dsns) != n {
		t.Errorf("delete: %d %s, tried %d times", rec.Code, b, len(p.dsns)-n)
	}
	// Nor is the capture account opened in the port's name.
	if code, b = put(`{"user":"dbtrail","password":"Ab3-xyz"}`); len(p.dsns) != n {
		t.Errorf("the capture account was tried: %d %s", code, b)
	}
}

// The server's address or TLS changed while the login was being tried: what
// was tried is not what would be saved.
func TestRouteUserPutWhileTheServerChanges(t *testing.T) {
	for name, change := range map[string]func(*ServerEntry){
		"address": func(e *ServerEntry) {
			e.SourceDSN = strings.Replace(e.SourceDSN, "db.example.com", "db2.example.com", 1)
		},
		"TLS": func(e *ServerEntry) { e.SSLMode = "required" },
	} {
		t.Run(name, func(t *testing.T) {
			srv, _ := newSupervisorServer(t)
			p := &routeProbeStub{}
			srv.routeAccountProbe = p.probe
			id := addedWithSchemas(t, srv)
			p.during = func() {
				e := entryOf(t, srv, id) // the registry's lock is free while it is tried
				change(&e)
				if err := srv.cm.reg.Update(e); err != nil {
					t.Error(err)
				}
			}
			rec, b := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/route", `{"user":"shop_fwd","password":"Fw9-abc"}`)
			if rec.Code != 409 || !strings.Contains(string(b), "try again") || entryOf(t, srv, id).RouteDSN != "" {
				t.Fatalf("%d %s, stored %q", rec.Code, b, entryOf(t, srv, id).RouteDSN)
			}
			p.during = nil
			if rec, b := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/route", `{"user":"shop_fwd","password":"Fw9-abc"}`); rec.Code != 200 {
				t.Errorf("again: %d %s", rec.Code, b)
			}
		})
	}
}

// A process with no port to forward from cannot try it: saved, and said.
func TestRouteUserPutNotTried(t *testing.T) {
	srv, _ := newSupervisorServer(t)
	id := addedWithSchemas(t, srv)
	rec, b := doServersReq(t, srv, "PUT", "/api/servers/"+id+"/route", `{"user":"shop_fwd","password":"Fw9-abc"}`)
	if rec.Code != 200 || !strings.Contains(string(b), "route_not_tried") {
		t.Fatalf("%d %s", rec.Code, b)
	}
	if rec, b := doServersReq(t, srv, "DELETE", "/api/servers/"+id+"/route", ""); strings.Contains(string(b), "route_not_tried") {
		t.Errorf("delete: %d %s", rec.Code, b)
	}
}

// A PostgreSQL's account is saved as before: no MySQL login is tried.
func TestRouteUserPutPostgresIsNotTried(t *testing.T) {
	srv, _ := newSupervisorServer(t)
	p := &routeProbeStub{err: errors.New("a MySQL login to a PostgreSQL")}
	srv.routeAccountProbe = p.probe
	e, err := srv.cm.reg.Add(ServerEntry{Name: "pg", Flavor: FlavorPostgres, SourceDSN: "postgres://dbtrail:Ab3-xyz@pg1:5432/shop", DSN: "u:p@tcp(127.0.0.1:1)/db"})
	if err != nil {
		t.Fatal(err)
	}
	rec, b := doServersReq(t, srv, "PUT", "/api/servers/"+e.ID+"/route", `{"user":"app_ro","password":"Fw9-abc"}`)
	if rec.Code != 200 || len(p.dsns) != 0 || strings.Contains(string(b), "route_not_tried") {
		t.Fatalf("%d %s, tried %d", rec.Code, b, len(p.dsns))
	}
}
