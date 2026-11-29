package consoleapp

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
)

// `server add --flavor postgres -h 127.0.0.1` for a DBTrail in a container:
// the daemon says where a PostgreSQL does answer, and the command uses it
// and says so, as the MySQL path does (TestServerAddLoopbackInContainerUsesTheSuggestion).

func pgAddIn(host, port string) addInput {
	return addInput{Host: host, Port: port, User: "dbtrail", Password: "s3cret#1", Name: "shop", Flavor: "postgres",
		Database: "shopdb", Slot: "bintrail_shopdb", Publication: "bintrail_pub"}
}

func pgCheckOK(d *fakeDaemon) {
	d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "shop", "started": true, "doctor": passReport()})
}

func TestServerAddPGLoopbackInContainerUsesTheSuggestion(t *testing.T) {
	for _, tc := range []struct{ host, port, suggest string }{
		{"127.0.0.1", "5432", "host.docker.internal:5432"},
		{"localhost", "5432", "host.docker.internal:5432"},
		{"::1", "5432", "host.docker.internal:5432"},
		{"127.0.0.2", "5432", "host.docker.internal:5432"},
		{"127.0.0.1", "6432", "host.docker.internal:6432"},
	} {
		t.Run(tc.host+":"+tc.port, func(t *testing.T) {
			d, c := newFakeDaemon(t)
			d.on("POST /api/servers/identify-postgres", 200, map[string]any{"addr": tc.host + ":" + tc.port, "kind": "loopback_in_container", "suggest": tc.suggest})
			pgCheckOK(d)
			var out bytes.Buffer
			if err := runServerAdd(context.Background(), c, pgAddIn(tc.host, tc.port), false, &out); err != nil {
				t.Fatalf("err = %v\n%s", err, out.String())
			}
			t.Logf("what the command printed:\n%s", out.String())
			if got := d.bodies["POST /api/servers/identify-postgres"]; got["source_host"] != tc.host || got["source_port"] != tc.port {
				t.Errorf("identify body = %v, want the address as typed", got)
			}
			body := d.bodies["POST /api/servers/check"]
			if body["source_host"] != "host.docker.internal" || body["source_port"] != tc.port || body["flavor"] != "postgres" {
				t.Errorf("check body = %v, want host.docker.internal:%s as a postgres", body, tc.port)
			}
			want := "DBTrail runs in a container, where " + tc.host + " is the container itself. A database answers at " + tc.suggest + ": using that.\n"
			if !strings.Contains(out.String(), want) {
				t.Errorf("output lacks %q:\n%s", want, out.String())
			}
			if !strings.Contains(out.String(), "Checking host.docker.internal:"+tc.port+" as dbtrail") {
				t.Errorf("the check does not name the new address:\n%s", out.String())
			}
			if strings.Contains(out.String(), "s3cret") {
				t.Errorf("the password was printed:\n%s", out.String())
			}
		})
	}
}

// A remote host is never asked about: the check alone, as before.
func TestServerAddPGRemoteHostAsksNothing(t *testing.T) {
	for _, host := range []string{"pg1", "db.example.com", "10.0.0.5", "localhost.example.com"} {
		d, c := newFakeDaemon(t)
		pgCheckOK(d)
		if err := runServerAdd(context.Background(), c, pgAddIn(host, "5432"), false, io.Discard); err != nil {
			t.Fatalf("%s: %v", host, err)
		}
		if len(d.calls) != 1 || d.calls[0] != "POST /api/servers/check" {
			t.Errorf("%s: calls = %v, want the check alone", host, d.calls)
		}
		if h := d.bodies["POST /api/servers/check"]["source_host"]; h != host {
			t.Errorf("%s: source_host = %v", host, h)
		}
	}
}

// A loopback the daemon finds no reason to move (it answers: DBTrail is not
// in a container, or nothing answers at the container host either): kept.
func TestServerAddPGLoopbackKeptWithoutASuggestion(t *testing.T) {
	for _, answer := range []map[string]any{
		{"addr": "127.0.0.1:5432"},
		{"addr": "127.0.0.1:5432", "kind": "port_closed"},
		// A suggestion that is not an address is not used.
		{"addr": "127.0.0.1:5432", "kind": "loopback_in_container", "suggest": "host.docker.internal"},
		{"addr": "127.0.0.1:5432", "kind": "loopback_in_container"},
	} {
		d, c := newFakeDaemon(t)
		d.on("POST /api/servers/identify-postgres", 200, answer)
		pgCheckOK(d)
		var out bytes.Buffer
		if err := runServerAdd(context.Background(), c, pgAddIn("127.0.0.1", "5432"), false, &out); err != nil {
			t.Fatalf("%v: %v", answer, err)
		}
		if body := d.bodies["POST /api/servers/check"]; body["source_host"] != "127.0.0.1" || body["source_port"] != "5432" {
			t.Errorf("%v: check body = %v, want the address as typed", answer, body)
		}
		if strings.Contains(out.String(), "is the container itself") {
			t.Errorf("%v: said it moved the address:\n%s", answer, out.String())
		}
	}
}

// A DBTrail older than the route (404) or one that will not look at the
// address (400) goes on to the checks with the address as typed; any other
// refusal ends the command before them.
func TestServerAddPGLoopbackRefusals(t *testing.T) {
	for _, status := range []int{400, 404} {
		d, c := newFakeDaemon(t)
		d.on("POST /api/servers/identify-postgres", status, map[string]any{"error": "no"})
		pgCheckOK(d)
		if err := runServerAdd(context.Background(), c, pgAddIn("127.0.0.1", "5432"), false, io.Discard); err != nil {
			t.Errorf("status %d: %v, want the checks to run", status, err)
		}
		if h := d.bodies["POST /api/servers/check"]["source_host"]; h != "127.0.0.1" {
			t.Errorf("status %d: source_host = %v", status, h)
		}
	}
	for _, status := range []int{403, 500} {
		d, c := newFakeDaemon(t)
		d.on("POST /api/servers/identify-postgres", status, map[string]any{"error": "this console is read-only"})
		err := runServerAdd(context.Background(), c, pgAddIn("127.0.0.1", "5432"), false, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "read-only") {
			t.Errorf("status %d: err = %v", status, err)
		}
		if len(d.calls) != 1 {
			t.Errorf("status %d: went on to %v", status, d.calls)
		}
	}
}

// The MySQL path is untouched: a MySQL on 127.0.0.1 asks the MySQL route and
// never the PostgreSQL one.
func TestServerAddMySQLLoopbackNeverAsksThePGRoute(t *testing.T) {
	d, c := newFakeDaemon(t)
	d.on("POST /api/servers/identify", 200, map[string]any{"addr": "127.0.0.1:3306", "kind": "loopback_in_container", "suggest": "host.docker.internal:3306", "flavor": "mysql"})
	d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "x", "doctor": passReport()})
	if err := runServerAdd(context.Background(), c, addInput{Host: "127.0.0.1", Port: "3306", User: "u", Password: "p"}, false, io.Discard); err != nil {
		t.Fatal(err)
	}
	for _, call := range d.calls {
		if strings.Contains(call, "identify-postgres") {
			t.Errorf("a MySQL add asked %s", call)
		}
	}
}
