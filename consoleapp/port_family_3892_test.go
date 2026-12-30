package consoleapp

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

// #3892: an installation made for PostgreSQL with no server yet. The list is
// empty, so only the family the daemon reports tells these commands which
// port they speak of; they said "the MySQL port" until the first server.
func TestPortCommandsOnNewPostgresInstallation_3892(t *testing.T) {
	empty := map[string]any{"servers": []any{}, "family": "postgres"}

	t.Run("status, port off", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		d.on("GET /api/servers", 200, empty)
		d.on("GET /api/flashback", 200, map[string]any{"enabled": false})
		var out bytes.Buffer
		if err := runPortStatus(context.Background(), c, &out); err != nil {
			t.Fatal(err)
		}
		if got := out.String(); !strings.Contains(got, "The port for SQL clients is off") || strings.Contains(got, "MySQL") {
			t.Errorf("output:\n%s", got)
		}
	})
	t.Run("status, port on", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		d.on("GET /api/servers", 200, empty)
		d.on("GET /api/flashback", 200, map[string]any{"enabled": true, "has_password": true})
		var out bytes.Buffer
		if err := runPortStatus(context.Background(), c, &out); err != nil {
			t.Fatal(err)
		}
		got := out.String()
		if !strings.Contains(got, "PostgreSQL port (5433") || !strings.Contains(got, "dbname=<server name>") {
			t.Errorf("output does not name the PostgreSQL port:\n%s", got)
		}
		for _, s := range []string{"mysql -h", "Engine Routing", "MySQL port"} {
			if strings.Contains(got, s) {
				t.Errorf("output says %q:\n%s", s, got)
			}
		}
	})
	t.Run("off", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		d.on("GET /api/servers", 200, empty)
		d.on("PUT /api/flashback", 200, map[string]any{"enabled": false})
		var out bytes.Buffer
		if err := runPortSet(context.Background(), c, false, &out); err != nil {
			t.Fatal(err)
		}
		if got := out.String(); !strings.Contains(got, "The port for SQL clients is off") || strings.Contains(got, "MySQL") {
			t.Errorf("output:\n%s", got)
		}
	})
	t.Run("routing on is refused before anything is changed", func(t *testing.T) {
		d, c := newFakeDaemon(t)
		d.on("GET /api/servers", 200, empty)
		d.on("PUT /api/flashback", 200, map[string]any{"enabled": false, "routing_on": true})
		err := runPortRouting(context.Background(), c, true, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), "This installation is for PostgreSQL servers") {
			t.Fatalf("err = %v", err)
		}
		if _, sent := d.bodies["PUT /api/flashback"]; sent {
			t.Error("the setting was changed before the refusal")
		}
	})
}

func TestPostgresInstallFor_3892(t *testing.T) {
	pg := ctlServer{Flavor: "postgres", HasSource: true}
	my := ctlServer{Flavor: "mysql", HasSource: true}
	for _, tc := range []struct {
		name    string
		servers []ctlServer
		family  string
		err     error
		want    bool
	}{
		{"no server, made for PostgreSQL", nil, "postgres", nil, true},
		{"no server, made for MySQL", nil, "mysql", nil, false},
		{"no server, family not said (an older DBTrail)", nil, "", nil, false},
		{"the list did not load", nil, "postgres", errors.New("no answer"), false},
		// With servers the list decides, as before.
		{"PostgreSQL servers", []ctlServer{pg}, "", nil, true},
		{"MySQL servers", []ctlServer{my}, "postgres", nil, false},
		{"only entries with no source", []ctlServer{{Flavor: "postgres"}}, "postgres", nil, false},
	} {
		if got := postgresInstallFor(tc.servers, tc.family, tc.err); got != tc.want {
			t.Errorf("%s: postgresInstallFor = %v, want %v", tc.name, got, tc.want)
		}
	}
}
