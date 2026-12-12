package console

import (
	"bytes"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

// #3611: the console's log lines about the port for SQL clients name the port
// of the servers it reads. A PostgreSQL-only installation never reads "MySQL"
// in them. An installation serves one family; the neutral name is for a
// server given on the command line, whose family is not saved, beside
// PostgreSQL ones.

// captureSlog sends the default logger to a buffer for the test.
func captureSlog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

// newManagedFlashbackWithRegistry is newManagedFlashback with a registry the
// test adds servers to.
func newManagedFlashbackWithRegistry(t *testing.T) (*Server, *Registry) {
	t.Helper()
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	s, _, _ := newManagedFlashback(t, Config{Registry: reg})
	return s, reg
}

func addPGEntry(t *testing.T, reg *Registry, name string) {
	t.Helper()
	if _, err := reg.Add(ServerEntry{
		Name:              name,
		DSN:               "idx:idxpw@tcp(127.0.0.1:3306)/binlog_index_" + name,
		SourceDSN:         "postgres://repl:secret@pg:5432/appdb",
		Flavor:            FlavorPostgres,
		SourceSlot:        "slot_" + name,
		SourcePublication: "pub_" + name,
	}); err != nil {
		t.Fatal(err)
	}
}

func addMySQLEntry(t *testing.T, reg *Registry, name, flavor string) {
	t.Helper()
	if _, err := reg.Add(ServerEntry{
		Name:      name,
		DSN:       "idx:idxpw@tcp(127.0.0.1:3306)/binlog_index_" + name,
		SourceDSN: "repl:secret@tcp(src:3306)/",
		Flavor:    flavor,
	}); err != nil {
		t.Fatal(err)
	}
}

func TestSQLPortName_byTheFamiliesOfTheServers_3611(t *testing.T) {
	for _, tc := range []struct {
		name   string
		add    func(t *testing.T, reg *Registry)
		want   string
		wantMy bool
		wantPG bool
	}{
		{"no server yet", func(*testing.T, *Registry) {}, "the MySQL port", false, false},
		{"a MySQL server", func(t *testing.T, r *Registry) { addMySQLEntry(t, r, "m1", FlavorMySQL) }, "the MySQL port", true, false},
		{"a MariaDB server", func(t *testing.T, r *Registry) { addMySQLEntry(t, r, "m1", FlavorMariaDB) }, "the MySQL port", true, false},
		{"an entry saved before families (blank)", func(t *testing.T, r *Registry) { addMySQLEntry(t, r, "m1", "") }, "the MySQL port", true, false},
		{"a PostgreSQL server", func(t *testing.T, r *Registry) { addPGEntry(t, r, "p1") }, "the PostgreSQL port", false, true},
		{"two PostgreSQL servers", func(t *testing.T, r *Registry) { addPGEntry(t, r, "p1"); addPGEntry(t, r, "p2") }, "the PostgreSQL port", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, reg := newManagedFlashbackWithRegistry(t)
			tc.add(t, reg)
			my, pg := s.SQLPortFamilies()
			if my != tc.wantMy || pg != tc.wantPG {
				t.Errorf("families: mysql %v pg %v, want %v %v", my, pg, tc.wantMy, tc.wantPG)
			}
			if got := s.sqlPortName(); got != tc.want {
				t.Errorf("name %q, want %q", got, tc.want)
			}
		})
	}
}

// A server given on the command line has no saved family: with PostgreSQL
// servers beside it, the name is the neutral one, never "MySQL" alone.
func TestSQLPortName_aCommandLineServerBesidePostgres_3611(t *testing.T) {
	s, reg := newManagedFlashbackWithRegistry(t)
	addPGEntry(t, reg, "p1")
	s.cm.mu.Lock()
	s.cm.boot, s.cm.hideBoot = &bundle{}, false
	s.cm.mu.Unlock()
	if got := s.sqlPortName(); got != "the port for SQL clients" {
		t.Fatalf("name %q", got)
	}
	s.cm.mu.Lock()
	s.cm.hideBoot = true
	s.cm.mu.Unlock()
	if got := s.sqlPortName(); got != "the PostgreSQL port" {
		t.Fatalf("hidden command-line server: name %q", got)
	}
}

// No registry at all (a console started on one index): the name stays the
// MySQL port's, and nothing panics.
func TestSQLPortName_noRegistry_3611(t *testing.T) {
	s, _, _ := newManagedFlashback(t, Config{})
	if got := s.sqlPortName(); got != "the MySQL port" {
		t.Fatalf("name %q", got)
	}
}

// The line the issue is about: the first server is a PostgreSQL one.
func TestPortOnForNewServer_aPostgresFirstServerLogsThePostgresPort_3611(t *testing.T) {
	s, reg := newManagedFlashbackWithRegistry(t)
	addPGEntry(t, reg, "p1")
	logs := captureSlog(t)
	got := s.portOnForNewServer(newServerRequest(), true)
	if !got.TurnedOn {
		t.Fatalf("not turned on: %+v", got)
	}
	out := logs.String()
	if !strings.Contains(out, "the PostgreSQL port was turned on as the first server was added") || !strings.Contains(out, "5433") {
		t.Errorf("log: %s", out)
	}
	if strings.Contains(out, "MySQL") || strings.Contains(out, "listen=") {
		t.Errorf("a PostgreSQL server's log names MySQL or the MySQL router's address: %s", out)
	}
}

func TestPortOnForNewServer_aMySQLFirstServerLogsAsBefore_3611(t *testing.T) {
	s, reg := newManagedFlashbackWithRegistry(t)
	addMySQLEntry(t, reg, "m1", FlavorMySQL)
	logs := captureSlog(t)
	if got := s.portOnForNewServer(newServerRequest(), true); !got.TurnedOn {
		t.Fatalf("not turned on: %+v", got)
	}
	out := logs.String()
	if !strings.Contains(out, "the MySQL port was turned on as the first server was added") || !strings.Contains(out, "listen=") {
		t.Errorf("log: %s", out)
	}
	if strings.Contains(out, "5433") {
		t.Errorf("a MySQL server's log names the PostgreSQL port: %s", out)
	}
}

// The web interface's own switch, on a PostgreSQL-only installation: on,
// Engine Routing, new password and off say the PostgreSQL port.
func TestFlashbackRoutes_aPostgresInstallationLogsThePostgresPort_3611(t *testing.T) {
	s, reg := newManagedFlashbackWithRegistry(t)
	addPGEntry(t, reg, "p1")
	logs := captureSlog(t)
	for _, step := range []struct{ method, path, body string }{
		{"PUT", "/api/flashback", `{"enabled":true}`},
		{"PUT", "/api/flashback", `{"routing":false}`},
		{"POST", "/api/flashback/password", ``},
		{"PUT", "/api/flashback", `{"enabled":false}`},
	} {
		if code, _, raw := doFlashback(t, s, step.method, step.path, step.body); code != http.StatusOK {
			t.Fatalf("%s %s %s: %d %s", step.method, step.path, step.body, code, raw)
		}
	}
	out := logs.String()
	for _, w := range []string{
		"the PostgreSQL port turned on from the web interface",
		"Engine Routing on the PostgreSQL port changed from the web interface",
		"the PostgreSQL port password replaced from the web interface",
		"the PostgreSQL port turned off from the web interface",
	} {
		if !strings.Contains(out, w) {
			t.Errorf("missing %q in %s", w, out)
		}
	}
	if strings.Contains(out, "MySQL") {
		t.Errorf("a PostgreSQL installation's log names MySQL: %s", out)
	}
}
