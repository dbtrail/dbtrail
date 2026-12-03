package consoleapp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

// #3440: the MySQL port's password is kept in a client option file beside
// the port's saved setting, and `port connect` opens the client with it.

const pw3440 = "bfp_0123456789abcdef0123456789abcdef0123456789abcdef"

// writePortSetting writes a saved setting as the daemon does (0600).
func writePortSetting(t *testing.T, path, listen, password string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	text := "version: 1\nenabled: true\nlisten: " + listen + "\n"
	if password != "" {
		text += "password: " + password + "\npassword_created_at: \"2026-12-02T10:00:00Z\"\n"
	}
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func settingPath(t *testing.T) string {
	return filepath.Join(t.TempDir(), "state", console.FlashbackFileName)
}

func TestPortTarget3440(t *testing.T) {
	servers := []ctlServer{
		{ID: "id1", Name: "shop", HasSource: true},
		{ID: "id2", Name: "Billing", HasSource: true},
		{ID: "id3", Name: "old-index"},
		{ID: "id4", Name: "pg1", HasSource: true, Flavor: console.FlavorPostgres},
		{ID: "id5", Name: "x@copy", HasSource: true},
		{ID: "id6", Name: `my shop's "#1" été`, HasSource: true},
	}
	for _, tc := range []struct {
		target, user, err string
	}{
		{target: "shop", user: "shop"},
		// Found without regard to case; the port matches exactly, so the
		// name as saved is what is sent.
		{target: "SHOP", user: "shop"},
		{target: "id2", user: "Billing"},
		{target: "shop@copy", user: "shop@copy"},
		{target: "shop@COPY", user: "shop@copy"},
		{target: "billing@copy", user: "Billing@copy"},
		// A server whose own name ends in @copy is found under it first, as
		// the port does.
		{target: "x@copy", user: "x@copy"},
		{target: "x@copy@copy", user: "x@copy@copy"},
		{target: `my shop's "#1" été`, user: `my shop's "#1" été`},
		{target: "", err: "name a server"},
		{target: "@copy", err: "names no server"},
		{target: "nope", err: `there is no server "nope". The list has: shop, Billing`},
		{target: "nope@copy", err: `there is no server "nope"`},
		{target: " shop", err: `there is no server " shop"`},
		{target: "old-index", err: "has no database to read"},
		{target: "pg1", err: "psql"},
	} {
		_, user, err := portTarget(servers, tc.target)
		if tc.err != "" {
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%q: err = %v, want %q", tc.target, err, tc.err)
			}
			continue
		}
		if err != nil || user != tc.user {
			t.Errorf("%q: user %q, err %v; want %q", tc.target, user, err, tc.user)
		}
	}
	// A PostgreSQL user is never told about MySQL.
	if _, _, err := portTarget(servers, "pg1"); err == nil || strings.Contains(err.Error(), "MySQL") || strings.Contains(err.Error(), "mysql") {
		t.Errorf("PostgreSQL refusal: %v", err)
	}
	if _, _, err := portTarget([]ctlServer{{Name: "shop", HasSource: true}, {Name: "SHOP", HasSource: true}}, "Shop"); err == nil || !strings.Contains(err.Error(), "type the name exactly") {
		t.Errorf("two servers that differ in case: %v", err)
	}
}

func TestPortClientOptions3440(t *testing.T) {
	for _, tc := range []struct{ listen, host, port string }{
		{"127.0.0.1:3309", "127.0.0.1", "3309"},
		{"0.0.0.0:3309", "127.0.0.1", "3309"},
		{"[::]:3309", "127.0.0.1", "3309"},
		{":3310", "127.0.0.1", "3310"},
		{"localhost:3309", "127.0.0.1", "3309"},
		{"LOCALHOST:3309", "127.0.0.1", "3309"},
		{"[::1]:3311", "::1", "3311"},
		{"10.0.0.5:3309", "10.0.0.5", "3309"},
		{"", "127.0.0.1", "3309"},
		{"garbage", "127.0.0.1", "3309"},
	} {
		text, err := portClientOptions(&console.FlashbackFile{Listen: tc.listen, Password: pw3440}, "")
		if err != nil {
			t.Fatal(err)
		}
		want := "[client]\nhost=" + tc.host + "\nport=" + tc.port + "\nprotocol=tcp\npassword=" + pw3440 + "\n"
		if !strings.HasSuffix(text, want) {
			t.Errorf("listen %q:\n%s\nwant it to end in:\n%s", tc.listen, text, want)
		}
		if strings.Contains(text, "user=") {
			t.Errorf("listen %q: the shared file names a user:\n%s", tc.listen, text)
		}
	}
	// Values a bare option line would change: quoted, escaped.
	for _, tc := range []struct{ in, want string }{
		{"shop", "shop"},
		{"db1.example.com:3307", "db1.example.com:3307"},
		{"my shop", `"my shop"`},
		{`a#b`, `"a#b"`},
		{` lead`, `" lead"`},
		{`q"uo\te`, `"q\"uo\\te"`},
		{"tab\there", `"tab\there"`},
		{"été", `"été"`},
	} {
		got, err := optionValue(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("optionValue(%q) = %q, %v; want %q", tc.in, got, err, tc.want)
		}
	}
	if _, err := optionValue("a\x00b"); err == nil {
		t.Error("a NUL was written into an option file")
	}
	text, err := portClientOptions(&console.FlashbackFile{Password: pw3440}, `my shop's "#1"`)
	if err != nil || !strings.Contains(text, "user=\"my shop's \\\"#1\\\"\"\n") {
		t.Errorf("user line:\n%s\n%v", text, err)
	}
	if _, err := portClientOptions(&console.FlashbackFile{}, ""); !errors.Is(err, errPortNoPassword) {
		t.Errorf("no password: %v", err)
	}
	if _, err := portClientOptions(&console.FlashbackFile{Password: "a\x01b"}, ""); err == nil {
		t.Error("a password with a control character was written")
	}
}

func TestSyncPortClientFile3440(t *testing.T) {
	setting := settingPath(t)
	writePortSetting(t, setting, "127.0.0.1:3309", pw3440)
	cnf, err := syncPortClientFile(setting)
	if err != nil {
		t.Fatal(err)
	}
	if cnf != filepath.Join(filepath.Dir(setting), "console-mysql-port.cnf") {
		t.Errorf("path %s", cnf)
	}
	assertCnf := func(want string) {
		t.Helper()
		st, err := os.Lstat(cnf)
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode().Perm() != 0o600 || !st.Mode().IsRegular() {
			t.Errorf("mode %v, want a 0600 file", st.Mode())
		}
		data, _ := os.ReadFile(cnf)
		if !strings.Contains(string(data), "password="+want+"\n") {
			t.Errorf("file:\n%s\nwant password %s", data, want)
		}
	}
	assertCnf(pw3440)

	// The same text, 0600: left alone.
	old := time.Now().Add(-time.Hour).Truncate(time.Second)
	if err := os.Chtimes(cnf, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := syncPortClientFile(setting); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(cnf); !st.ModTime().Equal(old) {
		t.Error("a file that already said the same was written again")
	}

	// Made readable by others: written again, 0600.
	if err := os.Chmod(cnf, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := syncPortClientFile(setting); err != nil {
		t.Fatal(err)
	}
	assertCnf(pw3440)

	// The password changed (the web interface, port new-password).
	writePortSetting(t, setting, "127.0.0.1:3309", "bfp_new")
	if _, err := syncPortClientFile(setting); err != nil {
		t.Fatal(err)
	}
	assertCnf("bfp_new")
	if data, _ := os.ReadFile(cnf); strings.Contains(string(data), pw3440) {
		t.Error("the old password is still in the file")
	}

	// Removed by hand: written again.
	if err := os.Remove(cnf); err != nil {
		t.Fatal(err)
	}
	if _, err := syncPortClientFile(setting); err != nil {
		t.Fatal(err)
	}
	assertCnf("bfp_new")

	// A link put in its place is replaced, and what it pointed at is left.
	target := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.WriteFile(target, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(cnf); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, cnf); err != nil {
		t.Fatal(err)
	}
	if _, err := syncPortClientFile(setting); err != nil {
		t.Fatal(err)
	}
	assertCnf("bfp_new")
	if data, _ := os.ReadFile(target); string(data) != "keep" {
		t.Errorf("the link's target was written: %q", data)
	}

	// No temp file is left behind.
	entries, _ := os.ReadDir(filepath.Dir(cnf))
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".console-mysql-port-") {
			t.Errorf("left behind: %s", e.Name())
		}
	}

	// No setting, or one with no password: nothing to save, said.
	if _, err := syncPortClientFile(settingPath(t)); !errors.Is(err, errPortNoPassword) {
		t.Errorf("no setting: %v", err)
	}
	empty := settingPath(t)
	writePortSetting(t, empty, "127.0.0.1:3309", "")
	if _, err := syncPortClientFile(empty); !errors.Is(err, errPortNoPassword) {
		t.Errorf("no password: %v", err)
	}
}

func TestSyncPortClientFileUnreadable3440(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a 0000 file")
	}
	setting := settingPath(t)
	writePortSetting(t, setting, "127.0.0.1:3309", pw3440)
	if err := os.Chmod(setting, 0); err != nil {
		t.Fatal(err)
	}
	_, err := syncPortClientFile(setting)
	if err == nil || !strings.Contains(err.Error(), "sudo") || strings.Contains(err.Error(), pw3440) {
		t.Errorf("err = %v", err)
	}
}

// fakeClient stands in for the client and the machine around it.
type fakeClient struct {
	path    string
	args    []string
	env     []string
	ran     int
	exitErr error
}

func (f *fakeClient) deps(found map[string]bool, osID string, docker bool) portConnectDeps {
	return portConnectDeps{
		clients: clientFinder{
			lookPath: func(name string) (string, error) {
				if found[name] {
					return "/usr/bin/" + name, nil
				}
				return "", exec.ErrNotFound
			},
			stat: func(p string) (fs.FileInfo, error) {
				if p == "/.dockerenv" && docker {
					return os.Stat(os.Args[0])
				}
				if p == historyStoreClient && found["history"] {
					return os.Stat(os.Args[0])
				}
				return nil, fs.ErrNotExist
			},
			osID: func() string { return osID },
		},
		run: func(path string, args, env []string) error {
			f.path, f.args, f.env = path, args, env
			f.ran++
			return f.exitErr
		},
		stdoutTTY: func() bool { return false },
		environ:   func() []string { return []string{"HOME=/root"} },
	}
}

func portDaemon(t *testing.T, enabled bool, settings string) (*fakeDaemon, *ctlClient) {
	d, c := newFakeDaemon(t)
	twoServers(d)
	d.on("GET /api/flashback", 200, map[string]any{"enabled": enabled, "host": "127.0.0.1", "port": "3309", "has_password": true, "settings_file": settings})
	return d, c
}

func TestPortConnectRunsTheClient3440(t *testing.T) {
	setting := settingPath(t)
	writePortSetting(t, setting, "127.0.0.1:3309", pw3440)
	_, c := portDaemon(t, true, setting)
	cnf := filepath.Join(filepath.Dir(setting), "console-mysql-port.cnf")
	for _, tc := range []struct {
		target string
		extra  []string
		user   string
	}{
		{"shop", nil, "shop"},
		{"shop@copy", nil, "shop@copy"},
		{"billing", []string{"-e", "SELECT 1", "--table", "mydb"}, "Billing"},
	} {
		var f fakeClient
		var out bytes.Buffer
		if err := runPortConnect(context.Background(), c, tc.target, tc.extra, false, &out, f.deps(map[string]bool{"mysql": true, "mariadb": true}, "ubuntu", false)); err != nil {
			t.Fatalf("%s: %v", tc.target, err)
		}
		want := append([]string{"--defaults-file=" + cnf, "--user=" + tc.user}, tc.extra...)
		if f.path != "/usr/bin/mysql" || !sameStrings(f.args, want) {
			t.Errorf("%s: ran %s %q, want /usr/bin/mysql %q", tc.target, f.path, f.args, want)
		}
		if !hasString(f.env, "MYSQL_TEST_LOGIN_FILE="+filepath.Join(filepath.Dir(cnf), noLoginPathFile)) || !hasString(f.env, "HOME=/root") {
			t.Errorf("env %q", f.env)
		}
		for _, a := range append(f.args, f.env...) {
			if strings.Contains(a, pw3440) {
				t.Errorf("the password is in the command line or the environment: %q", a)
			}
		}
		if out.Len() != 0 {
			t.Errorf("printed:\n%s", out.String())
		}
		if _, err := os.Stat(filepath.Join(filepath.Dir(cnf), noLoginPathFile)); err == nil {
			t.Error("the no-login-path file exists")
		}
	}
	data, err := os.ReadFile(cnf)
	if err != nil || !strings.Contains(string(data), "password="+pw3440) {
		t.Errorf("option file: %s %v", data, err)
	}

	// mariadb when there is no mysql; the history store's own mysql when
	// there is neither.
	var f fakeClient
	if err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, f.deps(map[string]bool{"mariadb": true}, "debian", false)); err != nil || f.path != "/usr/bin/mariadb" {
		t.Errorf("mariadb: %s %v", f.path, err)
	}
	f = fakeClient{}
	if err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, f.deps(map[string]bool{"history": true}, "ubuntu", false)); err != nil || f.path != historyStoreClient {
		t.Errorf("history store client: %s %v", f.path, err)
	}

	// The client's own failure, which it printed: exit 1, nothing more said.
	f = fakeClient{exitErr: exec.Command("false").Run()}
	err = runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, f.deps(map[string]bool{"mysql": true}, "ubuntu", false))
	if !errors.As(err, new(saidError)) {
		t.Errorf("client failed: %v", err)
	}
	// One that could not start at all is said.
	f = fakeClient{exitErr: errors.New("exec format error")}
	err = runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, f.deps(map[string]bool{"mysql": true}, "ubuntu", false))
	if err == nil || errors.As(err, new(saidError)) || !strings.Contains(err.Error(), "exec format error") {
		t.Errorf("client did not start: %v", err)
	}
}

func TestPortConnectNoClient3440(t *testing.T) {
	setting := settingPath(t)
	writePortSetting(t, setting, "127.0.0.1:3309", pw3440)
	_, c := portDaemon(t, true, setting)
	for _, tc := range []struct {
		osID   string
		docker bool
		want   string
	}{
		{"ubuntu", false, "sudo apt-get install mysql-client"},
		{"debian", false, "sudo apt-get install mariadb-client"},
		{"amzn", false, "sudo dnf install mariadb105"},
		{"rocky", false, "sudo dnf install mysql"},
		{"arch", false, "the mysql or mariadb client package of this system"},
		{"debian", true, "Run install.sh again"},
	} {
		var f fakeClient
		err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, f.deps(nil, tc.osID, tc.docker))
		if err == nil || !strings.Contains(err.Error(), tc.want) || f.ran != 0 {
			t.Errorf("%s docker=%v: %v", tc.osID, tc.docker, err)
		}
		if !tc.docker && strings.Contains(err.Error(), "container") {
			t.Errorf("%s: talks of a container outside one: %v", tc.osID, err)
		}
	}
}

func TestPortConnectRefusals3440(t *testing.T) {
	setting := settingPath(t)
	writePortSetting(t, setting, "127.0.0.1:3309", pw3440)
	run := func(c *ctlClient, target string) error {
		var f fakeClient
		err := runPortConnect(context.Background(), c, target, nil, false, io.Discard, f.deps(map[string]bool{"mysql": true}, "ubuntu", false))
		if f.ran != 0 {
			t.Errorf("%s: the client ran", target)
		}
		return err
	}
	_, c := portDaemon(t, false, setting)
	if err := run(c, "shop"); err == nil || !strings.Contains(err.Error(), "port on") {
		t.Errorf("port off: %v", err)
	}
	_, c = portDaemon(t, true, "")
	if err := run(c, "shop"); err == nil || !strings.Contains(err.Error(), "did not say where") {
		t.Errorf("no settings file: %v", err)
	}
	_, c = portDaemon(t, true, setting)
	if err := run(c, "nope"); err == nil || !strings.Contains(err.Error(), "there is no server") {
		t.Errorf("unknown server: %v", err)
	}
	// Another machine's DBTrail: its file is not here.
	_, c = portDaemon(t, true, setting)
	c.base = "http://203.0.113.9:8090"
	if err := run(c, "shop"); err == nil || !strings.Contains(err.Error(), "another one") {
		t.Errorf("remote: %v", err)
	}
	// A setting with no password.
	empty := settingPath(t)
	writePortSetting(t, empty, "127.0.0.1:3309", "")
	_, c = portDaemon(t, true, empty)
	if err := run(c, "shop"); !errors.Is(err, errPortNoPassword) {
		t.Errorf("no password: %v", err)
	}
}

func TestPortConnectPrintOptionFile3440(t *testing.T) {
	setting := settingPath(t)
	writePortSetting(t, setting, "0.0.0.0:3309", pw3440)
	_, c := portDaemon(t, true, setting)
	var f fakeClient
	deps := f.deps(map[string]bool{"mysql": true}, "debian", true)
	var out bytes.Buffer
	if err := runPortConnect(context.Background(), c, "billing@copy", []string{"-e", "x"}, true, &out, deps); err != nil {
		t.Fatal(err)
	}
	if f.ran != 0 {
		t.Error("printing the file ran a client")
	}
	if !strings.Contains(out.String(), "user=Billing@copy\n") || !strings.Contains(out.String(), "password="+pw3440+"\n") || !strings.Contains(out.String(), "[client]\n") {
		t.Errorf("printed:\n%s", out.String())
	}
	// Not onto a screen.
	deps.stdoutTTY = func() bool { return true }
	out.Reset()
	err := runPortConnect(context.Background(), c, "shop", nil, true, &out, deps)
	if err == nil || out.Len() != 0 || strings.Contains(err.Error(), pw3440) {
		t.Errorf("terminal: %v\n%s", err, out.String())
	}
}

func TestPortConnectCommandLine3440(t *testing.T) {
	cmd := newPortConnectCmd()
	if err := cmd.Flags().Parse([]string{"shop", "-e", "SELECT 1", "--table", "-h", "x"}); err != nil {
		t.Fatal(err)
	}
	if got := cmd.Flags().Args(); !sameStrings(got, []string{"shop", "-e", "SELECT 1", "--table", "-h", "x"}) {
		t.Errorf("args %q: what follows the server is the client's", got)
	}
	cmd = newPortConnectCmd()
	defer func() { portConnectPrint = false }()
	if err := cmd.Flags().Parse([]string{"--print-option-file", "shop", "--print-option-file"}); err != nil {
		t.Fatal(err)
	}
	if !portConnectPrint || !sameStrings(cmd.Flags().Args(), []string{"shop", "--print-option-file"}) {
		t.Errorf("print %v args %q", portConnectPrint, cmd.Flags().Args())
	}
	if !cmd.Flags().Lookup("print-option-file").Hidden {
		t.Error("--print-option-file is in the help")
	}
	if err := cmd.Args(cmd, nil); err == nil || !strings.Contains(err.Error(), "name a server") {
		t.Errorf("no server: %v", err)
	}
	found := false
	for _, sub := range portCmd.Commands() {
		found = found || sub.Name() == "connect"
	}
	if !found {
		t.Error("port connect is not a command")
	}
}

// fakePortControl is the watch daemon's port, as far as the routes need.
type fakePortControl struct{ addr string }

func (f *fakePortControl) Apply(listen string) error { f.addr = listen; return nil }
func (f *fakePortControl) Listening() string         { return f.addr }

// TestPortConnectFollowsTheWebInterface3440 runs the real daemon routes: a
// password replaced from the web interface is the one the next port connect
// uses, and the old one is gone from the file. Nothing either side does
// writes the password to the log.
func TestPortConnectFollowsTheWebInterface3440(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)

	dir := t.TempDir()
	reg, err := console.LoadRegistry(filepath.Join(dir, "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Add(console.ServerEntry{Name: "shop", DSN: "u:p@tcp(127.0.0.1:1)/idx", SourceDSN: "u:p@tcp(127.0.0.1:2)/"}); err != nil {
		t.Fatal(err)
	}
	setting := filepath.Join(dir, console.FlashbackFileName)
	srv, err := console.New(console.Config{Listen: "127.0.0.1:8090", Registry: reg, Token: "tok", FlashbackPath: setting})
	if err != nil {
		t.Fatal(err)
	}
	srv.ManageFlashback(&fakePortControl{})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	c := &ctlClient{base: ts.URL, token: "tok", hc: ts.Client()}

	var on ctlPort
	if err := c.do(context.Background(), http.MethodPut, "/api/flashback", map[string]bool{"enabled": true}, &on); err != nil {
		t.Fatal(err)
	}
	if on.Password == "" || on.SettingsFile != setting {
		t.Fatalf("turned on: %+v", on)
	}
	var f fakeClient
	deps := f.deps(map[string]bool{"mysql": true}, "ubuntu", false)
	if err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, deps); err != nil {
		t.Fatal(err)
	}
	cnf := filepath.Join(dir, "console-mysql-port.cnf")
	first, _ := os.ReadFile(cnf)
	if !strings.Contains(string(first), "password="+on.Password+"\n") || !strings.Contains(string(first), "host=127.0.0.1\nport=3309\n") {
		t.Fatalf("option file:\n%s", first)
	}

	// The web interface replaces it.
	var next ctlPort
	if err := c.do(context.Background(), http.MethodPost, "/api/flashback/password", nil, &next); err != nil {
		t.Fatal(err)
	}
	if err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, deps); err != nil {
		t.Fatal(err)
	}
	second, _ := os.ReadFile(cnf)
	if !strings.Contains(string(second), "password="+next.Password+"\n") || strings.Contains(string(second), on.Password) {
		t.Errorf("after the web interface replaced it:\n%s", second)
	}
	for _, pw := range []string{on.Password, next.Password} {
		if strings.Contains(logs.String(), pw) {
			t.Errorf("the password is in the log:\n%s", logs.String())
		}
	}
}

// TestServerAddSavesThePassword3440 is the text `server add` prints when the
// port was turned on: port connect first, the mysql line for other machines
// second, and the password said to be saved.
func TestServerAddSavesThePassword3440(t *testing.T) {
	setting := settingPath(t)
	writePortSetting(t, setting, "127.0.0.1:3309", pw3440)
	d, c := newFakeDaemon(t)
	d.on("POST /api/servers/identify", 200, map[string]any{"flavor": "mysql"})
	d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "shop", "doctor": passReport(),
		"port": map[string]any{"enabled": true, "turned_on": true, "routing_on": true, "host": "127.0.0.1", "port": "3309", "password": pw3440, "has_password": true, "settings_file": setting}})
	var out bytes.Buffer
	if err := runServerAdd(context.Background(), c, addInput{Host: "db1", Port: "3306", User: "u", Password: "p", FwdUser: "", Capture: captureNone}, false, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	cnf := filepath.Join(filepath.Dir(setting), "console-mysql-port.cnf")
	text := out.String()
	t.Logf("server add printed:\n%s", text)
	inOrderText(t, text,
		"The MySQL port is on now, with Engine Routing on. From this machine, with no password to type:",
		"bintrail-console port connect shop",
		"From another machine, the user is the server's name:",
		"mysql -h 127.0.0.1 -P 3309 -u shop -p",
		"Password: "+pw3440,
		"It is shown only now, and saved on this machine in "+cnf+", the file port connect reads.")
	st, err := os.Stat(cnf)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("option file: %v %v", st, err)
	}

	// A second server: the port was on already.
	d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "billing", "doctor": passReport(),
		"port": map[string]any{"enabled": true, "routing_on": true, "host": "127.0.0.1", "port": "3309", "has_password": true, "settings_file": setting}})
	out.Reset()
	if err := runServerAdd(context.Background(), c, addInput{Host: "db2", Port: "3306", User: "u", Password: "p"}, false, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("second server add printed:\n%s", out.String())
	inOrderText(t, out.String(), "From this machine, with no password to type:", "port connect billing", "mysql -h 127.0.0.1 -P 3309 -u billing -p")
	if strings.Contains(out.String(), pw3440) {
		t.Error("the second server add printed the password")
	}

	// Not saved: why, and the password as before.
	d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "shop", "doctor": passReport(),
		"port": map[string]any{"enabled": true, "turned_on": true, "routing_on": true, "password": pw3440, "settings_file": settingPath(t)}})
	out.Reset()
	if err := runServerAdd(context.Background(), c, addInput{Host: "db1", Port: "3306", User: "u", Password: "p"}, false, &out); err != nil {
		t.Fatal(err)
	}
	inOrderText(t, out.String(), "mysql -h 127.0.0.1 -P 3309 -u shop -p", "Password (shown only now, keep it): "+pw3440, "It was not saved for port connect: ")
	if strings.Contains(out.String(), "port connect shop") {
		t.Errorf("offers port connect without a saved password:\n%s", out.String())
	}
}

func TestPortNewPasswordSavesIt3440(t *testing.T) {
	setting := settingPath(t)
	writePortSetting(t, setting, "127.0.0.1:3309", "bfp_new")
	d, c := newFakeDaemon(t)
	twoServers(d)
	d.on("POST /api/flashback/password", 200, map[string]any{"enabled": true, "password": "bfp_new", "settings_file": setting})
	var out bytes.Buffer
	if err := runPortNewPassword(context.Background(), c, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("port new-password printed:\n%s", out.String())
	cnf := filepath.Join(filepath.Dir(setting), "console-mysql-port.cnf")
	inOrderText(t, out.String(), "New password (shown only now, keep it): bfp_new", "It is saved on this machine in "+cnf+". Connect with no password to type:", "bintrail-console port connect <server name>")
	if data, _ := os.ReadFile(cnf); !strings.Contains(string(data), "password=bfp_new\n") {
		t.Errorf("file:\n%s", data)
	}

	// PostgreSQL servers: nothing about port connect, nothing saved.
	setting2 := settingPath(t)
	writePortSetting(t, setting2, "127.0.0.1:3309", "bfp_new")
	d.on("GET /api/servers", 200, map[string]any{"servers": []map[string]any{{"id": "p1", "name": "pg1", "has_source": true, "flavor": "postgres"}}})
	d.on("POST /api/flashback/password", 200, map[string]any{"enabled": true, "password": "bfp_new", "settings_file": setting2})
	out.Reset()
	if err := runPortNewPassword(context.Background(), c, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "port connect") || strings.Contains(out.String(), "MySQL") {
		t.Errorf("PostgreSQL install:\n%s", out.String())
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(setting2), "console-mysql-port.cnf")); err == nil {
		t.Error("a PostgreSQL install got the mysql option file")
	}
}

func TestPortStatusOffersPortConnect3440(t *testing.T) {
	d, c := newFakeDaemon(t)
	twoServers(d)
	d.on("GET /api/flashback", 200, map[string]any{"enabled": true, "host": "127.0.0.1", "port": "3309", "routing_on": true, "has_password": true, "settings_file": "/var/lib/bintrail/console-mysql-port.yaml"})
	var out bytes.Buffer
	if err := runPortStatus(context.Background(), c, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("port status printed:\n%s", out.String())
	inOrderText(t, out.String(), "From this machine, with no password to type:", "bintrail-console port connect <server name>", "From another machine, the user is a server's name (bintrail-console server list):", "mysql -h 127.0.0.1 -P 3309 -u <server name> -p")

	// Another machine's DBTrail (--url): its file is not on this machine,
	// so port connect is not offered, and the line is the one it always was.
	real := c.base
	c.base = "http://203.0.113.9:8090"
	c.hc = &http.Client{Transport: hostRewrite{to: strings.TrimPrefix(real, "http://")}}
	out.Reset()
	if err := runPortStatus(context.Background(), c, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "port connect") || !strings.Contains(out.String(), "The MySQL port is on. The user is a server's name (bintrail-console server list):\n\n  mysql -h 127.0.0.1 -P 3309 -u <server name> -p") {
		t.Errorf("remote port status:\n%s", out.String())
	}
}

// hostRewrite sends every request to the fake daemon, whatever host the
// client believes it is talking to.
type hostRewrite struct{ to string }

func (h hostRewrite) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.URL.Host = h.to
	return http.DefaultTransport.RoundTrip(r)
}

func inOrderText(t *testing.T, text string, parts ...string) {
	t.Helper()
	at := 0
	for _, p := range parts {
		i := strings.Index(text[at:], p)
		if i < 0 {
			t.Errorf("missing, or out of order: %q\nin:\n%s", p, text)
			return
		}
		at += i + len(p)
	}
}

func sameStrings(a, b []string) bool {
	return strings.Join(a, "\x00") == strings.Join(b, "\x00")
}

func hasString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
