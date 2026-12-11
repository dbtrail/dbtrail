package consoleapp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/console"
)

// `port connect` for PostgreSQL servers: psql, on the PostgreSQL port.

// fakePsql stands in for psql: at run time it reads the password file it was
// given, which is gone afterwards.
type fakePsql struct {
	path    string
	args    []string
	env     map[string]string
	envLen  int
	ran     int
	exitErr error
	pass    string
	mode    fs.FileMode
	dirMode fs.FileMode
	dir     string
}

func (f *fakePsql) deps(psql, docker bool, osID, tmp string) portConnectDeps {
	return portConnectDeps{
		clients: clientFinder{
			lookPath: func(name string) (string, error) {
				if psql && name == "psql" {
					return "/usr/bin/psql", nil
				}
				return "", exec.ErrNotFound
			},
			stat: func(p string) (fs.FileInfo, error) {
				if p == "/.dockerenv" && docker {
					return os.Stat(os.Args[0])
				}
				return nil, fs.ErrNotExist
			},
			osID: func() string { return osID },
		},
		run: func(path string, args, env []string) error {
			f.path, f.args, f.envLen, f.env = path, args, len(env), map[string]string{}
			f.ran++
			for _, kv := range env {
				k, v, _ := strings.Cut(kv, "=")
				f.env[k] = v
			}
			pf := f.env["PGPASSFILE"]
			data, _ := os.ReadFile(pf)
			f.pass, f.dir = string(data), filepath.Dir(pf)
			if st, err := os.Stat(pf); err == nil {
				f.mode = st.Mode().Perm()
			}
			if st, err := os.Stat(f.dir); err == nil {
				f.dirMode = st.Mode().Perm()
			}
			return f.exitErr
		},
		stdoutTTY: func() bool { return false },
		// What the quick start has people export, and more.
		environ: func() []string {
			return []string{"HOME=/root", "TERM=xterm", "PGHOST=their.example.com", "PGHOSTADDR=10.9.9.9", "PGPORT=5432",
				"PGDATABASE=theirs", "PGUSER=postgres", "PGPASSWORD=their-secret", "PGPASSFILE=/home/u/.pgpass", "PGSERVICE=theirs",
				"PGSERVICEFILE=/x", "PGOPTIONS=-c x=y", "PGSSLMODE=disable", "PGREQUIREAUTH=none", "PGCHANNELBINDING=disable",
				"PGTARGETSESSIONATTRS=standby", "PGSYSCONFDIR=/x", "PGCLUSTER=18/main", "PSQLRC=/x", "PSQL_PAGER=/x", "LD_PRELOAD=/x.so"}
		},
		fromEnvFile: func(string) bool { return false },
		tempDir:     func() string { return tmp },
		stderr:      io.Discard,
	}
}

// pgPortDaemon is a daemon with PostgreSQL servers of these names, whose
// router listens on listen.
func pgPortDaemon(t *testing.T, fx portFixture, listen string, names ...string) (*fakeDaemon, *ctlClient) {
	d, c := newFakeDaemon(t)
	var list []map[string]any
	for _, n := range names {
		list = append(list, pgServer(n))
	}
	d.on("GET /api/servers", 200, map[string]any{"servers": list})
	d.on("GET /api/flashback", 200, map[string]any{"enabled": true, "host": "127.0.0.1", "port": "3309", "has_password": true, "settings_file": fx.setting})
	d.on("GET /api/pg-router", 200, map[string]any{"configured": true, "url": "http://127.0.0.1:9092/status", "status": map[string]any{"version": 1, "listen": listen}})
	c.accessFile = fx.access
	return d, c
}

var tempDirName = regexp.MustCompile(`/Test[A-Za-z_]\w*\d/`)

// noOther fails when text, seen by a person with PostgreSQL servers, names
// the other database or its port. The test's temporary folder is left out:
// its name ends in a random number, which can hold the port's digits.
func noOther(t *testing.T, text string) {
	t.Helper()
	for _, w := range namesOther(text) {
		t.Errorf("says %q:\n%s", w, text)
	}
}

// mysqlPortNumber is 3309 as a whole number. A plain substring test would
// also match a longer number that holds those digits, such as the random
// port of a test server (127.0.0.1:33097).
var mysqlPortNumber = regexp.MustCompile(`(^|[^0-9])3309([^0-9]|$)`)

// namesOther returns what text says of the other database: its names, and
// its port as a number of its own.
func namesOther(text string) []string {
	low := strings.ToLower(tempDirName.ReplaceAllString(text, "/"))
	var said []string
	for _, w := range []string{"mysql", "mariadb"} {
		if strings.Contains(low, w) {
			said = append(said, w)
		}
	}
	if mysqlPortNumber.MatchString(low) {
		said = append(said, "3309")
	}
	return said
}

// oddNames are server names a connection string, a shell or a file would
// read as something else. psql is given each as it is.
var oddNames = []string{"shop", "Shop Orders", `my "db"`, "it's", "a:b", `back\slash`, "MiXeD", "dbname=x host=evil", "postgresql://evil/x", " lead", "été", "-x", "x@copy"}

func TestPortConnectPGRunsPsql(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pw3440)
	tmp := t.TempDir()
	for _, name := range oddNames {
		_, c := pgPortDaemon(t, fx, "127.0.0.1:5433", name)
		var f fakePsql
		var out bytes.Buffer
		if err := runPortConnect(context.Background(), c, name, []string{"-c", "SELECT 1", "-h", "evil"}, false, &out, f.deps(true, false, "ubuntu", tmp)); err != nil {
			t.Fatalf("%q: %v", name, err)
		}
		if f.ran != 1 || f.path != "/usr/bin/psql" || !sameStrings(f.args, []string{"-X", "-w", "-c", "SELECT 1", "-h", "evil"}) {
			t.Errorf("%q: ran %d %s %q", name, f.ran, f.path, f.args)
		}
		want := map[string]string{"PATH": clientPATH, "HOME": "/root", "TERM": "xterm",
			"PGHOST": "127.0.0.1", "PGPORT": "5433", "PGUSER": "dbtrail_connect", "PGDATABASE": name, "PGPASSFILE": filepath.Join(f.dir, "pgpass"),
			"PGSSLMODE": "require", "PGCHANNELBINDING": "require", "PGGSSENCMODE": "disable",
			"PGSSLROOTCERT": filepath.Join(f.dir, "no-root-cert"), "PGSSLCERT": filepath.Join(f.dir, "no-client-cert")}
		if f.envLen != len(want) {
			t.Errorf("%q: %d variables, want %d: %v", name, f.envLen, len(want), f.env)
		}
		for k, v := range want {
			if f.env[k] != v {
				t.Errorf("%q: %s=%q, want %q", name, k, f.env[k], v)
			}
		}
		if f.pass != "127.0.0.1:5433:*:*:"+pw3440+"\n" || f.mode != 0o600 || f.dirMode != 0o700 || filepath.Dir(f.dir) != tmp {
			t.Errorf("%q: password file %q mode %v in %s (%v)", name, f.pass, f.mode, f.dir, f.dirMode)
		}
		for _, a := range f.args {
			if strings.Contains(a, pw3440) {
				t.Errorf("the password is an argument: %q", a)
			}
		}
		for k, v := range f.env {
			if strings.Contains(v, pw3440) || strings.Contains(v, "their") {
				t.Errorf("%s=%q reached psql", k, v)
			}
		}
		if out.Len() != 0 {
			t.Errorf("printed %s", out.String())
		}
		if left, _ := os.ReadDir(tmp); len(left) != 0 {
			t.Errorf("left behind: %v", left)
		}
	}
	// Found without regard to case; sent as the server's name is saved.
	_, c := pgPortDaemon(t, fx, "127.0.0.1:5433", "Shop")
	var f fakePsql
	if err := runPortConnect(context.Background(), c, "sHOP", nil, false, io.Discard, f.deps(true, false, "ubuntu", tmp)); err != nil || f.env["PGDATABASE"] != "Shop" {
		t.Errorf("case: %v %v", err, f.env)
	}
	// Nothing is kept for later, and nothing is written beside the setting.
	if _, err := os.Stat(fx.keepDir); err == nil {
		t.Error("a copy of the password was kept")
	}
	if entries, _ := os.ReadDir(fx.dir); len(entries) != 2 {
		t.Errorf("the daemon's folder: %v", entries)
	}
	// psql's own failure, which it printed; and one that could not start.
	f = fakePsql{exitErr: exec.Command("false").Run()}
	if err := runPortConnect(context.Background(), c, "Shop", nil, false, io.Discard, f.deps(true, false, "ubuntu", tmp)); !errors.As(err, new(saidError)) {
		t.Errorf("psql failed: %v", err)
	}
	f = fakePsql{exitErr: errors.New("exec format error")}
	if err := runPortConnect(context.Background(), c, "Shop", nil, false, io.Discard, f.deps(true, false, "ubuntu", tmp)); err == nil || errors.As(err, new(saidError)) {
		t.Errorf("psql did not start: %v", err)
	}
	if left, _ := os.ReadDir(tmp); len(left) != 0 {
		t.Errorf("left behind after a failure: %v", left)
	}
}

// TestNamesOtherPortIsAWholeNumber: 3309 inside a longer number is not the
// port. A test server's random port once came out as 33097, and the old
// substring test failed a correct message that named that address.
func TestNamesOtherPortIsAWholeNumber(t *testing.T) {
	for _, text := range []string{
		"http://127.0.0.1:33097 answered",
		"port 13309",
		"433090 rows",
		"in /tmp/TestPortConnectPGRefusals133091/001/state",
		"",
	} {
		if got := namesOther(text); len(got) != 0 {
			t.Errorf("%q: says %v", text, got)
		}
	}
	for _, text := range []string{
		"127.0.0.1:3309",
		"mysql -h 127.0.0.1 -P 3309 -u shop",
		"host=127.0.0.1\nport=3309\n",
		"3309",
		"the port is 3309.",
		"(3309)",
	} {
		if got := namesOther(text); !slices.Contains(got, "3309") {
			t.Errorf("%q: does not say 3309 (%v)", text, got)
		}
	}
	if got := namesOther("Connect with MySQL or MariaDB"); !slices.Contains(got, "mysql") || !slices.Contains(got, "mariadb") {
		t.Errorf("names not found: %v", got)
	}
}

func TestPGPassText(t *testing.T) {
	for _, tc := range []struct{ host, pw, want string }{
		{"127.0.0.1", "bfp_1", "127.0.0.1:5433:*:*:bfp_1\n"},
		{"::1", "bfp_1", `\:\:1:5433:*:*:bfp_1` + "\n"},
		{"h", `a:b\c`, `h:5433:*:*:a\:b\\c` + "\n"},
	} {
		if got := pgPassText(tc.host, "5433", tc.pw); got != tc.want {
			t.Errorf("%q, want %q", got, tc.want)
		}
	}
}

func TestPGPortAddress(t *testing.T) {
	prev := pgLookupHost
	defer func() { pgLookupHost = prev }()
	pgLookupHost = func(h string) ([]string, error) {
		switch h {
		case "here.example.com":
			return []string{"203.0.113.9", "127.0.0.1"}, nil
		case "there.example.com":
			return []string{"203.0.113.9"}, nil
		}
		return nil, errors.New("no such host")
	}
	for listen, want := range map[string]string{
		"127.0.0.1:5433": "127.0.0.1 5433", "0.0.0.0:5434": "127.0.0.1 5434", "[::]:5433": "127.0.0.1 5433", ":5433": "127.0.0.1 5433",
		"localhost:5433": "127.0.0.1 5433", "LOCALHOST:1": "127.0.0.1 1", "[::1]:5433": "::1 5433", "127.0.0.2:5433": "127.0.0.2 5433",
		"here.example.com:5433": "127.0.0.1 5433",
	} {
		h, p, err := pgPortAddress(listen)
		if err != nil || h+" "+p != want {
			t.Errorf("%q: %q %q %v, want %s", listen, h, p, err, want)
		}
	}
	for _, listen := range []string{"", "garbage", "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:+5433", "127.0.0.1:05433", "127.0.0.1:x",
		"203.0.113.9:5433", "there.example.com:5433", "nosuch.example.com:5433", "/var/run:5433", "a,b:5433", "127.0.0.1\nx:5433", "h=x:5433"} {
		if h, p, err := pgPortAddress(listen); err == nil {
			t.Errorf("%q: taken as %s %s", listen, h, p)
		} else {
			noOther(t, err.Error())
		}
	}
}

// TestPortConnectPGRefusals: what stops it, said without the other
// database's name, and with psql never run.
func TestPortConnectPGRefusals(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pw3440)
	tmp := t.TempDir()
	try := func(name, target, want string, c *ctlClient, deps func(*fakePsql) portConnectDeps, printFile bool) {
		t.Helper()
		var f fakePsql
		var out bytes.Buffer
		d := f.deps(true, false, "ubuntu", tmp)
		if deps != nil {
			d = deps(&f)
		}
		err := runPortConnect(context.Background(), c, target, nil, printFile, &out, d)
		if err == nil || !strings.Contains(err.Error(), want) || f.ran != 0 || strings.Contains(out.String(), pw3440) {
			t.Errorf("%s: err %v (want %q) ran %d out %q", name, err, want, f.ran, out.String())
			return
		}
		t.Logf("%s: %v", name, err)
		noOther(t, err.Error())
		if strings.Contains(err.Error(), pw3440) {
			t.Errorf("%s: says the password", name)
		}
	}
	_, c := pgPortDaemon(t, fx, "127.0.0.1:5433", "shop")
	try("no server", "nope", `there is no server "nope"`, c, nil, false)
	try("copy", "shop@copy", "no connection that only the copy answers", c, nil, false)
	try("COPY", "SHOP@COPY", "port connect shop", c, nil, false)
	try("copy of nothing", "nope@copy", "there is no server", c, nil, false)
	try("older dbtrail command", "shop", "install-postgres.sh", c, nil, true)
	for osID, want := range map[string]string{"ubuntu": "apt-get install postgresql-client", "debian": "apt-get install postgresql-client", "amzn": "dnf install postgresql15", "rocky": "dnf install postgresql", "arch": "PostgreSQL client package"} {
		try("no psql, "+osID, "shop", want, c, func(f *fakePsql) portConnectDeps { return f.deps(false, false, osID, tmp) }, false)
	}
	try("in the container", "shop", "install-postgres.sh", c, func(f *fakePsql) portConnectDeps { return f.deps(false, true, "debian", tmp) }, false)

	d, c := pgPortDaemon(t, fx, "127.0.0.1:5433", "shop")
	d.on("GET /api/flashback", 200, map[string]any{"enabled": false, "settings_file": fx.setting})
	try("off", "shop", "port on", c, nil, false)
	d.on("GET /api/flashback", 200, map[string]any{"enabled": true})
	try("no settings file", "shop", "did not say where", c, nil, false)
	d.on("GET /api/flashback", 200, map[string]any{"hello": 1})
	try("not DBTrail", "shop", "not about the port for SQL clients", c, nil, false)

	d, c = pgPortDaemon(t, fx, "203.0.113.9:5433", "shop")
	try("the router elsewhere", "shop", "not one of this machine's", c, nil, false)
	for _, tc := range []struct {
		want string
		ans  map[string]any
	}{
		{"was not told where", map[string]any{"configured": false}},
		{"systemctl status bintrail-pg-router", map[string]any{"configured": true, "url": "http://127.0.0.1:9092/status", "error": "it could not be reached: connection refused"}},
		{"did not say where it listens", map[string]any{"configured": true, "url": "http://127.0.0.1:9092/status", "status": map[string]any{"version": 1}}},
		{"another machine (pg-router:9092)", map[string]any{"configured": true, "url": "http://pg-router:9092/status", "status": map[string]any{"version": 1, "listen": "0.0.0.0:5433"}}},
	} {
		d.on("GET /api/pg-router", 200, tc.ans)
		try("router: "+tc.want, "shop", tc.want, c, nil, false)
	}
	// Let in by a token; another machine's.
	_, c = pgPortDaemon(t, fx, "127.0.0.1:5433", "shop")
	c.accessFile = ""
	try("token", "shop", "BINTRAIL_CONSOLE_TOKEN", c, nil, false)
	try("token, no such server", "nope", "there is no server", c, nil, false)
	real := c.base
	c.base = "http://203.0.113.9:8090"
	c.hc = &http.Client{Transport: hostRewrite{to: strings.TrimPrefix(real, "http://")}}
	try("remote", "shop", "is another one", c, nil, false)

	// The list did not load, let in by a token or by the file: its error.
	d, c = pgPortDaemon(t, fx, "127.0.0.1:5433", "shop")
	d.on("GET /api/servers", 500, map[string]any{"error": "the list broke"})
	try("list failed", "shop", "the list broke", c, nil, false)
	c.accessFile = ""
	try("list failed, token", "shop", "the list broke", c, nil, false)

	// A server with nothing to read.
	d, c = pgPortDaemon(t, fx, "127.0.0.1:5433", "shop")
	d.on("GET /api/servers", 200, map[string]any{"servers": []map[string]any{{"id": "i", "name": "old", "flavor": "postgres"}}})
	try("no source", "old", "has no database to read", c, nil, false)

	// The saved setting.
	for name, tc := range map[string]struct {
		want string
		prep func(portFixture)
	}{
		"no password":      {"no password yet", func(f portFixture) { f.writeSetting(t, "127.0.0.1:3309", "") }},
		"no setting":       {"no password yet", func(portFixture) {}},
		"not our password": {"not one DBTrail made", func(f portFixture) { f.writeSetting(t, "x", "secret") }},
		"a link": {"not a link", func(f portFixture) {
			other := newPortFixture(t)
			other.writeSetting(t, "x", pwOther3440)
			os.Symlink(other.setting, f.setting)
		}},
		"writable by all":   {"writable by that account alone", func(f portFixture) { f.writeSetting(t, "x", pw3440); os.Chmod(f.setting, 0o666) }},
		"a folder":          {"not a file DBTrail wrote", func(f portFixture) { os.Mkdir(f.setting, 0o700) }},
		"not parsed":        {"could not be understood", func(f portFixture) { os.WriteFile(f.setting, []byte("version: S3CR3T\n"), 0o600) }},
		"larger":            {"larger", func(f portFixture) { os.WriteFile(f.setting, bytes.Repeat([]byte("#"), maxPortSettingSize+10), 0o600) }},
		"unreadable (root)": {"", nil},
	} {
		g := newPortFixture(t)
		if tc.prep == nil {
			if os.Geteuid() == 0 {
				continue
			}
			tc.want = "sudo"
			tc.prep = func(f portFixture) { f.writeSetting(t, "x", pw3440); os.Chmod(f.setting, 0) }
		}
		tc.prep(g)
		_, c := pgPortDaemon(t, g, "127.0.0.1:5433", "shop")
		try(name, "shop", tc.want, c, nil, false)
	}
	g := newPortFixture(t)
	g.writeSetting(t, "x", pwOther3440)
	d, c = pgPortDaemon(t, fx, "127.0.0.1:5433", "shop")
	d.on("GET /api/flashback", 200, map[string]any{"enabled": true, "settings_file": g.setting})
	try("another folder", "shop", "does not keep", c, nil, false)
	if left, _ := os.ReadDir(tmp); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
}

// A MySQL server, and a name that is nobody's where the servers are MySQL's,
// are not this port's.
func TestPortConnectPGLeavesMySQL(t *testing.T) {
	my := ctlServer{ID: "m", Name: "shop", HasSource: true, Flavor: "mysql"}
	pg := ctlServer{ID: "p", Name: "pg1", HasSource: true, Flavor: console.FlavorPostgres}
	for _, tc := range []struct {
		servers []ctlServer
		target  string
		pg      bool
	}{
		{[]ctlServer{my}, "shop", false},
		{[]ctlServer{my}, "shop@copy", false},
		{[]ctlServer{my}, "nope", false},
		{nil, "nope", false},
		{[]ctlServer{my, pg}, "shop", false},
		{[]ctlServer{my, pg}, "nope", false},
		{[]ctlServer{my, pg}, "PG1", true},
		{[]ctlServer{my, pg}, "pg1@copy", true},
		{[]ctlServer{pg}, "nope", true},
		{[]ctlServer{pg}, "@copy", true},
	} {
		if _, ok, _ := pgPortTarget(tc.servers, tc.target); ok != tc.pg {
			t.Errorf("%q: %v, want %v", tc.target, ok, tc.pg)
		}
	}
}

func TestPortConnectPGPrint(t *testing.T) {
	defer func() { portConnectPrintPsql = "" }()
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pw3440)
	run := func(print, target string, c *ctlClient, tty bool) (string, error) {
		t.Helper()
		portConnectPrintPsql = print
		var f fakePsql
		deps := f.deps(false, true, "debian", t.TempDir())
		deps.stdoutTTY = func() bool { return tty }
		var out bytes.Buffer
		err := runPortConnect(context.Background(), c, target, nil, false, &out, deps)
		if f.ran != 0 {
			t.Error("printing ran psql")
		}
		return out.String(), err
	}
	for _, name := range oddNames {
		_, c := pgPortDaemon(t, fx, "0.0.0.0:5433", name)
		if out, err := run("kind", name, c, true); err != nil || out != "postgres\n" {
			t.Errorf("kind of %q: %q %v", name, out, err)
		}
		if out, err := run("connection", name, c, false); err != nil || out != "database="+name+"\npassword="+pw3440+"\n" {
			t.Errorf("%q: %q %v", name, out, err)
		}
		if out, err := run("connection", name, c, true); err == nil || out != "" {
			t.Errorf("on a screen: %q %v", out, err)
		}
	}
	// No line of its own from a name.
	for _, name := range []string{"a\npassword=x", "a\rb", strings.Repeat("x", 401)} {
		_, c := pgPortDaemon(t, fx, "0.0.0.0:5433", name)
		if out, err := run("connection", name, c, false); err == nil || out != "" {
			t.Errorf("%q: %q %v", name, out, err)
		}
	}
	_, c := pgPortDaemon(t, fx, "0.0.0.0:5433", "shop")
	if out, err := run("kind", "nope", c, false); err != nil || out != "postgres\n" {
		t.Errorf("no such server among PostgreSQL ones: %q %v", out, err)
	}
	if _, err := run("other", "shop", c, false); err == nil {
		t.Error("an unknown --print-psql was taken")
	}
	d, c := portDaemon(t, true, fx, fx.setting)
	for _, target := range []string{"shop", "shop@copy", "nope"} {
		if out, err := run("kind", target, c, false); err != nil || out != "other\n" {
			t.Errorf("%s: %q %v", target, out, err)
		}
		if out, err := run("connection", target, c, false); err == nil || out != "" {
			t.Errorf("%s: %q %v", target, out, err)
		}
	}
	d.on("GET /api/servers", 500, map[string]any{"error": "no"})
	if out, err := run("kind", "shop", c, false); err == nil || out != "" {
		t.Errorf("the list did not load: %q %v", out, err)
	}
	if !newPortConnectCmd().Flags().Lookup("print-psql").Hidden {
		t.Error("--print-psql is in the help")
	}
}

// The texts that offer it: server add, port on, port status.
func TestPortConnectPGOffered(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pw3440)
	d, c := pgPortDaemon(t, fx, "127.0.0.1:5433", "shop")
	on := map[string]any{"enabled": true, "turned_on": true, "host": "127.0.0.1", "port": "3309", "password": pw3440, "has_password": true, "settings_file": fx.setting}
	d.on("PUT /api/flashback", 200, on)
	var out bytes.Buffer
	if err := runPortSet(context.Background(), c, true, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("port on:\n%s", out.String())
	inOrderText(t, out.String(), "From this machine, with no password to type:", "bintrail-console port connect shop", "From another machine: PostgreSQL clients", `psql "host=127.0.0.1 port=5433 dbname=shop user=dbtrail_connect sslmode=require"`, pw3440, "port connect reads it by itself.")
	noOther(t, out.String())
	out.Reset()
	if err := runPortStatus(context.Background(), c, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("port status:\n%s", out.String())
	inOrderText(t, out.String(), "bintrail-console port connect shop", "psql \"host=")
	noOther(t, out.String())
	c.accessFile = ""
	out.Reset()
	if err := runPortStatus(context.Background(), c, &out); err != nil || strings.Contains(out.String(), "port connect") {
		t.Errorf("let in by a token: %v\n%s", err, out.String())
	}
	c.accessFile = fx.access

	yes := true
	p := &ctlNewServerPort{ctlPort: ctlPort{Enabled: &yes, Password: pw3440, HasPassword: true, SettingsFile: fx.setting}, TurnedOn: true}
	out.Reset()
	printNewServerPortPG(&out, p, "shop", false, checkPortPasswordPG(c, &p.ctlPort))
	t.Logf("server add:%s", out.String())
	inOrderText(t, out.String(), "From this machine, with no password to type:", "port connect shop", "psql \"host=", "Password: "+pw3440+"\nIt is shown only now. port connect reads it by itself.\n")
	noOther(t, out.String())
	p.Password = ""
	out.Reset()
	printNewServerPortPG(&out, p, "shop", false, checkPortPasswordPG(c, &p.ctlPort))
	inOrderText(t, out.String(), "made before this server was added. port connect reads it by itself.")
	p.TurnedOn = false
	out.Reset()
	printNewServerPortPG(&out, p, "shop", false, checkPortPasswordPG(c, &p.ctlPort))
	inOrderText(t, out.String(), "takes the password it already has. From this machine", "port connect shop")
	// Not read back: said, and not offered; the password as before.
	other := newPortFixture(t)
	p.SettingsFile, p.TurnedOn, p.Password = other.setting, true, pw3440
	out.Reset()
	printNewServerPortPG(&out, p, "shop", false, checkPortPasswordPG(c, &p.ctlPort))
	inOrderText(t, out.String(), "Password (shown only now, keep it): "+pw3440, "could not be read back for port connect: ")
	if strings.Contains(out.String(), "port connect shop") {
		t.Errorf("offered:\n%s", out.String())
	}
	noOther(t, out.String())
}

// The whole of server add, as the daemon answers it.
func TestServerAddPGOffersPortConnect(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pw3440)
	d, c := newFakeDaemon(t)
	c.accessFile = fx.access
	d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "shopdb", "started": true, "doctor": passReport(),
		"port": map[string]any{"enabled": true, "turned_on": true, "host": "127.0.0.1", "port": "3309", "password": pw3440, "has_password": true, "settings_file": fx.setting}})
	in := addInput{Flavor: "postgres", Host: "pg1", Port: "5432", User: "dbtrail", Password: "p", Database: "shopdb", Publication: "pub", Capture: captureNone}
	var out bytes.Buffer
	if err := runServerAdd(context.Background(), c, in, false, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	t.Logf("server add printed:\n%s", out.String())
	inOrderText(t, out.String(), "From this machine, with no password to type:", "bintrail-console port connect shopdb", "Password: "+pw3440)
	noOther(t, out.String())
}

// The help serves either database: someone with a PostgreSQL server does not
// read another database's name in it.
func TestPortConnectHelpNamesNoDatabaseButPostgreSQL(t *testing.T) {
	var cmd *cobra.Command
	for _, sub := range portCmd.Commands() {
		if sub.Name() == "connect" {
			cmd = sub
		}
	}
	var out bytes.Buffer
	cmd.SetOut(&out)
	defer cmd.SetOut(nil)
	if err := cmd.Help(); err != nil {
		t.Fatal(err)
	}
	text := cmd.Short + "\n" + out.String()
	t.Logf("%s", text)
	if strings.Contains(text, "MySQL") || strings.Contains(strings.ToLower(text), "mariadb") || strings.Contains(strings.SplitN(text, "PostgreSQL", 2)[0], "mysql") {
		t.Errorf("names another database:\n%s", text)
	}
	for _, want := range []string{"psql", "shop@copy", "port.cnf"} {
		if !strings.Contains(text, want) {
			t.Errorf("lacks %q", want)
		}
	}
}
