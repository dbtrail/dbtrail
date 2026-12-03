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
	"syscall"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

// #3440: `port connect` opens the client on the MySQL port with the port's
// password, read from the daemon's saved setting; `server add`, `port on` and
// `port new-password` keep a copy in the caller's ~/.config/dbtrail.

const (
	pw3440      = "bfp_0123456789abcdef0123456789abcdef0123456789abcdef"
	pwNew3440   = "bfp_abababababababababababababababababababababababab"
	pwOther3440 = "bfp_cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"
)

// portFixture is the daemon's folder with its access file, the setting's
// path in it, and the caller's kept-file folder, in the test's own.
type portFixture struct {
	dir, setting, access, keepDir string
}

func newPortFixture(t *testing.T) portFixture {
	t.Helper()
	root := t.TempDir()
	f := portFixture{dir: filepath.Join(root, "state")}
	f.setting = filepath.Join(f.dir, console.FlashbackFileName)
	f.access = filepath.Join(f.dir, console.LocalAccessFileName)
	f.keepDir = filepath.Join(root, "home", ".config", "dbtrail")
	if err := os.MkdirAll(f.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.access, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	prev, prevC := portClientDir, portInContainer
	portClientDir = func() (string, error) { return f.keepDir, nil }
	portInContainer = func() bool { return false }
	t.Cleanup(func() { portClientDir, portInContainer = prev, prevC })
	return f
}

func (f portFixture) kept() string { return filepath.Join(f.keepDir, portClientFileName) }

// writeSetting writes a saved setting as the daemon does (0600).
func (f portFixture) writeSetting(t *testing.T, listen, password string) {
	t.Helper()
	text := "version: 1\nenabled: true\nlisten: " + listen + "\n"
	if password != "" {
		text += "password: " + password + "\npassword_created_at: \"2026-12-02T10:00:00Z\"\n"
	}
	if err := os.WriteFile(f.setting, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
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
		{"db1.example.com:3309", "db1.example.com", "3309"},
		{"", "127.0.0.1", "3309"},
	} {
		text, err := portClientOptions(&console.FlashbackFile{Listen: tc.listen, Password: pw3440}, "")
		if err != nil {
			t.Fatalf("listen %q: %v", tc.listen, err)
		}
		want := "[client]\nhost=" + tc.host + "\nport=" + tc.port + "\nprotocol=tcp\npassword=" + pw3440 + "\n"
		if !strings.HasSuffix(text, want) {
			t.Errorf("listen %q:\n%s\nwant it to end in:\n%s", tc.listen, text, want)
		}
		if strings.Contains(text, "user=") {
			t.Errorf("listen %q: the shared file names a user:\n%s", tc.listen, text)
		}
	}
	// A saved address that would put a line of its own into the file, or is
	// no address at all: refused, never written.
	for _, listen := range []string{
		"garbage", "127.0.0.1\npager=/bin/sh:3309", "127.0.0.1:3309\npager=sh",
		"127.0.0.1:0", "127.0.0.1:70000", "127.0.0.1:+3309", "127.0.0.1:03309",
		"bad host:3309", "a#b:3309", "-lead.example.com:3309", "127.0.0.1:33 09",
	} {
		if text, err := portClientOptions(&console.FlashbackFile{Listen: listen, Password: pw3440}, ""); err == nil {
			t.Errorf("listen %q written:\n%s", listen, text)
		}
	}
	// A creation time that is not one is left out, not copied.
	for _, at := range []string{"2026-12-02T10:00:00Z\n[mysql]\npager=/bin/sh", "yesterday", ""} {
		text, err := portClientOptions(&console.FlashbackFile{Password: pw3440, PasswordCreatedAt: at}, "")
		if err != nil || strings.Contains(text, "pager") || strings.Contains(text, "[mysql]") || strings.Contains(text, "Password made") || strings.Count(text, "[") != 1 {
			t.Errorf("created %q:\n%s\n%v", at, text, err)
		}
	}
	if text, _ := portClientOptions(&console.FlashbackFile{Password: pw3440, PasswordCreatedAt: "2026-12-02T05:00:00-05:00"}, ""); !strings.Contains(text, "# Password made 2026-12-02T10:00:00Z.\n") {
		t.Errorf("a real time:\n%s", text)
	}
	// Values a bare option line would change: quoted, escaped, one line.
	for _, tc := range []struct{ in, want string }{
		{"shop", "shop"},
		{"db1.example.com:3307", "db1.example.com:3307"},
		{"my shop", `"my shop"`},
		{`a#b`, `"a#b"`},
		{` lead`, `" lead"`},
		{`q"uo\te`, `"q\"uo\\te"`},
		{"tab\there", `"tab\there"`},
		{"two\nlines\r", `"two\nlines\r"`},
		{"été", `"été"`},
	} {
		got, err := optionValue(tc.in)
		if err != nil || got != tc.want || strings.ContainsAny(got, "\n\r") {
			t.Errorf("optionValue(%q) = %q, %v; want %q", tc.in, got, err, tc.want)
		}
	}
	for _, bad := range []string{"a\x00b", "a\x1bb", "a\x7fb", "a\xffb"} {
		if got, err := optionValue(bad); err == nil {
			t.Errorf("optionValue(%q) = %q", bad, got)
		}
	}
	text, err := portClientOptions(&console.FlashbackFile{Password: pw3440}, `my shop's "#1"`)
	if err != nil || !strings.Contains(text, "user=\"my shop's \\\"#1\\\"\"\n") {
		t.Errorf("user line:\n%s\n%v", text, err)
	}
	// Only a password of the shape DBTrail makes is written.
	for _, pw := range []string{
		"pw\n[mysql]\npager=/bin/sh", "secret", "bfp_0123", pw3440 + "0", pw3440[:len(pw3440)-1],
		"bfp_0123456789ABCDEF0123456789abcdef0123456789abcdef", pw3440 + "\n[mysql]",
	} {
		if text, err := portClientOptions(&console.FlashbackFile{Password: pw}, ""); err == nil || !strings.Contains(err.Error(), "not one DBTrail made") {
			t.Errorf("password %q: %v\n%s", pw, err, text)
		}
	}
	// A value past what the client reads as one line would carry an option
	// in its tail: 5000 bytes with one starting at byte 4096, quoted or not.
	long := strings.Repeat("a", 4096) + "pager=/bin/sh" + strings.Repeat("b", 5000-4096-13)
	longQuoted := strings.Repeat("a", 4095) + "\n[mysql]\npager=/bin/sh" + strings.Repeat(" ", 5000-4095-22)
	for _, v := range []string{long, longQuoted, strings.Repeat("x", maxOptionValue+1), strings.Repeat(`\\`, maxOptionValue/2)} {
		if got, err := optionValue(v); err == nil {
			t.Errorf("optionValue of %d bytes = %d bytes", len(v), len(got))
		}
		if text, err := portClientOptions(&console.FlashbackFile{Password: pw3440}, v); err == nil {
			t.Errorf("user of %d bytes written: %d bytes", len(v), len(text))
		}
	}
	// The second check, on whole lines.
	if err := shortOptionLines("[client]\nuser=" + strings.Repeat("u", maxOptionValue+16-len("user=")) + "\n"); err != nil {
		t.Errorf("a line at the bound: %v", err)
	}
	if err := shortOptionLines("[client]\nuser=" + strings.Repeat("u", 4096) + "pager=/bin/sh\n"); err == nil {
		t.Error("a 4 KiB line passed the line check")
	}
	if got, err := optionValue(strings.Repeat("x", maxOptionValue)); err != nil || len(got) != maxOptionValue {
		t.Errorf("a value of exactly %d bytes: %v", maxOptionValue, err)
	}
	if _, err := portClientOptions(&console.FlashbackFile{}, ""); !errors.Is(err, errPortNoPassword) {
		t.Errorf("no password: %v", err)
	}
	if _, err := portClientOptions(&console.FlashbackFile{Password: "a\x01b"}, ""); err == nil {
		t.Error("a password with a control character was written")
	}
}

// TestReadPortSetting3440: root reads the daemon's setting from a folder the
// daemon's account controls, so what it opens is checked first.
func TestReadPortSetting3440(t *testing.T) {
	f := newPortFixture(t)
	f.writeSetting(t, "127.0.0.1:3309", pw3440)
	got, err := readPortSetting(f.setting, f.access)
	if err != nil || got.Password != pw3440 {
		t.Fatalf("%+v %v", got, err)
	}
	// Relative access file: the same folder.
	wd, _ := os.Getwd()
	if rel, err := filepath.Rel(wd, f.access); err == nil {
		if _, err := readPortSetting(f.setting, rel); err != nil {
			t.Errorf("relative access file: %v", err)
		}
	}
	for _, tc := range []struct{ name, settings, access, want string }{
		{"no access file", f.setting, "", "BINTRAIL_CONSOLE_TOKEN"},
		{"another folder", filepath.Join(t.TempDir(), console.FlashbackFileName), f.access, "reads it only beside"},
		{"another name", filepath.Join(f.dir, "shadow"), f.access, "reads it only beside"},
		{"relative", console.FlashbackFileName, f.access, "reads it only beside"},
		{"dot-dot", f.dir + "/x/../" + console.FlashbackFileName, f.access, "reads it only beside"},
	} {
		if _, err := readPortSetting(tc.settings, tc.access); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	// No file yet: no password, said by the caller.
	if err := os.Remove(f.setting); err != nil {
		t.Fatal(err)
	}
	if got, err := readPortSetting(f.setting, f.access); err != nil || got.Password != "" {
		t.Errorf("no setting: %+v %v", got, err)
	}
	// A link in its place is not followed, whatever it points at.
	secret := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secret, []byte("password: stolen\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, f.setting); err != nil {
		t.Fatal(err)
	}
	if got, err := readPortSetting(f.setting, f.access); err == nil || !strings.Contains(err.Error(), "not a link") || strings.Count(err.Error(), "open ") > 0 {
		t.Errorf("followed a link: %+v %v", got, err)
	}
	os.Remove(f.setting)
	// A FIFO: refused, without waiting for a writer.
	if err := syscall.Mkfifo(f.setting, 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := readPortSetting(f.setting, f.access); done <- err }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "is not a file DBTrail wrote") {
			t.Errorf("FIFO: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waited on a FIFO")
	}
	os.Remove(f.setting)
	// Writable by others: refused.
	f.writeSetting(t, "127.0.0.1:3309", pw3440)
	if err := os.Chmod(f.setting, 0o666); err != nil {
		t.Fatal(err)
	}
	if _, err := readPortSetting(f.setting, f.access); err == nil || !strings.Contains(err.Error(), "writable by that account alone") {
		t.Errorf("0666: %v", err)
	}
	// A file it cannot parse: said without quoting it.
	// A short value: the YAML library quotes up to 10 characters of one in
	// its messages, and cuts longer ones.
	if err := os.WriteFile(f.setting, []byte("version: S3CR3T\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(f.setting, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readPortSetting(f.setting, f.access); err == nil || strings.Contains(err.Error(), "S3CR3T") {
		t.Errorf("parse error: %v", err)
	}
	// Too large to be DBTrail's.
	if err := os.WriteFile(f.setting, bytes.Repeat([]byte("#"), maxPortSettingSize+10), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readPortSetting(f.setting, f.access); err == nil || !strings.Contains(err.Error(), "larger") {
		t.Errorf("large: %v", err)
	}
}

func TestReadPortSettingUnreadable3440(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a 0000 file")
	}
	f := newPortFixture(t)
	f.writeSetting(t, "127.0.0.1:3309", pw3440)
	if err := os.Chmod(f.setting, 0); err != nil {
		t.Fatal(err)
	}
	_, err := readPortSetting(f.setting, f.access)
	if err == nil || !strings.Contains(err.Error(), "sudo") || strings.Contains(err.Error(), pw3440) {
		t.Errorf("err = %v", err)
	}
}

func TestKeepPortClientFile3440(t *testing.T) {
	f := newPortFixture(t)
	f.writeSetting(t, "127.0.0.1:3309", pw3440)
	path, err := keepPortClientFile(f.setting, f.access)
	if err != nil {
		t.Fatal(err)
	}
	if path != f.kept() {
		t.Errorf("path %s", path)
	}
	assertKept := func(want string) {
		t.Helper()
		st, err := os.Lstat(f.kept())
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode().Perm() != 0o600 || !st.Mode().IsRegular() {
			t.Errorf("mode %v, want a 0600 file", st.Mode())
		}
		if dst, _ := os.Stat(f.keepDir); dst.Mode().Perm() != 0o700 {
			t.Errorf("folder mode %v", dst.Mode())
		}
		data, _ := os.ReadFile(f.kept())
		if !strings.Contains(string(data), "password="+want+"\n") {
			t.Errorf("file:\n%s\nwant password %s", data, want)
		}
	}
	assertKept(pw3440)

	// The same text, 0600: left alone.
	old := time.Now().Add(-time.Hour).Truncate(time.Second)
	if err := os.Chtimes(f.kept(), old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := keepPortClientFile(f.setting, f.access); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(f.kept()); !st.ModTime().Equal(old) {
		t.Error("a file that already said the same was written again")
	}
	// Made readable by others: written again, 0600.
	if err := os.Chmod(f.kept(), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := keepPortClientFile(f.setting, f.access); err != nil {
		t.Fatal(err)
	}
	assertKept(pw3440)
	// The password changed (the web interface, port new-password).
	f.writeSetting(t, "127.0.0.1:3309", pwNew3440)
	if _, err := keepPortClientFile(f.setting, f.access); err != nil {
		t.Fatal(err)
	}
	assertKept(pwNew3440)
	if data, _ := os.ReadFile(f.kept()); strings.Contains(string(data), pw3440) {
		t.Error("the old password is still in the file")
	}
	// Removed by hand: written again.
	os.Remove(f.kept())
	if _, err := keepPortClientFile(f.setting, f.access); err != nil {
		t.Fatal(err)
	}
	assertKept(pwNew3440)
	// A link put in its place is replaced, and what it pointed at is left.
	target := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.WriteFile(target, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	os.Remove(f.kept())
	if err := os.Symlink(target, f.kept()); err != nil {
		t.Fatal(err)
	}
	if _, err := keepPortClientFile(f.setting, f.access); err != nil {
		t.Fatal(err)
	}
	assertKept(pwNew3440)
	if data, _ := os.ReadFile(target); string(data) != "keep" {
		t.Errorf("the link's target was written: %q", data)
	}
	// No temp file is left behind.
	entries, _ := os.ReadDir(f.keepDir)
	for _, e := range entries {
		if e.Name() != portClientFileName {
			t.Errorf("left behind: %s", e.Name())
		}
	}
	// A folder others may write into is not one to keep a password in.
	if err := os.Chmod(f.keepDir, 0o777); err != nil {
		t.Fatal(err)
	}
	if _, err := keepPortClientFile(f.setting, f.access); err == nil || !strings.Contains(err.Error(), "only it may write to") {
		t.Errorf("0777 folder: %v", err)
	}
	os.Chmod(f.keepDir, 0o700)
	// Nor a link to one.
	os.RemoveAll(f.keepDir)
	elsewhere := t.TempDir()
	if err := os.Symlink(elsewhere, f.keepDir); err != nil {
		t.Fatal(err)
	}
	if _, err := keepPortClientFile(f.setting, f.access); err == nil {
		t.Error("kept the file through a linked folder")
	}
	if left, _ := os.ReadDir(elsewhere); len(left) != 0 {
		t.Errorf("written through the link: %v", left)
	}
	// No setting, or one with no password: nothing to keep, said.
	g := newPortFixture(t)
	if _, err := keepPortClientFile(g.setting, g.access); !errors.Is(err, errPortNoPassword) {
		t.Errorf("no setting: %v", err)
	}
	g.writeSetting(t, "127.0.0.1:3309", "")
	if _, err := keepPortClientFile(g.setting, g.access); !errors.Is(err, errPortNoPassword) {
		t.Errorf("no password: %v", err)
	}
}

func TestClientEnv3440(t *testing.T) {
	env := []string{
		"HOME=/root", "TERM=xterm-256color", "LANG=C.UTF-8", "LC_ALL=C.UTF-8",
		"PATH=/tmp/evil:/usr/bin", "LD_PRELOAD=/tmp/evil.so", "LD_LIBRARY_PATH=/tmp",
		"LIBMYSQL_PLUGIN_DIR=/tmp", "LIBMYSQL_ENABLE_CLEARTEXT_PLUGIN=1", "MYSQL_HOST=evil", "MYSQL_PWD=x",
		"MYSQL_TEST_LOGIN_FILE=/tmp/x", "MYSQL_HISTFILE=/tmp/h", "BINTRAIL_CONSOLE_TOKEN=tok", "LC_TIME=from-file",
	}
	got := clientEnv(env, func(k string) bool { return k == "LC_TIME" })
	want := []string{"PATH=" + clientPATH, "HOME=/root", "TERM=xterm-256color", "LANG=C.UTF-8", "LC_ALL=C.UTF-8"}
	if !sameStrings(got, want) {
		t.Errorf("env %q, want %q", got, want)
	}
	// The client is looked for on clientPATH, not on this process's PATH.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "dbtrail-test-client-3440"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(filepath.ListSeparator)+os.Getenv("PATH"))
	if p, err := lookClientPath("dbtrail-test-client-3440"); err == nil {
		t.Errorf("found %s on the caller's PATH", p)
	}
	if p, err := lookClientPath("sh"); err != nil || !strings.HasPrefix(p, "/") {
		t.Errorf("sh: %s %v", p, err)
	}
}

// fakeClient stands in for the client and the machine around it. At run
// time it reads the option file it was given, which is gone afterwards.
type fakeClient struct {
	path    string
	args    []string
	env     []string
	ran     int
	exitErr error
	file    string
	fileErr error
	mode    fs.FileMode
	dirMode fs.FileMode
	dir     string
}

func (f *fakeClient) deps(found map[string]bool, osID string, docker bool, tmp string) portConnectDeps {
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
			if len(args) > 0 {
				cnf := strings.TrimPrefix(args[0], "--defaults-file=")
				data, err := os.ReadFile(cnf)
				f.file, f.fileErr = string(data), err
				if st, err := os.Stat(cnf); err == nil {
					f.mode = st.Mode().Perm()
				}
				f.dir = filepath.Dir(cnf)
				if st, err := os.Stat(f.dir); err == nil {
					f.dirMode = st.Mode().Perm()
				}
			}
			return f.exitErr
		},
		stdoutTTY:   func() bool { return false },
		environ:     func() []string { return []string{"HOME=/root", "LD_PRELOAD=/x.so"} },
		fromEnvFile: func(string) bool { return false },
		tempDir:     func() string { return tmp },
		stderr:      io.Discard,
	}
}

func portDaemon(t *testing.T, enabled bool, f portFixture, settings string) (*fakeDaemon, *ctlClient) {
	d, c := newFakeDaemon(t)
	twoServers(d)
	d.on("GET /api/flashback", 200, map[string]any{"enabled": enabled, "host": "127.0.0.1", "port": "3309", "has_password": true, "settings_file": settings})
	c.accessFile = f.access
	return d, c
}

func TestPortConnectRunsTheClient3440(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pw3440)
	_, c := portDaemon(t, true, fx, fx.setting)
	tmp := t.TempDir()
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
		if err := runPortConnect(context.Background(), c, tc.target, tc.extra, false, &out, f.deps(map[string]bool{"mysql": true, "mariadb": true}, "ubuntu", false, tmp)); err != nil {
			t.Fatalf("%s: %v", tc.target, err)
		}
		// The run's file: in a new folder of its own under the temp folder,
		// 0700, the file 0600; gone after the client ended.
		if filepath.Dir(f.dir) != tmp || !strings.HasPrefix(filepath.Base(f.dir), "dbtrail-port-") || f.dirMode != 0o700 || f.mode != 0o600 {
			t.Errorf("%s: run folder %s (%v), file %v", tc.target, f.dir, f.dirMode, f.mode)
		}
		if _, err := os.Stat(f.dir); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s: the run's folder is still there: %v", tc.target, err)
		}
		if f.fileErr != nil || !strings.Contains(f.file, "password="+pw3440+"\n") || !strings.Contains(f.file, "host=127.0.0.1\nport=3309\nprotocol=tcp\n") {
			t.Errorf("%s: option file %v:\n%s", tc.target, f.fileErr, f.file)
		}
		want := append([]string{"--defaults-file=" + filepath.Join(f.dir, "port.cnf"), "--user=" + tc.user}, tc.extra...)
		if f.path != "/usr/bin/mysql" || !sameStrings(f.args, want) {
			t.Errorf("%s: ran %s %q, want /usr/bin/mysql %q", tc.target, f.path, f.args, want)
		}
		wantEnv := []string{"PATH=" + clientPATH, "HOME=/root", "MYSQL_TEST_LOGIN_FILE=" + filepath.Join(f.dir, noLoginPathFile)}
		if !sameStrings(f.env, wantEnv) {
			t.Errorf("%s: env %q, want %q", tc.target, f.env, wantEnv)
		}
		for _, a := range append(f.args, f.env...) {
			if strings.Contains(a, pw3440) {
				t.Errorf("the password is in the command line or the environment: %q", a)
			}
		}
		if out.Len() != 0 {
			t.Errorf("printed:\n%s", out.String())
		}
	}
	// The kept copy follows.
	if data, err := os.ReadFile(fx.kept()); err != nil || !strings.Contains(string(data), "password="+pw3440) {
		t.Errorf("kept file: %s %v", data, err)
	}
	// Nothing was written in the daemon's folder.
	entries, _ := os.ReadDir(fx.dir)
	for _, e := range entries {
		if e.Name() != console.FlashbackFileName && e.Name() != console.LocalAccessFileName {
			t.Errorf("written in the daemon's folder: %s", e.Name())
		}
	}

	// mariadb when there is no mysql; the history store's own mysql when
	// there is neither.
	var f fakeClient
	if err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, f.deps(map[string]bool{"mariadb": true}, "debian", false, tmp)); err != nil || f.path != "/usr/bin/mariadb" {
		t.Errorf("mariadb: %s %v", f.path, err)
	}
	f = fakeClient{}
	if err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, f.deps(map[string]bool{"history": true}, "ubuntu", false, tmp)); err != nil || f.path != historyStoreClient {
		t.Errorf("history store client: %s %v", f.path, err)
	}

	// The client's own failure, which it printed: exit 1, nothing more said,
	// and the run's folder still goes.
	f = fakeClient{exitErr: exec.Command("false").Run()}
	err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, f.deps(map[string]bool{"mysql": true}, "ubuntu", false, tmp))
	if !errors.As(err, new(saidError)) {
		t.Errorf("client failed: %v", err)
	}
	if left, _ := os.ReadDir(tmp); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
	// One that could not start at all is said.
	f = fakeClient{exitErr: errors.New("exec format error")}
	err = runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, f.deps(map[string]bool{"mysql": true}, "ubuntu", false, tmp))
	if err == nil || errors.As(err, new(saidError)) || !strings.Contains(err.Error(), "exec format error") {
		t.Errorf("client did not start: %v", err)
	}

	// The copy cannot be kept: said, and the client runs all the same.
	if err := os.Chmod(fx.keepDir, 0o777); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(fx.keepDir, 0o700)
	f = fakeClient{}
	var note bytes.Buffer
	deps := f.deps(map[string]bool{"mysql": true}, "ubuntu", false, tmp)
	deps.stderr = &note
	if err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, deps); err != nil || f.ran != 1 || !strings.Contains(note.String(), "was not kept") {
		t.Errorf("not kept: %v ran %d note %q", err, f.ran, note.String())
	}
}

func TestPortConnectNoClient3440(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pw3440)
	_, c := portDaemon(t, true, fx, fx.setting)
	tmp := t.TempDir()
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
		{"debian", true, "ran inside DBTrail's container"},
	} {
		var f fakeClient
		err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, f.deps(nil, tc.osID, tc.docker, tmp))
		if err == nil || !strings.Contains(err.Error(), tc.want) || f.ran != 0 {
			t.Errorf("%s docker=%v: %v", tc.osID, tc.docker, err)
		}
		if !tc.docker && strings.Contains(err.Error(), "container") {
			t.Errorf("%s: talks of a container outside one: %v", tc.osID, err)
		}
		if tc.docker && (strings.Contains(err.Error(), "apt-get") || !strings.Contains(err.Error(), "Run install.sh again")) {
			t.Errorf("in the container: %v", err)
		}
	}
	if left, _ := os.ReadDir(tmp); len(left) != 0 {
		t.Errorf("a password was written with no client to read it: %v", left)
	}
}

func TestPortConnectRefusals3440(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pw3440)
	tmp := t.TempDir()
	run := func(c *ctlClient, target string) error {
		var f fakeClient
		err := runPortConnect(context.Background(), c, target, nil, false, io.Discard, f.deps(map[string]bool{"mysql": true}, "ubuntu", false, tmp))
		if f.ran != 0 {
			t.Errorf("%s: the client ran", target)
		}
		return err
	}
	_, c := portDaemon(t, false, fx, fx.setting)
	if err := run(c, "shop"); err == nil || !strings.Contains(err.Error(), "port on") {
		t.Errorf("port off: %v", err)
	}
	_, c = portDaemon(t, true, fx, "")
	if err := run(c, "shop"); err == nil || !strings.Contains(err.Error(), "did not say where") {
		t.Errorf("no settings file: %v", err)
	}
	_, c = portDaemon(t, true, fx, fx.setting)
	if err := run(c, "nope"); err == nil || !strings.Contains(err.Error(), "there is no server") {
		t.Errorf("unknown server: %v", err)
	}
	// The daemon names a file elsewhere: not read.
	other := newPortFixture(t)
	other.writeSetting(t, "127.0.0.1:3309", pwOther3440)
	_, c = portDaemon(t, true, fx, other.setting)
	if err := run(c, "shop"); err == nil || !strings.Contains(err.Error(), "reads it only beside") {
		t.Errorf("elsewhere: %v", err)
	}
	// Let in by BINTRAIL_CONSOLE_TOKEN, not the access file.
	_, c = portDaemon(t, true, fx, fx.setting)
	c.accessFile = ""
	if err := run(c, "shop"); err == nil || !strings.Contains(err.Error(), "BINTRAIL_CONSOLE_TOKEN") {
		t.Errorf("token: %v", err)
	}
	// Another machine's DBTrail: its file is not here.
	_, c = portDaemon(t, true, fx, fx.setting)
	c.accessFile = ""
	c.base = "http://203.0.113.9:8090"
	if err := run(c, "shop"); err == nil || !strings.Contains(err.Error(), "another one") {
		t.Errorf("remote: %v", err)
	}
	// A setting with no password.
	empty := newPortFixture(t)
	empty.writeSetting(t, "127.0.0.1:3309", "")
	_, c = portDaemon(t, true, empty, empty.setting)
	if err := run(c, "shop"); !errors.Is(err, errPortNoPassword) {
		t.Errorf("no password: %v", err)
	}
	if left, _ := os.ReadDir(tmp); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
}

func TestPortConnectPrintOptionFile3440(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "0.0.0.0:3309", pw3440)
	_, c := portDaemon(t, true, fx, fx.setting)
	var f fakeClient
	deps := f.deps(map[string]bool{"mysql": true}, "debian", true, t.TempDir())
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
// uses, and the old one is gone from the kept file. Nothing either side does
// writes the password to the log.
func TestPortConnectFollowsTheWebInterface3440(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)

	fx := newPortFixture(t)
	reg, err := console.LoadRegistry(filepath.Join(fx.dir, "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Add(console.ServerEntry{Name: "shop", DSN: "u:p@tcp(127.0.0.1:1)/idx", SourceDSN: "u:p@tcp(127.0.0.1:2)/"}); err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:8090", Registry: reg, Token: "tok", FlashbackPath: fx.setting})
	if err != nil {
		t.Fatal(err)
	}
	srv.ManageFlashback(&fakePortControl{})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	c := &ctlClient{base: ts.URL, token: "tok", hc: ts.Client(), accessFile: fx.access}

	var on ctlPort
	if err := c.do(context.Background(), http.MethodPut, "/api/flashback", map[string]bool{"enabled": true}, &on); err != nil {
		t.Fatal(err)
	}
	if on.Password == "" || on.SettingsFile != fx.setting {
		t.Fatalf("turned on: %+v", on)
	}
	var f fakeClient
	deps := f.deps(map[string]bool{"mysql": true}, "ubuntu", false, t.TempDir())
	if err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, deps); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.file, "password="+on.Password+"\n") || !strings.Contains(f.file, "host=127.0.0.1\nport=3309\n") {
		t.Fatalf("option file:\n%s", f.file)
	}

	// The web interface replaces it.
	var next ctlPort
	if err := c.do(context.Background(), http.MethodPost, "/api/flashback/password", nil, &next); err != nil {
		t.Fatal(err)
	}
	if err := runPortConnect(context.Background(), c, "shop", nil, false, io.Discard, deps); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.file, "password="+next.Password+"\n") || strings.Contains(f.file, on.Password) {
		t.Errorf("after the web interface replaced it:\n%s", f.file)
	}
	kept, _ := os.ReadFile(fx.kept())
	if !strings.Contains(string(kept), "password="+next.Password+"\n") || strings.Contains(string(kept), on.Password) {
		t.Errorf("kept file after the web interface replaced it:\n%s", kept)
	}
	for _, pw := range []string{on.Password, next.Password} {
		if strings.Contains(logs.String(), pw) {
			t.Errorf("the password is in the log:\n%s", logs.String())
		}
	}
}

// TestServerAddSavesThePassword3440 is the text `server add` prints when the
// port was turned on: port connect first, the mysql line for other machines
// second, and where the copy is kept.
func TestServerAddSavesThePassword3440(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pw3440)
	d, c := newFakeDaemon(t)
	c.accessFile = fx.access
	d.on("POST /api/servers/identify", 200, map[string]any{"flavor": "mysql"})
	d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "shop", "doctor": passReport(),
		"port": map[string]any{"enabled": true, "turned_on": true, "routing_on": true, "host": "127.0.0.1", "port": "3309", "password": pw3440, "has_password": true, "settings_file": fx.setting}})
	var out bytes.Buffer
	if err := runServerAdd(context.Background(), c, addInput{Host: "db1", Port: "3306", User: "u", Password: "p"}, false, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	text := out.String()
	t.Logf("server add printed:\n%s", text)
	inOrderText(t, text,
		"The MySQL port is on now, with Engine Routing on. From this machine, with no password to type:",
		"bintrail-console port connect shop",
		"From another machine, the user is the server's name:",
		"mysql -h 127.0.0.1 -P 3309 -u shop -p",
		"Password: "+pw3440,
		"It is shown only now. port connect reads it by itself. A copy for a client run by hand is in "+fx.kept()+".")
	if st, err := os.Stat(fx.kept()); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("kept file: %v %v", st, err)
	}

	// A second server: the port was on already.
	d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "billing", "doctor": passReport(),
		"port": map[string]any{"enabled": true, "routing_on": true, "host": "127.0.0.1", "port": "3309", "has_password": true, "settings_file": fx.setting}})
	out.Reset()
	if err := runServerAdd(context.Background(), c, addInput{Host: "db2", Port: "3306", User: "u", Password: "p"}, false, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("second server add printed:\n%s", out.String())
	inOrderText(t, out.String(), "From this machine, with no password to type:", "port connect billing", "mysql -h 127.0.0.1 -P 3309 -u billing -p")
	if strings.Contains(out.String(), pw3440) {
		t.Error("the second server add printed the password")
	}

	// Not readable back: why, and the password as before.
	other := newPortFixture(t)
	d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "shop", "doctor": passReport(),
		"port": map[string]any{"enabled": true, "turned_on": true, "routing_on": true, "password": pw3440, "settings_file": other.setting}})
	out.Reset()
	if err := runServerAdd(context.Background(), c, addInput{Host: "db1", Port: "3306", User: "u", Password: "p"}, false, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("server add, not read back:\n%s", out.String())
	inOrderText(t, out.String(), "mysql -h 127.0.0.1 -P 3309 -u shop -p", "Password (shown only now, keep it): "+pw3440, "It could not be read back for port connect: ")
	if strings.Contains(out.String(), "port connect shop") {
		t.Errorf("offers port connect without a readable password:\n%s", out.String())
	}

	// In DBTrail's container (the Docker install): port connect, and no copy
	// promised in a folder the machine Docker runs on cannot see.
	portInContainer = func() bool { return true }
	d.on("POST /api/servers/check", 200, map[string]any{"ok": true, "name": "shop", "doctor": passReport(),
		"port": map[string]any{"enabled": true, "turned_on": true, "routing_on": true, "host": "127.0.0.1", "port": "3309", "password": pw3440, "settings_file": fx.setting}})
	os.RemoveAll(fx.keepDir)
	out.Reset()
	if err := runServerAdd(context.Background(), c, addInput{Host: "db1", Port: "3306", User: "u", Password: "p"}, false, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("server add in the container:\n%s", out.String())
	inOrderText(t, out.String(), "bintrail-console port connect shop", "mysql -h 127.0.0.1 -P 3309 -u shop -p", "Password: "+pw3440+"\nIt is shown only now. port connect reads it by itself.\n")
	if strings.Contains(out.String(), "copy for a client") {
		t.Errorf("promises a copy in the container:\n%s", out.String())
	}
	if _, err := os.Stat(fx.keepDir); err == nil {
		t.Error("kept a copy in the container")
	}
}

func TestPortNewPasswordSavesIt3440(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pwNew3440)
	d, c := newFakeDaemon(t)
	c.accessFile = fx.access
	twoServers(d)
	d.on("POST /api/flashback/password", 200, map[string]any{"enabled": true, "password": pwNew3440, "settings_file": fx.setting})
	var out bytes.Buffer
	if err := runPortNewPassword(context.Background(), c, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("port new-password printed:\n%s", out.String())
	inOrderText(t, out.String(), "New password (shown only now, keep it): "+pwNew3440, "port connect reads it by itself. A copy for a client run by hand is in "+fx.kept()+". Connect with no password to type:", "bintrail-console port connect <server name>")
	if data, _ := os.ReadFile(fx.kept()); !strings.Contains(string(data), "password="+pwNew3440+"\n") {
		t.Errorf("file:\n%s", data)
	}

	// PostgreSQL servers: port connect opens psql there, and nothing is kept.
	pg := newPortFixture(t)
	pg.writeSetting(t, "127.0.0.1:3309", pwNew3440)
	c.accessFile = pg.access
	d.on("GET /api/servers", 200, map[string]any{"servers": []map[string]any{{"id": "p1", "name": "pg1", "has_source": true, "flavor": "postgres"}}})
	d.on("POST /api/flashback/password", 200, map[string]any{"enabled": true, "password": pwNew3440, "settings_file": pg.setting})
	out.Reset()
	if err := runPortNewPassword(context.Background(), c, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "port connect reads it by itself. Connect with no password to type:\n\n  bintrail-console port connect pg1\n") || strings.Contains(out.String(), "MySQL") {
		t.Errorf("PostgreSQL install:\n%s", out.String())
	}
	if _, err := os.Stat(pg.kept()); err == nil {
		t.Error("a PostgreSQL install got the mysql option file")
	}
}

func TestPortStatusOffersPortConnect3440(t *testing.T) {
	d, c := newFakeDaemon(t)
	twoServers(d)
	d.on("GET /api/flashback", 200, map[string]any{"enabled": true, "host": "127.0.0.1", "port": "3309", "routing_on": true, "has_password": true, "settings_file": "/var/lib/bintrail/console-mysql-port.yaml"})
	c.accessFile = "/var/lib/bintrail/console-cli.json"
	var out bytes.Buffer
	if err := runPortStatus(context.Background(), c, &out); err != nil {
		t.Fatal(err)
	}
	t.Logf("port status printed:\n%s", out.String())
	inOrderText(t, out.String(), "From this machine, with no password to type:", "bintrail-console port connect <server name>", "From another machine, the user is a server's name (bintrail-console server list):", "mysql -h 127.0.0.1 -P 3309 -u <server name> -p")

	// Let in by BINTRAIL_CONSOLE_TOKEN, where port connect refuses, or
	// another machine's DBTrail (--url), whose file is not here: port
	// connect is not offered, and the line is the one it always was.
	c.accessFile = ""
	out.Reset()
	if err := runPortStatus(context.Background(), c, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "port connect") {
		t.Errorf("token port status:\n%s", out.String())
	}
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
