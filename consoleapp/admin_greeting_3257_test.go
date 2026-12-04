package consoleapp

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1" //nolint:gosec // what the protocol uses (RSA-OAEP with SHA-1)
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/shim"
)

// The admin's greeting (#3257): nobody may tell the web console's username
// apart from any other username by the way the MySQL port answers a login
// with a wrong (or empty) password: the plugin, every packet, the error, and
// the time. The cases, written before the code:
//
//   - the users: the console's login ("admin"), a username that is nothing
//     ("nobody"), a server's name ("shop"), a server's application login
//     ("app1"), the monitor login ("monitor"), and the console's username in
//     another case ("Admin", which MySQL takes as another user);
//   - the port turned on and off;
//   - without TLS and over TLS;
//   - a client that starts with mysql_native_password and one that starts
//     with caching_sha2_password;
//   - a wrong password and an empty one;
//   - the port's method native and caching_sha2_password;
//   - a change of user (COM_CHANGE_USER) to each of them;
//   - the console not answering, or refusing for its own limit;
//   - an address that used up its attempts;
//   - and the logins that must keep working: an application login, the
//     monitor login, the port's password and the admin, with and without
//     TLS, and a login password replaced in the web interface, which the
//     next login over TLS must ask for (no cache).

const greetPortPw = "port-pw"

// greetPort is a router port with the console's login, a server "shop" with
// an application login app1/pw1, a monitor login monitor/mon-pw, and the
// port turned on (port-pw) or off.
type greetPort struct {
	addr    string
	admin   *adminLogin
	fc      *fakeConsole
	f       routerFiles
	srv     *console.Server
	shopID  string
	console *httptest.Server
}

func newGreetPort(t *testing.T, portOn bool, method string) *greetPort {
	t.Helper()
	f := newRouterFiles(t)
	shop, err := f.owner.Add(console.ServerEntry{Name: "shop", DSN: "u:p@tcp(127.0.0.1:1)/idx_shop"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.owner.SetPortLogin(shop.ID, "app1", "pw1"); err != nil {
		t.Fatal(err)
	}
	st := f.settings("")
	if err := console.SetAuthPassword(st.AuthFile, "admin", "Adm1n-pass"); err != nil {
		t.Fatal(err)
	}
	body := "version: 1\nenabled: false\npassword: " + greetPortPw + "\nmonitor_user: monitor\nmonitor_password: mon-pw\n"
	if portOn {
		body = strings.Replace(body, "enabled: false", "enabled: true", 1)
	}
	writeFileAtomic(t, f.portFile, body)
	srv, runner, err := newRouterConsole(st, console.SQLPool{Workers: 1, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go srv.FollowFiles(ctx, 20*time.Millisecond)
	waitUntil(t, "the router to read the port's settings", func() bool {
		return (len(srv.FlashbackPasswords()) > 0) == portOn
	})
	if portOn {
		waitUntil(t, "the router to read the monitor login", func() bool {
			_, ok, _ := srv.MonitorPasswordFor("monitor")
			return ok
		})
	}

	fc := &fakeConsole{}
	ts := httptest.NewServer(fc.handler("Adm1n-pass"))
	t.Cleanup(ts.Close)
	a := newAdminLogin(srv, ts.URL)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := flashbackConfig{Admin: a, AuthMethod: method}
	done := make(chan error, 1)
	go func() { done <- serveFlashback(ctx, srv, ln, cfg) }()
	t.Cleanup(func() { cancel(); <-done })
	return &greetPort{addr: ln.Addr().String(), admin: a, fc: fc, f: f, srv: srv, shopID: shop.ID, console: ts}
}

func writeFileAtomic(t *testing.T, path, body string) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// resetLimit forgets every failed login the router counted, so each case
// starts from the same state.
func (p *greetPort) resetLimit() {
	p.admin.mu.Lock()
	p.admin.failures = map[string][]time.Time{}
	p.admin.mu.Unlock()
}

// rawLogin is a MySQL client written down to the packet: it logs in as user
// with password, starting with plugin start, over TLS or not, and records
// every packet the port answers with until the login ends. What changes on
// every connection anyway (the salt an auth switch carries, the client's
// address in an error) is masked; everything else is kept byte for byte.
type rawLogin struct {
	c    net.Conn
	seq  uint8
	salt []byte
	tls  bool
}

func (r *rawLogin) read() ([]byte, error) {
	var h [4]byte
	if _, err := io.ReadFull(r.c, h[:]); err != nil {
		return nil, err
	}
	n := int(h[0]) | int(h[1])<<8 | int(h[2])<<16
	r.seq = h[3]
	p := make([]byte, n)
	_, err := io.ReadFull(r.c, p)
	return p, err
}

func (r *rawLogin) write(p []byte) error {
	r.seq++
	h := []byte{byte(len(p)), byte(len(p) >> 8), byte(len(p) >> 16), r.seq}
	_, err := r.c.Write(append(h, p...))
	return err
}

func scramble(plugin string, salt []byte, password string) []byte {
	if password == "" {
		return nil
	}
	switch plugin {
	case gomysql.AUTH_NATIVE_PASSWORD:
		return gomysql.CalcNativePassword(salt, []byte(password))
	case gomysql.AUTH_CACHING_SHA2_PASSWORD:
		return gomysql.CalcCachingSha2Password(salt, []byte(password))
	case gomysql.AUTH_SHA256_PASSWORD:
		if password == "" {
			return []byte{0}
		}
		return []byte{1} // ask for the public key
	}
	return nil
}

var (
	rawHostRE = regexp.MustCompile(`@'[^']*'`)
	rawWaitRE = regexp.MustCompile(`try again in \d+s`)
)

// greet opens a connection and reads the server's greeting.
func greet(addr string, useTLS bool) (*rawLogin, error) {
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	_ = c.SetDeadline(time.Now().Add(20 * time.Second))
	r := &rawLogin{c: c, tls: useTLS}
	g, err := r.read()
	if err != nil {
		c.Close()
		return nil, err
	}
	// protocol 10, version NUL, id 4, salt 8, filler, caps 2, charset, status
	// 2, caps 2, auth length, 10 reserved, salt rest NUL, plugin NUL.
	i := bytes.IndexByte(g[1:], 0) + 2
	salt := append([]byte(nil), g[i+4:i+12]...)
	j := i + 12 + 1 + 2 + 1 + 2 + 2 + 1 + 10
	salt = append(salt, g[j:j+12]...)
	r.salt = salt
	return r, nil
}

func clientCaps(useTLS bool) uint32 {
	c := gomysql.CLIENT_LONG_PASSWORD | gomysql.CLIENT_PROTOCOL_41 | gomysql.CLIENT_SECURE_CONNECTION |
		gomysql.CLIENT_PLUGIN_AUTH | gomysql.CLIENT_TRANSACTIONS
	if useTLS {
		c |= gomysql.CLIENT_SSL
	}
	return c
}

// login sends the handshake response and records the server's packets.
func (r *rawLogin) login(user, password, start string) []string {
	caps := clientCaps(r.tls)
	head := make([]byte, 32)
	binary.LittleEndian.PutUint32(head, caps)
	binary.LittleEndian.PutUint32(head[4:], 1<<24)
	head[8] = 33
	if r.tls {
		if err := r.write(head); err != nil {
			return []string{"write: " + err.Error()}
		}
		tc := tls.Client(r.c, &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // the port's own certificate, made up at startup
		if err := tc.Handshake(); err != nil {
			return []string{"tls: " + err.Error()}
		}
		r.c = tc
	}
	auth := scramble(start, r.salt, password)
	p := append(append([]byte(nil), head...), user...)
	p = append(p, 0, byte(len(auth)))
	p = append(p, auth...)
	p = append(p, start...)
	p = append(p, 0)
	if err := r.write(p); err != nil {
		return []string{"write: " + err.Error()}
	}
	return r.record(user, password)
}

// record reads the server's packets until the login (or a change of user)
// ends, answering what a client answers.
func (r *rawLogin) record(user, password string) []string {
	var got []string
	for {
		p, err := r.read()
		if err != nil {
			return append(got, "closed")
		}
		switch {
		case len(p) == 0:
			return append(got, "empty packet")
		case p[0] == 0x00:
			return append(got, "OK "+hex.EncodeToString(p))
		case p[0] == 0xFF:
			msg := string(p[9:])
			msg = strings.ReplaceAll(msg, "'"+user+"'", "'U'")
			msg = rawHostRE.ReplaceAllString(msg, "@'H'")
			msg = rawWaitRE.ReplaceAllString(msg, "try again in Ns")
			return append(got, fmt.Sprintf("ERR %d %s %s", binary.LittleEndian.Uint16(p[1:3]), p[3:9], msg))
		case p[0] == 0xFE:
			name, rest, _ := bytes.Cut(p[1:], []byte{0})
			plugin := string(name)
			salt := rest
			if len(salt) > 20 {
				salt = salt[:20]
			}
			got = append(got, fmt.Sprintf("SWITCH %s salt=%d", plugin, len(rest)))
			r.salt = append([]byte(nil), salt...)
			if err := r.write(scramble(plugin, salt, password)); err != nil {
				return append(got, "write: "+err.Error())
			}
		case p[0] == 0x01 && len(p) == 2 && p[1] == gomysql.CACHE_SHA2_FAST_AUTH:
			got = append(got, "FAST_AUTH_OK")
		case p[0] == 0x01 && len(p) == 2 && p[1] == gomysql.CACHE_SHA2_FULL_AUTH:
			got = append(got, "FULL_AUTH")
			answer := []byte{2} // without TLS: ask for the public key
			if r.tls {
				answer = append([]byte(password), 0)
			}
			if err := r.write(answer); err != nil {
				return append(got, "write: "+err.Error())
			}
		case p[0] == 0x01:
			// The server's public key: the password, ended by a NUL and mixed
			// with the salt, encrypted with it (what a client does without TLS).
			got = append(got, "PUBLIC_KEY")
			blk, _ := pem.Decode(p[1:])
			if blk == nil {
				return append(got, "bad public key")
			}
			pub, err := x509.ParsePKIXPublicKey(blk.Bytes)
			key, ok := pub.(*rsa.PublicKey)
			if err != nil || !ok {
				return append(got, "bad public key")
			}
			plain := gomysql.Xor(append([]byte(password), 0), r.salt)
			enc, err := rsa.EncryptOAEP(sha1.New(), rand.Reader, key, plain, nil)
			if err != nil {
				return append(got, "encrypt: "+err.Error())
			}
			if err := r.write(enc); err != nil {
				return append(got, "write: "+err.Error())
			}
		default:
			return append(got, "unexpected "+hex.EncodeToString(p))
		}
	}
}

// changeUser sends COM_CHANGE_USER on a logged-in connection and records the
// answer.
func (r *rawLogin) changeUser(user, password string) []string {
	r.seq = 255 // a command starts a new sequence at 0
	p := []byte{gomysql.COM_CHANGE_USER}
	p = append(p, user...)
	p = append(p, 0)
	auth := scramble(gomysql.AUTH_NATIVE_PASSWORD, r.salt, password)
	p = append(p, byte(len(auth)))
	p = append(p, auth...)
	p = append(p, 0, 33, 0)
	p = append(p, gomysql.AUTH_NATIVE_PASSWORD...)
	p = append(p, 0)
	if err := r.write(p); err != nil {
		return []string{"write: " + err.Error()}
	}
	return r.record(user, password)
}

func rawAttempt(t *testing.T, addr, user, password, start string, useTLS bool) []string {
	t.Helper()
	r, err := greet(addr, useTLS)
	if err != nil {
		t.Fatalf("greeting: %v", err)
	}
	defer r.c.Close()
	return r.login(user, password, start)
}

var greetUsers = []string{"admin", "nobody", "shop", "app1", "monitor", "Admin"}

// TestAdminGreetingSameForEveryUser is the matrix: for every way of logging
// in, every username gets the same packets for a password that is not its
// own.
func TestAdminGreetingSameForEveryUser(t *testing.T) {
	prev := shim.FailFloor
	shim.FailFloor = 20 * time.Millisecond
	defer func() { shim.FailFloor = prev }()
	for _, portOn := range []bool{true, false} {
		for _, method := range []string{"", gomysql.AUTH_CACHING_SHA2_PASSWORD} {
			p := newGreetPort(t, portOn, method)
			for _, useTLS := range []bool{false, true} {
				for _, start := range []string{gomysql.AUTH_NATIVE_PASSWORD, gomysql.AUTH_CACHING_SHA2_PASSWORD} {
					for _, pw := range []string{"Wr0ng-pw", ""} {
						name := fmt.Sprintf("port_on=%v method=%q tls=%v start=%s password=%q", portOn, method, useTLS, start, pw)
						byUser := map[string][]string{}
						for _, u := range greetUsers {
							p.resetLimit()
							byUser[u] = rawAttempt(t, p.addr, u, pw, start, useTLS)
						}
						want := strings.Join(byUser["nobody"], " | ")
						if !strings.Contains(want, "ERR 1045") {
							t.Errorf("%s: an unknown user's login ended %q, want a 1045", name, want)
						}
						// An empty password is refused as MySQL refuses it.
						if wantNo := pw == ""; strings.Contains(want, "(using password: NO)") != wantNo {
							t.Errorf("%s: %q, want \"using password: NO\" = %v", name, want, wantNo)
						}
						for _, u := range greetUsers {
							if got := strings.Join(byUser[u], " | "); got != want {
								t.Errorf("%s:\n  %-8s %s\n  %-8s %s", name, u, got, "nobody", want)
							}
						}
						if useTLS {
							// Over TLS, every username is offered caching_sha2_password.
							if pw != "" && !strings.Contains(want, "FULL_AUTH") {
								t.Errorf("%s: over TLS the login went %q, want the full authentication", name, want)
							}
						}
					}
				}
			}
		}
	}
}

// TestAdminGreetingChangeUser: COM_CHANGE_USER to the console's username is
// answered as one to any other username.
func TestAdminGreetingChangeUser(t *testing.T) {
	p := newGreetPort(t, true, "")
	byUser := map[string]string{}
	for _, u := range []string{"admin", "nobody", "shop", "Admin"} {
		for _, useTLS := range []bool{false, true} {
			r, err := greet(p.addr, useTLS)
			if err != nil {
				t.Fatal(err)
			}
			start := gomysql.AUTH_NATIVE_PASSWORD
			if got := r.login("app1", "pw1", start); !strings.HasPrefix(got[len(got)-1], "OK") {
				t.Fatalf("app1 (tls=%v) could not log in: %q", useTLS, got)
			}
			byUser[fmt.Sprint(u, useTLS)] = strings.Join(r.changeUser(u, "Wr0ng-pw"), " | ")
			r.c.Close()
		}
	}
	for _, useTLS := range []bool{false, true} {
		want := byUser[fmt.Sprint("nobody", useTLS)]
		if !strings.Contains(want, "ERR 1045") {
			t.Errorf("tls=%v: a change of user to an unknown user went %q, want a 1045", useTLS, want)
		}
		for _, u := range []string{"admin", "shop", "Admin"} {
			if got := byUser[fmt.Sprint(u, useTLS)]; got != want {
				t.Errorf("tls=%v: a change of user to %s went %q, to an unknown user %q", useTLS, u, got, want)
			}
		}
	}
}

// TestAdminGreetingConsoleTroubles: the console not answering, answering
// its own limit or an error, is the 1045 a wrong password gets, and the
// router's log says why.
func TestAdminGreetingConsoleTroubles(t *testing.T) {
	prev := shim.FailFloor
	shim.FailFloor = 20 * time.Millisecond
	defer func() { shim.FailFloor = prev }()
	var logs lockedBuffer
	prevLog := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(prevLog)
	p := newGreetPort(t, true, "")
	start := gomysql.AUTH_CACHING_SHA2_PASSWORD
	p.resetLimit()
	want := strings.Join(rawAttempt(t, p.addr, "nobody", "Wr0ng-pw", start, true), " | ")
	for _, c := range []struct {
		status int
		log    string
	}{
		{429, "its own limit"},
		{503, "answered an error"},
	} {
		p.fc.mu.Lock()
		p.fc.status = c.status
		p.fc.mu.Unlock()
		p.resetLimit()
		if got := strings.Join(rawAttempt(t, p.addr, "admin", "Adm1n-pass", start, true), " | "); got != want {
			t.Errorf("the console answering %d: the admin got %q, a wrong password %q", c.status, got, want)
		}
		if !strings.Contains(logs.String(), c.log) {
			t.Errorf("the console answering %d: the log does not say %q:\n%s", c.status, c.log, logs.String())
		}
	}
	p.console.Close()
	p.resetLimit()
	if got := strings.Join(rawAttempt(t, p.addr, "admin", "Adm1n-pass", start, true), " | "); got != want {
		t.Errorf("the console not answering: the admin got %q, a wrong password %q", got, want)
	}
	if !strings.Contains(logs.String(), "does not answer") {
		t.Errorf("the console not answering: the log does not say so:\n%s", logs.String())
	}
	if strings.Contains(logs.String(), "Adm1n-pass") {
		t.Error("the router's log holds the admin's password")
	}
}

// TestAdminGreetingLockedAddress: once an address used up its attempts,
// every username gets the same refusal from it, and an application login
// with its own password still gets in.
func TestAdminGreetingLockedAddress(t *testing.T) {
	prev := shim.FailFloor
	shim.FailFloor = 0
	defer func() { shim.FailFloor = prev }()
	p := newGreetPort(t, true, "")
	start := gomysql.AUTH_CACHING_SHA2_PASSWORD
	for _, first := range []string{"admin", "nobody"} {
		p.resetLimit()
		for i := 0; i < adminLoginFailures; i++ {
			rawAttempt(t, p.addr, first, "Wr0ng-pw", start, true)
		}
		byUser := map[string]string{}
		for _, u := range []string{"admin", "nobody", "shop"} {
			byUser[u] = strings.Join(rawAttempt(t, p.addr, u, "Wr0ng-pw", start, true), " | ")
		}
		if !strings.Contains(byUser["nobody"], "too many failed logins from this address") {
			t.Errorf("after %d failures as %s, an unknown user got %q, want the refusal", adminLoginFailures, first, byUser["nobody"])
		}
		for _, u := range []string{"admin", "shop"} {
			if byUser[u] != byUser["nobody"] {
				t.Errorf("after failures as %s: %s got %q, an unknown user %q", first, u, byUser[u], byUser["nobody"])
			}
		}
		if got := rawAttempt(t, p.addr, "app1", "pw1", start, true); !strings.HasPrefix(got[len(got)-1], "OK") {
			t.Errorf("after failures as %s, the application login with its own password over TLS: %q, want in", first, got)
		}
	}
}

// TestAdminGreetingTime: a failed login over TLS is answered no sooner than
// FailFloor, whoever it names, and the admin and an unknown user take about
// the same time.
func TestAdminGreetingTime(t *testing.T) {
	prev := shim.FailFloor
	shim.FailFloor = 150 * time.Millisecond
	defer func() { shim.FailFloor = prev }()
	p := newGreetPort(t, true, "")
	start := gomysql.AUTH_CACHING_SHA2_PASSWORD
	median := func(u string) time.Duration {
		var ds []time.Duration
		for i := 0; i < 9; i++ {
			p.resetLimit()
			t0 := time.Now()
			rawAttempt(t, p.addr, u, "Wr0ng-pw", start, true)
			ds = append(ds, time.Since(t0))
		}
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		if ds[0] < shim.FailFloor {
			t.Errorf("%s: a failure answered in %s, under the floor %s", u, ds[0], shim.FailFloor)
		}
		return ds[len(ds)/2]
	}
	a, n := median("admin"), median("nobody")
	if d := a - n; d > 60*time.Millisecond || d < -60*time.Millisecond {
		t.Errorf("median failure: the admin %s, an unknown user %s; want within 60ms", a, n)
	}
	t.Logf("median failure over TLS: admin %s, unknown user %s", a, n)
}

// TestAdminGreetingLoginsStillWork: the logins that open something keep
// logging in, with and without TLS, whichever method the client starts
// with; and a login password replaced in the web interface is asked for at
// the next login over TLS (no cache). The handshake alone is looked at: the
// servers' indexes here answer nothing.
func TestAdminGreetingLoginsStillWork(t *testing.T) {
	p := newGreetPort(t, true, "")
	in := func(user, pass string, useTLS bool, start string) bool {
		p.resetLimit()
		got := rawAttempt(t, p.addr, user, pass, start, useTLS)
		return strings.HasPrefix(got[len(got)-1], "OK")
	}
	for _, useTLS := range []bool{false, true} {
		for _, start := range []string{gomysql.AUTH_NATIVE_PASSWORD, gomysql.AUTH_CACHING_SHA2_PASSWORD} {
			for _, c := range []struct{ user, pw string }{
				{"app1", "pw1"}, {"app1", greetPortPw}, {"monitor", "mon-pw"}, {"shop", greetPortPw},
			} {
				if !in(c.user, c.pw, useTLS, start) {
					t.Errorf("tls=%v start=%s: %s with %q did not log in", useTLS, start, c.user, c.pw)
				}
			}
			if in("app1", "Wr0ng", useTLS, start) || in("monitor", greetPortPw, useTLS, start) {
				t.Errorf("tls=%v start=%s: a wrong password logged in", useTLS, start)
			}
			if got := in("admin", "Adm1n-pass", useTLS, start); got != useTLS {
				t.Errorf("tls=%v start=%s: the admin logged in = %v, want %v (TLS only)", useTLS, start, got, useTLS)
			}
		}
	}
	// Rotated: the old password stops opening app1 at the next login.
	if _, err := p.f.owner.SetPortLogin(p.shopID, "app1", "pw1-new"); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the router to read the new login password", func() bool {
		pws, _ := p.srv.FlashbackPasswordsFor("app1")
		return strings.Contains(strings.Join(pws, ","), "pw1-new")
	})
	for _, useTLS := range []bool{true, false} {
		if in("app1", "pw1", useTLS, gomysql.AUTH_CACHING_SHA2_PASSWORD) {
			t.Errorf("tls=%v: the replaced login password still logs in", useTLS)
		}
		if !in("app1", "pw1-new", useTLS, gomysql.AUTH_CACHING_SHA2_PASSWORD) {
			t.Errorf("tls=%v: the new login password does not log in", useTLS)
		}
	}
}

// TestAdminGreetingTimeUnderAttack: with failed logins from many addresses
// slowing every login down, and a console that takes a while to check, the
// admin and an unknown user still take the same time: the slowdown is
// waited out before the floor starts, for both, so it cannot hide the
// console's check inside the floor for the admin alone.
func TestAdminGreetingTimeUnderAttack(t *testing.T) {
	prev := shim.FailFloor
	shim.FailFloor = 150 * time.Millisecond
	defer func() { shim.FailFloor = prev }()
	p := newGreetPort(t, true, "")
	p.fc.mu.Lock()
	p.fc.wait = 100 * time.Millisecond
	p.fc.mu.Unlock()
	// 31 failures from 31 other addresses: every login waits a step.
	attack := func() {
		p.admin.mu.Lock()
		p.admin.failures = map[string][]time.Time{}
		for i := 0; i < adminLoginGlobal+1; i++ {
			p.admin.failures[fmt.Sprintf("10.66.0.%d", i+1)] = []time.Time{time.Now()}
		}
		p.admin.mu.Unlock()
	}
	start := gomysql.AUTH_CACHING_SHA2_PASSWORD
	median := func(u string) time.Duration {
		var ds []time.Duration
		for i := 0; i < 7; i++ {
			attack()
			t0 := time.Now()
			rawAttempt(t, p.addr, u, "Wr0ng-pw", start, true)
			ds = append(ds, time.Since(t0))
		}
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		return ds[len(ds)/2]
	}
	a, n := median("admin"), median("nobody")
	t.Logf("under attack, median failure over TLS: admin %s, unknown user %s", a, n)
	if d := a - n; d > 50*time.Millisecond || d < -50*time.Millisecond {
		t.Errorf("under attack the admin takes %s and an unknown user %s; want within 50ms", a, n)
	}
}

// TestAdminGreetingTimeRealConsole: the console's real login (bcrypt and a
// request) against FailFloor: the admin's failure and an unknown user's take
// about the same time, which says the floor covers the real check.
func TestAdminGreetingTimeRealConsole(t *testing.T) {
	srv, _ := adminConsole(t, "admin", "Adm1n-pass", "shop")
	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Serve(ctx, hl) }()
	a := newAdminLogin(srv, "http://"+hl.Addr().String())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- serveFlashback(ctx, srv, ln, flashbackConfig{Admin: a}) }()
	defer func() { cancel(); <-done }()
	reset := func() {
		a.mu.Lock()
		a.failures = map[string][]time.Time{}
		a.mu.Unlock()
	}
	start := gomysql.AUTH_CACHING_SHA2_PASSWORD
	var verifyTimes []time.Duration
	median := func(u string) time.Duration {
		var ds []time.Duration
		for i := 0; i < 9; i++ {
			reset()
			t0 := time.Now()
			rawAttempt(t, ln.Addr().String(), u, "Wr0ng-pw", start, true)
			ds = append(ds, time.Since(t0))
		}
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		return ds[len(ds)/2]
	}
	for i := 0; i < 5; i++ {
		reset()
		t0 := time.Now()
		_, _ = a.verify(tcpAddr("10.5.0.1"), "admin", "Wr0ng-pw")
		verifyTimes = append(verifyTimes, time.Since(t0))
	}
	sort.Slice(verifyTimes, func(i, j int) bool { return verifyTimes[i] < verifyTimes[j] })
	am, nm := median("admin"), median("nobody")
	t.Logf("the console's own check of a wrong password: median %s, slowest %s; floor %s; median failure over TLS: admin %s, unknown user %s",
		verifyTimes[2], verifyTimes[4], shim.FailFloor, am, nm)
	if verifyTimes[4] >= shim.FailFloor {
		t.Errorf("the console's check took %s, past the floor %s: the admin's failures take longer than other usernames'", verifyTimes[4], shim.FailFloor)
	}
	if d := am - nm; d > 60*time.Millisecond || d < -60*time.Millisecond {
		t.Errorf("median failure: the admin %s, an unknown user %s; want within 60ms", am, nm)
	}
}
