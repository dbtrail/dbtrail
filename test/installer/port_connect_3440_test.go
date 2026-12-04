package installer

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
)

// #3440: with Docker, `./dbtrail port connect <server>` runs the mysql client
// of the machine Docker runs on: DBTrail's container has none. The program
// in the container checks the server and prints the option file; the script
// keeps it in a private folder, runs the client on the published address,
// and removes the folder when the client ends.

const connectDockerStub = `#!/bin/sh
if [ "$1 $2" = "compose version" ]; then exit 0; fi
printf '%s\n' "$*" >> "$STUB_LOG"
if [ "$1 $2" = "compose port" ]; then
  if [ "$3" = pg-router ]; then [ -n "$STUB_PGPORT" ] || exit 1; printf '%s\n' "$STUB_PGPORT"; exit 0; fi
  [ -n "$STUB_PORT" ] || exit 1
  printf '%s\n' "$STUB_PORT"
  exit 0
fi
case "$*" in
  *"--print-psql kind"*)
    cat > /dev/null # it must not take what is piped to the client
    if [ -n "$STUB_KINDERR" ]; then printf '%s\n' "$STUB_KINDERR" >&2; exit 7; fi
    printf '%s\n' "${STUB_KIND:-other}"
    exit 0 ;;
  *"--print-psql connection"*)
    cat > /dev/null
    if [ -n "$STUB_FAIL" ]; then echo 'there is no server "nope"' >&2; exit 3; fi
    printf '%s' "$STUB_CONN"
    [ -z "$STUB_SIGNAL" ] || { kill -s "$STUB_SIGNAL" 0; /bin/sleep 5; }
    exit 0 ;;
  *--print-option-file*)
    if [ -n "$STUB_FAIL" ]; then echo 'there is no server "nope"' >&2; exit 3; fi
    if [ -n "$STUB_FILE" ]; then printf '%s' "$STUB_FILE"; else
      printf '[client]\nhost=127.0.0.1\nport=3309\nprotocol=tcp\nuser=shop\npassword=bfp_0123456789abcdef0123456789abcdef0123456789abcdef\n'
    fi
    [ -z "$STUB_SIGNAL" ] || { kill -s "$STUB_SIGNAL" 0; /bin/sleep 5; }
    exit 0 ;;
esac
exit 0
`

const connectClientStub = `#!/bin/sh
f=${1#--defaults-file=}
{
  printf 'self=%s\n' "$0"
  for a in "$@"; do printf 'arg=%s\n' "$a"; done
  printf 'mode=%s\n' "$(stat -c %a "$f" 2>/dev/null || stat -f %Lp "$f")"
  printf 'dirmode=%s\n' "$(stat -c %a "$(dirname "$f")" 2>/dev/null || stat -f %Lp "$(dirname "$f")")"
  printf 'file=%s\n' "$(tr '\n' '|' < "$f")"
  printf 'login=%s\n' "$MYSQL_TEST_LOGIN_FILE"
} > "$CLIENT_LOG"
if [ -n "$CLIENT_CANCELS" ]; then trap : INT; kill -s INT 0; printf 'went=on\n' >> "$CLIENT_LOG"; exit 0; fi
[ -z "$CLIENT_SIGNAL" ] || { kill -s "$CLIENT_SIGNAL" 0; /bin/sleep 5; }
exit ${CLIENT_EXIT:-0}
`

type connectRun struct {
	out, docker, client string
	code                int
	tmp                 string
}

func (r connectRun) clientField(name string) []string {
	var out []string
	for _, line := range strings.Split(r.client, "\n") {
		if v, ok := strings.CutPrefix(line, name+"="); ok {
			out = append(out, v)
		}
	}
	return out
}

// runConnect runs dbtrail.sh with a PATH of the tools it uses, the stand-in
// docker, and the stand-in client under the names in clients.
func runConnect(t *testing.T, clients []string, env []string, args ...string) connectRun {
	t.Helper()
	return runConnectWith(t, clients, nil, env, args...)
}

// runConnectWith is runConnect with some tools replaced by scripts.
func runConnectWith(t *testing.T, clients []string, scripts map[string]string, env []string, args ...string) connectRun {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(root, "dbtrail.sh"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	stack := filepath.Join(dir, "my stack")
	tmp := filepath.Join(dir, "tmp")
	for _, d := range []string{bin, stack, tmp} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// Only these tools: a mysql in /usr/bin must not stand in for "none".
	for _, tool := range []string{"sh", "cat", "sed", "tr", "uname", "mktemp", "rm", "dirname", "basename", "readlink", "tail", "stat", "grep", "awk"} {
		p, err := exec.LookPath(tool)
		if err != nil {
			t.Fatalf("%s: %v", tool, err)
		}
		if body, ok := scripts[tool]; ok {
			if err := os.WriteFile(filepath.Join(bin, tool), []byte(body), 0o755); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.Symlink(p, filepath.Join(bin, tool)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(connectDockerStub), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, c := range clients {
		body := connectClientStub
		if c == "psql" {
			body = psqlStub
		}
		if err := os.WriteFile(filepath.Join(bin, c), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	script := filepath.Join(stack, "dbtrail")
	if err := os.WriteFile(script, body, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stack, "docker-compose.yml"), []byte("services: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dlog, clog := filepath.Join(dir, "docker.log"), filepath.Join(dir, "client.log")
	cmd := exec.Command(script, args...)
	cmd.Dir = dir
	// RUN_IN_STACK=1: run as ./dbtrail from the stack's folder, as the guide does.
	if slices.Contains(env, "RUN_IN_STACK=1") {
		cmd = exec.Command("./dbtrail", args...)
		cmd.Dir = stack
	}
	// A group of its own: a stand-in can signal it, as a terminal does.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stdin = strings.NewReader("piped")
	cmd.Env = append([]string{"PATH=" + bin, "HOME=" + dir, "TMPDIR=" + tmp, "STUB_LOG=" + dlog, "CLIENT_LOG=" + clog}, env...)
	out, err := cmd.CombinedOutput()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		t.Fatalf("run: %v\n%s", err, out)
	}
	d, _ := os.ReadFile(dlog)
	c, _ := os.ReadFile(clog)
	return connectRun{out: string(out), docker: string(d), client: string(c), code: code, tmp: tmp}
}

func TestDbtrailCLI_portConnectRunsTheClientOfThisMachine(t *testing.T) {
	r := runConnect(t, []string{"mysql", "mariadb"}, []string{"STUB_PORT=0.0.0.0:3310"}, "port", "connect", "shop@copy", "-e", "SELECT 1", "--defaults-file=/x", "--table")
	if r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.out)
	}
	if !strings.Contains(r.docker, "compose port router 3309") || !strings.Contains(r.docker, "bintrail-console port connect --print-option-file shop@copy\n") {
		t.Errorf("docker was asked:\n%s", r.docker)
	}
	if strings.Contains(r.docker, "SELECT 1") {
		t.Errorf("the client's arguments went to the container:\n%s", r.docker)
	}
	args := r.clientField("arg")
	if self := r.clientField("self"); len(self) != 1 || filepath.Base(self[0]) != "mysql" {
		t.Errorf("ran %v, want mysql first", self)
	}
	if len(args) != 7 || !strings.HasPrefix(args[0], "--defaults-file="+r.tmp+"/dbtrail-port.") {
		t.Fatalf("args %q", args)
	}
	want := []string{"--host=127.0.0.1", "--port=3310", "-e", "SELECT 1", "--defaults-file=/x", "--table"}
	if !sameArgs(args[1:], want) {
		t.Errorf("args %q, want %q after the file", args[1:], want)
	}
	if m := r.clientField("mode"); len(m) != 1 || m[0] != "600" {
		t.Errorf("file mode %v", m)
	}
	if m := r.clientField("dirmode"); len(m) != 1 || m[0] != "700" {
		t.Errorf("folder mode %v", m)
	}
	// Rebuilt here from the user and password lines alone.
	if f := r.clientField("file"); len(f) != 1 || f[0] != "[client]|protocol=tcp|user=shop|password=bfp_0123456789abcdef0123456789abcdef0123456789abcdef|" {
		t.Errorf("file %v", f)
	}
	if l := r.clientField("login"); len(l) != 1 || !strings.HasPrefix(l[0], r.tmp+"/dbtrail-port.") {
		t.Errorf("MYSQL_TEST_LOGIN_FILE %v", l)
	}
	for _, a := range args {
		if strings.Contains(a, "bfp_0123456789abcdef0123456789abcdef0123456789abcdef") {
			t.Errorf("the password is on the command line: %q", a)
		}
	}
	if left, _ := os.ReadDir(r.tmp); len(left) != 0 {
		t.Errorf("left behind in TMPDIR: %v", left)
	}
}

func TestDbtrailCLI_portConnectEdges(t *testing.T) {
	// mariadb alone; an IPv6 address published.
	r := runConnect(t, []string{"mariadb"}, []string{"STUB_PORT=[::1]:3309"}, "port", "connect", "shop")
	if self := r.clientField("self"); r.code != 0 || len(self) != 1 || filepath.Base(self[0]) != "mariadb" {
		t.Errorf("mariadb: exit %d %v %s", r.code, self, r.out)
	}
	if args := r.clientField("arg"); len(args) < 3 || args[1] != "--host=::1" || args[2] != "--port=3309" {
		t.Errorf("IPv6: %q", r.clientField("arg"))
	}

	// The client's exit code is the command's, and the folder still goes.
	r = runConnect(t, []string{"mysql"}, []string{"STUB_PORT=127.0.0.1:3309", "CLIENT_EXIT=3"}, "port", "connect", "shop")
	if r.code != 3 {
		t.Errorf("exit %d, want the client's 3", r.code)
	}
	if left, _ := os.ReadDir(r.tmp); len(left) != 0 {
		t.Errorf("left behind after a failure: %v", left)
	}

	// The program refuses the server: its words, its exit, no client.
	r = runConnect(t, []string{"mysql"}, []string{"STUB_PORT=127.0.0.1:3309", "STUB_FAIL=1"}, "port", "connect", "nope")
	if r.code != 3 || r.client != "" || !strings.Contains(r.out, `there is no server "nope"`) || strings.Contains(r.out, "did not answer") {
		t.Errorf("refused: exit %d client %q out %s", r.code, r.client, r.out)
	}
	if left, _ := os.ReadDir(r.tmp); len(left) != 0 {
		t.Errorf("left behind after a refusal: %v", left)
	}

	// What the container prints carries an option of its own: it does not
	// reach the client's file. A quoted name keeps its quotes and escapes.
	r = runConnect(t, []string{"mysql"}, []string{"STUB_PORT=127.0.0.1:3309",
		"STUB_FILE=[client]\nhost=evil\npager=/bin/sh\n[mysql]\npager=/bin/sh\nuser=\"my shop \\\"#1\\\" été\"\npassword=bfp_0123456789abcdef0123456789abcdef0123456789abcdef\n"}, "port", "connect", "my shop")
	if f := r.clientField("file"); r.code != 0 || len(f) != 1 || f[0] != `[client]|protocol=tcp|user="my shop \"#1\" été"|password=bfp_0123456789abcdef0123456789abcdef0123456789abcdef|` {
		t.Errorf("extra options: exit %d file %v %s", r.code, f, r.out)
	}
	pw := "bfp_0123456789abcdef0123456789abcdef0123456789abcdef"
	long := strings.Repeat("a", 4096) + "pager=/bin/sh" + strings.Repeat("b", 5000-4096-13)
	for _, bad := range []string{
		"[client]\nuser=" + long + "\npassword=" + pw + "\n",
		"[client]\nuser=\"" + strings.Repeat("a", 4094) + "\\n[mysql]\\npager=/bin/sh" + strings.Repeat("b", 880) + "\"\npassword=" + pw + "\n",
		"[client]\nuser=shop\npassword=" + pw + "\n# " + strings.Repeat("c", 600) + "\n",
		"[client]\nuser=shop\npassword=bfp_secret\n",
		"[client]\nuser=shop\npassword=" + pw + "0\n",
		"[client]\nuser=shop\npassword=\"" + pw + "\"\n",
		"[client]\nuser=shop\npassword=a b\n",
		"[client]\nuser=shop\npassword=bfp_x\npassword=bfp_y\n",
		"[client]\nuser=shop\n",
		"[client]\nuser=\"open\npassword=bfp_x\n",
		"[client]\nuser=a\"b\npassword=bfp_x\n",
		"[client]\n# nothing\n",
	} {
		r = runConnect(t, []string{"mysql"}, []string{"STUB_PORT=127.0.0.1:3309", "STUB_FILE=" + bad}, "port", "connect", "shop")
		if r.code != 1 || r.client != "" || !(strings.Contains(r.out, "did not answer with the port's") || strings.Contains(r.out, "line longer than this command takes")) {
			t.Errorf("%q: exit %d client %q out %s", bad, r.code, r.client, r.out)
		}
		if left, _ := os.ReadDir(r.tmp); len(left) != 0 {
			t.Errorf("%q: left behind %v", bad, left)
		}
	}
	// The length check itself fails (here awk exits 2, as a grep refusing a
	// long interval did): refused, not read as "no long line".
	r = runConnectWith(t, []string{"mysql"}, map[string]string{"awk": "#!/bin/sh\nexit 2\n"}, []string{"STUB_PORT=127.0.0.1:3309"}, "port", "connect", "shop")
	if r.code != 1 || r.client != "" || !strings.Contains(r.out, "could not be checked") {
		t.Errorf("length check failing: exit %d client %q out %s", r.code, r.client, r.out)
	}
	// The check of the file as written, on its own: an awk that passes what
	// the container printed and fails on the client's file.
	realAwk, _ := exec.LookPath("awk")
	r = runConnectWith(t, []string{"mysql"}, map[string]string{"awk": "#!/bin/sh\nfor last; do :; done\ncase \"$last\" in */port.cnf) exit 1 ;; esac\nexec " + realAwk + " \"$@\"\n"}, []string{"STUB_PORT=127.0.0.1:3309"}, "port", "connect", "shop")
	if r.code != 1 || r.client != "" || !strings.Contains(r.out, "the client's option file has a line longer") {
		t.Errorf("final file check: exit %d client %q out %s", r.code, r.client, r.out)
	}
	// A line just past the bound is refused; one at it is taken.
	for n, ok := range map[int]bool{512 - len("user="): true, 513 - len("user="): false} {
		r = runConnect(t, []string{"mysql"}, []string{"STUB_PORT=127.0.0.1:3309", "STUB_FILE=[client]\nuser=" + strings.Repeat("u", n) + "\npassword=" + pw + "\n"}, "port", "connect", "shop")
		if (r.code == 0) != ok {
			t.Errorf("user line of %d bytes: exit %d %s", n+len("user="), r.code, r.out)
		}
	}

	// An address from Docker that is not one.
	r = runConnect(t, []string{"mysql"}, []string{"STUB_PORT=127.0.0.1:33 09"}, "port", "connect", "shop")
	if r.code != 1 || r.client != "" || !strings.Contains(r.out, "is not one to connect to") {
		t.Errorf("odd address: exit %d %s", r.code, r.out)
	}

	// The port is not published.
	r = runConnect(t, []string{"mysql"}, nil, "port", "connect", "shop")
	if r.code != 1 || r.client != "" || !strings.Contains(r.out, "not published on this machine") {
		t.Errorf("unpublished: exit %d %s", r.code, r.out)
	}
	if strings.Contains(r.docker, "--print-option-file") {
		t.Error("the password was fetched for a port that cannot be reached")
	}

	// No client here: said, with what to install; the container is not
	// asked for the password.
	r = runConnect(t, nil, []string{"STUB_PORT=127.0.0.1:3309"}, "port", "connect", "shop")
	if r.code != 1 || !strings.Contains(r.out, "no mysql or mariadb client is installed on this machine") || !strings.Contains(r.out, "Install") {
		t.Errorf("no client: exit %d %s", r.code, r.out)
	}
	if strings.Contains(r.docker, "--print-option-file") || strings.Contains(r.docker, "--print-psql connection") {
		t.Errorf("the password was fetched with no client to use it:\n%s", r.docker)
	}

	// Help, and a flag before the server: the program's, in the container.
	for _, args := range [][]string{{"port", "connect", "--help"}, {"port", "connect"}, {"port", "status"}} {
		r = runConnect(t, []string{"mysql"}, []string{"STUB_PORT=127.0.0.1:3309"}, args...)
		if r.client != "" || !strings.Contains(r.docker, "bintrail-console "+strings.Join(args, " ")) {
			t.Errorf("%q: client %q docker %s", args, r.client, r.docker)
		}
	}
}

// However it is ended, the password does not stay: while the container
// answers with it, and while the client runs.
func TestDbtrailCLI_portConnectSignals(t *testing.T) {
	for _, client := range []string{"mysql", "mariadb"} {
		for _, sig := range []string{"INT", "TERM", "HUP", "QUIT"} {
			for _, when := range []string{"STUB_SIGNAL", "CLIENT_SIGNAL"} {
				r := runConnect(t, []string{client}, []string{"STUB_PORT=127.0.0.1:3309", when + "=" + sig}, "port", "connect", "shop")
				if !strings.Contains(r.docker, "--print-option-file") || (r.client != "") != (when == "CLIENT_SIGNAL") || r.code == 0 {
					t.Errorf("%s %s=%s: exit %d client %q %s", client, when, sig, r.code, r.client, r.out)
				}
				if left, _ := os.ReadDir(r.tmp); len(left) != 0 {
					t.Errorf("%s %s=%s: left behind %v", client, when, sig, left)
				}
			}
		}
	}
}

// A Ctrl-C that cancels a statement does not change how the client's end is
// told.
func TestDbtrailCLI_portConnectCtrlCIsTheClients(t *testing.T) {
	r := runConnect(t, []string{"mysql"}, []string{"STUB_PORT=127.0.0.1:3309", "CLIENT_CANCELS=1"}, "port", "connect", "shop")
	if left, _ := os.ReadDir(r.tmp); r.code != 0 || len(r.clientField("went")) != 1 || len(left) != 0 {
		t.Errorf("exit %d client %q left %v %s", r.code, r.client, left, r.out)
	}
}

// A relative TMPDIR is the person's folder's.
func TestDbtrailCLI_portConnectRelativeTMPDIR(t *testing.T) {
	r := runConnect(t, []string{"mysql"}, []string{"STUB_PORT=127.0.0.1:3309", "TMPDIR=tmp"}, "port", "connect", "shop")
	args := r.clientField("arg")
	if r.code != 0 || len(args) < 1 || !strings.HasPrefix(args[0], "--defaults-file="+string(filepath.Separator)) || len(r.clientField("file")) != 1 {
		t.Errorf("exit %d args %q %s", r.code, args, r.out)
	}
	if left, _ := os.ReadDir(r.tmp); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
}
