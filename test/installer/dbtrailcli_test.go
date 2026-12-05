package installer

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// dbtrail.sh is the `dbtrail` command of a Docker Compose install: it runs
// the dbtrail that is inside the container. These tests run the real script
// against a stand-in docker that writes down what it was asked.

const cliDockerStub = `#!/bin/sh
if [ "$1 $2" = "compose version" ]; then [ -n "$STUB_NO_COMPOSE" ] && exit 1; exit 0; fi
{
  printf 'cwd=%s\n' "$PWD"
  for a in "$@"; do printf 'arg=%s\n' "$a"; done
  printf 'stdin=%s\n' "$(cat)"
} >> "$STUB_LOG"
exit ${STUB_EXIT:-0}
`

type cliRun struct {
	out    string
	code   int
	log    string
	stack  string
	script string
}

func (r cliRun) args() []string {
	var out []string
	for _, line := range strings.Split(r.log, "\n") {
		if a, ok := strings.CutPrefix(line, "arg="); ok {
			out = append(out, a)
		}
	}
	return out
}

// field is one thing the stand-in wrote down. stdin is written last and may
// hold several lines, so it reads to the end.
func (r cliRun) field(name string) string {
	if name == "stdin" {
		_, v, _ := strings.Cut(r.log, "\nstdin=")
		return strings.TrimSuffix(v, "\n")
	}
	for _, line := range strings.Split(r.log, "\n") {
		if v, ok := strings.CutPrefix(line, name+"="); ok {
			return v
		}
	}
	return ""
}

// runCLI installs the script as <stack>/dbtrail, as install.sh does, and
// runs `via` (the script itself when empty) from another folder.
func runCLI(t *testing.T, stdin string, prep func(stack string) (via string), env []string, args ...string) cliRun {
	t.Helper()
	return runCLIIn(t, nil, stdin, prep, env, args...)
}

// runCLIIn is runCLI from the folder in(stack) names; nil is another folder.
func runCLIIn(t *testing.T, in func(stack string) string, stdin string, prep func(stack string) (via string), env []string, args ...string) cliRun {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(root, "dbtrail.sh"))
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	bin := filepath.Join(tmp, "bin")
	stack := filepath.Join(tmp, "my stack") // a space, on purpose
	for _, d := range []string{bin, stack, filepath.Join(tmp, "elsewhere")} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(cliDockerStub), 0o755); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(stack, "dbtrail")
	if err := os.WriteFile(script, body, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stack, "docker-compose.yml"), []byte("services: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	via := script
	if prep != nil {
		if v := prep(stack); v != "" {
			via = v
		}
	}
	log := filepath.Join(tmp, "docker.log")
	cmd := exec.Command(via, args...)
	cmd.Dir = filepath.Join(tmp, "elsewhere")
	if in != nil {
		cmd.Dir = in(stack)
	}
	cmd.Stdin = strings.NewReader(stdin)
	cmd.Env = append([]string{"PATH=" + bin + ":/usr/bin:/bin", "HOME=" + tmp, "STUB_LOG=" + log}, env...)
	out, err := cmd.CombinedOutput()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		t.Fatalf("run %s: %v\n%s", via, err, out)
	}
	logged, _ := os.ReadFile(log)
	return cliRun{out: string(out), code: code, log: string(logged), stack: stack, script: script}
}

func sameArgs(got, want []string) bool {
	return strings.Join(got, "\x00") == strings.Join(want, "\x00")
}

func TestDbtrailCLI_runsTheCommandInTheContainer(t *testing.T) {
	r := runCLI(t, "", nil, nil, "server", "add", "-h", "db1", "--name", "my shop", "-u", "dbtrail", "--password-stdin")
	if r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.out)
	}
	// Not a terminal here, so no terminal is asked of Docker (-T). Every
	// word arrives as one word, the one with a space included.
	want := []string{"compose", "exec", "-T", "-e", "DBTRAIL_PROG=" + r.stack + "/dbtrail", "-e", "DBTRAIL_PROG_HERE=", "bintrail", "bintrail-console", "server", "add", "-h", "db1", "--name", "my shop", "-u", "dbtrail", "--password-stdin"}
	if !sameArgs(r.args(), want) {
		t.Errorf("docker was asked\n %q\nwant\n %q", r.args(), want)
	}
	// Run from the folder of docker-compose.yml, whatever folder it was
	// called from. (The real path: macOS temp folders are behind a link.)
	wantDir, _ := filepath.EvalSymlinks(r.stack)
	gotDir, _ := filepath.EvalSymlinks(r.field("cwd"))
	if gotDir != wantDir {
		t.Errorf("ran in %q, want the stack folder %q", gotDir, wantDir)
	}
}

func TestDbtrailCLI_passesStandardInputThrough(t *testing.T) {
	r := runCLI(t, "s3cret pw\n", nil, nil, "server", "add", "-h", "db1", "-u", "u", "--password-stdin")
	if got := r.field("stdin"); got != "s3cret pw" {
		t.Errorf("the container read %q on stdin, want the password", got)
	}
}

// --defaults-file names a file on this machine. The container cannot see
// it, so its text travels on standard input and the option becomes "-".
func TestDbtrailCLI_sendsTheOptionFileOnStandardInput(t *testing.T) {
	const cnf = "[client]\nhost=db1\nuser=dbtrail\npassword=\"a # b\"\n"
	for _, form := range []string{"two words", "one word", "tilde"} {
		t.Run(form, func(t *testing.T) {
			r := runCLIArgs(t, cnf, form)
			if r.code != 0 {
				t.Fatalf("exit %d: %s", r.code, r.out)
			}
			want := []string{"compose", "exec", "-T", "-e", "DBTRAIL_PROG=" + r.stack + "/dbtrail", "-e", "DBTRAIL_PROG_HERE=", "bintrail", "bintrail-console", "server", "add", "--defaults-file=-", "--name", "shop"}
			if !sameArgs(r.args(), want) {
				t.Errorf("docker was asked\n %q\nwant\n %q", r.args(), want)
			}
			// The whole file, byte for byte, and not what was on the
			// command's own standard input.
			if got := r.field("stdin"); got != strings.TrimSuffix(cnf, "\n") {
				t.Errorf("the container read %q on stdin, want the option file", got)
			}
		})
	}
}

// runCLIArgs runs `server add --defaults-file <form> --name shop` with the
// option file written under HOME.
func runCLIArgs(t *testing.T, cnf, form string) cliRun {
	t.Helper()
	var path string
	return runCLILate(t, "not this", func(stack string) []string {
		home := filepath.Dir(stack)
		path = filepath.Join(home, "my.cnf")
		if err := os.WriteFile(path, []byte(cnf), 0o600); err != nil {
			t.Fatal(err)
		}
		switch form {
		case "two words":
			return []string{"server", "add", "--defaults-file", path, "--name", "shop"}
		case "one word":
			return []string{"server", "add", "--defaults-file=" + path, "--name", "shop"}
		default:
			return []string{"server", "add", "--defaults-file=~/my.cnf", "--name", "shop"}
		}
	})
}

// runCLILate is runCLI for arguments that depend on the folders it makes.
func runCLILate(t *testing.T, stdin string, argsFor func(stack string) []string) cliRun {
	t.Helper()
	var args []string
	probe := runCLI(t, "", func(stack string) string { args = argsFor(stack); return "" }, []string{"STUB_EXIT=0"}, "--version")
	// Run again in the same folders, now with the arguments.
	cmd := exec.Command(probe.script, args...)
	cmd.Dir = filepath.Dir(probe.stack)
	cmd.Stdin = strings.NewReader(stdin)
	tmp := filepath.Dir(probe.stack)
	log := filepath.Join(tmp, "docker2.log")
	cmd.Env = []string{"PATH=" + filepath.Join(tmp, "bin") + ":/usr/bin:/bin", "HOME=" + tmp, "STUB_LOG=" + log}
	out, err := cmd.CombinedOutput()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		t.Fatalf("run: %v\n%s", err, out)
	}
	logged, _ := os.ReadFile(log)
	return cliRun{out: string(out), code: code, log: string(logged), stack: probe.stack, script: probe.script}
}

func TestDbtrailCLI_anOptionFileAlreadyOnStandardInputIsLeftAlone(t *testing.T) {
	for _, args := range [][]string{
		{"server", "add", "--defaults-file", "-"},
		{"server", "add", "--defaults-file=-"},
	} {
		r := runCLI(t, "[client]\nuser=u\n", nil, nil, args...)
		want := []string{"compose", "exec", "-T", "-e", "DBTRAIL_PROG=" + r.stack + "/dbtrail", "-e", "DBTRAIL_PROG_HERE=", "bintrail", "bintrail-console", "server", "add", "--defaults-file=-"}
		if r.code != 0 || !sameArgs(r.args(), want) || r.field("stdin") != "[client]\nuser=u" {
			t.Errorf("%q: exit %d, asked %q, stdin %q", args, r.code, r.args(), r.field("stdin"))
		}
	}
}

func TestDbtrailCLI_refusals(t *testing.T) {
	t.Run("an option file that is not there", func(t *testing.T) {
		r := runCLI(t, "", nil, nil, "server", "add", "--defaults-file", "/no/such/my.cnf")
		if r.code == 0 || !strings.Contains(r.out, "/no/such/my.cnf") || r.log != "" {
			t.Errorf("exit %d, out %q, docker asked %q: nothing may run", r.code, r.out, r.log)
		}
	})
	t.Run("--defaults-file with nothing after it", func(t *testing.T) {
		r := runCLI(t, "", nil, nil, "server", "add", "--defaults-file")
		if r.code == 0 || !strings.Contains(r.out, "needs a file") || r.log != "" {
			t.Errorf("exit %d, out %q, log %q", r.code, r.out, r.log)
		}
	})
	t.Run("no docker-compose.yml beside it", func(t *testing.T) {
		r := runCLI(t, "", func(stack string) string {
			if err := os.Remove(filepath.Join(stack, "docker-compose.yml")); err != nil {
				t.Fatal(err)
			}
			return ""
		}, nil, "server", "list")
		if r.code == 0 || !strings.Contains(r.out, "docker-compose.yml") || r.log != "" {
			t.Errorf("exit %d, out %q, log %q", r.code, r.out, r.log)
		}
	})
	t.Run("Docker Compose missing", func(t *testing.T) {
		r := runCLI(t, "", nil, []string{"STUB_NO_COMPOSE=1"}, "server", "list")
		if r.code == 0 || !strings.Contains(r.out, "Docker Compose") || r.log != "" {
			t.Errorf("exit %d, out %q, log %q", r.code, r.out, r.log)
		}
	})
}

// A check that failed inside the container must fail the command here too:
// a script that runs `dbtrail server add && next` depends on it.
func TestDbtrailCLI_keepsTheExitCode(t *testing.T) {
	r := runCLI(t, "", nil, []string{"STUB_EXIT=1"}, "server", "add", "-h", "db1")
	if r.code != 1 {
		t.Errorf("exit %d, want the container's 1", r.code)
	}
	r = runCLI(t, "", func(stack string) string {
		home := filepath.Dir(stack)
		if err := os.WriteFile(filepath.Join(home, "my.cnf"), []byte("[client]\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return ""
	}, []string{"STUB_EXIT=1"}, "server", "add", "--defaults-file=~/my.cnf")
	if r.code != 1 {
		t.Errorf("with an option file: exit %d, want the container's 1", r.code)
	}
}

// The name the program is told to use in what it suggests next: the plain
// word only when the word runs this file, else this file's absolute path,
// which works from any folder (a stranger was told "dbtrail snapshot run"
// before any link existed, and got command not found).
func TestDbtrailCLI_tellsTheProgramANameThatRuns(t *testing.T) {
	prog := func(r cliRun) string {
		args := r.args()
		for i, a := range args {
			if v, ok := strings.CutPrefix(a, "DBTRAIL_PROG="); ok && i > 0 && args[i-1] == "-e" {
				return v
			}
		}
		return ""
	}
	t.Run("not on the PATH: its own path", func(t *testing.T) {
		r := runCLI(t, "", nil, nil, "server", "list")
		if got := prog(r); got != r.stack+"/dbtrail" {
			t.Errorf("DBTRAIL_PROG = %q, want %q", got, r.stack+"/dbtrail")
		}
	})
	t.Run("linked into the PATH: the word", func(t *testing.T) {
		r := runCLI(t, "", func(stack string) string {
			link := filepath.Join(filepath.Dir(stack), "bin", "dbtrail")
			if err := os.Symlink(filepath.Join("..", "my stack", "dbtrail"), link); err != nil {
				t.Fatal(err)
			}
			return link
		}, nil, "server", "list")
		if got := prog(r); got != "dbtrail" {
			t.Errorf("DBTRAIL_PROG = %q, want dbtrail", got)
		}
	})
	t.Run("linked, and run by its path: the word still runs it", func(t *testing.T) {
		r := runCLI(t, "", func(stack string) string {
			if err := os.Symlink(filepath.Join("..", "my stack", "dbtrail"), filepath.Join(filepath.Dir(stack), "bin", "dbtrail")); err != nil {
				t.Fatal(err)
			}
			return ""
		}, nil, "server", "list")
		if got := prog(r); got != "dbtrail" {
			t.Errorf("DBTRAIL_PROG = %q, want dbtrail", got)
		}
	})
	t.Run("another dbtrail on the PATH: its own path", func(t *testing.T) {
		r := runCLI(t, "", func(stack string) string {
			if err := os.WriteFile(filepath.Join(filepath.Dir(stack), "bin", "dbtrail"), []byte("#!/bin/sh\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			return ""
		}, nil, "server", "list")
		if got := prog(r); got != r.stack+"/dbtrail" {
			t.Errorf("DBTRAIL_PROG = %q, want %q", got, r.stack+"/dbtrail")
		}
	})
	t.Run("a folder name the program would refuse: the word", func(t *testing.T) {
		body, err := os.ReadFile(filepath.Join("..", "..", "dbtrail.sh"))
		if err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, "", func(stack string) string {
			odd := filepath.Join(filepath.Dir(stack), "it's")
			if err := os.Mkdir(odd, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(odd, "docker-compose.yml"), []byte("services: {}\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(odd, "dbtrail"), body, 0o755); err != nil {
				t.Fatal(err)
			}
			return filepath.Join(odd, "dbtrail")
		}, nil, "server", "list")
		if r.code != 0 {
			t.Fatalf("exit %d: %s", r.code, r.out)
		}
		if got := prog(r); got != "dbtrail" {
			t.Errorf("DBTRAIL_PROG = %q, want dbtrail", got)
		}
	})
}

// Linked into a folder of the PATH (/usr/local/bin/dbtrail -> stack/dbtrail),
// through a relative link and a second link, it still finds its stack.
func TestDbtrailCLI_followsLinksToItsFolder(t *testing.T) {
	r := runCLI(t, "", func(stack string) string {
		tmp := filepath.Dir(stack)
		first := filepath.Join(tmp, "bin", "dbtrail-first")
		if err := os.Symlink(filepath.Join("..", "my stack", "dbtrail"), first); err != nil {
			t.Fatal(err)
		}
		second := filepath.Join(tmp, "elsewhere", "dbtrail")
		if err := os.Symlink(first, second); err != nil {
			t.Fatal(err)
		}
		return second
	}, nil, "server", "list")
	if r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.out)
	}
	wantDir, _ := filepath.EvalSymlinks(r.stack)
	gotDir, _ := filepath.EvalSymlinks(r.field("cwd"))
	if gotDir != wantDir {
		t.Errorf("ran in %q, want the stack folder %q", gotDir, wantDir)
	}
}

// The installer leaves the command beside docker-compose.yml, runnable, and
// its end text shows the steps as commands with its full path, then the line
// that links it by hand (the installer never links it itself). When the
// command cannot be downloaded the install still succeeds and says so, and
// the end text does not show commands that are not there.
func TestInstaller_leavesTheDbtrailCommand(t *testing.T) {
	r := install(t)
	if r.failed {
		t.Fatalf("install failed:\n%s", r.out)
	}
	st, err := os.Stat(filepath.Join(r.dir, "dbtrail"))
	if err != nil || st.Mode().Perm()&0o111 == 0 {
		t.Fatalf("no runnable dbtrail beside docker-compose.yml: %v %v", st, err)
	}
	want, _ := os.ReadFile(filepath.Join("..", "..", "dbtrail.sh"))
	got, _ := os.ReadFile(filepath.Join(r.dir, "dbtrail"))
	if string(got) != string(want) {
		t.Error("the installed dbtrail is not dbtrail.sh")
	}
	if _, err := os.Stat(filepath.Join(r.dir, "dbtrail.new")); err == nil {
		t.Error("the download's temporary file was left behind")
	}
	for _, s := range []string{
		"Connect your MySQL server. In DBTrail's folder (cd " + r.dir + "), copy and paste each command:\n",
		"\n       ./dbtrail server add --help\n",
		"\n       ./dbtrail server add -h <host> -u dbtrail -p\n",
		"\n       ./dbtrail snapshot run <name>\n",
		"(pick a quiet time; `./dbtrail server list` shows the name)",
		"prints the port connect line to use",
		"(mysql; other machines: ./dbtrail port status)",
		"To type just dbtrail, link it once: sudo ln -s \"" + r.dir + "/dbtrail\" /usr/local/bin/dbtrail\n",
	} {
		if !strings.Contains(r.out, s) {
			t.Errorf("the end text lacks %q:\n%s", s, r.out)
		}
	}
}

// The end text a stranger needed on 2026-11-20 and did not get: the SQL for
// DBTrail's user before server add, the page that prepares a PostgreSQL
// server, the password shown once, MySQL on the same machine, and the
// tunnel for a remote machine, with the chosen port on both sides. Then the
// page with the rest.
func TestInstaller_endTextCoversTheTerminalPostgresAndARemoteMachine(t *testing.T) {
	for _, port := range []string{"8090", "8091"} {
		t.Run(port, func(t *testing.T) {
			var env []string
			if port != "8090" {
				env = append(env, "DBTRAIL_PORT="+port)
			}
			r := install(t, env...)
			if r.failed {
				t.Fatalf("install failed:\n%s", r.out)
			}
			for _, s := range []string{
				"Create DBTrail's user (shows the SQL to run on your MySQL with that login):\n       ./dbtrail server add --help\n",
				"then prints the port connect line to use",
				"It prints a password once, for other machines.",
				"Then send heavy queries: ./dbtrail port connect <name> (mysql; other machines: ./dbtrail port status).",
				"MySQL on this machine? Use -h host.docker.internal (it must listen beyond 127.0.0.1).",
				"Browser: http://127.0.0.1:" + port + " · remote machine: ssh -L " + port + ":127.0.0.1:" + port + " <user>@<this machine>\n",
				"History is in this stack's Docker volumes: docker compose down -v deletes it.\n",
				"A PostgreSQL server instead: https://www.dbtrail.com/docs/postgresql/quickstart/\n",
				"Stop, upgrade, back it up: " + startPage + "#day-to-day\n",
			} {
				if !strings.Contains(r.out, s) {
					t.Errorf("the end text lacks %q:\n%s", s, r.out)
				}
			}
			inOrder(t, r.out, "3  First copy", "Then send heavy queries", "Browser: ", "History is in", "A PostgreSQL server instead", "Stop, upgrade, back it up")
		})
	}
}

// inOrder checks each of parts is in out after the one before it.
func inOrder(t *testing.T, out string, parts ...string) {
	t.Helper()
	at := 0
	for _, s := range parts {
		i := strings.Index(out[at:], s)
		if i < 0 {
			t.Fatalf("after %q the end text lacks %q, in this order: %q\n%s", out[max(0, at-40):at], s, parts, out)
		}
		at += i + len(s)
	}
}

// With the dbtrail command, the end text's steps are its commands, to copy
// and paste with no browser, and the web interface comes after them as the
// other way, on one line. On both doors.
func TestInstaller_terminalStepsComeFirst(t *testing.T) {
	for _, tc := range []struct {
		name    string
		env     []string
		connect string
	}{
		{"mysql", nil, "dbtrail server add -h <host> -u dbtrail -p"},
		{"postgres", []string{"DBTRAIL_FOR=postgres"}, "dbtrail server add --flavor postgres -h <host>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := install(t, tc.env...)
			if r.failed {
				t.Fatalf("install failed:\n%s", r.out)
			}
			inOrder(t, r.out,
				"), copy and paste each command:",
				"2  Connect",
				tc.connect,
				"3  First copy",
				"dbtrail snapshot run <", // <name>, or <dbname> for PostgreSQL
				"dbtrail port status",
				"Browser: http://127.0.0.1:8090",
				"ssh -L 8090:127.0.0.1:8090 <user>@",
			)
			for _, gone := range []string{"Sign in:", "On Snapshots, press", "On Settings,", "Prefer a browser?", "Next steps"} {
				if strings.Contains(r.out, gone) {
					t.Errorf("with the command, the end text still has %q:\n%s", gone, r.out)
				}
			}
		})
	}
}

func TestInstaller_withoutTheDbtrailCommandStillInstalls(t *testing.T) {
	r := install(t, "STUB_NO_CLI=1")
	if r.failed {
		t.Fatalf("install failed because the command could not be downloaded:\n%s", r.out)
	}
	if _, err := os.Stat(filepath.Join(r.dir, "dbtrail")); err == nil {
		t.Error("a dbtrail file exists though its download failed")
	}
	if !strings.Contains(r.out, "could not download the dbtrail command") {
		t.Errorf("the failed download is not said:\n%s", r.out)
	}
	if strings.Contains(r.out, "dbtrail server add") || strings.Contains(r.out, "ln -s") || strings.Contains(r.out, "In DBTrail's folder") {
		t.Errorf("the end text shows commands that are not there:\n%s", r.out)
	}
	if strings.Contains(r.out, "Browser: ") || !strings.Contains(r.out, "1  Sign in: open http://127.0.0.1:8090") {
		t.Errorf("without the command, the steps are not the web interface's:\n%s", r.out)
	}
	if !strings.Contains(r.out, "Remote machine? From your computer: ssh -L 8090:127.0.0.1:8090 <user>@") {
		t.Errorf("without the command, the tunnel for a remote machine is gone:\n%s", r.out)
	}
	if !strings.Contains(r.out, "https://www.dbtrail.com/docs/postgresql/quickstart/") {
		t.Errorf("without the command, the end text no longer names the PostgreSQL page:\n%s", r.out)
	}
}

// A folder with a space: the way to it and the link line carry its full path
// in quotes, so they still paste as one word.
func TestInstaller_aFolderWithASpaceIsQuoted(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "my stack")
	r := install(t, "DBTRAIL_DIR="+dir)
	if r.failed {
		t.Fatalf("install failed:\n%s", r.out)
	}
	for _, s := range []string{
		"In DBTrail's folder (cd \"" + dir + "\"), copy and paste each command:\n",
		"\n       ./dbtrail server add -h <host> -u dbtrail -p\n",
		"sudo ln -s \"" + dir + "/dbtrail\" /usr/local/bin/dbtrail",
	} {
		if !strings.Contains(r.out, s) {
			t.Errorf("the end text lacks %q:\n%s", s, r.out)
		}
	}
}

// The end text stays short: on every path the stand-ins reach, from its
// first line to its last, at most endTextMaxLines lines. It was about fifty
// before; it grows back one sensible line at a time unless something says no.
const endTextMaxLines = 25

func TestInstaller_endTextIsShort(t *testing.T) {
	for _, env := range [][]string{
		nil, {"STUB_NO_CLI=1"}, {"BUSY_PORTS=3309"}, {"DBTRAIL_REF=main"},
		{"DBTRAIL_FOR=postgres"}, {"DBTRAIL_FOR=postgres", "STUB_NO_CLI=1"}, {"DBTRAIL_FOR=postgres", "BUSY_PORTS=5433"},
	} {
		t.Run(strings.Join(append([]string{"default"}, env...), " "), func(t *testing.T) {
			r := install(t, env...)
			loc := upRE.FindStringIndex(r.out)
			if r.failed || loc == nil {
				t.Fatalf("install failed:\n%s", r.out)
			}
			end := strings.TrimRight(r.out[loc[0]:], "\n")
			if n := strings.Count(end, "\n") + 1; n > endTextMaxLines || n < 10 {
				t.Errorf("the end text is %d lines, want 10 to %d:\n%s", n, endTextMaxLines, end)
			}
		})
	}
}

// ansiRE is a color or style escape sequence.
var ansiRE = regexp.MustCompile("\x1b\\[[0-9;]*m")

// Colors only on a terminal, and the same words with or without them: under
// a terminal (util-linux script gives the installer one) the end text has
// color, and with it taken out it is the text of a run without a terminal.
// NO_COLOR and TERM=dumb turn every color off.
func TestInstaller_colorsOnlyOnATerminal(t *testing.T) {
	if _, err := exec.LookPath("script"); err != nil {
		t.Skip("no script(1) here to give the installer a terminal")
	}
	ending := func(r run, out string) string {
		loc := upRE.FindStringIndex(out)
		if loc == nil {
			t.Fatalf("no end text:\n%q", out)
		}
		return strings.ReplaceAll(out[loc[0]:], filepath.Dir(r.dir), "<tmp>")
	}
	for _, door := range []string{"mysql", "postgres"} {
		t.Run(door, func(t *testing.T) {
			// A terminal type that has colors, but no terminal: still no color.
			plain := install(t, "DBTRAIL_FOR="+door, "TERM=xterm-256color", "COLORTERM=truecolor")
			if plain.failed {
				t.Fatalf("install failed:\n%s", plain.out)
			}
			if strings.Contains(plain.out, "\x1b[") {
				t.Errorf("colors without a terminal:\n%q", plain.out)
			}
			want := ending(plain, plain.out)
			for _, tc := range []struct {
				name  string
				env   []string
				color bool
			}{
				{"a terminal", []string{"TERM=xterm-256color", "COLORTERM=truecolor"}, true},
				{"NO_COLOR", []string{"TERM=xterm-256color", "COLORTERM=truecolor", "NO_COLOR=1"}, false},
				{"TERM=dumb", []string{"TERM=dumb"}, false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					cmd, dir, _, _ := installerCmd(t, "install.sh", nil, append([]string{"DBTRAIL_FOR=" + door, "SHELL=/bin/sh"}, tc.env...)...)
					sh := cmd.Args[len(cmd.Args)-1]
					cmd.Path, _ = exec.LookPath("script")
					cmd.Args = []string{"script", "-qec", "sh '" + sh + "'", "/dev/null"}
					b, err := cmd.CombinedOutput()
					out := strings.ReplaceAll(string(b), "\r", "")
					if err != nil {
						t.Fatalf("install under a terminal failed: %v\n%s", err, out)
					}
					r := run{dir: dir}
					has := strings.Contains(out, "\x1b[")
					if has != tc.color {
						t.Errorf("colors = %v, want %v:\n%q", has, tc.color, ending(r, out))
					}
					if tc.color {
						// The check in green and bold, the step numbers in bold, the commands in color.
						for _, s := range []string{"\x1b[1m✓ DBTrail ", "\x1b[1m1\x1b[0m  ", "name>\x1b[0m"} {
							if !strings.Contains(out, s) {
								t.Errorf("under a terminal the end text lacks %q:\n%q", s, ending(r, out))
							}
						}
					}
					if got := ansiRE.ReplaceAllString(ending(r, out), ""); got != want {
						t.Errorf("without its colors the end text is not the plain one:\n got:\n%s\nwant:\n%s", got, want)
					}
				})
			}
		})
	}
}

// A re-run replaces the command with the current one: an older one may not
// know an option the container has.
func TestInstaller_aReRunReplacesTheDbtrailCommand(t *testing.T) {
	r := installWith(t, func(dir string) {
		if err := os.WriteFile(filepath.Join(dir, "dbtrail"), []byte("#!/bin/sh\necho old\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	})
	got, _ := os.ReadFile(filepath.Join(r.dir, "dbtrail"))
	if strings.Contains(string(got), "echo old") {
		t.Errorf("the old command was kept:\n%s", r.out)
	}
}

// Run from its own folder, as the guide types it (./dbtrail ...), the program
// is told ./dbtrail (DBTRAIL_PROG_HERE), so the commands it suggests read as
// the guide's do; DBTRAIL_PROG keeps the path for images older than that.
// Anywhere else, or with a name the program would not take, it is not.
func TestDbtrailCLI_saysDotSlashInItsOwnFolder(t *testing.T) {
	env := func(r cliRun, name string) string {
		args := r.args()
		for i, a := range args {
			if v, ok := strings.CutPrefix(a, name+"="); ok && i > 0 && args[i-1] == "-e" {
				return v
			}
		}
		return "(not sent)"
	}
	inStack := func(stack string) string { return stack }
	for _, tc := range []struct {
		name       string
		in         func(stack string) string
		prep       func(t *testing.T, stack string) string
		here, prog string // prog "" = the file's path
	}{
		{name: "./dbtrail in its folder", in: inStack, prep: func(*testing.T, string) string { return "./dbtrail" }, here: "./dbtrail"},
		{name: "its path, from its folder", in: inStack, here: "./dbtrail"},
		{name: "another folder", here: ""},
		{name: "a folder inside its folder", in: func(stack string) string {
			d := filepath.Join(stack, "sub")
			if err := os.Mkdir(d, 0o755); err != nil {
				t.Fatal(err)
			}
			return d
		}, prep: func(*testing.T, string) string { return "../dbtrail" }, here: ""},
		{name: "its folder, reached through a link", in: func(stack string) string {
			l := filepath.Join(filepath.Dir(stack), "via-link")
			if err := os.Symlink(stack, l); err != nil {
				t.Fatal(err)
			}
			return l
		}, prep: func(*testing.T, string) string { return "./dbtrail" }, here: "./dbtrail", prog: "either"},
		{name: "linked into the PATH: the word wins", in: inStack, prep: func(t *testing.T, stack string) string {
			if err := os.Symlink(filepath.Join("..", "my stack", "dbtrail"), filepath.Join(filepath.Dir(stack), "bin", "dbtrail")); err != nil {
				t.Fatal(err)
			}
			return "./dbtrail"
		}, here: "", prog: "dbtrail"},
		{name: "a file name the program would not take", in: inStack, prep: func(t *testing.T, stack string) string {
			if err := os.Rename(filepath.Join(stack, "dbtrail"), filepath.Join(stack, "DBTrail.sh")); err != nil {
				t.Fatal(err)
			}
			return "./DBTrail.sh"
		}, here: "", prog: "/DBTrail.sh"},
		{name: "a lower-case file name the program would not take", in: inStack, prep: func(t *testing.T, stack string) string {
			if err := os.Rename(filepath.Join(stack, "dbtrail"), filepath.Join(stack, "dbtrail.sh")); err != nil {
				t.Fatal(err)
			}
			return "./dbtrail.sh"
		}, here: "", prog: "/dbtrail.sh"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var prep func(string) string
			if tc.prep != nil {
				prep = func(stack string) string { return tc.prep(t, stack) }
			}
			r := runCLIIn(t, tc.in, "", prep, nil, "server", "list")
			if r.code != 0 {
				t.Fatalf("exit %d: %s", r.code, r.out)
			}
			if got := env(r, "DBTRAIL_PROG_HERE"); got != tc.here {
				t.Errorf("DBTRAIL_PROG_HERE = %q, want %q", got, tc.here)
			}
			wantProg := r.stack + "/dbtrail"
			switch {
			case tc.prog == "dbtrail":
				wantProg = "dbtrail"
			case tc.prog == "either":
				// The folder's path through the link or its own, as the
				// shell that started it tells (PWD): either one runs it.
				if got := env(r, "DBTRAIL_PROG"); got == filepath.Join(filepath.Dir(r.stack), "via-link", "dbtrail") {
					wantProg = got
				}
			case tc.prog != "":
				wantProg = r.stack + tc.prog
			}
			if got := env(r, "DBTRAIL_PROG"); got != wantProg {
				t.Errorf("DBTRAIL_PROG = %q, want %q", got, wantProg)
			}
		})
	}

	// A folder name the program would not take as one word is told the word
	// dbtrail, which may not run; ./dbtrail does, from inside it.
	body, err := os.ReadFile(filepath.Join("..", "..", "dbtrail.sh"))
	if err != nil {
		t.Fatal(err)
	}
	var odd string
	r := runCLIIn(t, func(string) string { return odd }, "", func(stack string) string {
		odd = filepath.Join(filepath.Dir(stack), "it's")
		if err := os.Mkdir(odd, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(odd, "docker-compose.yml"), []byte("services: {}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(odd, "dbtrail"), body, 0o755); err != nil {
			t.Fatal(err)
		}
		return "./dbtrail"
	}, nil, "server", "list")
	if r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.out)
	}
	if got := env(r, "DBTRAIL_PROG_HERE"); got != "./dbtrail" {
		t.Errorf("in a folder named it's: DBTRAIL_PROG_HERE = %q, want ./dbtrail", got)
	}
}

// What dbtrail.sh says itself names the same command: ./dbtrail in its folder.
func TestDbtrailCLI_itsOwnMessagesSayDotSlashInItsOwnFolder(t *testing.T) {
	r := runConnect(t, []string{"mysql"}, []string{"RUN_IN_STACK=1", "STUB_PORT=127.0.0.1:3309", "STUB_FILE=[client]\n# nothing\n"}, "port", "connect", "shop")
	if r.code != 1 || !strings.Contains(r.out, "See: ./dbtrail port status") {
		t.Errorf("exit %d, output:\n%s", r.code, r.out)
	}
	r = runConnect(t, []string{"mysql"}, []string{"STUB_PORT=127.0.0.1:3309", "STUB_FILE=[client]\n# nothing\n"}, "port", "connect", "shop")
	if r.code != 1 || !strings.Contains(r.out, "/my\\ stack/dbtrail port status") && !strings.Contains(r.out, "/my stack/dbtrail port status") {
		t.Errorf("from another folder: exit %d, output:\n%s", r.code, r.out)
	}
}
