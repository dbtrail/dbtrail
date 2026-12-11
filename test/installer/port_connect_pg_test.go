package installer

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// With Docker, `./dbtrail port connect <server>` of a PostgreSQL server runs
// the psql of the machine Docker runs on.

const psqlStub = `#!/bin/sh
{
  for a in "$@"; do printf 'arg=%s\n' "$a"; done
  printf 'cwd=%s\n' "$PWD"
  printf 'mode=%s\n' "$(stat -c %a "$PGPASSFILE" 2>/dev/null || stat -f %Lp "$PGPASSFILE")"
  printf 'dirmode=%s\n' "$(stat -c %a "$(dirname "$PGPASSFILE")" 2>/dev/null || stat -f %Lp "$(dirname "$PGPASSFILE")")"
  printf 'pass=%s\n' "$(tr '\n' '|' < "$PGPASSFILE")"
  printf 'in=%s\n' "$(cat)"
  awk 'BEGIN { for (k in ENVIRON) if (k ~ /^PG/) print "env=" k "=" ENVIRON[k] }'
} > "$CLIENT_LOG"
if [ -n "$PSQL_CANCELS" ]; then trap : INT; kill -s INT 0; exit 0; fi
[ -z "$PSQL_SIGNAL" ] || { kill -s "$PSQL_SIGNAL" 0; /bin/sleep 5; }
exit ${CLIENT_EXIT:-0}
`

const pgPw = "bfp_0123456789abcdef0123456789abcdef0123456789abcdef"

// pgEnv is a terminal where the quick start's variables were exported.
func pgEnv(more ...string) []string {
	return append([]string{"STUB_KIND=postgres", "STUB_PGPORT=127.0.0.1:5433", "STUB_CONN=database=shop\npassword=" + pgPw + "\n",
		"PGHOST=their.example.com", "PGHOSTADDR=10.9.9.9", "PGDATABASE=theirs", "PGUSER=postgres", "PGPASSWORD=their-secret", "PGSERVICE=theirs",
		"PGOPTIONS=-c x=y", "PGSSLMODE=disable", "PGREQUIREAUTH=none", "PGCLUSTER=18/main", "PGAPPNAME=two\nPGWORDS=x"}, more...)
}

func (r connectRun) vars() map[string]string {
	out := map[string]string{}
	for _, kv := range r.clientField("env") {
		k, v, _ := strings.Cut(kv, "=")
		out[k] = v
	}
	return out
}

func noOther(t *testing.T, text string) {
	t.Helper()
	low := strings.ToLower(text)
	for _, w := range []string{"mysql", "mariadb"} {
		if strings.Contains(low, w) {
			t.Errorf("says %q:\n%s", w, text)
		}
	}
	if saysPort(text, "3309") {
		t.Errorf("says %q:\n%s", "3309", text)
	}
}

// saysPort reports whether text names port as a number of its own. A plain
// substring test would also match a longer number holding those digits, and
// the text can carry one by chance: the test's temporary folder ends in a
// random number.
func saysPort(text, port string) bool {
	return regexp.MustCompile(`(^|[^0-9])` + regexp.QuoteMeta(port) + `([^0-9]|$)`).MatchString(text)
}

func TestDbtrailCLI_portConnectPGRunsPsql(t *testing.T) {
	// A mysql client is there too: not run.
	r := runConnect(t, []string{"mysql", "psql"}, pgEnv(), "port", "connect", "shop", "-c", "SELECT 1", "--csv")
	if r.code != 0 {
		t.Fatalf("exit %d: %s", r.code, r.out)
	}
	if !sameArgs(r.clientField("arg"), []string{"-X", "-w", "-c", "SELECT 1", "--csv"}) {
		t.Errorf("args %q", r.clientField("arg"))
	}
	v := r.vars()
	pf := v["PGPASSFILE"]
	if !strings.HasPrefix(pf, r.tmp+"/dbtrail-port.") {
		t.Errorf("PGPASSFILE %q", pf)
	}
	run := strings.TrimSuffix(pf, "/pgpass")
	want := map[string]string{"PGHOST": "127.0.0.1", "PGPORT": "5433", "PGUSER": "dbtrail_connect", "PGDATABASE": "shop", "PGPASSFILE": pf, "PGSSLMODE": "require",
		"PGCHANNELBINDING": "require", "PGGSSENCMODE": "disable", "PGSSLROOTCERT": run + "/no-root-cert", "PGSSLCERT": run + "/no-client-cert"}
	if len(v) != len(want) {
		t.Errorf("variables %v", v)
	}
	for k, w := range want {
		if v[k] != w {
			t.Errorf("%s=%q, want %q", k, v[k], w)
		}
	}
	if p := r.clientField("pass"); len(p) != 1 || p[0] != "127.0.0.1:5433:*:*:"+pgPw+"|" {
		t.Errorf("password file %v", p)
	}
	if m, d := r.clientField("mode"), r.clientField("dirmode"); len(m) != 1 || m[0] != "600" || len(d) != 1 || d[0] != "700" {
		t.Errorf("modes %v %v", m, d)
	}
	if in := r.clientField("in"); len(in) != 1 || in[0] != "piped" {
		t.Errorf("psql read %q on its standard input", in)
	}
	// In the folder the person is in, not the stack's: -f and -o are there.
	if c := r.clientField("cwd"); len(c) != 1 || strings.HasSuffix(c[0], "my stack") {
		t.Errorf("psql ran in %v", c)
	}
	if strings.Contains(r.docker, "SELECT 1") || strings.Contains(r.docker, pgPw) || strings.Contains(r.docker, "--print-option-file") {
		t.Errorf("docker was asked:\n%s", r.docker)
	}
	if left, _ := os.ReadDir(r.tmp); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
	noOther(t, r.out)
}

func TestDbtrailCLI_portConnectPGNames(t *testing.T) {
	for _, name := range []string{"Shop Orders", `my "db"`, "it's", "a:b", `back\slash\n`, "dbname=x host=other", "postgresql://other/x", " lead", "été", "$HOME", "`x`", "%s"} {
		r := runConnect(t, []string{"psql"}, pgEnv("STUB_CONN=database="+name+"\npassword="+pgPw+"\n"), "port", "connect", name)
		if got := r.vars()["PGDATABASE"]; r.code != 0 || got != name {
			t.Errorf("%q: exit %d PGDATABASE %q %s", name, r.code, got, r.out)
		}
	}
}

func TestDbtrailCLI_portConnectPGEdges(t *testing.T) {
	for addr, want := range map[string][2]string{"0.0.0.0:5434": {"127.0.0.1", "127.0.0.1:5434"}, "[::]:5433": {"127.0.0.1", "127.0.0.1:5433"}, "[::1]:5433": {"::1", `\:\:1:5433`}} {
		r := runConnect(t, []string{"psql"}, pgEnv("STUB_PGPORT="+addr), "port", "connect", "shop")
		if p := r.clientField("pass"); r.vars()["PGHOST"] != want[0] || len(p) != 1 || p[0] != want[1]+":*:*:"+pgPw+"|" {
			t.Errorf("%s: %v %v %s", addr, r.vars(), p, r.out)
		}
	}
	refused := func(name string, clients, env []string, code int, want string) connectRun {
		t.Helper()
		r := runConnect(t, clients, env, "port", "connect", "shop")
		if r.code != code || r.client != "" || !strings.Contains(r.out, want) {
			t.Errorf("%s: exit %d client %q out %s", name, r.code, r.client, r.out)
		}
		noOther(t, r.out)
		if left, _ := os.ReadDir(r.tmp); len(left) != 0 {
			t.Errorf("%s: left behind %v", name, left)
		}
		return r
	}
	r := refused("no psql", []string{"mysql"}, pgEnv(), 1, "psql is not installed on this machine")
	if strings.Contains(r.docker, "connection") {
		t.Error("the password was fetched with no psql")
	}
	r = refused("not published", []string{"psql"}, pgEnv("STUB_PGPORT="), 1, "PostgreSQL port (5433) is not published")
	if strings.Contains(r.docker, "connection") {
		t.Error("the password was fetched for a port that cannot be reached")
	}
	refused("odd address", []string{"psql"}, pgEnv("STUB_PGPORT=127.0.0.1:54 33"), 1, "is not one to connect to")
	refused("the program refuses", []string{"psql"}, pgEnv("STUB_FAIL=1"), 3, `there is no server "nope"`)
	refused("stopped", []string{"psql"}, pgEnv("STUB_KINDERR=service \"bintrail\" is not running"), 7, "is not running")
	for _, conn := range []string{"", "database=shop\n", "password=" + pgPw + "\n", "database=\npassword=" + pgPw + "\n", "database=shop\npassword=bfp_x\n",
		"database=shop\npassword=" + pgPw + "0\n", "database=shop\npassword=" + pgPw + "\nextra=1\n", "database=a\ndatabase=b\npassword=" + pgPw + "\n",
		"database=shop\npassword=" + pgPw + "\npassword=" + pgPw + "\n"} {
		refused("answer "+conn, []string{"psql"}, pgEnv("STUB_CONN="+conn), 1, "did not answer with the port's database and password")
	}
	// The variables cannot be listed: psql is not run with the person's own.
	r = runConnectWith(t, []string{"psql"}, map[string]string{"awk": "#!/bin/sh\nexit 2\n"}, pgEnv(), "port", "connect", "shop")
	if r.code != 1 || r.client != "" || !strings.Contains(r.out, "could not be listed") {
		t.Errorf("awk failing: exit %d %q %s", r.code, r.client, r.out)
	}
	// psql's exit code is the command's, and the folder still goes.
	r = runConnect(t, []string{"psql"}, pgEnv("CLIENT_EXIT=3"), "port", "connect", "shop")
	if left, _ := os.ReadDir(r.tmp); r.code != 3 || len(left) != 0 {
		t.Errorf("exit %d, left %v", r.code, left)
	}
	// A container older than the question: the mysql client's path, as it was.
	r = runConnect(t, []string{"mysql", "psql"}, []string{"STUB_PORT=127.0.0.1:3309", "STUB_KINDERR=Error: unknown flag: --print-psql"}, "port", "connect", "shop")
	if args := r.clientField("arg"); r.code != 0 || len(args) < 1 || !strings.HasPrefix(args[0], "--defaults-file=") || strings.Contains(r.out, "unknown flag") {
		t.Errorf("older container: exit %d %q %s", r.code, args, r.out)
	}
}

// However it is ended, the password does not stay: while the container
// answers with it, and while psql runs.
func TestDbtrailCLI_portConnectPGSignals(t *testing.T) {
	for _, sig := range []string{"INT", "TERM", "HUP", "QUIT"} {
		for _, when := range []string{"STUB_SIGNAL", "PSQL_SIGNAL"} {
			r := runConnect(t, []string{"psql"}, pgEnv(when+"="+sig), "port", "connect", "shop")
			if (r.client != "") != (when == "PSQL_SIGNAL") || r.code == 0 {
				t.Errorf("%s=%s: exit %d client %q %s", when, sig, r.code, r.client, r.out)
			}
			if left, _ := os.ReadDir(r.tmp); len(left) != 0 {
				t.Errorf("%s=%s: left behind %v", when, sig, left)
			}
		}
	}
}

// A Ctrl-C that cancels a statement does not change how psql's end is told.
func TestDbtrailCLI_portConnectPGCtrlCIsPsqls(t *testing.T) {
	r := runConnect(t, []string{"psql"}, pgEnv("PSQL_CANCELS=1"), "port", "connect", "shop")
	if left, _ := os.ReadDir(r.tmp); r.code != 0 || r.client == "" || len(left) != 0 {
		t.Errorf("exit %d client %q left %v %s", r.code, r.client, left, r.out)
	}
}

// A relative TMPDIR is the person's folder's, wherever psql then reads it.
func TestDbtrailCLI_portConnectPGRelativeTMPDIR(t *testing.T) {
	r := runConnect(t, []string{"psql"}, pgEnv("TMPDIR=tmp"), "port", "connect", "shop")
	pf := r.vars()["PGPASSFILE"]
	if p := r.clientField("pass"); r.code != 0 || !filepath.IsAbs(pf) || len(p) != 1 || !strings.HasSuffix(p[0], pgPw+"|") {
		t.Errorf("exit %d PGPASSFILE %q %v %s", r.code, pf, p, r.out)
	}
	if left, _ := os.ReadDir(r.tmp); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
}

// TestSaysPortIsAWholeNumber: a port inside a longer number is not named.
func TestSaysPortIsAWholeNumber(t *testing.T) {
	for _, text := range []string{"installing the Docker stack → /tmp/TestInstaller1433095/001/stack", "127.0.0.1:33097", "54330", ""} {
		if saysPort(text, "3309") || saysPort(text, "5433") {
			t.Errorf("%q: taken as naming a port", text)
		}
	}
	for _, text := range []string{"port 3309 is taken", "127.0.0.1:3309:3309", "-P 3309", "3309", "(5433)", "port=5433\n"} {
		if !saysPort(text, "3309") && !saysPort(text, "5433") {
			t.Errorf("%q: the port is not found", text)
		}
	}
}
