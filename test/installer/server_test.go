package installer

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v2"

	"github.com/dbtrail/dbtrail/internal/doctor"
)

// install-server.sh, the installation without Docker: DBTrail as systemd
// services from the bintrail-console package, and the history store, a
// pinned MySQL 8.4 of its own. Here every system program it calls is a
// stand-in that writes what it was asked to a log, and DBTRAIL_ROOT stands in
// for /, so the script runs end to end without root and without touching
// this machine. The real thing runs on fresh EC2 machines (the PR says how).

// serverStubs are the stand-ins on PATH. Each one logs "name args" to
// $STUB_LOG. The history store's own programs are inside the fake download.
var serverStubs = map[string]string{
	// The program a package puts in /usr/bin, carrying its modules'
	// versions as text the way a Go binary does: duckdb-go-bindings at
	// BINDINGS, or no such line when BINDINGS is empty.
	"prog.sh": `put_prog() {
  mkdir -p "$DBTRAIL_ROOT/usr/bin"
  { printf 'ELF stand-in\0path\tgithub.com/dbtrail/dbtrail/cmd/%s\n' "$1"
    [ -n "$2" ] && printf 'dep\tgithub.com/duckdb/duckdb-go-bindings\t%s\th1:x=\ndep\tgithub.com/duckdb/duckdb-go-bindings/lib/linux-amd64\t%s\th1:y=\n' "$2" "$2"
    printf '\0more of the program\n'; } > "$DBTRAIL_ROOT/usr/bin/$1"
  chmod 0755 "$DBTRAIL_ROOT/usr/bin/$1"
}
# bintrail-console's (STUB_BINDINGS; STUB_NO_PROGRAM: none at all) and
# bintrail's (STUB_BINDINGS_CLI, else the same).
put_console() { [ -n "$STUB_NO_PROGRAM" ] || put_prog bintrail-console "$STUB_BINDINGS"; }
put_cli() { put_prog bintrail "${STUB_BINDINGS_CLI-$STUB_BINDINGS}"; }
`,
	"id": `#!/bin/sh
[ "$1" = -u ] && { echo "${STUB_UID:-0}"; exit 0; }
exec /usr/bin/id "$@"
`,
	// stat -c '%u ...': the owner reads as the one id -u says (root) unless
	// the path, under DBTRAIL_ROOT, is in STUB_FOREIGN (another account's):
	// the tests do not run as root and cannot give a file to another
	// account. Everything else is the real stat.
	"stat": `#!/bin/sh
if [ "$1" = -c ]; then
  if [ "${2%% *}" = %u ]; then
    u=${STUB_UID:-0}
    for f in $STUB_FOREIGN; do [ "$3" = "$DBTRAIL_ROOT$f" ] && u=1234; done
    rest=$(/usr/bin/stat -c "${2#%u }" "$3") || exit 1
    out="$u $rest"
  else
    out=$(/usr/bin/stat -c "$2" "$3") || exit 1
  fi
  # STUB_STAT_TRANSLATED: the words a German stat prints for %F, unless
  # LC_ALL=C asks for the untranslated ones, as the real one does.
  if [ -n "${STUB_STAT_TRANSLATED:-}" ] && [ "${LC_ALL:-}" != C ]; then
    out=$(printf '%s' "$out" | sed 's/regular empty file/reguläre leere Datei/; s/regular file/reguläre Datei/; s/directory/Verzeichnis/; s/symbolic link/symbolische Verknüpfung/')
  fi
  echo "$out"; exit 0
fi
exec /usr/bin/stat "$@"
`,
	// head -c N is recorded, so a test can see the cap a copy was made with;
	// STUB_FAIL_HEAD fails a call whose arguments hold it, as a full disk
	// would.
	"head": `#!/bin/sh
[ "$1" = -c ] && echo "head $*" >> "$STUB_LOG"
if [ -n "${STUB_FAIL_HEAD:-}" ]; then case "$*" in *"$STUB_FAIL_HEAD"*) cat > /dev/null; echo "head: error writing 'standard output': No space left on device" >&2; exit 1 ;; esac; fi
exec /usr/bin/head "$@"
`,
	"mv":     failingStub("mv"),
	"chmod":  failingStub("chmod"),
	"mktemp": failingStub("mktemp"),
	"rm":     failingStub("rm"),
	"wc":     failingStub("wc"),
	"find":   failingStub("find"),
	"uname": `#!/bin/sh
[ "$1" = -m ] && { echo "${STUB_ARCH:-x86_64}"; exit 0; }
exec /bin/uname "$@"
`,
	"apt-get": `#!/bin/sh
. "$STUB_DIR/bin/prog.sh"
echo "apt-get $*" >> "$STUB_LOG"
echo "needrestart=${NEEDRESTART_SUSPEND:-unset} for apt-get $1" >> "$STUB_LOG"
# A package that moves /etc/mysql/my.cnf, as mariadb-common does.
[ -n "$STUB_MOVE_MYCNF" ] && [ "$1" = install ] && [ -L "$DBTRAIL_ROOT/etc/mysql/my.cnf" ] && ln -sfn "$DBTRAIL_ROOT/etc/mysql/mariadb.cnf" "$DBTRAIL_ROOT/etc/mysql/my.cnf"
for a in "$@"; do
case "$a" in
  */bintrail_*.deb)
    # apt does not move a package back to an older version under -y.
    [ -z "$STUB_BINTRAIL_NEWER" ] || { echo "E: Packages were downgraded and -y was used without --allow-downgrades."; exit 100; }
    put_cli ;;
  *bintrail-console_*.deb)
    # What the package's postinstall does with its settings file.
    if [ ! -e "$DBTRAIL_ROOT/etc/bintrail/bintrail-console.env" ]; then
      mkdir -p "$DBTRAIL_ROOT/etc/bintrail"
      install -m 0600 "$ENV_TEMPLATE" "$DBTRAIL_ROOT/etc/bintrail/bintrail-console.env"
    fi
    put_console ;;
esac
done
exit 0
`,
	// apt-cache policy: a t64 name is only referred to by another package
	// (no candidate) unless STUB_T64 says this system has it; "show" answers
	// yes for both, as the real one does. With STUB_LANG=es it answers in
	// Spanish, as apt does under a Spanish LANG, unless LC_ALL is C (#3705).
	"apt-cache": `#!/bin/sh
cand=Candidate inst=Installed
if [ -n "$STUB_LANG" ] && [ "${LC_ALL:-}" != C ]; then cand=Candidato inst=Instalados; fi
case "$1 $2" in
  "policy "*t64) echo "$2:"; echo "  $inst: (none)"; [ -n "$STUB_T64" ] && echo "  $cand: 0.3.113-6" || echo "  $cand: (none)" ;;
  "policy "*) echo "$2:"; echo "  $inst: (none)"; echo "  $cand: 1.0" ;;
esac
exit 0
`,
	"update-alternatives": `#!/bin/sh
echo "update-alternatives $*" >> "$STUB_LOG"
[ "$1" = --set ] && ln -sfn "$DBTRAIL_ROOT$3" "$DBTRAIL_ROOT/etc/mysql/my.cnf"
exit 0
`,
	"dpkg": `#!/bin/sh
echo "dpkg $*" >> "$STUB_LOG"
echo "needrestart=${NEEDRESTART_SUSPEND:-unset} for dpkg $1" >> "$STUB_LOG"
exit 0
`,
	// rpm keeps what is installed as one file per package under the stand-in
	// root, so a re-run sees what the first run installed. STUB_RPM_HAVE
	// names what the system came with.
	"rpm": `#!/bin/sh
. "$STUB_DIR/bin/prog.sh"
echo "rpm $*" >> "$STUB_LOG"
db="$DBTRAIL_ROOT/var/lib/rpm-stub"; mkdir -p "$db"
for p in $STUB_RPM_HAVE; do [ -e "$db/$p" ] || : > "$db/$p"; done
for a in "$@"; do last=$a; done
case "$1" in
  -q) [ -e "$db/$last" ] || { echo "package $last is not installed"; exit 1; }
      [ "$2" = --qf ] && cat "$db/$last"
      exit 0 ;;
  -U) for a in "$@"; do case "${a##*/}" in
        bintrail-console_*.rpm)
          v=${a##*/bintrail-console_}; printf '%s' "${v%%_linux*}" > "$db/bintrail-console"
          if [ ! -e "$DBTRAIL_ROOT/etc/bintrail/bintrail-console.env" ]; then
            mkdir -p "$DBTRAIL_ROOT/etc/bintrail"
            install -m 0600 "$ENV_TEMPLATE" "$DBTRAIL_ROOT/etc/bintrail/bintrail-console.env"
          fi
          put_console ;;
        bintrail_*.rpm)
          # rpm does not either, without --oldpackage.
          [ -z "$STUB_BINTRAIL_NEWER" ] || { echo "package bintrail-9.9.9 (which is newer than this one) is already installed"; exit 1; }
          v=${a##*/bintrail_}; printf '%s' "${v%%_linux*}" > "$db/bintrail"
          put_cli ;;
        mydumper-*.rpm)
          : > "$db/mydumper"
          mkdir -p "$DBTRAIL_ROOT/usr/bin"
          echo "echo 'mydumper v1.0.3-1, built against MySQL 8.0.39'" > "$DBTRAIL_ROOT/usr/bin/mydumper"
          chmod 0755 "$DBTRAIL_ROOT/usr/bin/mydumper" ;;
      esac; done ;;
esac
exit 0
`,
	// dnf --assumeno prints a plan in dnf's own layout: the packages asked
	// for under Installing:, then whatever STUB_DNF_PLAN adds. dnf install
	// -y records them as installed, and with STUB_DNF_WRITES_MYCNF writes
	// /etc/my.cnf, as mariadb-connector-c-config would. With STUB_LANG=es
	// the plan's headings are in Spanish unless LC_ALL is C and LANGUAGE is
	// empty: dnf is Python, whose gettext reads LANGUAGE first even under C.
	"dnf": `#!/bin/sh
echo "dnf $*" >> "$STUB_LOG"
case " $* " in
  *" --assumeno "*)
    spanish() {
      if [ -n "$STUB_LANG" ] && { [ -n "${LANGUAGE:-}" ] || [ "${LC_ALL:-}" != C ]; }; then
        sed -e 's/^Installing dependencies:$/Instalando dependencias:/' -e 's/^Installing:$/Instalando:/' \
          -e 's/^Upgrading:$/Actualizando:/' -e 's/^Removing:$/Eliminando:/' -e 's/^Downgrading:$/Revirtiendo:/' \
          -e 's/^Transaction Summary$/Resumen de la transacción/'
      else cat; fi
    }
    {
    echo "Dependencies resolved."
    echo "================================================================"
    echo " Package          Arch     Version      Repository     Size"
    echo "================================================================"
    echo "Installing:"
    for a in "$@"; do case "$a" in install|-*) ;; *) echo " $a    x86_64   1.0-1    baseos    10 k" ;; esac; done
    [ -z "$STUB_DNF_PLAN" ] || printf '%b\n' "$STUB_DNF_PLAN"
    echo ""
    echo "Transaction Summary"
    echo "================================================================"
    echo "Install  2 Packages"
    echo "Operation aborted."
    } | spanish
    exit 1 ;;
esac
db="$DBTRAIL_ROOT/var/lib/rpm-stub"; mkdir -p "$db"
for a in "$@"; do case "$a" in install|-*) ;; *) : > "$db/$a" ;; esac; done
[ -z "$STUB_DNF_WRITES_MYCNF" ] || echo "# written by a package" >> "$DBTRAIL_ROOT/etc/my.cnf"
exit 0
`,
	"selinuxenabled": `#!/bin/sh
[ -n "$STUB_SELINUX" ]
`,
	"restorecon": `#!/bin/sh
echo "restorecon $*" >> "$STUB_LOG"
exit 0
`,
	"systemctl": `#!/bin/sh
echo "systemctl $*" >> "$STUB_LOG"
[ "$1" = is-active ] && { [ -n "$STUB_ACTIVE" ]; exit $?; }
exit 0
`,
	"getent": `#!/bin/sh
[ -e "$STUB_DIR/account-$2" ]
`,
	"groupadd": `#!/bin/sh
echo "groupadd $*" >> "$STUB_LOG"
for a in "$@"; do last=$a; done
touch "$STUB_DIR/account-$last"
`,
	"useradd": `#!/bin/sh
echo "useradd $*" >> "$STUB_LOG"
for a in "$@"; do last=$a; done
touch "$STUB_DIR/account-$last"
`,
	// install as a user who is not root: the owner and group are logged
	// and left out, the mode is kept. STUB_FAIL_INSTALL fails a call whose
	// arguments hold it.
	"install": `#!/bin/sh
if [ -n "${STUB_FAIL_INSTALL:-}" ]; then case "$*" in *"$STUB_FAIL_INSTALL"*) echo "install: stub failure for $*" >&2; exit 1 ;; esac; fi
out=""
while [ $# -gt 0 ]; do
  case "$1" in -o|-g) echo "install $1 $2 (for ${*##* })" >> "$STUB_LOG"; shift 2 ;; *) out="$out '$1'"; shift ;; esac
done
eval "exec /usr/bin/install $out"
`,
	"ldd": `#!/bin/sh
[ -n "$STUB_LDD_MISSING" ] && [ "${1##*/}" = "${STUB_LDD_ONLY:-${1##*/}}" ] && printf '\t%s => not found\n' "$STUB_LDD_MISSING"
exit 0
`,
	"ss": `#!/bin/sh
for b in $SS_PORTS; do echo "LISTEN 0      4096       127.0.0.1:$b      0.0.0.0:*"; done
exit 0
`,
	// sleep returns at once, and logs how long it was asked to wait.
	"sleep": `#!/bin/sh
echo "sleep $*" >> "$STUB_LOG"
exit 0
`,
	// sha256sum: the stand-in downloads are not the real files, so the sum
	// each one should have is given by the test (a wrong one by a test of
	// the refusal).
	"sha256sum": `#!/bin/sh
case "${1##*/}" in
  # The spatial extension's sums are real: the stand-in file's own sum
  # reads as the one install-server.sh has, any other file as itself.
  *spatial*)
    [ -n "${STUB_SPATIAL_SHA_FAIL:-}" ] && { echo "sha256sum: $1: Input/output error" >&2; exit 1; }
    # STUB_SPATIAL_SHA_FAIL_FOR: only for a file of that name.
    [ "${1##*/}" = "${STUB_SPATIAL_SHA_FAIL_FOR:-}" ] && { echo "sha256sum: $1: Input/output error" >&2; exit 1; }
    v=$(/usr/bin/sha256sum "$1" | cut -d' ' -f1)
    [ "$v" = "$STUB_SPATIAL_REAL_amd64" ] && v=$STUB_SPATIAL_PIN_amd64
    [ "$v" = "$STUB_SPATIAL_REAL_arm64" ] && v=$STUB_SPATIAL_PIN_arm64
    echo "$v  $1"; exit 0 ;;
  *hs.tar.xz) v=$STUB_SHA_HS ;;
  *mydumper*) v=$STUB_SHA_MYD ;;
  *) v=$STUB_SHA_PKG ;;
esac
echo "$v  $1"
`,
	"curl": `#!/bin/sh
echo "curlflags $*" >> "$STUB_LOG"
out=""; url=""; wfmt=""
while [ $# -gt 0 ]; do
  case "$1" in -o) out=$2; shift 2;; -w) wfmt=$2; shift 2;; --max-time|--retry|--retry-delay|--max-filesize|--proto|--connect-timeout|--speed-limit|--speed-time) shift 2;; -*) shift;; *) url=$1; shift;; esac
done
echo "curl $url" >> "$STUB_LOG"
case "$url" in
  https://api.github.com/repos/dbtrail/dbtrail/releases/latest) printf '%s' "$STUB_RELEASE_BODY" ;;
  */checksums.txt) for n in ${STUB_RELEASE_PKGS:-bintrail bintrail-console}; do for a in amd64 arm64; do for k in deb rpm; do printf '%s  %s_0.130.0_linux_%s.%s\n' "$STUB_SHA_PKG" "$n" "$a" "$k"; done; done; done > "$out" ;;
  *.deb) echo deb > "$out" ;;
  *.rpm) echo rpm > "$out" ;;
  *.tar.xz)
    # STUB_HS_ANSWERS: what each download of the history store gets, in
    # order, the last one again once they run out: 200, an HTTP error code
    # (502, 404), cut (half the file, then the connection drops) or full
    # (the disk is full).
    n=$(cat "$STUB_DIR/hs.tries" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" > "$STUB_DIR/hs.tries"
    set -- ${STUB_HS_ANSWERS:-200}; a=""
    while [ $# -gt 0 ] && [ "$n" -gt 0 ]; do a=$1; shift; n=$((n - 1)); done
    case "$a" in
      200) cp "$HS_TARBALL" "$out"; [ -n "$wfmt" ] && printf 200; exit 0 ;;
      cut) head -c 100 "$HS_TARBALL" > "$out"; [ -n "$wfmt" ] && printf 200; echo "curl: (18) transfer closed" >&2; exit 18 ;;
      full) : > "$out"; [ -n "$wfmt" ] && printf 200; echo "curl: (23) Failure writing output to destination" >&2; exit 23 ;;
      *) [ -n "$wfmt" ] && printf '%s' "$a"; echo "curl: (22) The requested URL returned error: $a" >&2; exit 22 ;;
    esac ;;
  */api/healthz) [ -n "$STUB_NOT_HEALTHY" ] && exit 7; exit 0 ;;
  # DuckDB's spatial extension. STUB_SPATIAL_ANSWER: 200 (the stand-in for
  # the URL's platform), offline (no name for the host), 404, cut (part of
  # the file, then the connection drops), full (the disk is full), huge
  # (larger than --max-filesize) or html (a proxy's page, with HTTP 200).
  https://extensions.duckdb.org/v*/linux_*/spatial.duckdb_extension.gz)
    p=${url%/spatial.duckdb_extension.gz}; p=${p##*/}
    case "${STUB_SPATIAL_ANSWER:-200}" in
      200) cp "$STUB_DIR/spatial-$p.gz" "$out"; printf 200; exit 0 ;;
      offline) echo "curl: (6) Could not resolve host: extensions.duckdb.org" >&2; printf 000; exit 6 ;;
      cut) head -c 100 "$STUB_DIR/spatial-$p.gz" > "$out"; printf 200; echo "curl: (18) transfer closed" >&2; exit 18 ;;
      full) : > "$out"; printf 200; echo "curl: (23) Failure writing output to destination" >&2; exit 23 ;;
      huge) printf 200; echo "curl: (63) Maximum file size exceeded" >&2; exit 63 ;;
      html) echo '<html><body>Access denied by the proxy</body></html>' > "$out"; printf 200; exit 0 ;;
      *) printf '%s' "$STUB_SPATIAL_ANSWER"; echo "curl: (22) The requested URL returned error: $STUB_SPATIAL_ANSWER" >&2; exit 22 ;;
    esac ;;
  *) exit 22 ;;
esac
exit 0
`,
}

// failingStub is the real NAME, except that a call whose arguments hold
// STUB_FAIL_<NAME> (upper case) fails, the way a full or read-only disk
// would make it fail.
func failingStub(name string) string {
	v := "STUB_FAIL_" + strings.ToUpper(name)
	return "#!/bin/sh\n" +
		"if [ -n \"${" + v + ":-}\" ]; then case \"$*\" in *\"$" + v + "\"*) echo \"" + name + ": stub failure for $*\" >&2; exit 1 ;; esac; fi\n" +
		"for d in /usr/bin /bin; do [ -x \"$d/" + name + "\" ] && exec \"$d/" + name + "\" \"$@\"; done\n" +
		"exit 127\n"
}

// The history store's programs inside the fake download. mysqld refuses to
// initialise a data directory that is not empty, as the real one does, and
// logs the mode its init file had when it read it.
var hsPrograms = map[string]string{
	"mysqld": `#!/bin/sh
echo "mysqld $*" >> "$STUB_LOG"
cnf=""; init=""; first=$1
for a in "$@"; do
  case "$a" in --defaults-file=*) cnf=${a#--defaults-file=} ;; --init-file=*) init=${a#--init-file=} ;; esac
done
case " $* " in *" --initialize-insecure "*)
  dd=$(sed -n 's/^datadir=//p' "$cnf")
  [ -z "$(ls -A "$dd" 2>/dev/null)" ] || { echo "data directory not empty" >&2; exit 1; }
  [ -n "$STUB_INIT_FAIL" ] && { echo "init failed" >&2; exit 1; }
  echo "init-file mode $(stat -c %a "$init")" >> "$STUB_LOG"
  cp "$init" "$STUB_DIR/init.seen"
  touch "$dd/ibdata1" ;;
esac
exit 0
`,
	"mysqladmin": `#!/bin/sh
echo "mysqladmin $*" >> "$STUB_LOG"
exit 0
`,
	// mysql answers SELECT 1 with 1, unless the history store is down.
	"mysql": `#!/bin/sh
case " $* " in *" SELECT 1 "*)
  echo "mysql $*" >> "$STUB_LOG"
  [ -n "$STUB_STORE_DOWN" ] && exit 1
  echo 1; exit 0 ;;
esac
echo "mysql $* <<< $(cat)" >> "$STUB_LOG"
exit 0
`,
}

const hsTop = "mysql-8.4.9-linux-glibc2.28-x86_64-minimal"

type serverRun struct {
	out    string
	failed bool
	root   string // the folder that stands in for /
	calls  string // every logged call, in order
	stub   string // the stand-ins' own folder
}

func (r serverRun) file(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(r.root, path))
	if err != nil {
		t.Fatalf("%s: %v\n%s", path, err, r.out)
	}
	return string(b)
}

func (r serverRun) mode(t *testing.T, path string) os.FileMode {
	t.Helper()
	st, err := os.Stat(filepath.Join(r.root, path))
	if err != nil {
		t.Fatalf("%s: %v\n%s", path, err, r.out)
	}
	return st.Mode().Perm()
}

func (r serverRun) exists(path string) bool {
	_, err := os.Lstat(filepath.Join(r.root, path))
	return err == nil
}

// pinned reads NAME=value off install-server.sh.
func pinned(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "install-server.sh"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^` + name + `=(\S+)$`).FindStringSubmatch(string(b))
	if m == nil {
		t.Fatalf("install-server.sh pins no %s", name)
	}
	return m[1]
}

// newServerRoot makes the folder that stands in for / on a fresh Ubuntu
// 22.04 with 8 GB of memory.
func newServerRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	for _, d := range []string{"run/systemd/system", "etc", "proc", "var/tmp"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	putFile(t, filepath.Join(root, "etc/os-release"), "ID=ubuntu\nVERSION_ID=\"22.04\"\nVERSION_CODENAME=jammy\nPRETTY_NAME=\"Ubuntu 22.04.5 LTS\"\n")
	setMem(t, root, 8*gib)
	return root
}

func setMem(t *testing.T, root string, bytes uint64) {
	putFile(t, filepath.Join(root, "proc/meminfo"), fmt.Sprintf("MemTotal:       %d kB\nMemFree:        1000 kB\n", bytes/1024))
}

func putFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

// serverStubDir writes the stand-ins and the fake download once per test.
func serverStubDir(t *testing.T) (bin, tarball, dir string) {
	t.Helper()
	dir = t.TempDir()
	bin = filepath.Join(dir, "bin")
	for name, body := range serverStubs {
		putFile(t, filepath.Join(bin, name), body)
		os.Chmod(filepath.Join(bin, name), 0o755)
	}
	src := filepath.Join(dir, "tar")
	for name, body := range hsPrograms {
		p := filepath.Join(src, hsTop, "bin", name)
		putFile(t, p, body)
		os.Chmod(p, 0o755)
	}
	putFile(t, filepath.Join(src, hsTop, "bin", "mysqld-debug"), "debug build\n")
	putFile(t, filepath.Join(src, hsTop, "lib", "libmysqlclient.a"), "static\n")
	tarball = filepath.Join(dir, "hs.tar.xz")
	if out, err := exec.Command("tar", "-cJf", tarball, "-C", src, hsTop).CombinedOutput(); err != nil {
		t.Fatalf("making the fake download: %v\n%s", err, out)
	}
	return bin, tarball, dir
}

// installServer runs install-server.sh against root.
func installServer(t *testing.T, root string, env ...string) serverRun {
	t.Helper()
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	bin, tarball, dir := serverStubDir(t)
	log := filepath.Join(dir, "calls.log")
	// UMASK=nnn runs it under that umask, as a hardened root would (#3540).
	cmd := exec.Command("sh", "-c", `[ -z "${UMASK:-}" ] || umask "$UMASK"; exec sh "$0"`, filepath.Join(repo, "install-server.sh"))
	cmd.Env = append([]string{
		"PATH=" + bin + ":/usr/bin:/bin",
		"HOME=" + dir,
		"DBTRAIL_ROOT=" + root,
		"STUB_LOG=" + log,
		"STUB_DIR=" + dir,
		"STUB_RELEASE_BODY=" + releaseBody,
		"STUB_SHA_PKG=1111111111111111111111111111111111111111111111111111111111111111",
		"STUB_SHA_HS=" + pinned(t, "HS_SHA_AMD64"),
		"STUB_SHA_MYD=" + pinned(t, "MYD_SHA_jammy_amd64"),
		"HS_TARBALL=" + tarball,
		"ENV_TEMPLATE=" + filepath.Join(repo, "build/packaging/bintrail-console/bintrail-console.env"),
		"STUB_BINDINGS=" + goModBindings(t),
	}, append(spatialStubEnv(t, dir), env...)...)
	out, err := cmd.CombinedOutput()
	calls, _ := os.ReadFile(log)
	return serverRun{out: string(out), failed: err != nil, root: root, calls: string(calls), stub: dir}
}

// serverUpRE is the end text's first line, with the version installed.
var serverUpRE = regexp.MustCompile(`✓ DBTrail \d+\.\d+\.\d+\S* is up, as services of this machine\.`)

func mustInstall(t *testing.T, root string, env ...string) serverRun {
	t.Helper()
	r := installServer(t, root, env...)
	if r.failed || !serverUpRE.MatchString(r.out) {
		t.Fatalf("the install did not finish:\n%s\ncalls:\n%s", r.out, r.calls)
	}
	return r
}

var dsnRE = regexp.MustCompile(`(?m)^BINTRAIL_INDEX_DSN=dbtrail:([0-9a-f]{48})@tcp\(127\.0\.0\.1:(\d+)\)/bintrail_index$`)

// The service names are words a reader copies, not reads; the stand-in root
// is a temporary path.
var serviceNames = []string{"bintrail-console", "bintrail-pg-router", "bintrail-router", "dbtrail-history"}

func TestServerInstaller_aFreshInstallSetsUpTheHistoryStore(t *testing.T) {
	r := mustInstall(t, newServerRoot(t))
	env := r.file(t, "etc/bintrail/bintrail-console.env")
	m := dsnRE.FindStringSubmatch(env)
	if m == nil {
		t.Fatalf("the settings file does not point DBTrail at the history store:\n%s", env)
	}
	if m[2] != "3316" {
		t.Errorf("the history store is on port %s, want the first free one, 3316", m[2])
	}
	seen, err := os.ReadFile(filepath.Join(r.stub, "init.seen"))
	if err != nil {
		t.Fatalf("the history store was not initialised: %v\n%s", err, r.calls)
	}
	if !strings.Contains(string(seen), "CREATE USER 'dbtrail'@'127.0.0.1' IDENTIFIED BY '"+m[1]+"';") {
		t.Errorf("the account DBTrail connects with is not the one created:\n%s", seen)
	}
	client := r.file(t, "etc/dbtrail-history/client.cnf")
	rootpw := regexp.MustCompile(`(?m)^password=([0-9a-f]{48})$`).FindStringSubmatch(client)
	if rootpw == nil || !strings.Contains(string(seen), "ALTER USER 'root'@'localhost' IDENTIFIED BY '"+rootpw[1]+"';") {
		t.Errorf("the administrator's password is not the one set:\n%s\n%s", client, seen)
	}
	if rootpw != nil && rootpw[1] == m[1] {
		t.Errorf("the administrator and DBTrail share one password")
	}
	if r.exists("etc/dbtrail-history/init.sql") {
		t.Errorf("the file with the first passwords is still there after the first start")
	}
	for _, want := range []string{"systemctl enable --now dbtrail-history.service", "systemctl enable bintrail-console.service", "systemctl restart bintrail-console.service"} {
		if !strings.Contains(r.calls, want+"\n") {
			t.Errorf("no %q:\n%s", want, r.calls)
		}
	}
	if !strings.Contains(r.calls, "curl https://github.com/mydumper/mydumper/releases/download/v1.0.3-1/mydumper_1.0.3-1.jammy_amd64.deb") {
		t.Errorf("the MySQL installation did not install mydumper:\n%s", r.calls)
	}
	if r.exists("opt/dbtrail-history/8.4.9/bin/mysqld-debug") || r.exists("opt/dbtrail-history/8.4.9/lib/libmysqlclient.a") {
		t.Errorf("what the service never runs was unpacked")
	}
	if got, _ := os.Readlink(filepath.Join(r.root, "opt/dbtrail-history/current")); got != "8.4.9" {
		t.Errorf("current points at %q, want 8.4.9", got)
	}
	dropin := r.file(t, "etc/systemd/system/bintrail-console.service.d/history-store.conf")
	if !strings.Contains(dropin, "Wants=dbtrail-history.service") || !strings.Contains(dropin, "After=dbtrail-history.service") {
		t.Errorf("bintrail-console does not start after the history store:\n%s", dropin)
	}
	for _, h := range sentenceHits(t, r.out, append([]string{r.root}, serviceNames...)...) {
		t.Errorf("banned in a sentence the installer prints: %s", h)
	}
	if !strings.Contains(r.out, "a MySQL 8.4.9 of its own, on port 3316,") || !strings.Contains(r.out, "apart from any MySQL this machine runs") {
		t.Errorf("a MySQL user is not told the history store is a MySQL apart from theirs:\n%s", r.out)
	}
	// The MySQL end text names port connect as the PostgreSQL one does.
	for _, want := range []string{"then prints the port connect line to use", "It prints a password once, for other machines.", "Then send heavy queries: sudo dbtrail port connect <name> (mysql; other machines: sudo dbtrail port status)."} {
		if !strings.Contains(r.out, want) {
			t.Errorf("the end text lacks %q:\n%s", want, r.out)
		}
	}
	if strings.Contains(r.out, "shown only once") {
		t.Errorf("the end text still says the password is shown only once:\n%s", r.out)
	}
}

// Every file that holds a password is readable by root alone from the
// moment it exists: the init file is 0600 when mysqld reads it, and the
// settings file and the administrator's login end 0600.
func TestServerInstaller_secretsAreRootOnly(t *testing.T) {
	r := mustInstall(t, newServerRoot(t))
	if !strings.Contains(r.calls, "init-file mode 600\n") {
		t.Errorf("the init file was not 0600 when it was read:\n%s", r.calls)
	}
	for _, p := range []string{"etc/bintrail/bintrail-console.env", "etc/dbtrail-history/client.cnf", "var/log/dbtrail-install.log"} {
		if m := r.mode(t, p); m != 0o600 {
			t.Errorf("%s is %o, want 600", p, m)
		}
	}
	if !strings.Contains(r.calls, "install -o root (for "+r.root+"/etc/dbtrail-history/client.cnf)") {
		t.Errorf("the administrator's login is not made root's:\n%s", r.calls)
	}
	// No leftover from the settings file's rewrite.
	left, _ := filepath.Glob(filepath.Join(r.root, "etc/bintrail/bintrail-console.env.*"))
	if len(left) != 0 {
		t.Errorf("the rewrite left %v", left)
	}
	b, _ := os.ReadFile(filepath.Join("..", "..", "install-server.sh"))
	// A file with a password is created 0600 before it is written (a mode
	// given afterwards leaves a moment another account can read it): each
	// password file's install -m 0600 comes before the write into it, and
	// the settings file is rewritten through a file mktemp made.
	s := string(b)
	for _, f := range []string{`"$HS_CLIENT"`, `"$init"`} {
		mk := strings.Index(s, "/dev/null "+f)
		wr := strings.Index(s, "} > "+f)
		if mk < 0 || wr < 0 || mk > wr || !strings.Contains(s[strings.LastIndex(s[:mk], "\n"):mk], "install -m 0600") {
			t.Errorf("%s is not made 0600 before it is written", f)
		}
	}
	if !strings.Contains(s, `tmp=$(mktemp "$ENVF.XXXXXX")`) {
		t.Errorf("the settings file is not rewritten through a file mktemp made")
	}
}

// Nothing it starts answers other machines: the history store listens on
// 127.0.0.1 and has no X protocol port (MySQL 8.4 opens 33060 on every
// interface by default).
func TestServerInstaller_theHistoryStoreAnswersThisMachineOnly(t *testing.T) {
	r := mustInstall(t, newServerRoot(t))
	cnf := r.file(t, "etc/dbtrail-history/my.cnf")
	for _, want := range []string{"bind-address=127.0.0.1", "mysqlx=OFF", "skip-name-resolve"} {
		if !strings.Contains(cnf, "\n"+want+"\n") {
			t.Errorf("my.cnf has no %s:\n%s", want, cnf)
		}
	}
	env := r.file(t, "etc/bintrail/bintrail-console.env")
	if !strings.Contains(env, "\nBINTRAIL_CONSOLE_LISTEN=127.0.0.1:8090\n") {
		t.Errorf("the web interface does not stay on this machine:\n%s", env)
	}
}

// A port in use is skipped, and a re-run keeps the port chosen first even
// once something else listens on it.
func TestServerInstaller_aTakenPortIsSkipped(t *testing.T) {
	root := newServerRoot(t)
	r := mustInstall(t, root, "SS_PORTS=3316 3317")
	if m := dsnRE.FindStringSubmatch(r.file(t, "etc/bintrail/bintrail-console.env")); m == nil || m[2] != "3318" {
		t.Fatalf("with 3316 and 3317 taken the port is %v, want 3318", m)
	}
	r = mustInstall(t, root, "SS_PORTS=3316 3317 3318")
	if m := dsnRE.FindStringSubmatch(r.file(t, "etc/bintrail/bintrail-console.env")); m == nil || m[2] != "3318" {
		t.Errorf("a re-run moved the port to %v; it is the history store's own", m)
	}
}

// --defaults-file is the first option of every call of the history store's
// programs, so none of them reads /etc/mysql/my.cnf, /etc/my.cnf or
// ~/.my.cnf: on a machine that runs MySQL those point at its data directory,
// which an 8.4 would upgrade for good.
func TestServerInstaller_everyCallReadsItsOwnOptionFileOnly(t *testing.T) {
	root := newServerRoot(t)
	first := mustInstall(t, root)
	// A re-run that has to give DBTrail a new password calls mysql too.
	env := filepath.Join(root, "etc/bintrail/bintrail-console.env")
	b, _ := os.ReadFile(env)
	os.WriteFile(env, dsnRE.ReplaceAll(b, []byte("BINTRAIL_INDEX_DSN=")), 0o600)
	r := mustInstall(t, root)
	n := 0
	for _, line := range strings.Split(first.calls+r.calls, "\n") {
		f := strings.Fields(line)
		if len(f) == 0 || (f[0] != "mysqld" && f[0] != "mysqladmin" && f[0] != "mysql") {
			continue
		}
		n++
		if len(f) < 2 || !strings.HasPrefix(f[1], "--defaults-file="+root+"/etc/dbtrail-history/") {
			t.Errorf("a call whose first option is not its own option file: %s", line)
		}
	}
	if n < 3 {
		t.Errorf("only %d calls of the history store's programs were seen:\n%s", n, r.calls)
	}
	unit := r.file(t, "etc/systemd/system/dbtrail-history.service")
	if !strings.Contains(unit, "\nExecStart="+root+"/opt/dbtrail-history/current/bin/mysqld --defaults-file="+root+"/etc/dbtrail-history/my.cnf\n") {
		t.Errorf("the service does not start it on its own option file:\n%s", unit)
	}
}

// The tuning and the version are the bundled index-mysql's, word for word:
// the history store without Docker is the same store.
func TestServerInstaller_sameStoreAsTheCompose(t *testing.T) {
	var c struct {
		Services map[string]struct {
			Image   string   `yaml:"image"`
			Command []string `yaml:"command"`
		} `yaml:"services"`
	}
	b, err := os.ReadFile(filepath.Join("..", "..", "docker-compose.yml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(b, &c); err != nil {
		t.Fatal(err)
	}
	idx := c.Services["index-mysql"]
	if want := "mysql:" + pinned(t, "HS_VERSION"); idx.Image != want {
		t.Errorf("docker-compose.yml runs %s and install-server.sh pins %s", idx.Image, want)
	}
	r := mustInstall(t, newServerRoot(t))
	cnf := r.file(t, "etc/dbtrail-history/my.cnf")
	if len(idx.Command) == 0 {
		t.Fatal("index-mysql has no command in docker-compose.yml")
	}
	for _, flag := range idx.Command {
		if !strings.Contains(cnf, "\n"+strings.TrimPrefix(flag, "--")+"\n") {
			t.Errorf("index-mysql runs with %s and the history store does not:\n%s", flag, cnf)
		}
	}
	for _, f := range []string{pinned(t, "HS_FILE_AMD64"), pinned(t, "HS_FILE_ARM64")} {
		if !strings.HasPrefix(f, "mysql-"+pinned(t, "HS_VERSION")+"-") {
			t.Errorf("%s is not version %s", f, pinned(t, "HS_VERSION"))
		}
	}
}

// The memory rule is the doctor's: a quarter of the machine, at most 32G, the
// 128M default under about 1 GB; and under 4 GB the server's statistics
// tables stay off.
func TestServerInstaller_memoryFollowsTheDoctor(t *testing.T) {
	for _, mem := range []uint64{900 * mib, gib, 1945 * mib, 4*gib - 1, 4 * gib, 7868 * mib, 16 * gib, 256 * gib} {
		t.Run(strconv.FormatUint(mem, 10), func(t *testing.T) {
			root := newServerRoot(t)
			setMem(t, root, mem)
			r := mustInstall(t, root)
			cnf := r.file(t, "etc/dbtrail-history/my.cnf")
			want := "128M"
			if rec, ok := doctor.RecommendedBufferPool(mem / 1024 * 1024); ok {
				want = doctor.BufferPoolSetting(rec)
			}
			if !strings.Contains(cnf, "\ninnodb-buffer-pool-size="+want+"\n") {
				t.Errorf("a %d-byte machine: want innodb-buffer-pool-size=%s in\n%s", mem, want, cnf)
			}
			off := strings.Contains(cnf, "\nperformance-schema=OFF\n")
			if small := mem < 4*gib; off != small {
				t.Errorf("a %d-byte machine: performance-schema=OFF is %v, want %v", mem, off, small)
			}
		})
	}
}

// A re-run changes nothing that holds the history: no second
// initialisation, the same passwords, the same port.
func TestServerInstaller_aReRunKeepsTheHistoryAndThePasswords(t *testing.T) {
	root := newServerRoot(t)
	first := mustInstall(t, root)
	env1 := first.file(t, "etc/bintrail/bintrail-console.env")
	client1 := first.file(t, "etc/dbtrail-history/client.cnf")
	r := mustInstall(t, root)
	if strings.Contains(r.calls, "--initialize") {
		t.Errorf("a re-run initialised the history store again:\n%s", r.calls)
	}
	if strings.Contains(r.calls, "curl https://dev.mysql.com") {
		t.Errorf("a re-run downloaded the history store again")
	}
	if got := r.file(t, "etc/bintrail/bintrail-console.env"); got != env1 {
		t.Errorf("a re-run changed the settings file:\n%s\nwas\n%s", got, env1)
	}
	if got := r.file(t, "etc/dbtrail-history/client.cnf"); got != client1 {
		t.Errorf("a re-run changed the administrator's password")
	}
	if strings.Contains(r.calls, "systemctl restart") {
		t.Errorf("a re-run with nothing changed restarted a service:\n%s", r.calls)
	}
	if !strings.Contains(r.out, "already set up: version 8.4.9 on 127.0.0.1:3316, history kept") {
		t.Errorf("a re-run does not say the history store was kept:\n%s", r.out)
	}
}

// A settings file that lost its DSN (a purge of the package) gets one again,
// with a new password given to DBTrail's account on the history store.
func TestServerInstaller_aLostSettingIsWrittenAgain(t *testing.T) {
	root := newServerRoot(t)
	mustInstall(t, root)
	env := filepath.Join(root, "etc/bintrail/bintrail-console.env")
	b, _ := os.ReadFile(env)
	old := dsnRE.FindStringSubmatch(string(b))
	os.WriteFile(env, dsnRE.ReplaceAll(b, []byte("BINTRAIL_INDEX_DSN=")), 0o600)
	r := mustInstall(t, root)
	m := dsnRE.FindStringSubmatch(r.file(t, "etc/bintrail/bintrail-console.env"))
	if m == nil || m[1] == old[1] {
		t.Fatalf("the DSN was not written again with a new password: %v", m)
	}
	if !strings.Contains(r.calls, "ALTER USER 'dbtrail'@'127.0.0.1' IDENTIFIED BY '"+m[1]+"';") {
		t.Errorf("the account was not given the new password:\n%s", r.calls)
	}
	if !strings.Contains(r.calls, "systemctl restart bintrail-console.service") {
		t.Errorf("bintrail-console was not restarted on the new setting")
	}
}

// INDEX_DSN keeps the history on the operator's own server: no history store
// at all.
func TestServerInstaller_yourOwnServerSetsUpNoHistoryStore(t *testing.T) {
	const dsn = "app:s3cret@tcp(db.example.com:3306)/bintrail_index"
	r := mustInstall(t, newServerRoot(t), "INDEX_DSN="+dsn)
	if !strings.Contains(r.file(t, "etc/bintrail/bintrail-console.env"), "\nBINTRAIL_INDEX_DSN="+dsn+"\n") {
		t.Errorf("INDEX_DSN was not written to the settings file")
	}
	if strings.Contains(r.calls, "mysqld") || strings.Contains(r.calls, ".tar.xz") || r.exists("etc/systemd/system/dbtrail-history.service") || r.exists("etc/dbtrail-history") {
		t.Errorf("a history store was set up beside the operator's server:\n%s", r.calls)
	}
	if r.exists("etc/systemd/system/bintrail-console.service.d/history-store.conf") {
		t.Errorf("bintrail-console waits for a history store that is not there")
	}
	if !strings.Contains(r.out, "kept on the server BINTRAIL_INDEX_DSN names") {
		t.Errorf("the end text does not say where the history is:\n%s", r.out)
	}
}

// A DSN already in the settings file is the operator's: kept as it is, and
// no history store.
func TestServerInstaller_aSettingAlreadyThereIsKept(t *testing.T) {
	root := newServerRoot(t)
	putFile(t, filepath.Join(root, "etc/bintrail/bintrail-console.env"), "BINTRAIL_INDEX_DSN=me:pw@tcp(10.0.0.5:3306)/bintrail_index\nBINTRAIL_CONSOLE_LISTEN=127.0.0.1:8090\n")
	r := mustInstall(t, root)
	if got := r.file(t, "etc/bintrail/bintrail-console.env"); !strings.HasPrefix(got, "BINTRAIL_INDEX_DSN=me:pw@tcp(10.0.0.5:3306)/bintrail_index\n") {
		t.Errorf("the operator's DSN was changed:\n%s", got)
	}
	if strings.Contains(r.calls, "mysqld") {
		t.Errorf("a history store was set up:\n%s", r.calls)
	}
	// And INDEX_DSN naming another one is refused, not written over it.
	r = installServer(t, root, "INDEX_DSN=other:pw@tcp(10.0.0.6:3306)/bintrail_index")
	if !r.failed || !strings.Contains(r.out, "already names another server") {
		t.Errorf("INDEX_DSN over another DSN was not refused:\n%s", r.out)
	}
}

// INDEX_DSN on a machine whose history is in the history store is refused:
// moving the history is not what a re-run does.
func TestServerInstaller_yourOwnServerAfterTheHistoryStoreIsRefused(t *testing.T) {
	root := newServerRoot(t)
	mustInstall(t, root)
	before, _ := os.ReadFile(filepath.Join(root, "etc/bintrail/bintrail-console.env"))
	r := installServer(t, root, "INDEX_DSN=app:pw@tcp(db:3306)/bintrail_index")
	if !r.failed || !strings.Contains(r.out, "Moving the history is not something a re-run does") {
		t.Errorf("not refused:\n%s", r.out)
	}
	if after, _ := os.ReadFile(filepath.Join(root, "etc/bintrail/bintrail-console.env")); string(after) != string(before) {
		t.Errorf("the refusal changed the settings file")
	}
}

// A data directory this installer has no record of is never written over.
func TestServerInstaller_aDataDirectoryItDidNotMakeIsRefused(t *testing.T) {
	root := newServerRoot(t)
	putFile(t, filepath.Join(root, "var/lib/dbtrail-history/ibdata1"), "someone else's\n")
	r := installServer(t, root)
	if !r.failed || !strings.Contains(r.out, "holds files this installer has no record of") {
		t.Fatalf("not refused:\n%s", r.out)
	}
	if strings.Contains(r.calls, "mysqld") || regexp.MustCompile(`systemctl (enable|start|restart)`).MatchString(r.calls) {
		t.Errorf("the refusal still ran something:\n%s", r.calls)
	}
	if got := r.file(t, "var/lib/dbtrail-history/ibdata1"); got != "someone else's\n" {
		t.Errorf("the folder was changed")
	}
}

// A first start that fails removes only what it made, so a re-run can try
// again, and leaves no file with a password behind.
func TestServerInstaller_aFailedFirstStartCanBeRetried(t *testing.T) {
	root := newServerRoot(t)
	r := installServer(t, root, "STUB_INIT_FAIL=1")
	if !r.failed || !strings.Contains(r.out, "could not be initialised") {
		t.Fatalf("a failed initialisation was not reported:\n%s", r.out)
	}
	if r.exists("var/lib/dbtrail-history") || r.exists("etc/dbtrail-history/init.sql") || r.exists("etc/dbtrail-history/state") {
		t.Errorf("the failure left its data directory, init file or record behind")
	}
	mustInstall(t, root)
}

// A failure on the PostgreSQL path names no other database either: the log,
// where the history store's programs speak of themselves, is named, not
// shown.
func TestServerInstaller_postgresFailuresNameNoOtherDatabase(t *testing.T) {
	for _, env := range [][]string{{"STUB_INIT_FAIL=1"}, {"STUB_LDD_MISSING=libaio.so.1"}, {"STUB_SHA_HS=" + strings.Repeat("0", 64)}, {"STUB_HS_ANSWERS=502"}, {"STUB_HS_ANSWERS=full"}} {
		r := installServer(t, newServerRoot(t), append(env, "DBTRAIL_FOR=postgres")...)
		if !r.failed {
			t.Fatalf("%v did not fail:\n%s", env, r.out)
		}
		for _, line := range strings.Split(r.out, "\n") {
			if otherDatabaseRE.MatchString(strings.ReplaceAll(line, r.root, "")) {
				t.Errorf("%v: a failure for PostgreSQL names another database: %q", env, line)
			}
		}
	}
	// The MySQL path still shows the end of the log.
	r := installServer(t, newServerRoot(t), "STUB_INIT_FAIL=1")
	if !strings.Contains(r.out, "The last lines of") || !strings.Contains(r.out, "init failed") {
		t.Errorf("a failure for MySQL does not show the end of the log:\n%s", r.out)
	}
}

// Downloads that are not the pinned files are refused before anything of
// theirs is installed.
func TestServerInstaller_aWrongDownloadIsRefused(t *testing.T) {
	bad := "STUB_SHA_HS=" + strings.Repeat("0", 64)
	r := installServer(t, newServerRoot(t), bad)
	if !r.failed || !strings.Contains(r.out, "is not the file this installer pins") || r.exists("opt/dbtrail-history/8.4.9") {
		t.Errorf("a wrong history store download was not refused:\n%s", r.out)
	}
	r = installServer(t, newServerRoot(t), "STUB_SHA_MYD="+strings.Repeat("0", 64))
	if !r.failed || strings.Contains(r.calls, "dpkg -i") {
		t.Errorf("a wrong mydumper download was not refused:\n%s", r.out)
	}
	// The package is checked against the release's checksums.txt; a sum
	// that differs from it stops before apt-get installs it.
	repo, _ := filepath.Abs(filepath.Join("..", ".."))
	s, _ := os.ReadFile(filepath.Join(repo, "install-server.sh"))
	if !strings.Contains(string(s), `[ "$(sha_of "$WORK/$pkg")" = "$want" ] || die`) {
		t.Errorf("the package is not checked against checksums.txt")
	}
}

// An upgrade of the pinned version moves current to it and restarts the
// history store on the same data; a newer one than the pin is never moved
// back.
func TestServerInstaller_movesTheHistoryStoreUpNeverDown(t *testing.T) {
	root := newServerRoot(t)
	mustInstall(t, root)
	state := filepath.Join(root, "etc/dbtrail-history/state")
	opt := filepath.Join(root, "opt/dbtrail-history")
	// As if version 8.4.8 had been set up by an older installer.
	os.Rename(filepath.Join(opt, "8.4.9"), filepath.Join(opt, "8.4.8"))
	os.Remove(filepath.Join(opt, "current"))
	os.Symlink("8.4.8", filepath.Join(opt, "current"))
	os.WriteFile(state, []byte("version=8.4.8\nport=3316\n"), 0o644)
	r := mustInstall(t, root)
	if got, _ := os.Readlink(filepath.Join(opt, "current")); got != "8.4.9" {
		t.Errorf("current is %q after the upgrade, want 8.4.9", got)
	}
	if !strings.Contains(r.calls, "systemctl restart dbtrail-history.service") || strings.Contains(r.calls, "--initialize") {
		t.Errorf("the upgrade did not restart the history store on its data:\n%s", r.calls)
	}
	if r.exists("opt/dbtrail-history/8.4.8") {
		t.Errorf("the old version's programs were kept")
	}
	if !strings.Contains(r.file(t, "etc/dbtrail-history/state"), "version=8.4.9") {
		t.Errorf("the record does not say 8.4.9")
	}

	// A newer version than the pin, as a newer installer would leave it.
	os.Rename(filepath.Join(opt, "8.4.9"), filepath.Join(opt, "8.4.99"))
	os.Remove(filepath.Join(opt, "current"))
	os.Symlink("8.4.99", filepath.Join(opt, "current"))
	os.WriteFile(state, []byte("version=8.4.99\nport=3316\n"), 0o644)
	r = mustInstall(t, root)
	if got, _ := os.Readlink(filepath.Join(opt, "current")); got != "8.4.99" {
		t.Errorf("a newer history store was moved back to %q", got)
	}
	if !strings.Contains(r.out, "newer than the 8.4.9 this installer pins") {
		t.Errorf("not said:\n%s", r.out)
	}
}

// The installation for PostgreSQL servers names no other database
// anywhere it prints, installs no mydumper, and stops the other port's
// service.
func TestServerInstaller_postgresNamesNoOtherDatabase(t *testing.T) {
	root := newServerRoot(t)
	for _, run := range []string{"first", "re-run"} {
		r := mustInstall(t, root, "DBTRAIL_FOR=postgres")
		for _, line := range strings.Split(r.out, "\n") {
			if otherDatabaseRE.MatchString(strings.ReplaceAll(line, root, "")) {
				t.Errorf("%s: the install for PostgreSQL names another database: %q", run, line)
			}
		}
		for _, h := range sentenceHits(t, r.out, append([]string{root}, serviceNames...)...) {
			t.Errorf("%s: banned in a sentence the installer prints: %s", run, h)
		}
		if !strings.Contains(r.out, pgPromise) || !strings.Contains(r.out, pgStartPage) {
			t.Errorf("%s: no PostgreSQL promise or start page:\n%s", run, r.out)
		}
		for _, want := range []string{"then prints the port connect line to use", "It prints a password once, for other machines.", "Then run heavy reports: sudo dbtrail port connect <dbname> (psql; other machines: sudo dbtrail port status).",
			"\n       sudo dbtrail server add --flavor postgres -h <host> -u dbtrail -p -d <dbname> --publication bintrail_pub --name <dbname>\n",
			"\n       sudo dbtrail snapshot run <dbname>\n", "the publication bintrail_pub."} {
			if !strings.Contains(r.out, want) {
				t.Errorf("%s: the end text lacks %q:\n%s", run, want, r.out)
			}
		}
		if strings.Contains(r.calls, "mydumper") {
			t.Errorf("%s: mydumper was installed for PostgreSQL servers", run)
		}
		if !strings.Contains(r.calls, "systemctl disable --now bintrail-router.service") {
			t.Errorf("%s: the other port's service was left running", run)
		}
		if !strings.Contains(r.out, "the history store, on port 3316") {
			t.Errorf("%s: the end text does not name the history store:\n%s", run, r.out)
		}
	}
}

// Its refusals: not root, no systemd, a system it does not support, a wrong
// DBTRAIL_FOR, and an INDEX_DSN of more than one line.
func TestServerInstaller_refusals(t *testing.T) {
	for _, c := range []struct {
		name string
		prep func(root string)
		env  []string
		want string
	}{
		{"not root", nil, []string{"STUB_UID=1000"}, "runs as root:"},
		{"no systemd", func(root string) { os.RemoveAll(filepath.Join(root, "run/systemd")) }, nil, "does not run systemd"},
		{"another system", func(root string) {
			putFile(t, filepath.Join(root, "etc/os-release"), "ID=fedora\nVERSION_ID=40\nPRETTY_NAME=\"Fedora Linux 40\"\n")
		}, nil, "this machine is Fedora Linux 40"},
		{"another architecture", nil, []string{"STUB_ARCH=riscv64"}, "this one is riscv64"},
		{"wrong FOR", nil, []string{"DBTRAIL_FOR=oracle"}, `DBTRAIL_FOR is "oracle"`},
		{"two-line DSN", nil, []string{"INDEX_DSN=a\nb"}, "more than one line"},
		{"8090 taken by another program", nil, []string{"SS_PORTS=8090"}, "port 8090 is already in use on this machine"},
		{"no mydumper for this system", nil, []string{"STUB_ARCH=aarch64"}, "no mydumper build for jammy on arm64, which the first copy of a MySQL needs, so nothing was installed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := newServerRoot(t)
			if c.prep != nil {
				c.prep(root)
			}
			r := installServer(t, root, c.env...)
			if !r.failed || !strings.Contains(r.out, c.want) {
				t.Errorf("want a refusal saying %q:\n%s", c.want, r.out)
			}
			// Each is found before anything is installed.
			if strings.Contains(r.calls, "apt-get") || strings.Contains(r.calls, "curl https://github.com") {
				t.Errorf("the refusal came after something was installed:\n%s", r.calls)
			}
		})
	}
	// 8090 held by bintrail-console itself, on a re-run, is no refusal.
	mustInstall(t, newServerRoot(t), "SS_PORTS=8090", "STUB_ACTIVE=1")
	// An installation for PostgreSQL servers needs no mydumper, so the same
	// machine takes it.
	mustInstall(t, newServerRoot(t), "STUB_ARCH=aarch64", "STUB_SHA_HS="+pinned(t, "HS_SHA_ARM64"), "DBTRAIL_FOR=postgres")
	// Not root: the command it prints puts the variable after sudo.
	r := installServer(t, newServerRoot(t), "STUB_UID=1000", "DBTRAIL_FOR=postgres")
	if !strings.Contains(r.out, "| sudo DBTRAIL_FOR=postgres sh") {
		t.Errorf("the command to run as root drops DBTRAIL_FOR:\n%s", r.out)
	}
}

// Ubuntu 24.04 names libaio libaio1t64: the package of that name is the one
// installed there.
func TestServerInstaller_ubuntu2404TakesTheT64Packages(t *testing.T) {
	r := mustInstall(t, newServerRoot(t), "STUB_T64=1")
	if !strings.Contains(r.calls, "libaio1t64") || !strings.Contains(r.calls, "libglib2.0-0t64") {
		t.Errorf("the t64 packages were not installed:\n%s", r.calls)
	}
	if !strings.Contains(r.calls, "libpcre3") {
		t.Errorf("libpcre3 was not asked for:\n%s", r.calls)
	}
	r = mustInstall(t, newServerRoot(t))
	if strings.Contains(r.calls, "t64") {
		t.Errorf("t64 packages on a system without them:\n%s", r.calls)
	}
}

// A server whose language is not English (#3705): sudo keeps the caller's
// LANG, and apt and dnf translate the words the installer reads. The worst
// case is set: LANG, LANGUAGE and LC_ALL all Spanish.
var spanishServer = []string{"STUB_LANG=es", "LANG=es_ES.UTF-8", "LANGUAGE=es", "LC_ALL=es_ES.UTF-8"}

func TestServerInstaller_aServerInAnotherLanguage_3705(t *testing.T) {
	// The stand-ins really answer in Spanish when not asked in C, and in
	// English under C only: otherwise the cases below prove nothing.
	bin, _, _ := serverStubDir(t)
	for _, c := range []struct{ lcAll, want string }{{"es_ES.UTF-8", "Candidato:"}, {"C", "Candidate:"}} {
		cmd := exec.Command(filepath.Join(bin, "apt-cache"), "policy", "libaio1t64")
		cmd.Env = []string{"PATH=/usr/bin:/bin", "STUB_LANG=es", "LANGUAGE=es", "STUB_T64=1", "LC_ALL=" + c.lcAll}
		out, _ := cmd.CombinedOutput()
		if !strings.Contains(string(out), c.want) {
			t.Fatalf("the apt-cache stand-in under LC_ALL=%s does not say %q:\n%s", c.lcAll, c.want, out)
		}
	}
	spanishPlan := []string{"Instalando:", "Instalando dependencias:", "Resumen de la transacción"}
	englishPlan := []string{"Installing:", "Installing dependencies:", "Transaction Summary"}
	for _, c := range []struct {
		lcAll, language string
		want, gone      []string
	}{
		{"es_ES.UTF-8", "es", spanishPlan, []string{"Installing", "Transaction Summary"}},
		{"C", "es", spanishPlan, []string{"Installing", "Transaction Summary"}},
		{"C", "", englishPlan, []string{"Instalando"}},
	} {
		cmd := exec.Command(filepath.Join(bin, "dnf"), "install", "--assumeno", "libaio")
		cmd.Env = []string{"PATH=/usr/bin:/bin", "STUB_LANG=es", "LANGUAGE=" + c.language, "LC_ALL=" + c.lcAll,
			"STUB_LOG=" + filepath.Join(t.TempDir(), "calls.log"), `STUB_DNF_PLAN=Installing dependencies:\n libffi    x86_64   3.4.2-8.el9   baseos   40 k`}
		out, _ := cmd.CombinedOutput()
		for _, w := range c.want {
			if !strings.Contains(string(out), w) {
				t.Fatalf("the dnf stand-in under LC_ALL=%s LANGUAGE=%s does not say %q:\n%s", c.lcAll, c.language, w, out)
			}
		}
		for _, w := range c.gone {
			if strings.Contains(string(out), w) {
				t.Fatalf("the dnf stand-in under LC_ALL=%s LANGUAGE=%s still says %q:\n%s", c.lcAll, c.language, w, out)
			}
		}
	}

	t.Run("apt picks the t64 packages", func(t *testing.T) {
		r := mustInstall(t, newServerRoot(t), append(spanishServer, "STUB_T64=1")...)
		if !strings.Contains(r.calls, "libaio1t64") || !strings.Contains(r.calls, "libglib2.0-0t64") {
			t.Errorf("the t64 packages were not asked for:\n%s", r.calls)
		}
		if regexp.MustCompile(`(?m) libaio1( |$)`).MatchString(r.calls) {
			t.Errorf("libaio1, which Ubuntu 24.04 does not have, was asked for:\n%s", r.calls)
		}
		// installable also decides mydumper's libpcre3, which a wrong answer
		// would leave out without a word.
		if !strings.Contains(r.calls, "libpcre3") {
			t.Errorf("libpcre3 was not asked for:\n%s", r.calls)
		}
	})
	for _, c := range []struct {
		name, plan string
		refused    bool
	}{
		{"dnf installs a plan that only adds packages", `Installing dependencies:\n libffi    x86_64   3.4.2-8.el9   baseos   40 k`, false},
		{"dnf refuses an upgrade", `Upgrading:\n openssl-libs     x86_64   1:3.5.9-1.el9_9   baseos   2.3 M`, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := installServer(t, newAL2023Root(t), alEnv(t, "x86_64", append(spanishServer, "STUB_DNF_PLAN="+c.plan)...)...)
			installed := strings.Contains(r.calls, "dnf install -y") || strings.Contains(r.calls, "rpm -U")
			if !c.refused && (r.failed || !installed) {
				t.Errorf("a plan that only adds packages was refused:\n%s", r.out)
			}
			if c.refused && (!strings.Contains(r.out, "dnf would also change packages already on this machine") || installed) {
				t.Errorf("an upgrade was not refused before anything was installed:\n%s\ncalls:\n%s", r.out, r.calls)
			}
		})
	}
}

// A library the history store needs and this machine lacks stops the
// install with its name, before anything starts.
func TestServerInstaller_aMissingLibraryIsNamed(t *testing.T) {
	// The client's count as the server's do: without it the install waited 3
	// minutes for an answer it had no way to read.
	for _, only := range []string{"", "mysqld", "mysql"} {
		r := installServer(t, newServerRoot(t), "STUB_LDD_MISSING=libfoo.so.3", "STUB_LDD_ONLY="+only)
		if !r.failed || !strings.Contains(r.out, "this machine has no libfoo.so.3.") || strings.Contains(r.calls, "--initialize") {
			t.Errorf("missing in %q: not refused with the library named once:\n%s", only, r.out)
		}
	}
}

// A minimal Ubuntu or Debian has no libncurses6, which the history store's
// client needs. With a store of the operator's own there is no such client.
func TestServerInstaller_theStoresClientGetsItsLibrary(t *testing.T) {
	for _, env := range [][]string{nil, {"DBTRAIL_FOR=postgres"}} {
		r := mustInstall(t, newServerRoot(t), env...)
		if !strings.Contains(r.calls, " libncurses6") {
			t.Errorf("%v: libncurses6 was not asked for:\n%s", env, r.calls)
		}
	}
	r := mustInstall(t, newServerRoot(t), "INDEX_DSN=u:p@tcp(db1:3306)/bintrail_index")
	if strings.Contains(r.calls, "libncurses6") {
		t.Errorf("libncurses6 was asked for with no history store to set up:\n%s", r.calls)
	}
}

// The web interface that does not answer is said, with where to look.
func TestServerInstaller_noAnswerIsSaid(t *testing.T) {
	r := installServer(t, newServerRoot(t), "STUB_NOT_HEALTHY=1")
	if !r.failed || !strings.Contains(r.out, "journalctl -u bintrail-console -n 50") {
		t.Errorf("no answer was not reported:\n%s", r.out)
	}
}

// The README shows both ways in each door, and the PostgreSQL door names no
// other database while it does.
func TestREADME_showsBothWaysInEachDoor(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	// door is the text of one `## ` section, up to the next one.
	door := func(heading string) string {
		_, rest, ok := strings.Cut(s, "\n## "+heading+"\n")
		if !ok {
			t.Fatalf("README.md has no section %q", heading)
		}
		body, _, _ := strings.Cut(rest, "\n## ")
		return body
	}
	pg, my := door("PostgreSQL"), door("MySQL and MariaDB")
	for _, want := range []string{"install-postgres.sh | sh", "install-server.sh | sudo DBTRAIL_FOR=postgres sh", "/docs/postgresql/quickstart/"} {
		if !strings.Contains(pg, want) {
			t.Errorf("the PostgreSQL door has no %q", want)
		}
	}
	if otherDatabaseRE.MatchString(pg) {
		t.Errorf("the PostgreSQL door names another database:\n%s", pg)
	}
	for _, want := range []string{"install.sh | sh", "install-server.sh | sudo sh", startPage} {
		if !strings.Contains(my, want) {
			t.Errorf("the MySQL door has no %q", want)
		}
	}
}

// A MySQL already on the machine keeps its configuration: no package that
// moves /etc/mysql/my.cnf is installed (libmariadb3 brings mariadb-common,
// which does, and mydumper 1.0.3-1 does not need it), and if a package moves
// it anyway it is put back where it pointed.
func TestServerInstaller_aMySQLHereKeepsItsConfiguration(t *testing.T) {
	r := mustInstall(t, newServerRoot(t))
	for _, line := range strings.Split(r.calls, "\n") {
		// The system packages it asks apt for (the package of DBTrail itself
		// is a path, given alone).
		if strings.HasPrefix(line, "apt-get install -y -q --no-install-recommends ") && regexp.MustCompile(`(?i)mariadb|mysql|percona`).MatchString(line) {
			t.Errorf("a package of a MySQL or MariaDB is installed: %s", line)
		}
	}
	for _, env := range [][]string{nil, {"DBTRAIL_FOR=postgres"}} {
		root := newServerRoot(t)
		putFile(t, filepath.Join(root, "etc/mysql/mysql.cnf"), "[mysqld]\nbind-address=127.0.0.1\n")
		putFile(t, filepath.Join(root, "etc/mysql/mariadb.cnf"), "[mysqld]\n")
		if err := os.Symlink(filepath.Join(root, "etc/mysql/mysql.cnf"), filepath.Join(root, "etc/mysql/my.cnf")); err != nil {
			t.Fatal(err)
		}
		r := mustInstall(t, root, append(env, "STUB_MOVE_MYCNF=1")...)
		if got, _ := filepath.EvalSymlinks(filepath.Join(root, "etc/mysql/my.cnf")); got != filepath.Join(root, "etc/mysql/mysql.cnf") {
			t.Errorf("%v: /etc/mysql/my.cnf points at %s after the install, not back at mysql.cnf", env, got)
		}
		if !strings.Contains(r.calls, "update-alternatives --set my.cnf /etc/mysql/mysql.cnf") {
			t.Errorf("%v: it was not put back:\n%s", env, r.calls)
		}
		if !strings.Contains(r.out, "put back") && !strings.Contains(r.out, "as before this installer ran") {
			t.Errorf("%v: putting it back is not said:\n%s", env, r.out)
		}
		if len(env) > 0 {
			for _, line := range strings.Split(r.out, "\n") {
				if otherDatabaseRE.MatchString(strings.ReplaceAll(line, root, "")) {
					t.Errorf("the PostgreSQL path names another database: %q", line)
				}
			}
		}
	}
}

// Programs removed by hand (the first removal block of docs/install.md) are
// downloaded again on the next run, and the folder they go in is not then
// deleted as "the previous version".
func TestServerInstaller_programsRemovedByHandComeBack(t *testing.T) {
	root := newServerRoot(t)
	mustInstall(t, root)
	if err := os.RemoveAll(filepath.Join(root, "opt/dbtrail-history")); err != nil {
		t.Fatal(err)
	}
	r := mustInstall(t, root)
	if !r.exists("opt/dbtrail-history/8.4.9/bin/mysqld") {
		t.Fatalf("the programs are not there after the re-run:\n%s", r.out)
	}
	if got, _ := os.Readlink(filepath.Join(root, "opt/dbtrail-history/current")); got != "8.4.9" {
		t.Errorf("current is %q", got)
	}
	if strings.Contains(r.out, "moved from version  to") || !strings.Contains(r.out, "its programs were missing, and were downloaded again") {
		t.Errorf("the re-run does not say what it did:\n%s", r.out)
	}
	if strings.Contains(r.calls, "--initialize") {
		t.Errorf("the history was initialised again")
	}
}

// apt and dpkg run with needrestart suspended, so Ubuntu does not restart the
// user's MySQL or PostgreSQL after apt; the libraries are installed with
// --no-upgrade, so one already here is not moved under a running service.
func TestServerInstaller_aptRestartsNothingAndUpgradesNothing(t *testing.T) {
	r := mustInstall(t, newServerRoot(t))
	calls := strings.Count(r.calls, "\napt-get ") + strings.Count(r.calls, "\ndpkg ")
	if n := strings.Count(r.calls, "needrestart=1 for "); n != calls || calls < 3 {
		t.Errorf("%d of %d apt/dpkg calls ran with NEEDRESTART_SUSPEND=1:\n%s", n, calls, r.calls)
	}
	if strings.Contains(r.calls, "needrestart=unset") {
		t.Errorf("an apt/dpkg call ran without NEEDRESTART_SUSPEND")
	}
	for _, line := range strings.Split(r.calls, "\n") {
		if strings.HasPrefix(line, "apt-get install -y -q --no-install-recommends") && !strings.Contains(line, " --no-upgrade ") {
			t.Errorf("the libraries are installed without --no-upgrade: %s", line)
		}
	}
}

// Every download is https only, with TLS 1.2 at least.
func TestServerInstaller_downloadsAreHTTPSOnly(t *testing.T) {
	r := mustInstall(t, newServerRoot(t))
	n := 0
	for _, line := range strings.Split(r.calls, "\n") {
		if !strings.HasPrefix(line, "curlflags ") || strings.Contains(line, "http://127.0.0.1") {
			continue
		}
		n++
		if !strings.Contains(line, "--proto =https --tlsv1.2 ") {
			t.Errorf("a download that may leave https: %s", line)
		}
	}
	if n < 4 {
		t.Errorf("only %d downloads seen", n)
	}
}

// The history store's client reads no login path (a ~/.mylogin.cnf sent it to
// the user's MySQL), and the wait is a query with its own login: a store that
// does not answer it stops the install.
func TestServerInstaller_theClientReachesTheHistoryStoreOnly(t *testing.T) {
	root := newServerRoot(t)
	first := mustInstall(t, root)
	env := filepath.Join(root, "etc/bintrail/bintrail-console.env")
	b, _ := os.ReadFile(env)
	os.WriteFile(env, dsnRE.ReplaceAll(b, []byte("BINTRAIL_INDEX_DSN=")), 0o600)
	r := mustInstall(t, root)
	n := 0
	for _, line := range strings.Split(first.calls+r.calls, "\n") {
		if strings.HasPrefix(line, "mysql ") {
			n++
			if f := strings.Fields(line); len(f) < 3 || f[2] != "--no-login-paths" {
				t.Errorf("a client call that may read a login path: %s", line)
			}
		}
	}
	if n < 3 || strings.Contains(first.calls+r.calls, "mysqladmin") {
		t.Errorf("%d client calls; the wait must be a query, not a ping:\n%s", n, r.calls)
	}
	down := installServer(t, newServerRoot(t), "STUB_STORE_DOWN=1")
	if !down.failed || !strings.Contains(down.out, "the history store did not answer") {
		t.Errorf("a history store that does not answer was not reported:\n%s", down.out)
	}
}

// A folder of the system that is already there keeps its mode: Ubuntu's
// /var/log is 775 root:syslog, and rsyslog cannot write in it otherwise.
func TestServerInstaller_systemFoldersKeepTheirMode(t *testing.T) {
	root := newServerRoot(t)
	modes := map[string]os.FileMode{"var/log": 0o775, "etc/systemd/system": 0o750}
	for d, m := range modes {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
		os.Chmod(filepath.Join(root, d), m)
	}
	r := mustInstall(t, root)
	for d, m := range modes {
		if got := r.mode(t, d); got != m {
			t.Errorf("%s went from %o to %o", d, m, got)
		}
	}
}

// INDEX_DSN_FILE: the DSN of the operator's own server from a file, so it is
// never on a command line.
func TestServerInstaller_yourOwnServerFromAFile(t *testing.T) {
	const dsn = "app:s3cret@tcp(db.example.com:3306)/bintrail_index"
	root := newServerRoot(t)
	f := filepath.Join(t.TempDir(), "dsn")
	os.WriteFile(f, []byte(dsn+"\n"), 0o600)
	r := mustInstall(t, root, "INDEX_DSN_FILE="+f)
	if !strings.Contains(r.file(t, "etc/bintrail/bintrail-console.env"), "\nBINTRAIL_INDEX_DSN="+dsn+"\n") || strings.Contains(r.calls, "mysqld") {
		t.Errorf("the DSN from the file was not used, or a history store was set up:\n%s", r.calls)
	}
	for _, c := range []struct{ env []string; want string }{
		{[]string{"INDEX_DSN_FILE=/nonexistent/dsn"}, "cannot be read"},
		{[]string{"INDEX_DSN_FILE=" + f, "INDEX_DSN=" + dsn}, "both set"},
	} {
		if r := installServer(t, newServerRoot(t), c.env...); !r.failed || !strings.Contains(r.out, c.want) {
			t.Errorf("%v: want a refusal saying %q:\n%s", c.env, c.want, r.out)
		}
	}
}

// The mydumper checked is the one the services find on systemd's PATH: one
// on this shell's PATH alone does not count, one in /usr/local/bin does.
func TestServerInstaller_checksTheMydumperTheServicesRun(t *testing.T) {
	if r := mustInstall(t, newServerRoot(t)); !strings.Contains(r.calls, "dpkg -i") {
		t.Errorf("no mydumper on systemd's PATH, and none was installed")
	}
	root := newServerRoot(t)
	putFile(t, filepath.Join(root, "usr/local/bin/mydumper"), "echo 'mydumper v1.0.4-1, built against MySQL 8.0'\n")
	os.Chmod(filepath.Join(root, "usr/local/bin/mydumper"), 0o755)
	r := mustInstall(t, root)
	if strings.Contains(r.calls, "dpkg -i") || !strings.Contains(r.out, "mydumper 1.0.4 is already here, and is kept") {
		t.Errorf("the mydumper in /usr/local/bin was not the one checked:\n%s", r.out)
	}
}

// newAL2023Root is a fresh Amazon Linux 2023 with SELinux on, with the
// packages a stock image has.
func newAL2023Root(t *testing.T) string {
	t.Helper()
	root := newServerRoot(t)
	putFile(t, filepath.Join(root, "etc/os-release"), "NAME=\"Amazon Linux\"\nVERSION=\"2023\"\nID=\"amzn\"\nID_LIKE=\"fedora\"\nVERSION_ID=\"2023\"\nPRETTY_NAME=\"Amazon Linux 2023.9.20251117\"\n")
	return root
}

// alEnv is what an Amazon Linux 2023 machine of ARCH (x86_64 or aarch64)
// answers: the pinned downloads, the packages a stock image has, SELinux on.
func alEnv(t *testing.T, arch string, extra ...string) []string {
	t.Helper()
	hs, myd := pinned(t, "HS_SHA_AMD64"), pinned(t, "MYD_SHA_el9_amd64")
	if arch == "aarch64" {
		hs, myd = pinned(t, "HS_SHA_ARM64"), pinned(t, "MYD_SHA_el9_arm64")
	}
	return append([]string{
		"STUB_ARCH=" + arch, "STUB_SHA_HS=" + hs, "STUB_SHA_MYD=" + myd,
		"STUB_RPM_HAVE=ca-certificates xz tar glib2", "STUB_SELINUX=1",
	}, extra...)
}

// Amazon Linux 2023: the .rpm of the release, checked against its
// checksums.txt and installed with rpm; mydumper's el9 build; from dnf only
// the packages missing; SELinux labels on the history store's own folders
// only; nothing of apt.
func TestServerInstaller_amazonLinuxInstallsFromRPMs(t *testing.T) {
	for _, c := range []struct{ arch, deb, rpm string }{{"x86_64", "amd64", "x86_64"}, {"aarch64", "arm64", "aarch64"}} {
		t.Run(c.arch, func(t *testing.T) {
			root := newAL2023Root(t)
			r := mustInstall(t, root, alEnv(t, c.arch)...)
			for _, want := range []string{
				"curl https://github.com/dbtrail/dbtrail/releases/download/v0.130.0/bintrail-console_0.130.0_linux_" + c.deb + ".rpm",
				"rpm -U --oldpackage --replacepkgs " + root + "/var/tmp/",
				"curl https://github.com/mydumper/mydumper/releases/download/v1.0.3-1/mydumper-1.0.3-1.el9." + c.rpm + ".rpm",
				// Only what the image lacks: glib2 is there, so it is not asked for.
				"dnf install --assumeno --setopt=install_weak_deps=False libaio numactl-libs pcre2\n",
				"dnf install -y -q --setopt=install_weak_deps=False libaio numactl-libs pcre2\n",
			} {
				if !strings.Contains(r.calls, want) {
					t.Errorf("no %q in:\n%s", want, r.calls)
				}
			}
			if !strings.Contains(r.calls, "/mydumper-1.0.3-1.el9."+c.rpm+".rpm\n") || !strings.Contains(r.calls, "_linux_"+c.deb+".rpm\n") {
				t.Errorf("rpm did not install both packages:\n%s", r.calls)
			}
			if strings.Contains(r.calls, "apt-get") || strings.Contains(r.calls, "dpkg") || strings.Contains(r.calls, "update-alternatives") {
				t.Errorf("apt on Amazon Linux:\n%s", r.calls)
			}
			if !strings.Contains(r.out, "Installing what DBTrail needs from Amazon Linux") {
				t.Errorf("the step does not name the system:\n%s", r.out)
			}
			// restorecon on the history store's folders, and on nothing else.
			n := 0
			for _, line := range strings.Split(r.calls, "\n") {
				if !strings.HasPrefix(line, "restorecon ") {
					continue
				}
				n++
				ok := false
				for _, d := range []string{"/opt/dbtrail-history", "/etc/dbtrail-history", "/var/lib/dbtrail-history"} {
					ok = ok || line == "restorecon -R "+root+d
				}
				if !ok {
					t.Errorf("restorecon on a folder that is not the history store's: %s", line)
				}
			}
			if n < 2 {
				t.Errorf("the history store's folders were not labelled:\n%s", r.calls)
			}
			for _, h := range sentenceHits(t, r.out, append([]string{root}, serviceNames...)...) {
				t.Errorf("banned in a sentence the installer prints: %s", h)
			}

			// A re-run: nothing from dnf, the same package not installed again,
			// the history, its passwords and its port kept.
			env1 := r.file(t, "etc/bintrail/bintrail-console.env")
			client1 := r.file(t, "etc/dbtrail-history/client.cnf")
			again := mustInstall(t, root, alEnv(t, c.arch)...)
			if strings.Contains(again.calls, "dnf ") || strings.Contains(again.calls, "rpm -U") || strings.Contains(again.calls, "--initialize") {
				t.Errorf("a re-run installed or initialised something again:\n%s", again.calls)
			}
			if again.file(t, "etc/bintrail/bintrail-console.env") != env1 || again.file(t, "etc/dbtrail-history/client.cnf") != client1 {
				t.Errorf("a re-run changed a password or the port")
			}
			if !strings.Contains(again.out, "already set up: version 8.4.9 on 127.0.0.1:3316, history kept") {
				t.Errorf("a re-run does not say the history was kept:\n%s", again.out)
			}
		})
	}
	// Without SELinux, no restorecon.
	if r := mustInstall(t, newAL2023Root(t), alEnv(t, "x86_64", "STUB_SELINUX=")...); strings.Contains(r.calls, "restorecon") {
		t.Errorf("restorecon without SELinux:\n%s", r.calls)
	}
	// What this installer never does to SELinux or the firewall.
	s, _ := os.ReadFile(filepath.Join("..", "..", "install-server.sh"))
	for _, never := range []string{"setenforce", "setsebool", "semanage", "semodule", "firewall-cmd"} {
		if strings.Contains(string(s), never) {
			t.Errorf("install-server.sh calls %s", never)
		}
	}
}

// Version 8 of RHEL, Rocky Linux and AlmaLinux is refused before anything is
// installed, for MySQL and PostgreSQL servers alike, with the reason: its C
// library (glibc 2.28) is older than the 2.34 DBTrail's programs need.
func TestServerInstaller_rhel8FamilyIsRefusedFirst(t *testing.T) {
	for _, osr := range []string{
		"ID=\"rhel\"\nVERSION_ID=\"8.10\"\nPRETTY_NAME=\"Red Hat Enterprise Linux 8.10 (Ootpa)\"\n",
		"ID=\"rocky\"\nVERSION_ID=\"8.10\"\nPRETTY_NAME=\"Rocky Linux 8.10 (Green Obsidian)\"\n",
		"ID=\"almalinux\"\nVERSION_ID=\"8.10\"\nPRETTY_NAME=\"AlmaLinux 8.10 (Cerulean Leopard)\"\n",
		"ID=\"rhel\"\nVERSION_ID=\"8\"\nPRETTY_NAME=\"Red Hat Enterprise Linux 8\"\n",
		"ID=\"rocky\"\nVERSION_ID=\"8\"\nPRETTY_NAME=\"Rocky Linux 8\"\n",
		"ID=\"almalinux\"\nVERSION_ID=\"8\"\nPRETTY_NAME=\"AlmaLinux 8\"\n",
	} {
		pretty := regexp.MustCompile(`PRETTY_NAME="([^"]+)"`).FindStringSubmatch(osr)[1]
		for _, env := range [][]string{nil, {"DBTRAIL_FOR=postgres"}} {
			root := newServerRoot(t)
			putFile(t, filepath.Join(root, "etc/os-release"), osr)
			r := installServer(t, root, env...)
			if !r.failed || !strings.Contains(r.out, "need a newer C library (glibc 2.34) than "+pretty+" has (2.28), so they would not start here, and nothing was installed. Version 9 is supported") {
				t.Errorf("%s %v: not refused with the reason:\n%s", pretty, env, r.out)
			}
			if strings.Contains(r.calls, "dnf") || strings.Contains(r.calls, "rpm ") || strings.Contains(r.calls, "curl https://github.com") {
				t.Errorf("%s %v: the refusal came after something was installed:\n%s", pretty, env, r.calls)
			}
			if len(env) > 0 {
				if !strings.Contains(r.out, pgStartPage) || otherDatabaseRE.MatchString(r.out) {
					t.Errorf("%s: the refusal for PostgreSQL does not point at its page, or names another database:\n%s", pretty, r.out)
				}
			}
		}
	}
}

// Version 9 of RHEL, Rocky Linux and AlmaLinux installs the way Amazon Linux
// does: the release's .rpm, mydumper's el9 build, from dnf only what is
// missing, and nothing of apt. The step names the system. A version the
// installer does not know (10) gets the general refusal, not this path.
func TestServerInstaller_rhel9FamilyInstallsFromRPMs(t *testing.T) {
	for _, c := range []struct{ id, version, pretty, sys string }{
		{"rhel", "9.8", "Red Hat Enterprise Linux 9.8 (Plow)", "Red Hat Enterprise Linux"},
		{"rocky", "9.9", "Rocky Linux 9.9 (Blue Onyx)", "Rocky Linux"},
		{"almalinux", "9.9", "AlmaLinux 9.9 (Chartreuse Bobcat)", "AlmaLinux"},
		{"rhel", "9", "Red Hat Enterprise Linux 9", "Red Hat Enterprise Linux"},
		{"rocky", "9", "Rocky Linux 9", "Rocky Linux"},
		{"almalinux", "9", "AlmaLinux 9", "AlmaLinux"},
	} {
		for _, a := range []struct{ arch, deb, rpm string }{{"x86_64", "amd64", "x86_64"}, {"aarch64", "arm64", "aarch64"}} {
			t.Run(c.id+c.version+"_"+a.arch, func(t *testing.T) {
				root := newServerRoot(t)
				putFile(t, filepath.Join(root, "etc/os-release"), "ID=\""+c.id+"\"\nVERSION_ID=\""+c.version+"\"\nPRETTY_NAME=\""+c.pretty+"\"\n")
				r := mustInstall(t, root, alEnv(t, a.arch)...)
				for _, want := range []string{
					"curl https://github.com/dbtrail/dbtrail/releases/download/v0.130.0/bintrail-console_0.130.0_linux_" + a.deb + ".rpm",
					"rpm -U --oldpackage --replacepkgs " + root + "/var/tmp/",
					"curl https://github.com/mydumper/mydumper/releases/download/v1.0.3-1/mydumper-1.0.3-1.el9." + a.rpm + ".rpm",
					"dnf install -y -q --setopt=install_weak_deps=False libaio numactl-libs pcre2\n",
				} {
					if !strings.Contains(r.calls, want) {
						t.Errorf("no %q in:\n%s", want, r.calls)
					}
				}
				if strings.Contains(r.calls, "apt-get") || strings.Contains(r.calls, "dpkg") {
					t.Errorf("apt on %s:\n%s", c.pretty, r.calls)
				}
				if !strings.Contains(r.out, "Installing what DBTrail needs from "+c.sys+"\n") {
					t.Errorf("the step does not name the system:\n%s", r.out)
				}
				for _, h := range sentenceHits(t, r.out, append([]string{root}, serviceNames...)...) {
					t.Errorf("banned in a sentence the installer prints: %s", h)
				}
				again := mustInstall(t, root, alEnv(t, a.arch)...)
				if strings.Contains(again.calls, "dnf ") || strings.Contains(again.calls, "rpm -U") || strings.Contains(again.calls, "--initialize") {
					t.Errorf("a re-run installed or initialised something again:\n%s", again.calls)
				}
			})
		}
		t.Run(c.id+c.version+"_postgres", func(t *testing.T) {
			root := newServerRoot(t)
			putFile(t, filepath.Join(root, "etc/os-release"), "ID=\""+c.id+"\"\nVERSION_ID=\""+c.version+"\"\nPRETTY_NAME=\""+c.pretty+"\"\n")
			r := mustInstall(t, root, alEnv(t, "aarch64", "DBTRAIL_FOR=postgres", "STUB_RPM_HAVE=ca-certificates xz tar")...)
			if strings.Contains(r.calls, "mydumper") || strings.Contains(r.calls, "glib2") || strings.Contains(r.calls, "pcre2") {
				t.Errorf("mydumper or its libraries for PostgreSQL servers:\n%s", r.calls)
			}
			for _, line := range strings.Split(r.out, "\n") {
				if otherDatabaseRE.MatchString(strings.ReplaceAll(line, root, "")) {
					t.Errorf("names another database: %q", line)
				}
			}
		})
	}
	root := newServerRoot(t)
	putFile(t, filepath.Join(root, "etc/os-release"), "ID=\"rhel\"\nVERSION_ID=\"10.1\"\nPRETTY_NAME=\"Red Hat Enterprise Linux 10.1 (Coughlan)\"\n")
	r := installServer(t, root, alEnv(t, "x86_64")...)
	if !r.failed || !strings.Contains(r.out, "Red Hat Enterprise Linux, Rocky Linux and AlmaLinux 9, and this machine is Red Hat Enterprise Linux 10.1 (Coughlan)") || strings.Contains(r.calls, "dnf") {
		t.Errorf("RHEL 10 not refused with the list of systems, or refused after dnf:\n%s\n%s", r.out, r.calls)
	}
}

// dnf has no --no-upgrade, so its plan is read first: one that would
// upgrade, downgrade or remove a package already here, or bring in a MySQL or
// MariaDB package, installs nothing. A plan that only adds packages goes on.
func TestServerInstaller_aDnfPlanThatChangesThisMachineIsRefused(t *testing.T) {
	for _, c := range []struct {
		name, plan string
		refused    bool
	}{
		{"an upgrade", `Upgrading:\n openssl-libs     x86_64   1:3.5.9-1.el9_9   baseos   2.3 M`, true},
		{"a removal", `Removing:\n libaio-compat    x86_64   1.0-1    @System   10 k`, true},
		{"a downgrade", `Downgrading:\n glib2    x86_64   2.68.4-1    baseos   2.7 M`, true},
		{"a MariaDB package", `Installing dependencies:\n mariadb-connector-c-config\n                  noarch   3.2.6-2.el9_8   appstream   14 k`, true},
		{"a MySQL package", `Installing dependencies:\n mysql8.4-common    x86_64   8.4.6-1   amazonlinux   80 k`, true},
		{"a package that replaces one", `Installing dependencies:\n libxcrypt-compat    x86_64   4.4.33-7   amazonlinux   92 k\n     replacing  libxcrypt.x86_64 4.4.33-6`, true},
		{"only new libraries", `Installing dependencies:\n libffi    x86_64   3.4.2-8.el9   baseos   40 k`, false},
	} {
		for _, env := range [][]string{nil, {"DBTRAIL_FOR=postgres"}} {
			t.Run(c.name+strings.Join(env, ""), func(t *testing.T) {
				r := installServer(t, newAL2023Root(t), alEnv(t, "x86_64", append(env, "STUB_DNF_PLAN="+c.plan)...)...)
				installed := strings.Contains(r.calls, "dnf install -y") || strings.Contains(r.calls, "rpm -U")
				if !c.refused {
					if r.failed || !installed {
						t.Errorf("a plan that only adds packages was refused:\n%s", r.out)
					}
					return
				}
				if !r.failed || !strings.Contains(r.out, "dnf would also change packages already on this machine") {
					t.Errorf("not refused:\n%s", r.out)
				}
				if installed {
					t.Errorf("the refusal came after something was installed:\n%s", r.calls)
				}
				if len(env) > 0 && otherDatabaseRE.MatchString(strings.ReplaceAll(r.out, r.root, "")) {
					t.Errorf("the refusal for PostgreSQL names another database:\n%s", r.out)
				}
			})
		}
	}
}

// /etc/my.cnf and /etc/my.cnf.d are what a MySQL or MariaDB installed with
// dnf reads: a package that changed them stops the install before DBTrail
// starts, and says so.
func TestServerInstaller_aChangedMyCnfOnAmazonLinuxIsSaid(t *testing.T) {
	root := newAL2023Root(t)
	putFile(t, filepath.Join(root, "etc/my.cnf"), "[mysqld]\ndatadir=/var/lib/mysql\n")
	putFile(t, filepath.Join(root, "etc/my.cnf.d/server.cnf"), "[mysqld]\n")
	r := installServer(t, root, alEnv(t, "x86_64", "STUB_DNF_WRITES_MYCNF=1")...)
	if !r.failed || !strings.Contains(r.out, "a package changed another program's configuration on this machine (/etc/my.cnf or /etc/my.cnf.d)") {
		t.Errorf("a changed /etc/my.cnf was not said:\n%s", r.out)
	}
	if regexp.MustCompile(`systemctl (enable|start|restart) bintrail-console`).MatchString(r.calls) {
		t.Errorf("DBTrail was started after /etc/my.cnf changed:\n%s", r.calls)
	}
	// Untouched, the same machine installs.
	root = newAL2023Root(t)
	putFile(t, filepath.Join(root, "etc/my.cnf"), "[mysqld]\ndatadir=/var/lib/mysql\n")
	mustInstall(t, root, alEnv(t, "x86_64")...)
}

// For PostgreSQL servers on Amazon Linux: no mydumper and none of its
// libraries, and no line names another database.
func TestServerInstaller_amazonLinuxForPostgres(t *testing.T) {
	root := newAL2023Root(t)
	for _, run := range []string{"first", "re-run"} {
		r := mustInstall(t, root, alEnv(t, "aarch64", "DBTRAIL_FOR=postgres", "STUB_RPM_HAVE=ca-certificates xz tar")...)
		if strings.Contains(r.calls, "mydumper") || strings.Contains(r.calls, "glib2") || strings.Contains(r.calls, "pcre2") {
			t.Errorf("%s: mydumper or its libraries for PostgreSQL servers:\n%s", run, r.calls)
		}
		for _, line := range strings.Split(r.out, "\n") {
			if otherDatabaseRE.MatchString(strings.ReplaceAll(line, root, "")) {
				t.Errorf("%s: names another database: %q", run, line)
			}
		}
		for _, h := range sentenceHits(t, r.out, append([]string{root}, serviceNames...)...) {
			t.Errorf("%s: banned in a sentence the installer prints: %s", run, h)
		}
	}
}
