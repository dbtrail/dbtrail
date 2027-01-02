#!/bin/sh
# DBTrail installer for a Linux server, without Docker.
#
#   curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo sh
#   curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo DBTRAIL_FOR=postgres sh
#
# Leaves DBTrail running as systemd services of this machine, from the
# bintrail-console package of a release (and, for MySQL and MariaDB servers,
# its bintrail package: the Iceberg export), and sets up the store that keeps its
# change history by itself: a pinned MySQL 8.4 LTS of its own, from Oracle's
# generic Linux build, with its own folder, data directory, system account,
# port and service (dbtrail-history). It never reads or changes a MySQL this
# machine already runs, nor its configuration files, and it never installs a
# MySQL or MariaDB package from apt or dnf. The DBTrail programs themselves
# never start or manage it: this script puts it in place and systemd runs it.
#
# Run it again at any time: a re-run keeps the history, the passwords and the
# login, installs the newest release of DBTrail, and moves the history store
# to the pinned version when this script pins a newer one (never back).
#
# Knobs (all optional). They go after sudo, which drops the ones before it:
#   DBTRAIL_FOR      postgres: an installation for PostgreSQL servers, in their
#                    words; mysql (the default): for MySQL and MariaDB servers.
#   DBTRAIL_REF      the release to install (v0.154.1). Default: the newest.
#   INDEX_DSN_FILE   a file whose first line is the DSN of a MySQL 8.0, 8.4 or
#                    9.7 server of your own, to keep the history there instead
#                    (user:password@tcp(host:3306)/bintrail_index). The history
#                    store is then not set up. INDEX_DSN takes the DSN itself,
#                    but on the command line ps and sudo's log show it.
#   DBTRAIL_SKIP_SPATIAL  1: do not download DuckDB's spatial extension.
#   DBTRAIL_SPATIAL_FILE  a copy of that extension already on this machine,
#                    for one without internet: the .gz from DuckDB's address
#                    (the warning names it) or the file it unpacks to. It is
#                    checked against the same SHA-256 as a download.
#   DBTRAIL_ROOT     for tests only: a folder that stands in for /.
#
# Supported here: Ubuntu 22.04 and 24.04, Debian 12, Amazon Linux 2023, and
# Red Hat Enterprise Linux, Rocky Linux and AlmaLinux 9; amd64 and arm64.
# Version 8 of the last three is refused: its C library (glibc 2.28) is older
# than the 2.34 DBTrail's programs need.

set -eu
# What this script makes takes the same modes whatever umask the caller has
# (a hardened root has 077 or 027): the history store's programs must be
# readable by its own account. Every file that holds a secret is made 0600
# explicitly, never through the umask.
umask 022

# ── what this script pins ───────────────────────────────────────────────
# The history store: the same MySQL as the image in docker-compose.yml
# (test/installer holds the two together). The SHA-256 of each file was taken
# from a download whose MD5 matched the one Oracle publishes for it.
HS_VERSION=8.4.9
HS_FILE_AMD64=mysql-8.4.9-linux-glibc2.28-x86_64-minimal.tar.xz
HS_SHA_AMD64=d0142fc30e04bae7f15a46567238adf8956acccd35c5bca6e448322644536e3d
HS_FILE_ARM64=mysql-8.4.9-linux-glibc2.28-aarch64.tar.xz
HS_SHA_ARM64=497a4143d542b5b85ec7249016b0ff6ac6e7a855302a9822f667ca293d801aea
HS_URLS="https://dev.mysql.com/get/Downloads/MySQL-8.4 https://downloads.mysql.com/archives/get/p/23/file"
# mydumper, for the first copy of a MySQL: the version the bintrail-console
# image carries (build/Dockerfile.console-base), one file per system.
MYD_VERSION=1.0.3-1
MYD_SHA_jammy_amd64=9f7fb46c03e1a721e86d71c42a3fe3bd88f1a7b0ec80fa91c7736826f7f1e6f4
MYD_SHA_noble_amd64=824c3c78e9bd5311a906a383d7596ff70363e32413df44fe7c58fd8914e5445b
MYD_SHA_noble_arm64=7b6585df47316e375fee88c115ddbad1d876004fc57a860b6949acbef5a393d6
MYD_SHA_bookworm_amd64=9120840af0fe40172fb10ea5edbed4a303f54194049c880744f92eb55a877c6c
MYD_SHA_bookworm_arm64=c0839b1cfbc543c0851e82978abba57dcd2c2ce83aa2dc6a792b2fd0f13e3532
MYD_SHA_el9_amd64=94f1bb8ed69a8aef16d59476600401dfe8b8a272b31ca733e714768dc25eb77b
MYD_SHA_el9_arm64=5defd3dd37f13c9e9e05538b20247cfdfa0f47fae9b52dcd0de08084790b44e6
# DuckDB's spatial extension, for MySQL and MariaDB servers (#3683), is
# downloaded at install time from DuckDB's own extension repository, for the
# DuckDB version each installed DBTrail program links. One line per DuckDB
# version and platform: the SHA-256 of the unpacked file, the one that stays
# on disk (a re-run compares it, and it does not change if the same build is
# compressed again). test/installer checks that go.mod's DuckDB has its two
# lines and, with the network tag, that each line matches DuckDB's file.
# Measured on the official files of 2026-09-27 (linux_amd64 81 MB unpacked,
# linux_arm64 73 MB).
SPATIAL_URL=https://extensions.duckdb.org
SPATIAL_SHA_v1_5_6_linux_amd64=bcaa2dd6b967b20985bf34aef3f9f1c04621d81546580cf6ee897c388bdd67c0
SPATIAL_SHA_v1_5_6_linux_arm64=96b8d4b5d735e9ebe91da7badee4328dfbd07068ce4885d1d9b6de8c22370b14

RELEASE_API="https://api.github.com/repos/dbtrail/dbtrail/releases/latest"
RELEASES="https://github.com/dbtrail/dbtrail/releases/download"
DOCS="https://github.com/dbtrail/dbtrail/blob/main/docs/install.md#install-on-a-linux-server-without-docker"
START_PAGE="https://www.dbtrail.com/docs/quickstart/"
START_PG="https://www.dbtrail.com/docs/postgresql/quickstart/"

# ── where things go ─────────────────────────────────────────────────────
R=${DBTRAIL_ROOT:-}
ENVF=$R/etc/bintrail/bintrail-console.env
HS_ETC=$R/etc/dbtrail-history
HS_CNF=$HS_ETC/my.cnf             # the server's options; no secret in it
HS_CLIENT=$HS_ETC/client.cnf      # the administrator's login, root only
HS_STATE=$HS_ETC/state            # what this script set up, and which version
HS_OPT=$R/opt/dbtrail-history     # one folder per version, and current
HS_DATA=$R/var/lib/dbtrail-history
HS_RUN=$R/run/dbtrail-history
HS_USER=dbtrail-history
HS_UNIT=$R/etc/systemd/system/dbtrail-history.service
DROPIN=$R/etc/systemd/system/bintrail-console.service.d/history-store.conf
# The Go memory limit of each service, a drop-in of its own (go_memory).
GOMEM_CONF=go-memory.conf
LOG=$R/var/log/dbtrail-install.log
# The folder DBTrail's programs look in for DuckDB extensions when it exists
# (internal/duckdbext.SystemDir), in DuckDB's layout:
# <version>/<platform>/spatial.duckdb_extension. This installer owns all of
# it: root's, folders 0755, files 0644.
SPATIAL_DIR=/var/lib/dbtrail-duckdb
# The programs whose DuckDB the extension must fit, where the packages put
# them (build/.goreleaser.yaml; test/installer holds the two together).
SPATIAL_PROGS="/usr/bin/bintrail-console /usr/bin/bintrail"
SPATIAL_WARNED=""

# ── words ───────────────────────────────────────────────────────────────
FOR="${DBTRAIL_FOR:-mysql}"
case "$FOR" in
  mysql) PROMISE="Heavy MySQL queries, from minutes to seconds." ;;
  postgres|postgresql)
    FOR=postgres
    PROMISE="Heavy PostgreSQL reports, on a copy of your tables." ;;
  *) printf 'ERROR: DBTRAIL_FOR is "%s"; it takes postgres or mysql.\n' "$FOR" >&2; exit 1 ;;
esac

if [ -t 1 ] && [ -z "${NO_COLOR:-}" ] && [ "${TERM:-dumb}" != dumb ]; then
  B=$(printf '\033[1m'); DIM=$(printf '\033[2m'); RST=$(printf '\033[0m')
  GRN=$(printf '\033[32m'); YEL=$(printf '\033[33m'); RED=$(printf '\033[31m'); CYN=$(printf '\033[36m')
else
  B=''; DIM=''; RST=''; GRN=''; YEL=''; RED=''; CYN=''
fi
say()  { printf '%s\n' "$*"; }
note() { printf '%s    %s%s\n' "$DIM" "$*" "$RST"; }
step() { printf '%s==>%s %s\n' "$CYN" "$RST" "$*"; }
warn() { printf '%s!  %s%s\n' "$YEL" "$*" "$RST"; }
die()  { printf '%sERROR:%s %s\n' "$RED" "$RST" "$*" >&2; exit 1; }

# quietly CMD...: runs CMD with its output in the install log, and shows
# none of it, whatever CMD's result: for a step whose failure is expected and
# explained by the caller in its own words.
quietly() {
  printf '\n$ %s\n' "$*" >> "$LOG"
  "$@" >> "$LOG" 2>&1 < /dev/null
}

# logged CMD...: runs CMD with its output in the install log, not on the
# screen (a package speaks of things this installation does not use). On a
# failure the end of the log is shown.
logged() {
  printf '\n$ %s\n' "$*" >> "$LOG"
  rc=0
  "$@" >> "$LOG" 2>&1 < /dev/null || rc=$?
  [ "$rc" = 0 ] && return 0
  # For PostgreSQL servers the log is named, not shown: its lines are the
  # history store's own programs speaking of themselves.
  if [ "$FOR" = postgres ]; then
    say "What went wrong is at the end of $LOG." >&2
  else
    say "The last lines of $LOG:" >&2
    tail -n 20 "$LOG" >&2
  fi
  return "$rc"
}

fetch() { curl --proto '=https' --tlsv1.2 -fsSL --retry 3 "$1" -o "$2"; }
fetch_stdout() { curl --proto '=https' --tlsv1.2 -fsSL --max-time 30 "$1"; }

# hs_fetch URL FILE: the history store's download from one address. A failure
# that usually passes on its own (an HTTP 408, 429 or 5xx, a connection that
# is refused, cut, or opens or moves too slowly) is tried again after 5, 10,
# 20, 30 and 30 seconds; any other one (a 404, a file that cannot be written)
# is not. HS_WHY says how the last try failed: busy (passes on its own), full
# (the file could not be written) or gone (anything else). There is no time
# limit on the whole file: a slow download that still moves is not cut.
hs_fetch() {
  for pause in 5 10 20 30 30 last; do
    hs_rc=0
    hs_code=$(curl --proto '=https' --tlsv1.2 -fsSL --connect-timeout 30 --speed-limit 1024 --speed-time 60 \
      -w '%{http_code}' "$1" -o "$2") || hs_rc=$?
    [ "$hs_rc" = 0 ] && return 0
    printf 'curl exit %s, HTTP %s\n' "$hs_rc" "$hs_code" >&2
    case "$hs_rc:$hs_code" in
      22:5??|22:408|22:429|7:*|18:*|28:*|35:*|52:*|55:*|56:*|92:*) HS_WHY=busy ;;
      23:*) HS_WHY=full; return 1 ;;
      *) HS_WHY=gone; return 1 ;;
    esac
    [ "$pause" = last ] && return 1
    note "the download did not answer; trying again in $pause seconds"
    sleep "$pause"
  done
}

# sha_of FILE prints its SHA-256.
sha_of() { sha256sum "$1" | cut -d' ' -f1; }

# port_in_use PORT: something on this machine listens on PORT.
port_in_use() {
  ss -ltnH 2>/dev/null | awk '{print $4}' | grep -Eq "[:.]$1\$"
}

# pool_setting BYTES: a quarter of the memory, whole GB from 1G up, 128 MB
# steps below, at most 32G; "default" under about 1 GB. The same rule as
# install.sh, docker-compose.yml and internal/doctor RecommendedBufferPool.
pool_setting() {
  case "$1" in ''|*[!0-9]*) return 1 ;; esac
  [ "${#1}" -le 18 ] || return 1
  q=$(( $1 / 1048576 / 4 ))
  if [ "$q" -ge 1024 ]; then
    g=$(( q / 1024 )); [ "$g" -gt 32 ] && g=32
    printf '%sG' "$g"
  elif [ "$q" -ge 256 ]; then
    printf '%sM' "$(( q / 128 * 128 ))"
  else
    printf 'default'
  fi
}

# go_limit KB PART: the GOMEMLIMIT of a service given 1/PART of a machine of
# KB kilobytes (MemTotal), in MiB and at least 512MiB; nothing for a memory
# that is not a number. go_memory says why each part.
go_limit() {
  case "$1" in ''|*[!0-9]*) return 1 ;; esac
  [ "${#1}" -le 15 ] && [ "$1" -gt 0 ] || return 1
  m=$(( $1 / 1024 / $2 ))
  [ "$m" -lt 512 ] && m=512
  printf '%sMiB' "$m"
}

# version_lt A B: version A is older than B.
version_lt() {
  [ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -n 1)" = "$1" ]
}

# env_dsn prints the BINTRAIL_INDEX_DSN the settings file holds.
env_dsn() {
  [ -f "$ENVF" ] || return 0
  sed -n 's/^BINTRAIL_INDEX_DSN=//p' "$ENVF" | tail -n 1
}

# set_env_dsn DSN writes it on the settings file's BINTRAIL_INDEX_DSN line,
# keeping the file's owner and mode.
set_env_dsn() {
  # mktemp makes the file 0600 from its first byte: the DSN holds a password.
  tmp=$(mktemp "$ENVF.XXXXXX") || die "could not write beside $ENVF."
  if grep -q '^BINTRAIL_INDEX_DSN=' "$ENVF"; then
    DSN="$1" awk '/^BINTRAIL_INDEX_DSN=/ { print "BINTRAIL_INDEX_DSN=" ENVIRON["DSN"]; next } { print }' "$ENVF" > "$tmp" \
      || { rm -f "$tmp"; die "could not write $ENVF."; }
  else
    { cat "$ENVF"; printf 'BINTRAIL_INDEX_DSN=%s\n' "$1"; } > "$tmp" || { rm -f "$tmp"; die "could not write $ENVF."; }
  fi
  chmod 0600 "$tmp"
  mv "$tmp" "$ENVF" || { rm -f "$tmp"; die "could not write $ENVF."; }
}

# installable PKG: apt has a version of PKG to install. Asking apt whether it
# knows the name is not enough: it also knows a name that another package only
# refers to (Ubuntu 22.04 with the PostgreSQL project's repository refers to
# libaio1t64, which it cannot install). apt translates "Candidate:" under the
# LANG sudo keeps, so it is asked in C, which every system has (#3705), with
# LANGUAGE emptied as dnf needs it below.
installable() {
  c=$(LANGUAGE= LC_ALL=C apt-cache policy "$1" 2>/dev/null | sed -n 's/^[[:space:]]*Candidate:[[:space:]]*//p' | head -n 1)
  [ -n "$c" ] && [ "$c" != "(none)" ]
}

# secret prints 48 hex characters: nothing in it can break a DSN or SQL.
secret() { od -An -N24 -tx1 /dev/urandom | tr -d ' \n'; }

# hs_sql ARGS...: the history store's client, with its own option file first,
# so it never reads ~/.my.cnf or /etc/mysql, and no login path, so a
# ~/.mylogin.cnf cannot send it to another MySQL.
hs_sql() { "$HS_OPT/current/bin/mysql" --defaults-file="$HS_CLIENT" --no-login-paths -N -B "$@"; }

# hs_wait: the history store answers a query with its own login (a ping
# answers even when the login is refused).
hs_wait() {
  i=0
  while [ "$i" -lt 90 ]; do
    [ "$(hs_sql -e 'SELECT 1' 2>/dev/null)" = 1 ] && return 0
    i=$((i + 1)); sleep 2
  done
  return 1
}

# store_needed: this run sets up or keeps the history store, so its libraries
# are needed.
store_needed() {
  [ -f "$HS_STATE" ] && return 0
  [ -z "$BYO" ] && [ -z "$existing" ]
}

# system_debs installs from apt what is missing, and nothing else.
system_debs() {
  export DEBIAN_FRONTEND=noninteractive
  # Ubuntu's needrestart would restart, after apt, every service that maps
  # a library apt upgraded: the user's MySQL or PostgreSQL among them.
  NEEDRESTART_SUSPEND=1
  export NEEDRESTART_SUSPEND
  # Where /etc/mysql/my.cnf points before any package is installed: it is put
  # back if a package moves it (keep_mysql_config, after the last one).
  [ -e "$R/etc/mysql/my.cnf" ] && MYCNF_BEFORE=$(readlink -f "$R/etc/mysql/my.cnf")
  logged apt-get update -q || die "apt-get update failed."
  pkgs="ca-certificates xz-utils libnuma1"
  if store_needed; then
    if installable libaio1t64; then pkgs="$pkgs libaio1t64"; else pkgs="$pkgs libaio1"; fi
    # The history store's own client, which every step after the first start
    # goes through, needs it, and a minimal Ubuntu or Debian does not have it.
    pkgs="$pkgs libncurses6"
  fi
  if [ "$FOR" = mysql ]; then
    if installable libglib2.0-0t64; then pkgs="$pkgs libglib2.0-0t64"; else pkgs="$pkgs libglib2.0-0"; fi
    # mydumper 1.0.3-1 carries its MySQL client library inside. libmariadb3
    # is never installed: it brings mariadb-common, which moves
    # /etc/mysql/my.cnf to MariaDB's file, and a MySQL already on this
    # machine then starts without its own configuration.
    pkgs="$pkgs libatomic1 libpcre2-8-0 zstd"
    if installable libpcre3; then pkgs="$pkgs libpcre3"; fi
  fi
  # shellcheck disable=SC2086
  # --no-upgrade: only what is missing; a library already here is left at its
  # version, so nothing that maps it changes under a running service.
  logged apt-get install -y -q --no-install-recommends --no-upgrade $pkgs || die "installing $pkgs failed."
  note "$pkgs"
}

# my_cnf_sum prints a sum of /etc/my.cnf and /etc/my.cnf.d, the files a MySQL
# or MariaDB installed with dnf reads.
my_cnf_sum() {
  { ls -A "$R/etc/my.cnf.d"; cat "$R/etc/my.cnf" "$R"/etc/my.cnf.d/*; } 2>/dev/null | cksum
}

# system_rpms installs from dnf what is missing, and nothing else. dnf has no
# --no-upgrade: asked for a package already here, it moves it to its newest
# version (on RHEL 9, openssl takes openssl-libs with it). So a package
# already here is not asked for, and dnf's plan is read before it runs: a
# plan that would upgrade, downgrade or remove anything, or that brings a
# MySQL or MariaDB package (mariadb-connector-c brings the /etc/my.cnf a
# MariaDB already here reads), installs nothing. dnf restarts no service.
system_rpms() {
  MYCNF_BEFORE=$(my_cnf_sum)
  pkgs="ca-certificates xz tar"
  if store_needed; then pkgs="$pkgs libaio numactl-libs"; fi
  # mydumper's libraries (its MySQL client library is inside it).
  if [ "$FOR" = mysql ]; then pkgs="$pkgs glib2 pcre2"; fi
  need=""
  for p in $pkgs; do
    rpm -q "$p" >/dev/null 2>&1 || need="$need $p"
  done
  need=${need# }
  if [ -z "$need" ]; then
    note "nothing to install: $pkgs are already here"
    return 0
  fi
  # Asked in C, as installable() is: the headings read below are dnf's English
  # words, which it translates under the LANG sudo keeps (#3705). dnf is
  # Python, whose gettext reads LANGUAGE before LC_ALL even under C, and
  # RHEL 9's sudoers keeps LANGUAGE: so it is emptied too.
  # shellcheck disable=SC2086
  plan=$(LANGUAGE= LC_ALL=C dnf install --assumeno --setopt=install_weak_deps=False $need 2>&1 < /dev/null) || true
  printf '\n$ dnf install --assumeno %s\n%s\n' "$need" "$plan" >> "$LOG"
  # The plan's headings (Installing:, Upgrading:, Removing:, ...) end with a
  # colon; the packages are the lines that start with a space. A package that
  # takes the place of one already here is listed under Installing:, with a
  # "replacing" line below it: the one replaced is removed.
  bad=$(printf '%s\n' "$plan" | sed '/^Transaction Summary/,$d' | grep -E '^[A-Z][A-Za-z ]*:$|^ +replacing ' | grep -Ev '^Installing( dependencies)?:$' || true)
  db=$(printf '%s\n' "$plan" | sed '/^Transaction Summary/,$d' | grep -Ei '^ [^ ]*(mysql|mariadb|percona)' || true)
  if [ -n "$bad" ] || [ -n "$db" ]; then
    die "to install $need, dnf would also change packages already on this machine, or bring in others that could change the settings of a server this machine runs, so nothing was installed (dnf's plan is in $LOG). Install $need yourself, then re-run."
  fi
  # shellcheck disable=SC2086
  logged dnf install -y -q --setopt=install_weak_deps=False $need || die "installing $need failed."
  note "$need"
}

main() {
  printf '\n  %sDBTrail%s\n  %s%s%s\n  %sinstalling as services of this machine%s\n\n' "$B" "$RST" "$DIM" "$PROMISE" "$RST" "$DIM" "$RST"

  # ── 1. this machine ───────────────────────────────────────────────────
  step "Checking this machine"
  [ "$(id -u)" = 0 ] || die "this installer sets up system services, so it runs as root:
    curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo$( [ "$FOR" = postgres ] && printf ' DBTRAIL_FOR=postgres') sh"
  [ -d "$R/run/systemd/system" ] || die "this machine does not run systemd, which starts DBTrail's services. The Docker installation works here instead: $( [ "$FOR" = postgres ] && printf '%s' "$START_PG" || printf '%s' "$START_PAGE")"
  ID=""; VERSION_ID=""; VERSION_CODENAME=""
  [ -r "$R/etc/os-release" ] && . "$R/etc/os-release"
  docker_page=$( [ "$FOR" = postgres ] && printf '%s' "$START_PG" || printf '%s' "$START_PAGE")
  # PKG is the kind of package the system installs; BUILD names its mydumper.
  case "$ID $VERSION_ID" in
    "ubuntu 22.04"|"ubuntu 24.04") PKG=deb; BUILD=$VERSION_CODENAME; SYS=Ubuntu ;;
    "debian 12") PKG=deb; BUILD=$VERSION_CODENAME; SYS=Debian ;;
    # mydumper publishes no build for Amazon Linux: its el9 build runs there.
    "amzn 2023") PKG=rpm; BUILD=el9; SYS="Amazon Linux" ;;
    "rhel 9"|"rhel 9."*) PKG=rpm; BUILD=el9; SYS="Red Hat Enterprise Linux" ;;
    "rocky 9"|"rocky 9."*) PKG=rpm; BUILD=el9; SYS="Rocky Linux" ;;
    "almalinux 9"|"almalinux 9."*) PKG=rpm; BUILD=el9; SYS=AlmaLinux ;;
    # DBTrail's programs need glibc 2.34 (they carry their own C++ library),
    # and version 8 of these systems has glibc 2.28.
    "rhel 8"|"rhel 8."*|"rocky 8"|"rocky 8."*|"almalinux 8"|"almalinux 8."*)
      die "DBTrail's programs need a newer C library (glibc 2.34) than ${PRETTY_NAME:-this system} has (2.28), so they would not start here, and nothing was installed. Version 9 is supported, and the Docker installation works on this one: $docker_page" ;;
    *) die "this installer supports Ubuntu 22.04 and 24.04, Debian 12, Amazon Linux 2023, and Red Hat Enterprise Linux, Rocky Linux and AlmaLinux 9, and this machine is ${PRETTY_NAME:-not one of them}. The Docker installation works on any Linux: $docker_page" ;;
  esac
  case "$(uname -m)" in
    x86_64|amd64) ARCH=amd64; HS_FILE=$HS_FILE_AMD64; HS_SHA=$HS_SHA_AMD64 ;;
    aarch64|arm64) ARCH=arm64; HS_FILE=$HS_FILE_ARM64; HS_SHA=$HS_SHA_ARM64 ;;
    *) die "this installer supports amd64 and arm64 machines, and this one is $(uname -m)." ;;
  esac
  if [ "$FOR" = mysql ]; then
    # The first copy of a MySQL needs mydumper; said before anything is installed.
    eval "MYD_SHA=\${MYD_SHA_${BUILD:-none}_${ARCH}:-}"
    [ -n "$MYD_SHA" ] || die "there is no mydumper build for ${BUILD:-this system} on $ARCH, which the first copy of a MySQL needs, so nothing was installed. The Docker installation carries one: $START_PAGE"
  fi
  command -v curl >/dev/null 2>&1 || die "curl is needed to download DBTrail."
  # Something else on 8090 (DBTrail in Docker, say) would answer the check
  # below for a service that could not start.
  if ! systemctl is-active --quiet bintrail-console.service 2>/dev/null && port_in_use 8090; then
    die "port 8090 is already in use on this machine (DBTrail in Docker, or another program), and the web interface needs it. Nothing was installed. Stop what holds it, then re-run."
  fi
  # A folder of the system that is already there keeps its owner and mode.
  [ -d "$R/var/log" ] || install -d -m 0755 "$R/var/log"
  [ -e "$LOG" ] || install -m 0600 /dev/null "$LOG"
  chmod 0600 "$LOG"
  note "${PRETTY_NAME:-$ID $VERSION_ID}, $ARCH ✓   systemd ✓   root ✓   (details of each step: $LOG)"

  BYO=""
  if [ -n "${INDEX_DSN_FILE:-}" ]; then
    [ -z "${INDEX_DSN:-}" ] || die "INDEX_DSN and INDEX_DSN_FILE are both set; give one."
    [ -r "$INDEX_DSN_FILE" ] || die "INDEX_DSN_FILE names $INDEX_DSN_FILE, which cannot be read."
    INDEX_DSN=$(sed -n '1p' "$INDEX_DSN_FILE" | tr -d '\r')
    [ -n "$INDEX_DSN" ] || die "$INDEX_DSN_FILE is empty: its first line is the DSN."
  fi
  if [ -n "${INDEX_DSN:-}" ]; then
    case "$INDEX_DSN" in *'
'*) die "INDEX_DSN holds more than one line." ;; esac
    BYO="$INDEX_DSN"
    if [ -f "$HS_STATE" ]; then
      die "INDEX_DSN is set, and this machine already keeps its history in the history store set up here before.
    Moving the history is not something a re-run does. Nothing was changed.
    Run this installer without INDEX_DSN, or see: $DOCS"
    fi
  fi
  if [ "$FOR" = postgres ] && { [ -n "${DBTRAIL_SPATIAL_FILE:-}" ] || [ -n "${DBTRAIL_SKIP_SPATIAL:-}" ]; }; then
    note "DBTRAIL_SPATIAL_FILE and DBTRAIL_SKIP_SPATIAL are ignored: this installation does not add DuckDB's spatial extension"
  fi
  if [ "$FOR" = mysql ]; then
    case "${DBTRAIL_SKIP_SPATIAL:-}" in
      ''|0|1) ;;
      *) die "DBTRAIL_SKIP_SPATIAL is \"$DBTRAIL_SKIP_SPATIAL\"; it takes 1 (do not download DuckDB's spatial extension) or 0. Nothing was installed." ;;
    esac
    if [ "${DBTRAIL_SKIP_SPATIAL:-}" = 1 ] && [ -n "${DBTRAIL_SPATIAL_FILE:-}" ]; then
      die "DBTRAIL_SKIP_SPATIAL=1 and DBTRAIL_SPATIAL_FILE are both set; give one. Nothing was installed."
    fi
  fi
  existing=$(env_dsn)

  # ── 2. which version ──────────────────────────────────────────────────
  step "Choosing the version"
  if [ -n "${DBTRAIL_REF:-}" ]; then
    REF=$DBTRAIL_REF
  else
    body=$(fetch_stdout "$RELEASE_API" 2>/dev/null) || die "GitHub did not answer, so the newest release is not known (no network to api.github.com, or its limit of 60 lookups an hour from this address). Nothing was installed. Try again in a few minutes, or name a release from https://github.com/dbtrail/dbtrail/releases with DBTRAIL_REF=vX.Y.Z after sudo."
    REF=$(printf '%s\n' "$body" | tr ',' '\n' | sed -n 's/^[[:space:]{]*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)
  fi
  printf '%s' "$REF" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$' || die "\"$REF\" is not a release (want vX.Y.Z). Nothing was installed."
  VERSION=${REF#v}
  note "version $VERSION"

  # ── 3. the packages this needs from the system ────────────────────────
  step "Installing what DBTrail needs from $SYS"
  MYCNF_BEFORE=""
  if [ "$PKG" = rpm ]; then
    system_rpms
  else
    system_debs
  fi

  WORK=$(mktemp -d "$R/var/tmp/dbtrail-install.XXXXXX") || die "could not make a work folder."
  trap 'rm -rf "$WORK"' EXIT

  # ── 4. DBTrail ────────────────────────────────────────────────────────
  # Two packages of the same release: bintrail-console, the services and the
  # dbtrail command; and, for MySQL and MariaDB servers, bintrail, the program
  # `dbtrail export iceberg` runs (the export does not read a PostgreSQL
  # server, so an installation for PostgreSQL does not download it). Both are
  # downloaded and checked before either is installed.
  step "Installing DBTrail $VERSION"
  fetch "$RELEASES/$REF/checksums.txt" "$WORK/checksums.txt" || die "could not download $RELEASES/$REF/checksums.txt (is $REF a release?)"
  names="bintrail-console"
  [ "$FOR" = postgres ] || names="bintrail-console bintrail"
  for name in $names; do
    pkg="${name}_${VERSION}_linux_${ARCH}.${PKG}"
    fetch "$RELEASES/$REF/$pkg" "$WORK/$pkg" || die "could not download $RELEASES/$REF/$pkg"
    want=$(awk -v f="$pkg" '$2 == f { print $1 }' "$WORK/checksums.txt")
    [ -n "$want" ] || die "the release's checksums.txt does not list $pkg, so it is not installed."
    [ "$(sha_of "$WORK/$pkg")" = "$want" ] || die "$pkg does not match the release's checksums.txt, so it is not installed."
  done
  pkg="bintrail-console_${VERSION}_linux_${ARCH}.${PKG}"
  if [ "$PKG" = deb ]; then
    logged apt-get install -y -q "$WORK/$pkg" || die "installing $pkg failed."
  elif [ "$(rpm -q --qf '%{VERSION}' bintrail-console 2>/dev/null)" != "$VERSION" ]; then
    # rpm, not dnf: the package needs only ca-certificates, so nothing has to
    # be resolved, and no other package is brought in or upgraded with it.
    logged rpm -U --oldpackage --replacepkgs "$WORK/$pkg" || die "installing $pkg failed."
  fi
  [ -f "$ENVF" ] || die "the package did not leave its settings file at $ENVF."
  set_env_family
  # The export program, in a call of its own and after the services: a
  # bintrail package newer than this release (installed by hand) is left as it
  # is, never moved back, and that must not stop DBTrail itself from being
  # installed. `dbtrail export iceberg` runs only a bintrail of its own
  # version, and says so when the two differ.
  EXPORT_NOTE=""
  if [ "$FOR" != postgres ]; then
    pkg="bintrail_${VERSION}_linux_${ARCH}.${PKG}"
    rc=0
    if [ "$PKG" = deb ]; then
      quietly apt-get install -y -q "$WORK/$pkg" || rc=$?
    elif [ "$(rpm -q --qf '%{VERSION}' bintrail 2>/dev/null)" != "$VERSION" ]; then
      quietly rpm -U --replacepkgs "$WORK/$pkg" || rc=$?
    fi
    if [ "$rc" = 0 ]; then
      EXPORT_NOTE=" and bintrail (the Iceberg export)"
    else
      warn "the bintrail package $VERSION, the program dbtrail export iceberg runs, was not installed: apt or rpm refused it (its words are at the end of $LOG). A bintrail package newer than $VERSION, already on this machine, is the usual reason, and it is left as it is. DBTrail $VERSION itself is installed; dbtrail export iceberg says what to do when it is run."
    fi
  fi
  note "bintrail-console${EXPORT_NOTE} $VERSION, checked against the release's checksums.txt"

  # ── 5. the history store ──────────────────────────────────────────────
  DSN_CHANGED=""
  if [ -n "$BYO" ]; then
    step "Keeping the history on your server"
    if [ -z "$existing" ]; then
      set_env_dsn "$BYO"; DSN_CHANGED=1
    elif [ "$existing" != "$BYO" ]; then
      die "$ENVF already names another server for the history (BINTRAIL_INDEX_DSN). Nothing was changed: edit that line, or remove it and re-run."
    fi
    note "BINTRAIL_INDEX_DSN in $ENVF names it; the history store is not set up"
  elif [ -n "$existing" ] && [ ! -f "$HS_STATE" ]; then
    step "Keeping the history where it is"
    note "BINTRAIL_INDEX_DSN in $ENVF already names a server, so the history store is not set up"
    BYO="$existing"
  else
    history_store
  fi

  # ── 6. mydumper, for the first copy of a MySQL ─────────────────────────
  if [ "$FOR" = mysql ]; then
    mydumper_install
    # DuckDB's spatial extension: optional, so never a reason to stop.
    spatial_install || true
  fi

  keep_mysql_config

  go_memory

  # ── 7. start ──────────────────────────────────────────────────────────
  step "Starting DBTrail"
  logged systemctl daemon-reload || true
  if [ "$FOR" = postgres ]; then
    # This installation answers PostgreSQL clients only: the other port's
    # service has nothing to serve. The package started it once and will
    # not start it again (its marker stays).
    logged systemctl disable --now bintrail-router.service || true
  fi
  # The package started the PostgreSQL port before its limit was written:
  # it starts again on it, if it runs.
  case " $GOMEM_CHANGED " in
    *" bintrail-pg-router "*) logged systemctl try-restart bintrail-pg-router.service || true ;;
  esac
  logged systemctl enable bintrail-console.service || die "could not enable the bintrail-console service."
  if [ -n "$DSN_CHANGED" ] || case " $GOMEM_CHANGED " in *" bintrail-console "*) true ;; *) false ;; esac; then
    logged systemctl restart bintrail-console.service || die "the bintrail-console service did not start: journalctl -u bintrail-console -n 50"
  else
    logged systemctl start bintrail-console.service || die "the bintrail-console service did not start: journalctl -u bintrail-console -n 50"
  fi
  listen=$(sed -n 's/^BINTRAIL_CONSOLE_LISTEN=//p' "$ENVF" | tail -n 1)
  [ -n "$listen" ] || listen=127.0.0.1:8090
  case "$listen" in 0.0.0.0:*|:*) hostport="127.0.0.1:${listen##*:}" ;; *) hostport=$listen ;; esac
  URL="http://$hostport"
  ready=""; i=0
  while [ "$i" -lt 90 ]; do
    curl -fsS -o /dev/null "$URL/api/healthz" 2>/dev/null && { ready=1; break; }
    i=$((i + 1)); sleep 2
  done
  if [ -z "$ready" ]; then
    warn "DBTrail did not answer at $URL within 3 minutes. To see why:"
    say  "    sudo journalctl -u bintrail-console -n 50"
    exit 1
  fi
  note "answering at $URL"
  # The spatial step's warnings scrolled away by now; one line says to look.
  [ -z "$SPATIAL_WARNED" ] || warn "DuckDB's spatial extension: the step \"Adding DuckDB's spatial extension\" above printed warnings; see them above, or in ${LOG#"$R"} below the last line == spatial extension ==."

  next_steps
}

# history_store sets up, checks or upgrades the pinned MySQL 8.4 that keeps
# the history, and leaves BINTRAIL_INDEX_DSN pointing at it.
history_store() {
  step "Setting up the history store"
  installed=""
  [ -f "$HS_STATE" ] && installed=$(sed -n 's/^version=//p' "$HS_STATE")
  if [ -z "$installed" ] && [ -d "$HS_DATA" ] && [ -n "$(ls -A "$HS_DATA" 2>/dev/null)" ]; then
    # An earlier version of this script recorded the history store only once
    # it answered, so a first start that failed left its data directory and
    # administrator login with no record. DBTrail was never pointed at it (the
    # settings file names no server, or this would not run) and its database
    # has no table yet, so it holds none of DBTrail's history.
    if [ -f "$HS_CLIENT" ] && [ -z "$(ls -A "$HS_DATA/bintrail_index" 2>/dev/null)" ]; then die "an earlier run of this installer stopped before the history store first answered, and left
    $HS_DATA behind. DBTrail was never pointed at it, so it holds none of DBTrail's
    history. Remove that folder (sudo rm -rf $HS_DATA), then re-run. See: $DOCS"
    fi
    die "$HS_DATA holds files this installer has no record of ($HS_STATE is missing).
    It is never written over, so nothing was changed. Move that folder away, or put back
    $HS_STATE, then re-run. See: $DOCS"
  fi
  if [ -n "$installed" ] && version_lt "$HS_VERSION" "$installed"; then
    target=$installed
    note "it runs version $installed, newer than the $HS_VERSION this installer pins, so it is left on it"
  else
    target=$HS_VERSION
  fi

  # The account it runs as.
  if ! getent group "$HS_USER" >/dev/null 2>&1; then logged groupadd --system "$HS_USER"; fi
  if ! getent passwd "$HS_USER" >/dev/null 2>&1; then
    logged useradd --system --gid "$HS_USER" --home-dir "$HS_DATA" --no-create-home \
      --shell /usr/sbin/nologin --comment "DBTrail history store" "$HS_USER"
  fi

  # Its programs: one folder per version, and current pointing at one.
  install -d -m 0755 "$HS_OPT"
  if [ ! -x "$HS_OPT/$target/bin/mysqld" ]; then
    [ "$target" = "$HS_VERSION" ] || die "version $target of the history store is no longer in $HS_OPT/$target. See: $DOCS"
    note "downloading it ($( [ "$ARCH" = arm64 ] && printf 'about 820 MB' || printf 'about 80 MB'))"
    got=""; busy=1
    for base in $HS_URLS; do
      printf '\n$ download %s\n' "$base/$HS_FILE" >> "$LOG"
      if hs_fetch "$base/$HS_FILE" "$WORK/hs.tar.xz" 2>>"$LOG"; then got=1; break; fi
      [ "$HS_WHY" != full ] || die "could not write the history store's download to ${WORK%/*} (is that disk full?)."
      [ "$HS_WHY" = busy ] || busy=""
    done
    # Every address only failed in a way that passes on its own: nothing of
    # the history store is in place yet (the download is in $WORK, removed on
    # exit), so a re-run starts it over.
    [ -n "$got" ] || [ -z "$busy" ] || die "the history store's download service did not answer (each of its addresses was tried 6 times).
    Run the same command again in a few minutes; nothing needs to be undone first.
    The addresses tried are in $LOG."
    [ -n "$got" ] || die "could not download the history store (the addresses tried are in $LOG)."
    [ "$(sha_of "$WORK/hs.tar.xz")" = "$HS_SHA" ] || die "the history store's download is not the file this installer pins, so it is not installed."
    rm -rf "$HS_OPT/.unpack"; mkdir -p "$HS_OPT/.unpack"
    # Debug builds and static libraries are never run: left in the archive.
    logged tar -xJf "$WORK/hs.tar.xz" -C "$HS_OPT/.unpack" --no-same-owner \
      --exclude='*/bin/mysqld-debug' --exclude='*.a' --exclude='*/lib/plugin/debug' || die "could not unpack the history store."
    rm -f "$WORK/hs.tar.xz"
    top=$(ls "$HS_OPT/.unpack")
    [ -x "$HS_OPT/.unpack/$top/bin/mysqld" ] || die "the history store's download has an unexpected layout."
    rm -rf "${HS_OPT:?}/$target"
    mv "$HS_OPT/.unpack/$top" "$HS_OPT/$target"
    rm -rf "$HS_OPT/.unpack"
  fi
  # Ubuntu 24.04 names libaio.so.1 libaio.so.1t64: a link of its own, in its
  # own folder, read through the service's LD_LIBRARY_PATH, so nothing in the
  # system's library folders changes.
  compat="$HS_OPT/$target/lib/compat"
  mkdir -p "$compat"
  if LD_LIBRARY_PATH="$compat" ldd "$HS_OPT/$target/bin/mysqld" 2>/dev/null | grep -q 'libaio.so.1 => not found'; then
    t64=$(ls /usr/lib/*-linux-gnu/libaio.so.1t64 /lib/*-linux-gnu/libaio.so.1t64 2>/dev/null | head -n 1)
    [ -n "$t64" ] && ln -sf "$t64" "$compat/libaio.so.1"
  fi
  # Readable by every account, the history store's own among them: a folder an
  # earlier run unpacked under a umask of 077 is mended here too.
  chmod -R a+rX "$HS_OPT/$target"
  # The server and its client: without the client the store starts and nothing
  # can ask it whether it answers.
  missing=$(for p in mysqld mysql; do LD_LIBRARY_PATH="$compat" ldd "$HS_OPT/$target/bin/$p" 2>/dev/null; done \
    | awk '/not found/ && !seen[$1]++ { print $1 }' | tr '\n' ' ')
  [ -z "$missing" ] || die "the history store cannot start: this machine has no ${missing% }."

  # Its options. --defaults-file is the first option of every call, so no
  # other option file on this machine (/etc/mysql, /etc/my.cnf, ~/.my.cnf) is
  # read. The tuning is the docker-compose.yml one, word for word
  # (test/installer holds them together); the pool is a quarter of memory.
  kb=$(awk '/^MemTotal:/ { print $2 }' "$R/proc/meminfo" 2>/dev/null)
  pool=$(pool_setting "$(( ${kb:-0} * 1024 ))") || pool=default
  [ "$pool" = default ] && pool=128M
  port=""
  [ -f "$HS_CNF" ] && port=$(sed -n 's/^port=//p' "$HS_CNF")
  if [ -z "$port" ]; then
    p=3316
    while [ "$p" -le 3399 ]; do
      port_in_use "$p" || { port=$p; break; }
      p=$((p + 1))
    done
    [ -n "$port" ] || die "ports 3316 to 3399 are all in use on this machine, so the history store has no port."
  fi
  # Under 4 GB of memory, the server's own statistics tables are left off:
  # they take a few hundred MB that DBTrail and its SQL engine need more.
  small=""
  [ "${kb:-0}" -gt 0 ] && [ "$kb" -lt 4194304 ] && small=1
  install -d -m 0755 "$HS_ETC"
  {
    say "# The history store's options, written by install-server.sh. A re-run"
    say "# writes this file again: change the memory with a drop-in of the"
    say "# dbtrail-history service instead (see docs/install.md)."
    say "[mysqld]"
    say "basedir=$HS_OPT/current"
    say "datadir=$HS_DATA"
    say "socket=$HS_RUN/mysqld.sock"
    say "pid-file=$HS_RUN/mysqld.pid"
    say "port=$port"
    say "bind-address=127.0.0.1"
    say "mysqlx=OFF"
    say "skip-name-resolve"
    say "innodb-flush-log-at-trx-commit=2"
    say "sort-buffer-size=4M"
    say "max-allowed-packet=1G"
    say "skip-log-bin"
    say "innodb-redo-log-capacity=2147483648"
    say "innodb-flush-method=O_DIRECT"
    say "innodb-buffer-pool-size=$pool"
    [ -n "$small" ] && say "performance-schema=OFF"
    true
  } > "$HS_CNF.new"
  chmod 0644 "$HS_CNF.new"
  cnf_changed=""
  cmp -s "$HS_CNF.new" "$HS_CNF" 2>/dev/null || cnf_changed=1
  mv "$HS_CNF.new" "$HS_CNF"

  # Its service. systemd runs it; nothing of DBTrail does.
  [ -d "$(dirname "$HS_UNIT")" ] || install -d -m 0755 "$(dirname "$HS_UNIT")"
  {
    say "# The DBTrail history store, written by install-server.sh."
    say "[Unit]"
    say "Description=DBTrail history store"
    say "Documentation=$DOCS"
    say "After=network.target"
    say ""
    say "[Service]"
    say "Type=simple"
    say "User=$HS_USER"
    say "Group=$HS_USER"
    say "RuntimeDirectory=dbtrail-history"
    say "RuntimeDirectoryMode=0750"
    say "Environment=LD_LIBRARY_PATH=$HS_OPT/current/lib/compat"
    say "ExecStart=$HS_OPT/current/bin/mysqld --defaults-file=$HS_CNF"
    say "LimitNOFILE=10000"
    say "Restart=on-failure"
    say "RestartSec=5"
    say "TimeoutStopSec=600"
    say ""
    say "[Install]"
    say "WantedBy=multi-user.target"
  } > "$HS_UNIT.new"
  unit_changed=""
  cmp -s "$HS_UNIT.new" "$HS_UNIT" 2>/dev/null || unit_changed=1
  mv "$HS_UNIT.new" "$HS_UNIT"
  [ -d "$(dirname "$DROPIN")" ] || install -d -m 0755 "$(dirname "$DROPIN")"
  {
    say "# Written by install-server.sh: DBTrail keeps its history in the history store."
    say "[Unit]"
    say "Wants=dbtrail-history.service"
    say "After=dbtrail-history.service"
  } > "$DROPIN"

  # current moves to the version chosen; a server already running starts
  # again on it below.
  prev=$(readlink "$HS_OPT/current" 2>/dev/null || true)
  moved=""
  if [ "$prev" != "$target" ]; then
    ln -sfn "$target" "$HS_OPT/current.new" && mv -T "$HS_OPT/current.new" "$HS_OPT/current"
    moved=1
  fi
  logged systemctl daemon-reload || true
  # SELinux stays as it is. Files unpacked here take the label of the folder
  # they were unpacked in; restorecon gives the history store's own folders
  # the labels the system's policy names for them (its programs bin_t and
  # lib_t, its data var_lib_t), and touches nothing else. systemd then runs
  # it as any service started from /opt.
  if command -v selinuxenabled >/dev/null 2>&1 && selinuxenabled && command -v restorecon >/dev/null 2>&1; then
    for d in "$HS_OPT" "$HS_ETC" "$HS_DATA"; do
      [ ! -e "$d" ] || logged restorecon -R "$d" || warn "restorecon could not label $d (details in $LOG)."
    done
  fi

  if [ -z "$installed" ]; then
    # A first start: an empty data directory of its own, initialised with
    # a generated administrator password and DBTrail's own account.
    rootpw=$(secret); pw=$(secret)
    [ -n "$rootpw" ] && [ -n "$pw" ] || die "could not generate a password."
    install -d -o "$HS_USER" -g "$HS_USER" -m 0750 "$HS_DATA"
    install -d -o "$HS_USER" -g "$HS_USER" -m 0750 "$HS_RUN"
    # Every file that holds a password is made empty and 0600 first, and
    # only then written: there is no moment another account can read it.
    install -m 0600 -o root -g root /dev/null "$HS_CLIENT"
    {
      say "[client]"
      say "user=root"
      say "password=$rootpw"
      say "socket=$HS_RUN/mysqld.sock"
    } > "$HS_CLIENT"
    # The first start reads it once, as the history store's account; it is
    # deleted as soon as the initialisation ends, whatever its result.
    init="$HS_ETC/init.sql"
    install -m 0600 -o "$HS_USER" -g "$HS_USER" /dev/null "$init"
    trap 'rm -f "$init"; rm -rf "$WORK"' EXIT
    {
      say "ALTER USER 'root'@'localhost' IDENTIFIED BY '$rootpw';"
      say "CREATE DATABASE IF NOT EXISTS bintrail_index;"
      say "CREATE USER 'dbtrail'@'127.0.0.1' IDENTIFIED BY '$pw';"
      say "GRANT ALL PRIVILEGES ON *.* TO 'dbtrail'@'127.0.0.1';"
    } > "$init"
    if ! logged env LD_LIBRARY_PATH="$HS_OPT/current/lib/compat" "$HS_OPT/current/bin/mysqld" --defaults-file="$HS_CNF" \
        --initialize-insecure --init-file="$init" --user="$HS_USER"; then
      rm -f "$init"
      # Only what this run made: the folder was empty before it.
      rm -rf "${HS_DATA:?}"
      die "the history store could not be initialised. Nothing else was changed; re-run once the cause in $LOG is fixed."
    fi
    rm -f "$init"
    trap 'rm -rf "$WORK"' EXIT
    # Recorded as soon as the data directory is made, before the first start:
    # if the history store does not answer, a re-run knows the folder is its
    # own and continues from here (it gives DBTrail's account a new password,
    # as the settings file does not name the history store yet).
    { say "version=$target"; say "port=$port"; } > "$HS_STATE"
    chmod 0644 "$HS_STATE"
    logged systemctl enable --now dbtrail-history.service || die "the dbtrail-history service did not start: journalctl -u dbtrail-history -n 50
    Once the cause is fixed, run the installer again: it continues from here."
    hs_wait || die "the history store did not answer within 3 minutes: journalctl -u dbtrail-history -n 50
    Once the cause is fixed, run the installer again: it continues from here."
    set_env_dsn "dbtrail:$pw@tcp(127.0.0.1:$port)/bintrail_index"
    DSN_CHANGED=1
    if [ "$FOR" = postgres ]; then
      note "version $target, on 127.0.0.1:$port only, data in $HS_DATA"
    else
      note "a MySQL $target of its own, on 127.0.0.1:$port only, data in $HS_DATA"
    fi
    note "passwords generated, in $HS_CLIENT and $ENVF (root only)"
  else
    logged systemctl enable dbtrail-history.service || true
    if [ -n "$moved" ] || [ -n "$unit_changed" ] || [ -n "$cnf_changed" ]; then
      logged systemctl restart dbtrail-history.service || die "the dbtrail-history service did not start again: journalctl -u dbtrail-history -n 50"
      if [ -n "$moved" ] && [ -n "$prev" ]; then
        note "moved from version $prev to $target"
      elif [ -n "$moved" ]; then
        note "its programs were missing, and were downloaded again"
      fi
    else
      logged systemctl start dbtrail-history.service || die "the dbtrail-history service did not start: journalctl -u dbtrail-history -n 50"
    fi
    hs_wait || die "the history store did not answer within 3 minutes: journalctl -u dbtrail-history -n 50"
    # The programs of the version it ran before, if there were any (a folder
    # removed by hand leaves no previous version to remove).
    if [ -n "$moved" ] && [ -n "$prev" ] && [ "$prev" != "$target" ] && [ -d "$HS_OPT/$prev" ]; then
      rm -rf "${HS_OPT:?}/$prev"
    fi
    { say "version=$target"; say "port=$port"; } > "$HS_STATE"
    # The settings file lost its line (a purge of the package, an edit):
    # DBTrail's account gets a new password and the line is written again.
    if [ -z "$(env_dsn)" ]; then
      pw=$(secret)
      printf "ALTER USER 'dbtrail'@'127.0.0.1' IDENTIFIED BY '%s';\n" "$pw" | hs_sql >> "$LOG" 2>&1 \
        || die "could not give DBTrail's account on the history store a new password."
      set_env_dsn "dbtrail:$pw@tcp(127.0.0.1:$port)/bintrail_index"
      DSN_CHANGED=1
      note "DBTrail's password on it was generated again, as $ENVF had none"
    fi
    note "already set up: version $target on 127.0.0.1:$port, history kept"
  fi
}

# keep_mysql_config puts /etc/mysql/my.cnf back where it pointed before this
# installer ran, if a package it installed moved it: the configuration of a
# MySQL this machine already runs is never changed.
keep_mysql_config() {
  if [ "$PKG" = rpm ]; then
    # No package this installer asks dnf for writes /etc/my.cnf (the plan
    # is refused before); this says so if one ever did.
    [ "$(my_cnf_sum)" = "$MYCNF_BEFORE" ] && return 0
    die "a package changed another program's configuration on this machine (/etc/my.cnf or /etc/my.cnf.d). bintrail-console was not started. The packages installed are in $LOG."
  fi
  [ -n "$MYCNF_BEFORE" ] || return 0
  now=$(readlink -f "$R/etc/mysql/my.cnf" 2>/dev/null || true)
  [ "$now" = "$MYCNF_BEFORE" ] && return 0
  printf '\n/etc/mysql/my.cnf pointed at %s and now at %s\n' "$MYCNF_BEFORE" "$now" >> "$LOG"
  logged update-alternatives --set my.cnf "${MYCNF_BEFORE#"$R"}" \
    || die "a package changed another program's configuration on this machine, and it could not be put back. The details are in $LOG."
  if [ "$FOR" = postgres ]; then
    warn "a package changed another program's configuration on this machine; it was put back as it was (details in $LOG)."
  else
    warn "a package moved /etc/mysql/my.cnf to $now; it points at $MYCNF_BEFORE again, as before this installer ran."
  fi
}

# set_env_family says, in the settings file, that this installation is for
# PostgreSQL servers (#3870): until the first server is added nothing else
# tells the web interface, which then opened the MySQL connection form and
# named MySQL. A line already there, whatever it says, is left as it is.
set_env_family() {
  [ "$FOR" = postgres ] || return 0
  grep -q '^BINTRAIL_CONSOLE_FAMILY=' "$ENVF" && return 0
  if [ -s "$ENVF" ] && [ -n "$(tail -c 1 "$ENVF")" ]; then printf '\n' >> "$ENVF"; fi
  printf '%s\n' \
    '# This installation is for PostgreSQL servers (written by install-server.sh).' \
    '# Read only until the first server is added.' \
    'BINTRAIL_CONSOLE_FAMILY=postgres' >> "$ENVF" || die "could not write $ENVF."
}

# go_memory gives the capture service and the PostgreSQL port a Go memory
# limit each (GOMEMLIMIT, #3445), in a drop-in per service, since the two read
# one settings file. Without one, Go lets a heap grow to twice what it holds
# before it collects, as if each service had the machine alone: under a full
# write load the port's Go heap was seen at 6.7 GB holding 3.3 GB live, and
# the console's at 4.4 GB, on a 16 GB machine shared with the history store
# and the SQL workers. The limit makes Go collect sooner as a service nears
# it; it is not a ceiling, so a service whose live memory passes it keeps
# running, collecting more often.
#
# The parts are of MemTotal: the port a quarter, above its recent changes'
# budget (a fifth of the machine), which is most of what it holds live; the
# console a fifth, above the live heap of a snapshot update measured on that
# 16 GB machine (1.9 GB). At least 512 MiB each. GOGC stays at Go's default.
# A GOMEMLIMIT line in the settings file overrides both (systemd reads that
# file after Environment=). For a MySQL installation nothing is written, and a
# drop-in an earlier run wrote is removed. GOMEM_CHANGED names the services
# whose drop-in changed, to start again on it.
go_memory() {
  GOMEM_CHANGED=""
  kb=$(awk '/^MemTotal:/ { print $2 }' "$R/proc/meminfo" 2>/dev/null) || kb=""
  said=""
  for s in bintrail-console:5 bintrail-pg-router:4; do
    unit=${s%%:*}
    f=$R/etc/systemd/system/$unit.service.d/$GOMEM_CONF
    if [ "$FOR" != postgres ] || ! lim=$(go_limit "$kb" "${s##*:}"); then
      if [ -e "$f" ]; then
        rm -f "$f"
        GOMEM_CHANGED="$GOMEM_CHANGED $unit"
      fi
      continue
    fi
    [ -d "$(dirname "$f")" ] || install -d -m 0755 "$(dirname "$f")"
    {
      say "# Written by install-server.sh from this machine's memory: the Go memory"
      say "# limit of this service. A re-run writes it again; a GOMEMLIMIT line in"
      say "# /etc/bintrail/bintrail-console.env overrides it."
      say "[Service]"
      say "Environment=GOMEMLIMIT=$lim"
    } > "$f.new"
    chmod 0644 "$f.new"
    if ! cmp -s "$f.new" "$f" 2>/dev/null; then
      GOMEM_CHANGED="$GOMEM_CHANGED $unit"
    fi
    mv "$f.new" "$f"
    said="$said $lim"
  done
  if [ -n "$said" ]; then
    set -- $said
    note "Go memory limits: $1 for capture and the web interface, $2 for the PostgreSQL port"
  fi
}

# mydumper_install puts the pinned mydumper in place unless a build new
# enough is already on this machine.
mydumper_install() {
  step "Checking mydumper, for the first copy of a MySQL"
  # The mydumper the services find: on systemd's PATH, not this shell's.
  have=""
  for d in /usr/local/sbin /usr/local/bin /usr/sbin /usr/bin /sbin /bin; do
    [ -x "$R$d/mydumper" ] && { have="$R$d/mydumper"; break; }
  done
  if [ -n "$have" ] && ! head -c 2 "$have" | grep -q '#!'; then
    v=$("$have" --version 2>/dev/null | grep -Eo '[0-9]+\.[0-9]+\.[0-9]+' | head -n 1)
    if [ -n "$v" ] && ! version_lt "$v" 0.18.1; then
      note "mydumper $v is already here, and is kept"
      return 0
    fi
  fi
  sha=$MYD_SHA
  if [ "$PKG" = rpm ]; then
    f="mydumper-${MYD_VERSION}.${BUILD}.$( [ "$ARCH" = arm64 ] && printf aarch64 || printf x86_64).rpm"
  else
    f="mydumper_${MYD_VERSION}.${BUILD}_${ARCH}.deb"
  fi
  fetch "https://github.com/mydumper/mydumper/releases/download/v${MYD_VERSION}/$f" "$WORK/$f" || die "could not download $f"
  [ "$(sha_of "$WORK/$f")" = "$sha" ] || die "$f is not the file this installer pins, so it is not installed."
  if [ "$PKG" = rpm ]; then
    # Its one dependency, pcre2, was checked in step 3: rpm resolves nothing.
    logged rpm -U --oldpackage --replacepkgs "$WORK/$f" || die "installing $f failed."
  else
    logged dpkg -i "$WORK/$f" || die "installing $f failed."
  fi
  missing=$(ldd "$R/usr/bin/mydumper" 2>/dev/null | awk '/not found/ { print $1 }' | tr '\n' ' ')
  [ -z "$missing" ] || die "mydumper cannot run: this machine has no ${missing% }."
  note "mydumper $MYD_VERSION"
}

# spatial_install puts DuckDB's spatial extension in SPATIAL_DIR, the folder
# DBTrail's programs look in when it exists, once for each DuckDB version an
# installed DBTrail program links. DBTrail runs without it, so nothing here
# stops the installation: every problem is a warning. Called as
# `spatial_install || true`, where set -e does not apply, so every step
# checks its own result.
spatial_install() {
  step "Adding DuckDB's spatial extension"
  # This step's lines go to the install log too (sp_note, sp_warn), below a
  # line of their own that the warnings name, with what the commands said.
  printf '\n== spatial extension ==\n' >> "$LOG"
  SP_WHERE="${LOG#"$R"}, below the last line == spatial extension =="
  sp_prog=""
  if [ "${DBTRAIL_SKIP_SPATIAL:-}" = 1 ]; then
    sp_note "not added: DBTRAIL_SKIP_SPATIAL=1"
    return 0
  fi
  plat=linux_$ARCH
  top=$R$SPATIAL_DIR
  url=""
  spatial_folder || return 0
  # Which DuckDB each program links, read from the program itself, with no
  # network: a Go program carries the versions of its modules as text, and
  # the engine's is duckdb-go-bindings' (v0.10506.0 is DuckDB v1.5.6). The
  # bintrail package may be another version than the services' (one newer,
  # installed by hand, is left as it is), so each counts.
  need=""
  known=1
  for prog in $SPATIAL_PROGS; do
    sp_prog=$prog
    if [ ! -e "$R$prog" ]; then
      # The services' program is always there after step 4; bintrail is
      # missing when apt or rpm refused it, as step 4 said.
      [ "$prog" = /usr/bin/bintrail ] && continue
    fi
    v=$(spatial_engine_of "$R$prog") || v=""
    if [ -z "$v" ]; then
      known=""
      spatial_gone "could not tell which DuckDB $(spatial_who "$prog") links (what was read is in $SP_WHERE), so DuckDB's spatial extension was not added for it."
      continue
    fi
    case " $need " in *" $v "*) continue ;; esac
    need="$need $v"
    spatial_one "$v" "$prog"
  done
  sp_prog=""
  spatial_prune
}

# spatial_who PROGRAM names a program in a sentence.
spatial_who() {
  if [ "$1" = /usr/bin/bintrail ]; then printf '%s' "$1"; else printf 'DBTrail %s' "$VERSION"; fi
}

# spatial_engine_of FILE prints the DuckDB version the Go program FILE links.
spatial_engine_of() {
  tab=$(printf '\t')
  b=$(LC_ALL=C grep -a -o -m 1 "github.com/duckdb/duckdb-go-bindings${tab}v0\.[0-9]*\.[0-9]*" "$1" 2>> "$LOG" | head -n 1 | cut -f 2)
  duckdb_of "$b" && return 0
  printf '\nno duckdb-go-bindings version in %s (read: "%s")\n' "$1" "$b" >> "$LOG"
  return 1
}

# duckdb_of V prints the DuckDB version a duckdb-go-bindings version stands
# for: v0.10506.0 is DuckDB v1.5.6 (the minor component, as go.mod says
# above the pin).
duckdb_of() {
  m=${1#v0.}; m=${m%%.*}
  case "$m" in ''|0*|*[!0-9]*) return 1 ;; esac
  [ "${#m}" -ge 5 ] && [ "${#m}" -le 6 ] || return 1
  printf 'v%s.%s.%s' "$((m / 10000))" "$((m / 100 % 100))" "$((m % 100))"
}

# spatial_stat PATH sets SU (owner uid), SM (mode, octal) and SH (hard
# links) without following a link. Numbers only: stat's words for a file's
# type (%F) are translated under the LANG sudo keeps, so the type is asked
# with test -L, -d and -f instead.
spatial_stat() {
  info=$(LC_ALL=C stat -c '%u %a %h' "$1" 2>> "$LOG") || return 1
  SU=${info%% *}; rest=${info#* }; SM=${rest%% *}; SH=${rest#* }
}

# spatial_folder makes SPATIAL_DIR, or makes sure only root could have put
# anything in it, then sets its folders to 0755 and its files to 0644. It
# refuses, and the extension is not added, when the folder or anything in it
# belongs to another account, can be written by group or others, or is a
# link, and when /var or /var/lib could be changed by another account: such
# a file could be swapped after the check, or kept open for writing by an
# account that once could write it.
spatial_folder() {
  me=$(id -u)
  # The services run as another account, so every account must be able to
  # go through /var and /var/lib (o+x) to reach the file.
  for a in /var /var/lib; do
    why=""
    if [ -L "$R$a" ]; then
      why="a link"
    elif [ ! -d "$R$a" ]; then
      why="not a folder"
    elif ! spatial_stat "$R$a"; then
      why="it could not be looked at; why is in $SP_WHERE"
    elif [ "$SU" != "$me" ] || [ $((0$SM & 022)) -ne 0 ]; then
      why="owner uid $SU, mode $SM"
    fi
    if [ -n "$why" ]; then
      spatial_gone "$a is not a folder only root can change ($why), so DuckDB's spatial extension was not put in $SPATIAL_DIR."
      return 1
    fi
    if [ $((0$SM & 1)) -eq 0 ]; then
      spatial_gone "other accounts cannot go through $a (mode $SM), so the DBTrail services, which do not run as root, could not reach $SPATIAL_DIR; DuckDB's spatial extension was not put there."
      return 1
    fi
  done
  if [ ! -e "$top" ] && [ ! -L "$top" ]; then
    if ! install -d -m 0755 "$top" 2>> "$LOG"; then
      spatial_later "could not make the folder $SPATIAL_DIR (why is in $SP_WHERE), so DuckDB's spatial extension was not added."
      return 1
    fi
    return 0
  fi
  bad=""
  if [ -L "$top" ]; then
    bad="$SPATIAL_DIR itself, a link"
  elif [ ! -d "$top" ]; then
    bad="$SPATIAL_DIR itself, which is not a folder"
  fi
  [ -n "$bad" ] || find "$top" 2>> "$LOG" > "$WORK/spatial.list" || bad="$SPATIAL_DIR (it could not be listed; why is in $SP_WHERE)"
  # Only when the list was made: with a link or a file there, it was not.
  if [ -z "$bad" ]; then
    while [ -z "$bad" ] && IFS= read -r p; do
      shown=${p#"$R"}
      if [ -L "$p" ]; then
        bad="$shown, a link"
      elif [ ! -d "$p" ] && [ ! -f "$p" ]; then
        bad="$shown, which is neither a folder nor a file"
      elif ! spatial_stat "$p"; then
        bad="$shown (it could not be looked at; why is in $SP_WHERE)"
      elif [ -f "$p" ] && [ "$SH" != 1 ]; then
        bad="$shown, a file with $SH names (hard links), so it can be changed through another name"
      elif [ "$SU" != "$me" ]; then
        bad="$shown, owned by uid $SU"
      elif [ $((0$SM & 022)) -ne 0 ]; then
        bad="$shown, which group or others can write (mode $SM)"
      fi
    done < "$WORK/spatial.list"
  fi
  rm -f "$WORK/spatial.list"
  if [ -n "$bad" ]; then
    spatial_gone "this installer keeps $SPATIAL_DIR for DuckDB's spatial extension and only root may change anything there, but it found $bad, so the extension was not added. To let the installer start the folder over:  sudo rm -rf $SPATIAL_DIR  then run it again."
    return 1
  fi
  # What a run that was cut short left (an unpacked file is 73 to 81 MB),
  # then the modes this installer gives everything in the folder.
  find "$top" -type f -name '.spatial.duckdb_extension.??????' -exec rm -f {} + 2>> "$LOG" ||
    sp_note "could not remove what a run that was cut short left in $SPATIAL_DIR (why is in $SP_WHERE); up to 81 MB each, named .spatial.duckdb_extension. and six letters"
  if ! { find "$top" -type d -exec chmod 0755 {} + && find "$top" -type f -exec chmod 0644 {} +; } 2>> "$LOG"; then
    spatial_later "could not set the modes in $SPATIAL_DIR (why is in $SP_WHERE), so DuckDB's spatial extension was not added."
    return 1
  fi
}

# spatial_one VERSION PROGRAM puts the extension built for DuckDB VERSION in
# its folder, unless the right file is there already.
spatial_one() {
  v=$1
  dir=$SPATIAL_DIR/$v/$plat
  file=$R$dir/spatial.duckdb_extension
  url=$SPATIAL_URL/$v/$plat/spatial.duckdb_extension.gz
  key=$(printf '%s_%s' "$v" "$plat" | tr . _)
  eval "want=\${SPATIAL_SHA_$key:-}"
  if [ -z "$want" ]; then
    if [ "$2" = /usr/bin/bintrail ]; then
      spatial_gone "/usr/bin/bintrail links DuckDB $v, and this installer has no SHA-256 of DuckDB's spatial extension for that version, so it was not added for it. That bintrail is not the $VERSION this installer installs (a newer package put there by hand, most likely)."
    else
      spatial_gone "DBTrail $VERSION links DuckDB $v, and this installer has no SHA-256 of DuckDB's spatial extension for that version, so it was not added. An installer that knows DuckDB $v is needed; the one published with $REF is https://raw.githubusercontent.com/dbtrail/dbtrail/$REF/install-server.sh (an installer published before this step existed does not add the extension at all)."
    fi
    return 0
  fi
  # A file where one of the two folders goes: a re-run would find it again.
  for d in "$SPATIAL_DIR/$v" "$dir"; do
    if [ -e "$R$d" ] && [ ! -d "$R$d" ]; then
      spatial_gone "$d is a file, where the folder for DuckDB's spatial extension $v goes, so the extension was not added. To let the installer start the folder over:  sudo rm -rf $SPATIAL_DIR  then run it again."
      return 0
    fi
  done
  if ! { { [ -d "$R$SPATIAL_DIR/$v" ] || install -d -m 0755 "$R$SPATIAL_DIR/$v"; } && { [ -d "$R$dir" ] || install -d -m 0755 "$R$dir"; }; } 2>> "$LOG"; then
    spatial_later "could not make the folder $dir (why is in $SP_WHERE), so DuckDB's spatial extension $v was not added."
    return 0
  fi
  unread=""
  if [ -f "$file" ]; then
    had=$(sha_of "$file" 2>> "$LOG") || had=""
    [ -n "$had" ] || unread=1
    if [ "$had" = "$want" ]; then
      sp_note "DuckDB's spatial extension $v is already in $dir, the build this installer has the SHA-256 of; not downloaded again"
      return 0
    fi
  fi
  src=${DBTRAIL_SPATIAL_FILE:-}
  if [ -n "$src" ]; then
    if [ ! -f "$src" ] || [ ! -r "$src" ]; then
      spatial_later "DBTRAIL_SPATIAL_FILE names $src, which is not a file this installer can read, so DuckDB's spatial extension was not added."
      return 0
    fi
    from=$src; gz=$src
  else
    from=$url; gz=$WORK/spatial-$v.gz
    if ! spatial_fetch "$url" "$gz"; then
      case "$SP_WHY" in
        full) spatial_later "could not write the download to ${WORK#"$R"} (is the disk full? df -h /var/tmp), so DuckDB's spatial extension was not added." ;;
        big) spatial_gone "the file at $url is larger than $((SPATIAL_MAX / 1048576)) MB, which is not DuckDB's spatial extension, so it was not added." ;;
        gone)
          case "$SP_CODE" in
            404|410) spatial_gone "DuckDB's extension repository has no file at $url (HTTP $SP_CODE), so DuckDB's spatial extension was not added." ;;
            *) spatial_later "DuckDB's extension repository answered HTTP $SP_CODE for $url, so DuckDB's spatial extension was not added." ;;
          esac ;;
        *) spatial_later "could not download $url (curl's words are in $SP_WHERE: no network to ${SPATIAL_URL#https://}, a proxy in the way, or a connection cut short), so DuckDB's spatial extension was not added." ;;
      esac
      rm -f "$gz"
      return 0
    fi
  fi
  # Unpacked beside its final place, so the move into it is one rename, and
  # never more than SPATIAL_MAX: what is written is not checked yet.
  tmp=$(mktemp "$R$dir/.spatial.duckdb_extension.XXXXXX" 2>> "$LOG") || tmp=""
  if [ -z "$tmp" ]; then
    spatial_later "could not write in $dir (why is in $SP_WHERE), so DuckDB's spatial extension was not added."
    return 0
  fi
  bad=$WORK/spatial.unpack-failed
  rm -f "$bad" "$bad.write"
  if [ "$(head -c 2 "$gz" | od -An -tx1 | tr -d ' \n')" = 1f8b ]; then
    { gzip -dc < "$gz" 2>> "$LOG" || : > "$bad"; } | head -c "$((SPATIAL_MAX + 1))" > "$tmp" || : > "$bad.write"
  elif [ -z "${DBTRAIL_SPATIAL_FILE:-}" ]; then
    # DuckDB serves the extension gzipped: anything else came from something
    # in between.
    rm -f "$tmp" "$gz"
    spatial_later "the answer from $url is not a gzip file (a proxy's page, most likely), so DuckDB's spatial extension was not added."
    return 0
  else
    head -c "$((SPATIAL_MAX + 1))" < "$gz" > "$tmp" 2>> "$LOG" || : > "$bad.write"
  fi
  [ -n "${DBTRAIL_SPATIAL_FILE:-}" ] || rm -f "$gz"
  size=$(wc -c 2>> "$LOG" < "$tmp" | tr -d ' ')
  if [ -e "$bad.write" ]; then
    rm -f "$tmp" "$bad" "$bad.write"
    spatial_later "could not write DuckDB's spatial extension to $dir (is the disk full? df -h /var/lib), so it was not added."
    return 0
  fi
  case "$size" in
    ''|*[!0-9]*)
      rm -f "$tmp" "$bad"
      spatial_later "could not read back what was written to $dir (why is in $SP_WHERE), so DuckDB's spatial extension was not added."
      return 0 ;;
  esac
  if [ "$size" -gt "$SPATIAL_MAX" ]; then
    rm -f "$tmp" "$bad"
    spatial_later "$from unpacks to more than $((SPATIAL_MAX / 1048576)) MB, which is not DuckDB's spatial extension, so it was not added."
    return 0
  fi
  if [ -e "$bad" ]; then
    rm -f "$tmp" "$bad"
    spatial_later "$from is not a whole gzip file (cut short, or damaged; gzip's words are in $SP_WHERE), so DuckDB's spatial extension was not added."
    return 0
  fi
  got=$(sha_of "$tmp" 2>> "$LOG") || got=""
  case "$got" in
    ''|*[!0-9a-f]*)
      rm -f "$tmp"
      spatial_later "could not compute the SHA-256 of what was written to $dir (why is in $SP_WHERE), so DuckDB's spatial extension was not added."
      return 0 ;;
  esac
  if [ "$got" != "$want" ]; then
    rm -f "$tmp"
    if [ -n "${DBTRAIL_SPATIAL_FILE:-}" ]; then
      spatial_later "$from is not the build of DuckDB's spatial extension for DuckDB $v on $plat that this installer has the SHA-256 of (its SHA-256, unpacked, is $got; that one is $want), so it was not added."
    else
      spatial_gone "the file at $url is not the build of DuckDB's spatial extension this installer has the SHA-256 of (its SHA-256, unpacked, is $got; that one is $want), so it was not added. DuckDB may have published a new build for $v; an installer that knows it is needed."
    fi
    return 0
  fi
  if ! chmod 0644 "$tmp" 2>> "$LOG"; then
    rm -f "$tmp"
    spatial_later "could not make DuckDB's spatial extension readable by every account in $dir (why is in $SP_WHERE), so it was not added."
    return 0
  fi
  replaced=""
  [ -e "$file" ] && replaced=1
  [ -d "$file" ] && rm -rf "$file" 2>> "$LOG"
  if ! mv -fT "$tmp" "$file" 2>> "$LOG"; then
    rm -f "$tmp"
    spatial_later "could not move DuckDB's spatial extension into $dir (why is in $SP_WHERE), so it was not added."
    return 0
  fi
  if [ -n "$unread" ]; then
    sp_note "DuckDB's spatial extension $v put in $dir in place of what was there, whose SHA-256 could not be read (why is in $SP_WHERE)"
  elif [ -n "$replaced" ]; then
    sp_note "DuckDB's spatial extension $v put in $dir in place of what was there, which was not that build"
  else
    sp_note "DuckDB's spatial extension $v, in $dir"
  fi
  sp_note "from ${DBTRAIL_SPATIAL_FILE:-$SPATIAL_URL}, checked against the SHA-256 this installer has for it"
}

# spatial_prune removes the builds for DuckDB versions no installed DBTrail
# program links, and says so. Only when every program's version is known:
# otherwise one of them may need a build that looks unused.
spatial_prune() {
  [ -n "$known" ] || return 0
  for d in "$top"/v*; do
    [ -d "$d" ] || continue
    v=${d##*/}
    case "$v" in v[0-9]*.[0-9]*.[0-9]*) ;; *) continue ;; esac
    case " $need " in *" $v "*) continue ;; esac
    if rm -rf "$d" 2>> "$LOG"; then
      sp_note "removed $SPATIAL_DIR/$v: none of the programs DBTrail's packages put in /usr/bin links DuckDB $v"
    else
      sp_warn "could not remove $SPATIAL_DIR/$v, the extension for DuckDB $v, which none of the programs DBTrail's packages put in /usr/bin links (why is in $SP_WHERE)."
    fi
  done
}

# SPATIAL_MAX is the most an unpacked spatial extension may weigh (the
# builds of DuckDB 1.5.6 are 73 and 81 MB).
SPATIAL_MAX=268435456

# sp_warn and sp_note print a line of this step and write it to the install
# log too, so the log has the step's words beside the commands' own.
sp_warn() {
  SPATIAL_WARNED=1
  warn "$1"
  printf 'warning: %s\n' "$1" >> "$LOG"
}
sp_note() {
  note "$1"
  printf '%s\n' "$1" >> "$LOG"
}

# spatial_runs says DBTrail runs without the extension, unless the warning
# is about /usr/bin/bintrail alone (sp_prog): the services' program may have
# its build, so it would not be true.
spatial_runs() {
  [ "$sp_prog" = /usr/bin/bintrail ] || sp_note "DBTrail runs without it.${1:+ $1}"
  [ "$sp_prog" != /usr/bin/bintrail ] || [ -z "$1" ] || sp_note "$1"
}

# spatial_later MESSAGE: the warning, then how to add the extension later.
spatial_later() {
  sp_warn "$1"
  spatial_runs "To add it later, run this installer again; nothing needs to be undone first."
  [ -z "$url" ] || sp_note "On a machine without internet: download $url elsewhere, copy it here, and run the installer with DBTRAIL_SPATIAL_FILE=<that file> after sudo."
}

# spatial_gone MESSAGE: the warning, for a failure a re-run would not fix.
spatial_gone() {
  sp_warn "$1"
  spatial_runs ""
}

# spatial_fetch URL FILE downloads the extension. SP_WHY says how it failed:
# full (the file could not be written), gone (an HTTP error, in SP_CODE), big
# (larger than SPATIAL_MAX) or net (anything else: no route, no name, a
# timeout, a proxy). A network that drops every packet costs about a minute,
# not an hour.
spatial_fetch() {
  sp_rc=0
  SP_CODE=$(curl --proto '=https' --tlsv1.2 -fsSL --connect-timeout 20 --speed-limit 1024 --speed-time 60 \
    --retry 2 --retry-delay 5 --max-filesize "$SPATIAL_MAX" -w '%{http_code}' "$1" -o "$2" 2>> "$LOG") || sp_rc=$?
  [ "$sp_rc" = 0 ] && return 0
  printf 'curl exit %s, HTTP %s, for %s\n' "$sp_rc" "$SP_CODE" "$1" >> "$LOG"
  case "$sp_rc" in
    23) SP_WHY=full ;;
    22) SP_WHY=gone ;;
    63) SP_WHY=big ;;
    *) SP_WHY=net ;;
  esac
  return 1
}

# next_steps is the end text: three steps to copy and paste, then one line
# each for the browser, what runs here, where the history is, and the page
# with the rest (stop, upgrade, back it up). The package puts dbtrail in
# /usr/bin, so the commands say just `sudo dbtrail`. The same words with and
# without color (off when stdout is not a terminal, NO_COLOR is set or TERM is
# dumb): green check, bold numbers, commands in cyan, hints dim.
next_steps() {
  num()  { printf '  %s%s%s  %s\n' "$B" "$1" "$RST" "$2"; }
  cmdl() { printf '       %s%s%s\n' "$CYN" "$*" "$RST"; }
  hint() { printf '       %s%s%s\n' "$DIM" "$*" "$RST"; }
  cport=${hostport##*:}
  say ""
  printf '%s%s✓ DBTrail %s is up, as services of this machine.%s\n\n' "$GRN" "$B" "$VERSION" "$RST"
  if [ "$FOR" = postgres ]; then
    say "You need the ${B}host and port${RST} of your PostgreSQL, its dbname, and ${B}a PostgreSQL login that can create roles${RST}."
    say ""
    say "${B}Connect your PostgreSQL.${RST} Copy and paste each command:"
    say ""
    num 1 "Prepare it once: wal_level = logical, REPLICA IDENTITY FULL, a dbtrail role and"
    say "     the publication bintrail_pub. Every command: ${START_PG}"
    num 2 "Connect (asks for the dbtrail role's password, then prints the port connect line to use):"
    cmdl "sudo dbtrail server add --flavor postgres -h <host> -u dbtrail -p -d <dbname> --publication bintrail_pub --name <dbname>"
    hint "It asks if the port may send to your PostgreSQL, read-only, what the copy"
    hint "does not answer: Enter is yes. It prints a password once, for other machines."
    hint "PostgreSQL on this machine? Use -h 127.0.0.1."
    num 3 "First copy:"
    cmdl "sudo dbtrail snapshot run <dbname>"
    say ""
    say "Then run heavy reports: ${CYN}sudo dbtrail port connect <dbname>${RST} (psql; other machines: ${CYN}sudo dbtrail port status${RST})."
  else
    say "You need the ${B}host and port${RST} of your MySQL server, and ${B}a MySQL login that can create users${RST}."
    say ""
    say "${B}Connect your MySQL server.${RST} Copy and paste each command:"
    say ""
    num 1 "Create DBTrail's user (shows the SQL to run on your MySQL with that login):"
    cmdl "sudo dbtrail server add --help"
    num 2 "Connect (asks for that user's password, then prints the port connect line to use):"
    cmdl "sudo dbtrail server add -h <host> -u dbtrail -p"
    hint "It prints a password once, for other machines."
    hint "MySQL on this machine? Use -h 127.0.0.1."
    num 3 "First copy (pick a quiet time; \`sudo dbtrail server list\` shows the name):"
    cmdl "sudo dbtrail snapshot run <name>"
    say ""
    say "Then send heavy queries: ${CYN}sudo dbtrail port connect <name>${RST} (mysql; other machines: ${CYN}sudo dbtrail port status${RST})."
  fi
  say ""
  say "Browser: ${B}${URL}${RST} · remote machine: ssh -L ${cport}:127.0.0.1:${cport} <user>@<this machine>"
  if [ "$FOR" = postgres ]; then
    services="bintrail-console, bintrail-pg-router (the PostgreSQL port, 5433)"
  else
    services="bintrail-console, bintrail-router (the MySQL port, 3309)"
  fi
  if [ -n "$BYO" ]; then
    say "Services: $services."
    say "History: kept on the server BINTRAIL_INDEX_DSN names in $ENVF."
  else
    hsport=$(sed -n 's/^port=//p' "$HS_CNF")
    if [ "$FOR" = postgres ]; then
      say "Services: $services, dbtrail-history (the history store, on port $hsport)."
    else
      say "Services: $services, and dbtrail-history, the history store:"
      say "a MySQL $(sed -n 's/^version=//p' "$HS_STATE") of its own, on port $hsport, apart from any MySQL this machine runs."
    fi
    say "History: $HS_DATA. Its passwords are in $HS_ETC and"
    say "$ENVF, root only: back them up together."
  fi
  say "Is it running: ${CYN}sudo systemctl status bintrail-console${RST}"
  say "Remove it, or keep the history on a server of your own: $DOCS"
  if [ "$FOR" = postgres ]; then
    say "Stop, upgrade, back it up: ${B}${START_PG}#day-to-day${RST}"
  else
    say "Stop, upgrade, back it up: ${B}${START_PAGE}#day-to-day${RST}"
  fi
}

main "$@"
