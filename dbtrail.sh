#!/bin/sh
# dbtrail: the command line of a DBTrail installed with Docker Compose.
#
# install.sh leaves this file as `dbtrail` beside docker-compose.yml. It runs
# DBTrail's own command inside the DBTrail container, so that
#
#   ./dbtrail server add -h db1.example.com -u dbtrail -p
#
# works from this machine with nothing else installed. To type just `dbtrail`
# from anywhere, link it into a folder of your PATH:
#
#   sudo ln -s "$PWD/dbtrail" /usr/local/bin/dbtrail
#
# The Linux packages need none of this: they install a real `dbtrail`.
set -eu

# The folder this file is in, links followed: docker-compose.yml is beside it.
self=$0
while [ -L "$self" ]; do
  link=$(readlink "$self")
  case "$link" in
    /*) self=$link ;;
    *)  self=$(dirname "$self")/$link ;;
  esac
done
dir=$(cd "$(dirname "$self")" && pwd)
[ -f "$dir/docker-compose.yml" ] || {
  echo "dbtrail: no docker-compose.yml in $dir. This file belongs beside DBTrail's docker-compose.yml." >&2
  exit 1
}

if docker compose version >/dev/null 2>&1; then
  set_compose() { set -- docker compose "$@"; "$@"; }
elif command -v docker-compose >/dev/null 2>&1; then
  set_compose() { set -- docker-compose "$@"; "$@"; }
else
  echo "dbtrail: Docker Compose was not found. DBTrail was installed with it: is Docker running?" >&2
  exit 1
fi

# `port connect <server>` opens a mysql client on the MySQL port, or psql on
# the PostgreSQL port. DBTrail's container has no client, so the one of this machine runs, below. What
# follows the server is the client's, --defaults-file included.
connect=""
if [ "${1:-}" = port ] && [ "${2:-}" = connect ] && [ $# -ge 3 ]; then
  case "$3" in
    -*) ;;  # --help, or a flag for the program: it runs in the container
    *) connect=1 ;;
  esac
fi

# --defaults-file names a file on THIS machine, which the container cannot
# see. It is sent on standard input instead (`--defaults-file -`).
file=""
n=$#
[ -n "$connect" ] && n=0
while [ "$n" -gt 0 ]; do
  a=$1
  shift
  n=$((n - 1))
  case "$a" in
    --defaults-file=-) set -- "$@" "$a" ;;
    --defaults-file=*) file=${a#--defaults-file=}; set -- "$@" --defaults-file=- ;;
    --defaults-file)
      if [ "$n" -eq 0 ]; then
        echo "dbtrail: --defaults-file needs a file" >&2
        exit 1
      fi
      if [ "$1" = - ]; then
        set -- "$@" --defaults-file=-
      else
        file=$1
        set -- "$@" --defaults-file=-
      fi
      shift
      n=$((n - 1))
      ;;
    *) set -- "$@" "$a" ;;
  esac
done

# The program in the container is bintrail-console. Told what to call
# itself (DBTRAIL_PROG), it uses that name in its help and in the commands it
# suggests: dbtrail when that word runs this file (it was linked into the
# PATH), else this file's absolute path, which works from any folder. A
# suggested "dbtrail snapshot run" before the link would be command not found.
realdir() {
  p=$1
  while [ -L "$p" ]; do
    l=$(readlink "$p")
    case "$l" in
      /*) p=$l ;;
      *)  p=$(dirname "$p")/$l ;;
    esac
  done
  (cd "$(dirname "$p")" 2>/dev/null && pwd -P)
}
prog="$dir/$(basename "$self")"
on_path=$(command -v dbtrail 2>/dev/null || true)
path_word=""
case "$on_path" in
  /*)
    if [ "$(realdir "$on_path")" = "$(cd "$dir" && pwd -P)" ] && [ "$(basename "$self")" = dbtrail ]; then
      prog=dbtrail path_word=1
    fi
    ;;
esac
# A path the program would not take as one word (a quote, a backslash, a $
# or a backtick in a folder name) falls back to the word, as before.
case "$prog" in
  *[\'\"\\\$\`]*) prog=dbtrail ;;
esac
# Run from this file's own folder, the commands it suggests say ./dbtrail, as
# the guide types them: they are pasted in this same folder, where it runs
# whatever the folder is called. The word on the PATH still wins, since it
# runs from anywhere. A file name the program would not take (./ and a plain
# word) keeps the path. Sent as DBTRAIL_PROG_HERE beside DBTRAIL_PROG, which an
# image older than it still reads.
here=""
base=$(basename "$self")
if [ -z "$path_word" ] && [ "$(pwd -P)" = "$(cd "$dir" && pwd -P)" ] && [ "${#base}" -le 31 ]; then
  case "$base" in
    [a-z]*[!a-z0-9-]*) ;;
    [a-z]*) here="./$base" ;;
  esac
fi
shown=${here:-$prog}

from=$PWD
cd "$dir"

# port connect for a PostgreSQL server: the psql of this machine, on the
# address Docker publishes the PostgreSQL router's port 5433 at. Which port a
# server is answered on is asked first, with no password in the answer: what
# follows names one client or the other. A container older than the question
# has no psql to open.
if [ -n "$connect" ]; then
  rc=0
  said=$(set_compose exec -T -e "DBTRAIL_PROG=$prog" -e "DBTRAIL_PROG_HERE=$here" bintrail bintrail-console port connect --print-psql kind "$3" < /dev/null 2>&1) || rc=$?
  if [ "$rc" != 0 ] && ! printf '%s\n' "$said" | grep -q 'unknown flag'; then
    printf '%s\n' "$said" >&2
    echo "dbtrail: DBTrail's container did not say which server \"$3\" is, so no client was run." >&2
    exit "$rc"
  fi
  if [ "$rc" = 0 ] && printf '%s\n' "$said" | grep -qx postgres; then
    psql=$(command -v psql 2>/dev/null || true)
    if [ -z "$psql" ]; then
      os=""
      [ -r /etc/os-release ] && os=$(sed -n 's/^ID=//p' /etc/os-release | tr -d '"'"'"'')
      [ "$(uname -s 2>/dev/null)" = Darwin ] && os=macos
      case "$os" in
        ubuntu|debian) pkg="sudo apt-get install postgresql-client" ;;
        amzn) pkg="sudo dnf install postgresql15" ;;
        rhel|rocky|almalinux|centos|fedora) pkg="sudo dnf install postgresql" ;;
        macos) pkg="brew install libpq, and add \$(brew --prefix libpq)/bin to the PATH" ;;
        *) pkg="" ;;
      esac
      if [ -n "$pkg" ]; then
        echo "dbtrail: psql is not installed on this machine, and port connect runs it. Install it:  $pkg" >&2
      else
        echo "dbtrail: psql is not installed on this machine, and port connect runs it. Install the PostgreSQL client package of this system." >&2
      fi
      exit 1
    fi
    addr=$(set_compose port pg-router 5433 2>/dev/null | tail -n 1 || true)
    case "$addr" in
      *:[0-9]*) ;;
      *)
        echo "dbtrail: the PostgreSQL port (5433) is not published on this machine, or its container (pg-router) is not running, so port connect cannot reach it from here. The pg-router's ports: line in docker-compose.yml publishes it; after changing it, run docker compose up -d." >&2
        exit 1
        ;;
    esac
    hport=${addr##*:}
    hhost=${addr%:*}
    case "$hhost" in
      ""|0.0.0.0|::|"[::]") hhost=127.0.0.1 ;;
      "["*"]") hhost=${hhost#[}; hhost=${hhost%]} ;;
    esac
    # Docker's words, checked before they reach psql.
    if ! printf '%s\n' "$hport" | grep -Eqx '[0-9]{1,5}' || ! printf '%s\n' "$hhost" | grep -Eqx '[0-9A-Za-z.:-]{1,253}'; then
      echo "dbtrail: Docker gave the PostgreSQL port's address as \"$addr\", which is not one to connect to." >&2
      exit 1
    fi
    # An absolute folder: psql runs where the person is, not here.
    case "${TMPDIR:-/tmp}" in
      /*) tmpd=${TMPDIR:-/tmp} ;;
      *) tmpd=$from/$TMPDIR ;;
    esac
    tmpd=$(umask 077 && mktemp -d "$tmpd/dbtrail-port.XXXXXX") || exit 1
    trap 'rm -rf "$tmpd"' EXIT
    trap 'rm -rf "$tmpd"; exit 130' INT TERM HUP QUIT
    ( umask 077 && set_compose exec -T -e "DBTRAIL_PROG=$prog" -e "DBTRAIL_PROG_HERE=$here" bintrail bintrail-console port connect --print-psql connection "$3" < /dev/null > "$tmpd/from-container" ) || rc=$?
    [ "$rc" = 0 ] || exit "$rc"
    db=$(sed -n 's/^database=//p' "$tmpd/from-container")
    pw=$(sed -n 's/^password=//p' "$tmpd/from-container")
    if [ "$(grep -c '' "$tmpd/from-container")" != 2 ] || [ -z "$db" ] || ! printf '%s\n' "$pw" | LC_ALL=C grep -Eqx 'bfp_[0-9a-f]{48}'; then
      echo "dbtrail: DBTrail's container did not answer with the port's database and password, so psql was not run. See: $shown port status" >&2
      exit 1
    fi
    rm -f "$tmpd/from-container"
    # The password, for this host and port alone. printf is the shell's own:
    # it is on no command line.
    ( umask 077 && printf '%s:%s:*:*:%s\n' "$(printf '%s' "$hhost" | sed 's/:/\\:/g')" "$hport" "$pw" > "$tmpd/pgpass" )
    # No PG* variable of this terminal reaches psql: the quick start has
    # people export their own PostgreSQL's, password included.
    vars=$(awk 'BEGIN { for (k in ENVIRON) if (k ~ /^PG[A-Z0-9_]*$/) print k }') || {
      echo "dbtrail: the PG* variables of this terminal could not be listed, so psql was not run." >&2
      exit 1
    }
    for v in $vars; do unset "$v"; done
    # Told by variables: as an argument, a name with an = or a postgresql://
    # would be read as a connection string. The last two are files that do
    # not exist: a root.crt or a client certificate in ~/.postgresql is for
    # another PostgreSQL.
    export PGHOST="$hhost" PGPORT="$hport" PGUSER=dbtrail_connect PGDATABASE="$db" PGPASSFILE="$tmpd/pgpass" \
      PGSSLMODE=require PGCHANNELBINDING=require PGGSSENCMODE=disable \
      PGSSLROOTCERT="$tmpd/no-root-cert" PGSSLCERT="$tmpd/no-client-cert"
    shift 3
    cd "$from"
    # A Ctrl-C is psql's: it cancels a statement, and psql goes on.
    trap : INT
    "$psql" -X -w "$@" || rc=$?
    exit "$rc"
  fi
fi

# port connect: the client of this machine, on the address Docker publishes
# the router's port 3309 at. The program in the container checks the server
# and prints the client option file, password included, into a folder only
# this account can read; it is removed when the client ends.
if [ -n "$connect" ]; then
  # short_lines FILE: every line of FILE is 512 bytes or less. Exits non-zero
  # on a longer one and on any error, awk missing included.
  short_lines() { LC_ALL=C awk 'length($0) > 512 { bad = 1; exit } END { exit bad }' "$1"; }
  client=$(command -v mysql 2>/dev/null || command -v mariadb 2>/dev/null || true)
  if [ -z "$client" ]; then
    os=""
    [ -r /etc/os-release ] && os=$(sed -n 's/^ID=//p' /etc/os-release | tr -d '"'"'"'')
    [ "$(uname -s 2>/dev/null)" = Darwin ] && os=macos
    case "$os" in
      ubuntu) pkg="sudo apt-get install mysql-client" ;;
      debian) pkg="sudo apt-get install mariadb-client" ;;
      amzn) pkg="sudo dnf install mariadb105" ;;
      rhel|rocky|almalinux|centos|fedora) pkg="sudo dnf install mysql" ;;
      macos) pkg="brew install mysql-client, and add \$(brew --prefix mysql-client)/bin to the PATH" ;;
      *) pkg="" ;;
    esac
    if [ -n "$pkg" ]; then
      echo "dbtrail: no mysql or mariadb client is installed on this machine, and port connect runs one. Install one:  $pkg" >&2
    else
      echo "dbtrail: no mysql or mariadb client is installed on this machine, and port connect runs one. Install the mysql or mariadb client package of this system." >&2
    fi
    exit 1
  fi
  addr=$(set_compose port router 3309 2>/dev/null | tail -n 1 || true)
  case "$addr" in
    *:[0-9]*) ;;
    *)
      echo "dbtrail: the MySQL port (3309) is not published on this machine, so port connect cannot reach it from here. The router's ports: line in docker-compose.yml publishes it; after changing it, run docker compose up -d." >&2
      exit 1
      ;;
  esac
  hport=${addr##*:}
  hhost=${addr%:*}
  case "$hhost" in
    ""|0.0.0.0|::|"[::]") hhost=127.0.0.1 ;;
    "["*"]") hhost=${hhost#[}; hhost=${hhost%]} ;;
  esac
  # Docker's words, checked before they reach the client's command line.
  if ! printf '%s\n' "$hport" | grep -Eqx '[0-9]{1,5}' || ! printf '%s\n' "$hhost" | grep -Eqx '[0-9A-Za-z.:-]{1,253}'; then
    echo "dbtrail: Docker gave the MySQL port's address as \"$addr\", which is not one to connect to." >&2
    exit 1
  fi
  case "${TMPDIR:-/tmp}" in
    /*) tmpd=${TMPDIR:-/tmp} ;;
    *) tmpd=$from/$TMPDIR ;;
  esac
  tmpd=$(umask 077 && mktemp -d "$tmpd/dbtrail-port.XXXXXX") || exit 1
  trap 'rm -rf "$tmpd"' EXIT
  trap 'rm -rf "$tmpd"; exit 130' INT TERM HUP QUIT
  rc=0
  ( umask 077 && set_compose exec -T -e "DBTRAIL_PROG=$prog" -e "DBTRAIL_PROG_HERE=$here" bintrail bintrail-console port connect --print-option-file "$3" > "$tmpd/from-container" ) || rc=$?
  [ "$rc" = 0 ] || exit "$rc"
  # From what the container printed, one user= and one password= line, each
  # a plain value or one quoted string, and nothing else: the client's file
  # is written here, so no other option can come along with them.
  # Lines are bounded first: the client reads about 4 KiB as one line and
  # the rest as another, so a long value could carry an option in its tail.
  # awk, not a grep interval (some greps refuse one past 255 with an error,
  # which would read as "no long line"): any failure here refuses.
  short_lines "$tmpd/from-container" || {
    echo "dbtrail: DBTrail's container answered with a line longer than this command takes, or its length could not be checked, so no client was run." >&2
    exit 1
  }
  value='([A-Za-z0-9_.:@/+=-]+|"([^"\\]|\\.)*")'
  for k in user password; do
    v=$value
    [ "$k" = password ] && v='bfp_[0-9a-f]{48}'
    if [ "$(grep -c "^$k=" "$tmpd/from-container")" != 1 ] || ! LC_ALL=C grep -Eq "^$k=$v\$" "$tmpd/from-container"; then
      echo "dbtrail: DBTrail's container did not answer with the port's $k. Is its version older than port connect? See: $shown port status" >&2
      exit 1
    fi
  done
  ( umask 077 && {
      printf '[client]\nprotocol=tcp\n'
      LC_ALL=C grep -E "^user=$value\$" "$tmpd/from-container"
      LC_ALL=C grep -E '^password=bfp_[0-9a-f]{48}$' "$tmpd/from-container"
    } > "$tmpd/port.cnf" )
  rm -f "$tmpd/from-container"
  # And the file as written, the user line included.
  short_lines "$tmpd/port.cnf" || {
    echo "dbtrail: the client's option file has a line longer than this command takes, or its length could not be checked, so no client was run." >&2
    exit 1
  }
  shift 3
  # A Ctrl-C is the client's: it cancels a statement, and the client goes on.
  trap : INT
  # --defaults-file first, and alone: a ~/.my.cnf or a saved login path
  # would otherwise put another password in its place.
  MYSQL_TEST_LOGIN_FILE="$tmpd/no-login-path" "$client" --defaults-file="$tmpd/port.cnf" --host="$hhost" --port="$hport" "$@" || rc=$?
  exit "$rc"
fi

if [ -n "$file" ]; then
  # Read before anything runs, so a file that is missing is said in words.
  # A tilde the shell did not expand (--defaults-file=~/.my.cnf), on purpose.
  # shellcheck disable=SC2088
  case "$file" in "~/"*) file=$HOME/${file#"~/"} ;; esac
  [ -r "$file" ] || { echo "dbtrail: cannot read the option file $file" >&2; exit 1; }
  set_compose exec -T -e "DBTRAIL_PROG=$prog" -e "DBTRAIL_PROG_HERE=$here" bintrail bintrail-console "$@" < "$file"
elif [ -t 0 ] && [ -t 1 ]; then
  set_compose exec -e "DBTRAIL_PROG=$prog" -e "DBTRAIL_PROG_HERE=$here" bintrail bintrail-console "$@"
else
  # Not a terminal (a pipe, a script): no terminal is asked of Docker either,
  # which would refuse, and standard input is passed through as it is.
  set_compose exec -T -e "DBTRAIL_PROG=$prog" -e "DBTRAIL_PROG_HERE=$here" bintrail bintrail-console "$@"
fi
