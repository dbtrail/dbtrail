#!/usr/bin/env bash
# Collects what each psql major sends for \dRs and \dRs+ (#3324) into
# psql<major>.sql beside this script, the fixtures of
# TestAdminSubscriptions_psql.
#
#   capture.sh [out-dir]        (default: this script's directory)
#
# It needs docker. It starts a PostgreSQL 14 of its own (the port says it is a
# 14, and psql writes its statements for the server version it is told) and
# runs each command with `psql -E` from each postgres:<major> image, which
# echoes the statements psql sends. The container is removed at the end. Run
# it again when a new psql major comes out, and add its number to MAJORS.
set -euo pipefail

MAJORS="${MAJORS:-15 16 17 18}"
OUT="${1:-$(cd "$(dirname "$0")" && pwd)}"
NAME="sub3324-pg14"
PORT="${PORT:-15524}"

cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
docker run -d --name "$NAME" -e POSTGRES_PASSWORD=testpg -e POSTGRES_DB=pgtest -p "127.0.0.1:$PORT:5432" postgres:14 >/dev/null
for _ in $(seq 60); do
  if docker exec "$NAME" psql -U postgres -d pgtest -XAtc 'select 1' >/dev/null 2>&1; then break; fi
  sleep 1
done

for major in $MAJORS; do
  image="postgres:$major"
  run() { docker run --rm --network host -e PGPASSWORD=testpg "$image" psql -X -h 127.0.0.1 -p "$PORT" -U postgres -d pgtest "$@"; }
  {
    echo "-- $(run --version) against PostgreSQL 14"
    first=1
    for cmd in '\dRs' '\dRs+'; do
      [ $first = 1 ] || echo "-- next"
      first=0
      echo "-- $cmd"
      # -E prints each statement between a "QUERY" line of stars and a line
      # of stars, with slashes around them from psql 17 on.
      run -E -c "$cmd" 2>&1 | awk '/^\/?\*+ QUERY \*+\/?$/{on=1; next} on && /^\/?\*\*\*\*\*\*\*\*\*\*+\/?$/{on=0; next} on'
    done
  } > "$OUT/psql$major.sql"
done
