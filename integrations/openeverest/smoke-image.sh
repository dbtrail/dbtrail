#!/usr/bin/env bash
# Starts the plugin's image once and checks it before it is published: it is
# built for the expected architecture, runs as a non-root user, answers
# /healthz, and serves the tab's bundle (/main.js), which the backend embeds
# at build time and answers 404 for when the build left it out.
#
# Usage: smoke-image.sh <image-ref> <amd64|arm64>
# Needs docker and curl. Exits 1 and says what it found.
set -euo pipefail

ref=${1:-}
arch=${2:-}
if [ -z "$ref" ] || [ -z "$arch" ]; then
  echo "usage: smoke-image.sh <image-ref> <amd64|arm64>" >&2
  exit 1
fi

die() { echo "smoke: $*" >&2; exit 1; }

docker image inspect "$ref" >/dev/null 2>&1 || docker pull -q "$ref" >/dev/null
got=$(docker image inspect --format '{{.Architecture}}' "$ref")
[ "$got" = "$arch" ] || die "$ref is built for $got, not $arch"
user=$(docker image inspect --format '{{.Config.User}}' "$ref")
case "$user" in "" | 0 | 0:* | root | root:*) die "$ref runs as \"$user\", not a non-root user" ;; esac

name="oe-plugin-smoke-$$"
# No --rm: a container that crashes must stay, so its log can be shown.
docker run -d --name "$name" -p 127.0.0.1::8080 "$ref" >/dev/null
cleanup() {
  local rc=$?
  if [ "$rc" != 0 ]; then
    echo "smoke: the container's log:" >&2
    docker logs "$name" >&2 2>&1 || echo "smoke: could not read the log of $name" >&2
  fi
  docker rm -f "$name" >/dev/null 2>&1 || echo "smoke: could not remove $name" >&2
  exit "$rc"
}
trap cleanup EXIT
running() { [ "$(docker inspect --format '{{.State.Running}}' "$name" 2>/dev/null)" = true ]; }
running || die "the container stopped right after it started"
port=$(docker port "$name" 8080/tcp | head -1 | sed 's/.*://')
[ -n "$port" ] || die "no published port"
base="http://127.0.0.1:$port"

ok=
last=
for _ in $(seq 1 30); do
  running || die "the container stopped before answering /healthz"
  # Keep curl's own words: the last one says why /healthz never answered.
  if body=$(curl -fsS --max-time 2 "$base/healthz" 2>/tmp/"$name".err) && [ "$body" = ok ]; then ok=1; break; fi
  # A missing file must not end the script before the message below says why.
  last="$(cat /tmp/"$name".err 2>/dev/null || echo "curl left no error text")${body:+ (answered: $body)}"
  sleep 1
done
rm -f /tmp/"$name".err
[ -n "$ok" ] || die "/healthz did not answer ok within 30 seconds; last try: ${last:-no error text}"

code=$(curl -sS --max-time 5 -o /tmp/"$name".js -w '%{http_code}' "$base/main.js")
[ "$code" = 200 ] || die "/main.js answered $code: the tab's bundle is not in the image"
size=$(wc -c </tmp/"$name".js)
rm -f /tmp/"$name".js
[ "$size" -gt 1024 ] || die "/main.js is $size bytes"

echo "smoke: $ref ($arch, user $user) answers /healthz and serves /main.js ($size bytes)"
