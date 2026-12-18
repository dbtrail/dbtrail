#!/usr/bin/env bash
# Tests chart/package.sh: it refuses versions it must not publish, and a
# version it accepts ends up in the package and nowhere in the repository.
# Needs helm and yq (mikefarah, v4).
set -euo pipefail
cd "$(dirname "$0")"
bad=0
fail() { echo "FAIL: $*" >&2; bad=1; }
out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT

before="$(cat plugin-dbtrail/values.yaml plugin-dbtrail/Chart.yaml)"

# refused <words> <args...>: package.sh exits non-zero and says words.
refused() {
  local want=$1 msg; shift
  if msg=$(bash package.sh "$@" 2>&1); then
    fail "accepted $*"
  elif ! grep -qF -- "$want" <<<"$msg"; then
    fail "refused $* without saying \"$want\": $msg"
  fi
}
refused "no version given" "" "$out"
refused "no output directory given" 1.2.3 ""
refused "is not a version" v1.2.3 "$out"
refused "is not a version" 1.2 "$out"
refused "is not a version" " 1.2.3" "$out"
refused "is not a version" "1.2.3 " "$out"
refused "is not a version" latest "$out"

for v in 9.8.7 0.8.0-rc.1; do
  if ! tgz=$(bash package.sh "$v" "$out"); then
    fail "refused $v"
    continue
  fi
  [ "$tgz" = "$out/plugin-dbtrail-$v.tgz" ] || fail "printed \"$tgz\" for $v"
  r=$(helm template t "$tgz")
  grep -qF "image: \"ghcr.io/dbtrail/openeverest-plugin:$v\"" <<<"$r" || fail "$v: image tag not set"
done

# The chart in the repository is left as it was.
[ "$(cat plugin-dbtrail/values.yaml plugin-dbtrail/Chart.yaml)" = "$before" ] ||
  fail "package.sh changed the chart in the repository"

[ "$bad" = 0 ] && echo "package OK"
exit "$bad"
