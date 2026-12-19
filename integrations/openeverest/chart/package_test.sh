#!/usr/bin/env bash
# Tests chart/package.sh: it refuses versions it must not publish, and a
# version it accepts is, in the package, the chart's version, its appVersion,
# the version the Plugin object reports and the image's tag, and nowhere in
# the repository. Needs helm and yq (mikefarah, v4).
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
refused "no pre-release" 0.8.0-rc.1 "$out"

# is <what> <got> <want>
is() { [ "$2" = "$3" ] || fail "$1 is \"$2\", not \"$3\""; }

for v in 9.8.7 0.173.0; do
  if ! tgz=$(bash package.sh "$v" "$out"); then
    fail "refused $v"
    continue
  fi
  is "the printed path for $v" "$tgz" "$out/plugin-dbtrail-$v.tgz"
  meta=$(helm show chart "$tgz")
  is "$v: the chart's version" "$(yq '.version' <<<"$meta")" "$v"
  is "$v: the chart's appVersion" "$(yq '.appVersion' <<<"$meta")" "$v"
  is "$v: the chart's name" "$(yq '.name' <<<"$meta")" plugin-dbtrail
  r=$(helm template t "$tgz")
  is "$v: the Plugin object's spec.version" \
    "$(yq 'select(.kind == "Plugin") | .spec.version' <<<"$r")" "$v"
  is "$v: the Deployment's image" \
    "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].image' <<<"$r")" \
    "ghcr.io/dbtrail/openeverest-plugin:$v"
done

# The chart in the repository is left as it was.
[ "$(cat plugin-dbtrail/values.yaml plugin-dbtrail/Chart.yaml)" = "$before" ] ||
  fail "package.sh changed the chart in the repository"

[ "$bad" = 0 ] && echo "package OK"
exit "$bad"
