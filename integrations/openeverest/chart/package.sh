#!/usr/bin/env bash
# Packages chart/plugin-dbtrail for one DBTrail release: the chart's version,
# its appVersion (the version the Plugin object reports) and the image tag
# are all set to that release's version, on a copy, so the chart in the
# repository is left as it is. Then it renders the package and checks that
# it names that image and that version, and exits 1 when it does not.
#
# Usage: chart/package.sh <X.Y.Z> <out-dir>
#   X.Y.Z without the tag's "v". A pre-release such as 0.8.0-rc.1 is refused:
#   the release workflow does not publish pre-releases either.
#   Writes <out-dir>/plugin-dbtrail-<X.Y.Z>.tgz.
# Needs helm and yq (mikefarah, v4).
set -euo pipefail

version=${1:-}
out=${2:-}
image=ghcr.io/dbtrail/openeverest-plugin

die() { echo "package: $*" >&2; exit 1; }

[ -n "$version" ] || die "no version given (usage: package.sh <X.Y.Z> <out-dir>)"
[ -n "$out" ] || die "no output directory given (usage: package.sh <X.Y.Z> <out-dir>)"
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] ||
  die "\"$version\" is not a version such as 0.173.0 (no \"v\", no spaces, no pre-release)"
# Another program named yq exists, with another syntax; it would fail later
# with a less clear message, or write something else.
yq --version 2>&1 | grep -q mikefarah || die "needs yq from github.com/mikefarah/yq (v4)"

here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
cp -R "$here/plugin-dbtrail" "$work/"

V="$version" yq -i '.image.tag = strenv(V)' "$work/plugin-dbtrail/values.yaml"

mkdir -p "$out"
helm package "$work/plugin-dbtrail" --version "$version" --app-version "$version" --destination "$out" >&2
tgz="$out/plugin-dbtrail-$version.tgz"
[ -f "$tgz" ] || die "helm did not write $tgz"

# What the package installs, read from the package itself.
meta="$(helm show chart "$tgz")"
grep -qx "version: $version" <<<"$meta" || die "the packaged Chart.yaml does not say version: $version"
grep -Eqx "appVersion: \"?$version\"?" <<<"$meta" || die "the packaged Chart.yaml does not say appVersion: $version"

rendered="$(helm template plugin-dbtrail "$tgz")"
want="image: \"$image:$version\""
n="$(grep -cF -- "$want" <<<"$rendered")" || true
[ "$n" = 1 ] || die "the package renders $want $n times, not once"
n="$(grep -c 'image: ' <<<"$rendered")" || true
[ "$n" = 1 ] || die "the package renders $n images, not one"
# The Plugin object tells OpenEverest which version is installed.
grep -qF -- "version: \"$version\"" <<<"$rendered" || die "the Plugin object does not report version \"$version\""

echo "package: $tgz installs $image:$version" >&2
echo "$tgz"
