#!/usr/bin/env bash
# The chart installs the release it ships in. Chart.yaml's version and
# appVersion must both be the newest release of docs/CHANGELOG.md (its first
# "## [X.Y.Z]" heading; [Unreleased] is not one) and, when a tag is given,
# that tag without its "v". The release commit sets both lines; the release
# job passes its tag, so a release with a stale chart stops before it
# publishes anything.
#
# Usage: deploy/helm/check-version.sh [vX.Y.Z]
#   CHART and CHANGELOG override the two files: CHART for the PostgreSQL
#   chart (deploy/helm/dbtrail-postgres/Chart.yaml), and for the tests.
# Exit: 0 they agree; 1 they do not, or a number could not be read.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
chart="${CHART:-$root/deploy/helm/dbtrail/Chart.yaml}"
changelog="${CHANGELOG:-$root/docs/CHANGELOG.md}"
tag="${1:-}"
semver='[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?'

# The first release heading, and only the first. sed reads the file itself:
# fed by a pipe, it would stop reading early and break that pipe, and
# pipefail would end this script with no word. A CR at the end of a line is
# taken by .* here and by [[:space:]] below.
want="$(sed -nE "/^## \[$semver\]/{s/^## \[($semver)\].*/\1/p;q;}" "$changelog")"
# A top-level key's value, quoted or not, trailing spaces allowed.
field() { sed -nE "s/^$1:[[:space:]]*\"?($semver)\"?[[:space:]]*\$/\1/p" "$chart"; }
version="$(field version)"
app="$(field appVersion)"

bad=0
say() { echo "check-version: $*" >&2; bad=1; }
if [ -z "$want" ]; then
  say "no release heading (## [X.Y.Z]) in $changelog"
fi
fix="set both to $want in ${chart#"$root"/}, in the release commit"
[ "$app" = "$want" ] || say "appVersion is \"$app\", the newest release is \"$want\": $fix"
[ "$version" = "$want" ] || say "version is \"$version\", the newest release is \"$want\": $fix"
if [ -n "$tag" ] && [ "${tag#v}" != "$app" ]; then
  say "the tag is $tag and the chart's appVersion is \"$app\""
fi
[ "$bad" = 0 ] && echo "check-version: the chart is $want"
exit "$bad"
