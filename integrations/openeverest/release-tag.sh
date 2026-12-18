#!/usr/bin/env bash
# Decides whether a name may be published as a release of the plugin, and
# prints its version. The name must be a release tag, vX.Y.Z (a pre-release
# such as v1.2.3-rc.1 is not published), and must exist as a TAG in the
# repository: a branch with the same name does not count, so a branch can
# never be built and published in a tag's place.
#
# Usage: release-tag.sh <tag> <repository-url>
#   Prints X.Y.Z. Exits 1, saying why, when the name may not be published.
set -euo pipefail

tag=${1-}
repo=${2-}

die() { echo "release-tag: $*" >&2; exit 1; }

[ -n "$repo" ] || die "no repository given (usage: release-tag.sh <tag> <repository-url>)"
[[ "$tag" =~ ^v([0-9]+\.[0-9]+\.[0-9]+)$ ]] ||
  die "\"$tag\" is not a release tag such as v0.173.0 (pre-releases are not published)"
version="${BASH_REMATCH[1]}"

# --exit-code: 2 when nothing matches. Only refs/tags/<tag> is asked for, so
# a branch named <tag> does not match.
rc=0
git ls-remote --exit-code "$repo" "refs/tags/$tag" >/dev/null || rc=$?
case "$rc" in
  0) ;;
  2) die "there is no tag $tag in $repo" ;;
  *) die "could not read the tags of $repo (git ls-remote exited $rc)" ;;
esac

echo "$version"
