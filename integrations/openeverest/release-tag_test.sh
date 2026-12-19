#!/usr/bin/env bash
# Tests release-tag.sh against a repository made here, so it needs no
# network: it holds the lightweight tag v1.2.3, the annotated tags v1.2.6
# (the kind a release makes) and v1.2.5-rc.1, and a BRANCH named v1.2.4,
# which must not pass for a tag. Needs git.
set -euo pipefail
cd "$(dirname "$0")"
bad=0
fail() { echo "FAIL: $*" >&2; bad=1; }

repo="$(mktemp -d)"
trap 'rm -rf "$repo"' EXIT
# An identity for the commit and the annotated tag: CI runners have none.
export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@example.invalid
export GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@example.invalid
git -C "$repo" init -q
git -C "$repo" commit -q --allow-empty -m one
git -C "$repo" tag v1.2.3
git -C "$repo" tag -a -m r v1.2.6
git -C "$repo" tag -a -m pre v1.2.5-rc.1
git -C "$repo" branch v1.2.4

# accepted <tag> <version>
accepted() {
  local out
  if ! out=$(bash release-tag.sh "$1" "$repo" 2>&1); then
    fail "refused \"$1\": $out"
  elif [ "$out" != "$2" ]; then
    fail "\"$1\" printed \"$out\", not \"$2\""
  fi
}
# refused <words> <tag> [<repo>]
refused() {
  local want=$1 tag=$2 r=${3-$repo} out
  if out=$(bash release-tag.sh "$tag" "$r" 2>&1); then
    fail "accepted \"$tag\" (printed \"$out\")"
  elif ! grep -qF -- "$want" <<<"$out"; then
    fail "refused \"$tag\" without saying \"$want\": $out"
  fi
}

accepted v1.2.3 1.2.3
accepted v1.2.6 1.2.6
refused "is not a release tag" 1.2.3
refused "is not a release tag" v1.2
refused "is not a release tag" "v1.2.3 "
refused "is not a release tag" " v1.2.3"
refused "is not a release tag" latest
refused "is not a release tag" ""
refused "is not a release tag" v1.2.5-rc.1
refused "is not a release tag" "v1.2.3
v1.2.4"
refused "there is no tag v9.9.9" v9.9.9
# A branch named like a tag is not a tag.
refused "there is no tag v1.2.4" v1.2.4
refused "no repository given" v1.2.3 ""
refused "could not read the tags" v1.2.3 "$repo/missing"

[ "$bad" = 0 ] && echo "release-tag OK"
exit "$bad"
