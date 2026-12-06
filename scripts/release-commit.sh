#!/usr/bin/env bash
# Says whether a commit is a release commit: the "Bump version" commit the
# release-oss steps make, and nothing else. Two places read the answer:
#
#   - ci.yml (job release-commit): main's CI cancels its own run on a push of
#     such a commit. The commit only moves the changelog entries, so the full
#     CI on it would test the tree its parent's run tested a minute before.
#   - scripts/release-wait-for-ci.sh: a release tagged on such a commit counts
#     the CI of its parent, the commit that run tested.
#
# Both read it from here so they cannot disagree. The shape is exact, on the
# file STATUS and not only the name:
#
#   - one parent;
#   - docs/CHANGELOG.md is in the commit, modified;
#   - deploy/helm/dbtrail/Chart.yaml and deploy/helm/dbtrail-postgres/Chart.yaml
#     may be in it, modified, when every line each diff adds or removes is
#     its version or appVersion (each chart names the release:
#     deploy/helm/check-version.sh, which release.yaml runs for both);
#   - every other file is a REMOVED docs/changelog.d/<name>, not the README,
#     and at least one is (the entries the release moved into the changelog).
#
# Anything else is not a release commit, and gets the full CI. That includes
# a commit that ADDS a file under docs/changelog.d/ (a pull request's entry),
# a commit that edits docs/CHANGELOG.md alone, a rename, and a merge commit.
# Changelog text can fail a test (test/installer and cliapp scan the
# repository's .md files; #2921 was a docs change that broke main): those
# commits keep their CI. The one shape skipped here is tested at release
# instead: release.yaml runs those tests on the tagged tree, and
# scripts/check-changelog-readers.sh keeps that list complete.
#
# Usage: REPO=owner/name SHA=<commit> [BEFORE=<sha>] scripts/release-commit.sh
#   BEFORE, when given, is the commit the push moved main from (the push
#   event's `before`). The commit is then a release commit only if BEFORE is
#   its parent: a push of several commits at once ends on its last one, and
#   the commits under it would otherwise go untested.
# Exit: 0 it is a release commit; 1 it is not; 2 GitHub did not answer, so
# nobody can tell. Callers must treat 2 as "not proven": the CI runs in full,
# a release stops.
set -uo pipefail

: "${REPO:?}" "${SHA:?}"

say() { printf '%s\n' "$*"; }

# The first page carries the parents; --paginate brings every file (the API
# lists at most 300 a page). Each line: "<status> <path>".
if ! commit="$(gh api "repos/$REPO/commits/$SHA" --jq '{parents: [.parents[].sha]}')"; then
  say "Could not read commit $SHA from GitHub."
  exit 2
fi
if ! files="$(gh api --paginate "repos/$REPO/commits/$SHA" --jq '.files[] | .status + " " + .filename')"; then
  say "Could not read the files of commit $SHA from GitHub."
  exit 2
fi

parents="$(jq -r '.parents | length' <<<"$commit")"
if [ "$parents" != 1 ]; then
  say "Not a release commit: $SHA has $parents parents."
  exit 1
fi
parent="$(jq -r '.parents[0]' <<<"$commit")"

if [ -n "${BEFORE:-}" ] && [ "$BEFORE" != "$parent" ]; then
  say "Not a release commit on its own: the push moved main from $BEFORE, not from its parent $parent."
  exit 1
fi

charts=" deploy/helm/dbtrail/Chart.yaml deploy/helm/dbtrail-postgres/Chart.yaml "
touched=""
changelog=0
removed=0
while IFS= read -r line; do
  [ -n "$line" ] || continue
  status="${line%% *}"
  path="${line#* }"
  if [ "$path" = docs/CHANGELOG.md ] && [ "$status" = modified ]; then
    changelog=1
  elif [[ "$charts" == *" $path "* ]] && [ "$status" = modified ]; then
    touched="$touched $path"
  elif [ "$status" = removed ] && [[ "$path" =~ ^docs/changelog\.d/[^/]+$ ]] \
    && [ "$path" != docs/changelog.d/README.md ]; then
    removed=$((removed + 1))
  else
    say "Not a release commit: it has $status $path."
    exit 1
  fi
done <<<"$files"

if [ "$changelog" != 1 ] || [ "$removed" = 0 ]; then
  say "Not a release commit: it needs docs/CHANGELOG.md modified and at least one docs/changelog.d entry removed (has changelog=$changelog, removed=$removed)."
  exit 1
fi

# A Chart.yaml, when present, may only move its two version lines. GitHub
# leaves the patch out of very large diffs: no patch is not a release commit.
for chart_yaml in $touched; do
  if ! patch="$(gh api --paginate "repos/$REPO/commits/$SHA" --jq ".files[] | select(.filename == \"$chart_yaml\") | .patch // \"\"")"; then
    say "Could not read the diff of $chart_yaml in $SHA from GitHub."
    exit 2
  fi
  changed="$(grep -E '^[+-]' <<<"$patch" || true)"
  if [ -z "$changed" ]; then
    say "Not a release commit: GitHub shows no changed line of $chart_yaml."
    exit 1
  fi
  other="$(grep -vE '^[+-](version|appVersion):[[:space:]]*"?[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?"?[[:space:]]*$' <<<"$changed" || true)"
  if [ -n "$other" ]; then
    say "Not a release commit: $chart_yaml changes more than its version lines: $(head -n 1 <<<"$other")"
    exit 1
  fi
done

say "Release commit: $SHA modifies docs/CHANGELOG.md and removes $removed docs/changelog.d entries; its parent is $parent."
exit 0
