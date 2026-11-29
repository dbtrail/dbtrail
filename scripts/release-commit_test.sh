#!/usr/bin/env bash
# Tests for release-commit.sh. No network: a fake `gh` first on PATH answers
# from a fixture, one per case, in the shape GitHub's commit API has.
#
#   bash scripts/release-commit_test.sh
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="$HERE/release-commit.sh"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

mkdir -p "$WORK/bin"
cat > "$WORK/bin/gh" <<'FAKE'
#!/usr/bin/env bash
# Fake gh: gh api [--paginate] PATH --jq FILTER, answered from $FIXTURE.
set -euo pipefail
[ "$1" = api ] || exit 64
shift
[ "${1:-}" = --paginate ] && shift
[ -n "${FAKE_GH_FAIL:-}" ] && { echo "fake gh: HTTP 502" >&2; exit 1; }
shift            # the path: one commit per case
[ "$1" = --jq ] || exit 64
jq -r "$2" "$FIXTURE"
FAKE
chmod +x "$WORK/bin/gh"
export PATH="$WORK/bin:$PATH"

fail=0
# case <name> <want exit> <parents csv> [BEFORE] -- <status:path>...
case_() {
  local name="$1" want="$2" parents="$3" before="$4"
  shift 4
  local files="[]" f
  for f in "$@"; do
    files="$(jq -c --arg s "${f%%:*}" --arg p "${f#*:}" '. + [{status: $s, filename: $p}]' <<<"$files")"
  done
  jq -n --arg parents "$parents" --argjson files "$files" \
    '{parents: ($parents | split(",") | map(select(. != "")) | map({sha: .})), files: $files}' \
    > "$WORK/fixture.json"
  local got=0 out
  out="$(FIXTURE="$WORK/fixture.json" REPO=acme/widgets SHA=abc BEFORE="$before" bash "$SCRIPT")" || got=$?
  if [ "$got" = "$want" ]; then
    echo "ok   $name"
  else
    echo "FAIL $name: exit $got, want $want ($out)"
    fail=1
  fi
}

# The release commit as release-oss makes it (v0.154.0, 691001db).
case_ "release commit" 0 p1 "" \
  modified:docs/CHANGELOG.md removed:docs/changelog.d/3320.md removed:docs/changelog.d/3319-readme.md
case_ "release commit, push from its parent" 0 p1 p1 \
  modified:docs/CHANGELOG.md removed:docs/changelog.d/3320.md
case_ "release commit pushed with other commits" 1 p1 p0 \
  modified:docs/CHANGELOG.md removed:docs/changelog.d/3320.md
case_ "first push of a branch (before is zeros)" 1 p1 0000000000000000000000000000000000000000 \
  modified:docs/CHANGELOG.md removed:docs/changelog.d/3320.md
# A pull request's merge: code plus its entry (c93d72e6).
case_ "code plus an added entry" 1 p1 "" \
  added:docs/changelog.d/3345.md modified:internal/baseline/pgtyped.go
case_ "only an added entry" 1 p1 "" added:docs/changelog.d/3345.md
case_ "an entry edited" 1 p1 "" modified:docs/changelog.d/3345.md
case_ "changelog edited alone" 1 p1 "" modified:docs/CHANGELOG.md
case_ "entries removed, changelog untouched" 1 p1 "" removed:docs/changelog.d/3320.md
case_ "release commit that also adds an entry" 1 p1 "" \
  modified:docs/CHANGELOG.md removed:docs/changelog.d/3320.md added:docs/changelog.d/3399.md
case_ "release commit that removes the README" 1 p1 "" \
  modified:docs/CHANGELOG.md removed:docs/changelog.d/3320.md removed:docs/changelog.d/README.md
case_ "release commit that also touches code" 1 p1 "" \
  modified:docs/CHANGELOG.md removed:docs/changelog.d/3320.md modified:go.mod
case_ "removal in a subfolder" 1 p1 "" \
  modified:docs/CHANGELOG.md removed:docs/changelog.d/old/3320.md
case_ "changelog with another case" 1 p1 "" \
  modified:docs/changelog.md removed:docs/changelog.d/3320.md
case_ "changelog renamed" 1 p1 "" \
  renamed:docs/CHANGELOG.md removed:docs/changelog.d/3320.md
case_ "changelog added" 1 p1 "" \
  added:docs/CHANGELOG.md removed:docs/changelog.d/3320.md
case_ "a path that only starts like the folder" 1 p1 "" \
  modified:docs/CHANGELOG.md removed:docs/changelog.dx/3320.md
case_ "merge commit" 1 p1,p2 "" \
  modified:docs/CHANGELOG.md removed:docs/changelog.d/3320.md
case_ "no files" 1 p1 ""

# GitHub not answering is "cannot tell", never "yes".
export FAKE_GH_FAIL=1
case_ "GitHub does not answer" 2 p1 "" \
  modified:docs/CHANGELOG.md removed:docs/changelog.d/3320.md
unset FAKE_GH_FAIL

exit "$fail"
