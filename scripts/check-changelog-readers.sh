#!/usr/bin/env bash
# Keeps the release's short test step honest. main's CI does not run on the
# release commit (ci.yml, job release-commit), whose only change is the text
# of docs/CHANGELOG.md and the removal of docs/changelog.d entries, so the
# release job runs, on the tagged tree, the tests that can read that text.
# They are listed by hand in release.yaml ("Tests that read the changelog").
#
# This check finds every test file that could read it: one that names the
# changelog, or that walks or globs a folder and matches ".md" files. The set
# found must be exactly READERS below. A new one fails here until someone
# decides whether the release must run it, and adds it to both lists.
# Run from the repository root. No Go needed.
set -euo pipefail

# <file> <what the release runs for it>
READERS=(
  # Globs docs/*.md and docs/*/*.md for sentences one page may carry.
  "test/installer/wordlist_test.go|go test ./test/installer/ -count=1"
  # Reads README.md for the two ways in each door; its one Glob is over
  # the stand-in settings folder, never over docs.
  "test/installer/server_test.go|go test ./test/installer/ -count=1"
  # Walks every .md of the repository for runnable passwords (#2921).
  "cliapp/docspassword_test.go|go test ./cliapp/ -count=1 -run 'MarkdownPages|PublishedPages'"
  # Walks every .md of the repository for a GRANT of SELECT on *.* (#3528),
  # and skips docs/CHANGELOG.md and docs/changelog.d by name before reading:
  # it never reads the changelog. Nothing to run at release.
  "cliapp/docs_capture_grant_test.go|-"
  # Names the changelog in a comment only; reads docs/console.md and its
  # sibling by path, never the changelog. Nothing to run at release.
  "internal/console/assets_backuprefresh_test.go|-"
  # Lists a snapshot's folder (ReadDir) and names docs/postgres.md in a
  # failure message only; reads no .md file. Nothing to run at release.
  "internal/pgcompare/announced_types_3073_integration_test.go|-"
  # Reads docs/kubernetes.md by path for its commands; its one WalkDir is over
  # deploy/helm/dbtrail-postgres and its one Glob over a temporary folder.
  # Nothing to run at release.
  "test/installer/helm_spatial_3714_test.go|-"
)

found="$(
  {
    grep -rlE 'CHANGELOG|changelog\.d' --include='*_test.go' . || true
    grep -rlE 'WalkDir\(|filepath\.Walk\(|Glob\(|ReadDir\(|DirFS\(' --include='*_test.go' . \
      | xargs -r grep -lE '"[^"]*\.md"' || true
  } | sed 's|^\./||' | grep -vE '^(\.git|\.claude|node_modules|vendor)/' | sort -u
)"
want="$(for r in "${READERS[@]}"; do printf '%s\n' "${r%%|*}"; done | sort -u)"

if [ "$found" != "$want" ]; then
  echo "check-changelog-readers: the test files that can read docs/CHANGELOG.md changed." >&2
  echo "New (decide whether the release must run it; add it to READERS here and to release.yaml):" >&2
  comm -13 <(printf '%s\n' "$want") <(printf '%s\n' "$found") | sed 's/^/  /' >&2
  echo "Gone (remove it from READERS here and from release.yaml):" >&2
  comm -23 <(printf '%s\n' "$want") <(printf '%s\n' "$found") | sed 's/^/  /' >&2
  exit 1
fi
# And the release really runs each command: the list and release.yaml must
# not drift apart, or a reader would stop running at release while this
# check stayed green.
missing=0
for r in "${READERS[@]}"; do
  cmd="${r#*|}"
  [ "$cmd" = - ] && continue
  if ! grep -qF -- "$cmd" .github/workflows/release.yaml; then
    echo "check-changelog-readers: release.yaml does not run '$cmd' (for ${r%%|*})" >&2
    missing=1
  fi
done
[ "$missing" = 0 ] || exit 1

echo "check-changelog-readers: the ${#READERS[@]} test files that can read the changelog are the ones listed, and release.yaml runs them:"
for r in "${READERS[@]}"; do printf '  %s -> %s\n' "${r%%|*}" "${r#*|}"; done
