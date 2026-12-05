#!/usr/bin/env bash
# Waits for the CI run that tested the commit a release tag points at, and
# exits 0 only when it passed. The release workflow (.github/workflows/
# release.yaml, job main-ci-passed) runs this before GoReleaser, instead of
# running the integration suite a second time. The rules, in order:
#
#   1. ci.yml on a push to main, on the tagged commit.
#   2. The same on its parent, when the tagged commit is a release commit
#      (scripts/release-commit.sh: it modifies docs/CHANGELOG.md, only
#      removes docs/changelog.d entries, and may move the Helm chart's two
#      version lines). main's CI cancels its own run on
#      such a commit, so its parent's run is the one that tested the tree.
#   3. Only for a tag whose message says "urgent": the CI of the merged pull
#      request that made either of those commits.
#
# A run that is still going, or that failed and may be re-run, is waited
# for, up to WAIT_MINUTES (80). Needs
# GH_TOKEN, REPO (owner/name), SHA (the tagged commit) and TAG.
set -euo pipefail

: "${GH_TOKEN:?}" "${REPO:?}" "${SHA:?}" "${TAG:?}"
wait_minutes="${WAIT_MINUTES:-80}"

# The commits whose CI may vouch for this tag.
# scripts/release-commit.sh decides what a release commit is, for this
# script and for ci.yml alike: main's CI cancels its own run on such a
# commit, so the run that tested its tree is its parent's. The commit's own
# run still counts when it exists and passed (it ran in full: a push that
# brought other commits with it is not cancelled).
commits=("$SHA")
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
set +e
REPO="$REPO" SHA="$SHA" bash "$here/release-commit.sh"
release_commit=$?
set -e
case "$release_commit" in
  0)
    parent="$(gh api "repos/$REPO/commits/$SHA" --jq '.parents[0].sha')"
    commits+=("$parent")
    echo "The tagged commit is a release commit: its parent $parent counts too."
    ;;
  1) ;;
  *)
    echo "FATAL: could not tell whether $SHA is a release commit (GitHub did not answer). Re-run this job." >&2
    exit 1
    ;;
esac

# An annotated tag carries a message; a lightweight one does not.
urgent=0
tag_object="$(gh api "repos/$REPO/git/ref/tags/$TAG" --jq '.object.type + " " + .object.sha')"
if [ "${tag_object%% *}" = tag ]; then
  message="$(gh api "repos/$REPO/git/tags/${tag_object#* }" --jq '.message')"
  if grep -qi 'urgent' <<< "$message"; then
    urgent=1
    echo "The tag's message says urgent: a pull request's CI counts too."
  fi
fi

# Each check is "<who>|<what>|<query>": who vouches ("main" or
# "pull-request", written to the step's output as vouched-by, which tells the
# release job whether it must run the unit tests itself), what to print, and
# the query that lists ci.yml runs, newest first.
checks=()
for c in "${commits[@]}"; do
  checks+=("main|main's CI on $c|repos/$REPO/actions/workflows/ci.yml/runs?head_sha=$c&event=push&branch=main&per_page=1")
  if [ "$urgent" = 1 ]; then
    head="$(gh api "repos/$REPO/commits/$c/pulls" --jq '[.[] | select(.merged_at != null)][0].head.sha // empty')"
    if [ -n "$head" ]; then
      checks+=("pull-request|the pull request's CI on $head (merged as $c)|repos/$REPO/actions/workflows/ci.yml/runs?head_sha=$head&event=pull_request&per_page=1")
    fi
  fi
done

deadline=$(( $(date +%s) + wait_minutes * 60 ))
while :; do
  finished_bad=0
  for check in "${checks[@]}"; do
    who="${check%%|*}"
    rest="${check#*|}"
    what="${rest%%|*}"
    # A failed call is asked again on the next round, not a verdict: one
    # moment without the API must not stop a release that waited an hour.
    state="$(gh api "${rest#*|}" --jq '.workflow_runs[0] | if . == null then "none" else .status + " " + (.conclusion // "") + " " + .html_url end')" \
      || state="unknown (the GitHub API did not answer)"
    case "$state" in
      "completed success "*)
        echo "Passed: $what (${state##* })."
        if [ -n "${GITHUB_OUTPUT:-}" ]; then
          echo "vouched-by=$who" >> "$GITHUB_OUTPUT"
        fi
        exit 0
        ;;
      completed*)
        echo "Did not pass: $what ($state)."
        finished_bad=$((finished_bad + 1))
        ;;
      none)
        echo "No run yet: $what."
        ;;
      *)
        echo "Still running: $what ($state)."
        ;;
    esac
  done
  # Not a verdict yet: main's CI fails now and then on a test that passes
  # when run again, and re-running a run's failed jobs (gh run rerun <id>
  # --failed) turns that same run green, which the next round sees.
  if [ "$finished_bad" = "${#checks[@]}" ]; then
    echo "Every run above finished without passing. If a failure is a flaky test, re-run that run's failed jobs and this step goes on by itself; otherwise fix main and tag again."
  fi
  if [ "$(date +%s)" -ge "$deadline" ]; then
    echo "FATAL: no passing CI run for $TAG after $wait_minutes minutes." >&2
    exit 1
  fi
  sleep 60
done
