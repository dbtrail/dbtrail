#!/usr/bin/env bash
# Runs one of the two parts of internal/pgcompare's tests (the
# `integration-pgcompare` job in .github/workflows/ci.yml, one runner per
# part). The package was one job of about 23 minutes, nearly all of it two
# tests: TestIntegrationPGCompare (766 s in main's run 46077408304 on
# PostgreSQL 18) and TestIntegrationPGCharNTrimBattery (449 s). Part 1 runs
# the first, part 2 every other test (about 580 s). Those times are from
# when each statement on the copy started a process of its own; the workers
# are kept between statements since #3727.
#
#   scripts/pgcompare-split.sh <part> <log>     part is 1 or 2
#
# No test can fall between the parts or run in both. Both parts build the
# same binary from the same commit and split its own test list with the one
# pattern below: part 1 runs what it matches (-test.run), part 2 the rest
# (-test.skip), and a pattern without "/" makes the two exact opposites.
# Each part checks, before running, that the pattern matches at least one
# test and leaves at least one, and after running, that EVERY test of its
# half printed `--- PASS: <name> (` exactly once. A skipped or missing test
# fails the part; each part's check covers its half, so the two jobs green
# mean every test of the package passed once.
# Run from the repository root.
set -euo pipefail
shopt -s inherit_errexit 2>/dev/null || true

PKG="./internal/pgcompare/"
PART1='^TestIntegrationPGCompare$'

die() {
  echo "pgcompare-split: $*" >&2
  exit 1
}

[ "$#" = 2 ] || die "usage: $0 <part 1|2> <log file>"
part="$1"
log="$2"
case "$part" in 1 | 2) ;; *) die "the part must be 1 or 2, got '$part'" ;; esac
case "$PART1" in */*) die "PART1 must not contain '/': with one, -test.run and -test.skip are not opposites" ;; esac

dir="$(go list -f '{{.Dir}}' "$PKG")"
bindir="$(mktemp -d)"
trap 'rm -rf "$bindir"' EXIT
bin="$bindir/pgcompare.test"
go test -tags=integration -race -c -o "$bin" "$PKG" || die "building the test binary failed"

# The tests, examples and fuzz targets of the binary whose name matches.
list_tests() {
  local out
  out="$(cd "$dir" && "$bin" -test.list "$1" </dev/null)" || die "listing the tests of $bin failed"
  grep -E '^(Test|Example|Fuzz)' <<<"$out" || true
}

all="$(list_tests '.*' | sort)"
first="$(list_tests "$PART1" | sort)"
[ -n "$all" ] || die "the package lists no tests"
[ -n "$first" ] || die "PART1 '$PART1' matches none of the package's tests: part 1 would run nothing"
rest="$(comm -23 <(printf '%s\n' "$all") <(printf '%s\n' "$first"))"
[ -n "$rest" ] || die "PART1 '$PART1' matches every test: part 2 would run nothing"
echo "internal/pgcompare: part 1 runs $(grep -c . <<<"$first") of $(grep -c . <<<"$all") tests ($PART1), part 2 the other $(grep -c . <<<"$rest")"

if [ "$part" = 1 ]; then
  mine="$first"
  flag="-test.run=$PART1"
else
  mine="$rest"
  flag="-test.skip=$PART1"
fi

set +e
# The flags `go test -v -count=1 -timeout 30m` passes; see
# scripts/mysql-integration-shard.sh for /dev/null and the outer timeout.
(cd "$dir" && timeout -s QUIT 31m "$bin" -test.paniconexit0 -test.timeout=30m0s \
  -test.count=1 -test.v=true "$flag" </dev/null) 2>&1 | tee "$log"
rc=${PIPESTATUS[0]}
set -e
[ "$rc" = 0 ] || die "part $part failed (exit $rc)"

bad=0
while IFS= read -r name; do
  n="$(grep -cF -- "--- PASS: $name (" "$log" || true)"
  if [ "$n" != 1 ]; then
    echo "pgcompare-split: $name printed '--- PASS: $name (' $n times in part $part, want 1" >&2
    bad=1
  fi
done <<<"$mine"
[ "$bad" = 0 ] || die "part $part did not pass every test of its half exactly once"
echo "pgcompare-split: part $part passed each of its $(grep -c . <<<"$mine") tests exactly once"
