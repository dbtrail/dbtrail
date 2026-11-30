#!/usr/bin/env bash
# Runs the integration tests whose names match a pattern, in every package,
# one package at a time: what
#
#   go test -tags=integration -race -p 1 -count=1 -v -timeout <t> -run <pattern> ./...
#
# does, with the test binaries built first, in parallel. `-p 1` keeps the
# packages from overlapping (they share one source server and its binlog),
# and it also builds the binaries one at a time: in the MariaDB-source job
# that was about 8 of its 26 minutes (main's run 46077408304, 2026-11-27).
# The MySQL shards build ahead the same way (scripts/mysql-integration-shard.sh).
#
#   scripts/integration-by-name.sh <pattern> <timeout> <log>
#
# Which packages: every package `go test ./...` would run under the
# integration tag, that is, every one with test files under that tag. None
# is chosen by the names of its tests: a package with no match runs its
# binary like `go test` does and reports "no tests to run". A listed package
# whose binary is missing is a FAIL, never a skip, and two packages whose
# binaries would share a file name stop the run before anything builds.
#
# Each package ends with the `ok`/`FAIL` line `go test` prints, and the
# binaries print the same -v lines (`--- PASS: <name>`), so a check that
# reads go test's output reads this one. Exits 1 if any package failed.
# Run from the repository root.
set -euo pipefail
shopt -s inherit_errexit 2>/dev/null || true

die() {
  echo "integration-by-name: $*" >&2
  exit 1
}

[ "$#" = 3 ] || die "usage: $0 <pattern> <timeout, e.g. 25m> <log file>"
pattern="$1"
timeout_go="$2"
log="$3"
[ -n "$pattern" ] || die "an empty pattern runs every test; name the tests"
[[ "$timeout_go" =~ ^[1-9][0-9]*m$ ]] || die "the timeout must be whole minutes, as 25m (got '$timeout_go')"
minutes="${timeout_go%m}"

# Not a process substitution: a failing `go list` must stop the run, not
# leave a shorter list.
list="$(go list -tags integration -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}} {{.Dir}}{{end}}' ./... | grep .)"
[ -n "$list" ] || die "go list found no package with tests"

dupes="$(awk '{ n = split($1, p, "/"); print p[n] }' <<<"$list" | sort | uniq -d | paste -sd' ' -)"
[ -z "$dupes" ] || die "packages whose test binaries would share a file name ($dupes): go test -c -o <dir>/ cannot build them together"

pkgs=()
while read -r pkg _; do pkgs+=("$pkg"); done <<<"$list"
echo "${#pkgs[@]} packages with tests"

bindir="$(mktemp -d)"
trap 'rm -rf "$bindir"' EXIT
t0=$SECONDS
go test -tags=integration -race -c -o "$bindir/" "${pkgs[@]}" \
  || die "building the test binaries failed"
echo "built ${#pkgs[@]} test binaries in parallel in $((SECONDS - t0))s ($(du -sh "$bindir" | cut -f1) on disk)"
df -h "$bindir" | tail -n 1

now() { perl -MTime::HiRes=time -e 'printf "%.3f", time'; }

: >"$log"
status=0
ran=0
while read -r pkg dir; do
  ran=$((ran + 1))
  bin="$bindir/${pkg##*/}.test"
  if [ ! -x "$bin" ]; then
    printf 'FAIL\t%s\t[no test binary at %s]\n' "$pkg" "$bin" | tee -a "$log"
    status=1
    continue
  fi
  start="$(now)"
  set +e
  # The flags `go test -v -count=1 -timeout <t> -run <pattern>` passes; stdin
  # is /dev/null so a test that read it cannot swallow this loop's list, and
  # `timeout` is the watchdog `go test` keeps past the binary's own timer.
  (cd "$dir" && timeout -s QUIT "$((minutes + 1))m" "$bin" -test.paniconexit0 \
    "-test.timeout=${minutes}m0s" -test.count=1 -test.v=true "-test.run=$pattern" </dev/null) 2>&1 | tee -a "$log"
  rc=${PIPESTATUS[0]}
  set -e
  elapsed="$(awk -v a="$start" -v b="$(now)" 'BEGIN { printf "%.3f", b - a }')"
  if [ "$rc" = 0 ]; then
    printf 'ok  \t%s\t%ss\n' "$pkg" "$elapsed" | tee -a "$log"
  else
    printf 'FAIL\t%s\t%ss\n' "$pkg" "$elapsed" | tee -a "$log"
    status=1
  fi
  # The next binary does not need this one's disk.
  rm -f "$bin"
done <<<"$list"

if [ "$ran" -ne "${#pkgs[@]}" ]; then
  printf 'FAIL\tran %s of %s packages\n' "$ran" "${#pkgs[@]}" | tee -a "$log"
  status=1
fi
exit "$status"
