#!/usr/bin/env bash
# Tests `scripts/mysql-integration-shard.sh collect` over made-up result
# folders: which attempt it reads for each shard, and what it refuses. Also
# `check-split` over made-up logs, and the split configurations the script
# refuses before any Go runs. Run from the repository root. No database and
# no Go: the workflow-lockstep job runs it on every CI run.
set -uo pipefail

real="$(cd "$(dirname "$0")" && pwd)/mysql-integration-shard.sh"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# The cases below are written for 3 shards. collect and check-split do not
# depend on how many there are, so they run against a copy of the script
# with SHARD_COUNT set to 3, whatever the real one is (5 since 2026-11-29).
# The copy must differ from the real script in that one line only.
script="$work/three-shards.sh"
sed 's/^SHARD_COUNT=[0-9]*$/SHARD_COUNT=3/' "$real" > "$script"
count="$(bash "$script" count)"
[ "$count" = 3 ] || { echo "could not make a 3-shard copy of $real (SHARD_COUNT is $count)" >&2; exit 1; }
changed="$(diff "$real" "$script" | grep -c '^[<>]' || true)"
case "$changed" in
  0 | 2) ;;
  *) echo "the 3-shard copy of $real differs in $changed lines, want the SHARD_COUNT line only" >&2; exit 1 ;;
esac
failed=0

# result <shard> <attempt> <outcome> <s3-ready> [version]: one uploaded result.
result() {
  local d="$work/in/mysql-it-${5:-8.0}-shard-$1-attempt-$2"
  mkdir -p "$d"
  printf '%s\n' "$3" > "$d/outcome"
  printf '%s\n' "$4" > "$d/s3-ready"
  printf 'log of shard %s attempt %s\n' "$1" "$2" > "$d/mysql-it.out"
}

fresh() {
  rm -rf "$work/in" "$work/log" "$work/out"
  mkdir -p "$work/in"
}

# expect <name> <want exit> <want ready> <want log lines, "|"-separated> [text the output must hold]
expect() {
  local name="$1" want_rc="$2" want_ready="$3" want_log="$4" want_text="${5:-}" out rc ready log
  out="$(GITHUB_OUTPUT="$work/out" bash "$script" collect "$work/in" 8.0 "$work/log" 2>&1)"
  rc=$?
  ready="$(sed -n 's/^ready=//p' "$work/out" 2>/dev/null | paste -sd, -)"
  log="$(paste -sd'|' - < "$work/log" 2>/dev/null)"
  if [ "$rc" != "$want_rc" ] || [ "$ready" != "$want_ready" ] || [ "$log" != "$want_log" ] \
    || { [ -n "$want_text" ] && ! grep -qF -- "$want_text" <<<"$out"; }; then
    echo "FAIL: $name"
    echo "  exit  got $rc, want $want_rc"
    echo "  ready got '$ready', want '$want_ready'"
    echo "  log   got '$log', want '$want_log'"
    [ -z "$want_text" ] || echo "  output must hold: $want_text"
    echo "$out" | sed 's/^/  | /'
    failed=1
  else
    echo "ok: $name"
  fi
}

all="log of shard 1 attempt 1|log of shard 2 attempt 1|log of shard 3 attempt 1"

fresh; result 1 1 success true; result 2 1 success true; result 3 1 success true
expect "every shard passed in attempt 1" 0 true "$all"

# The case of #2299: the rerun passed, and the older result must not be read.
fresh; result 1 1 success true; result 2 1 success true
result 3 1 skipped false; result 3 2 success true
expect "a shard skipped in attempt 1 and passed in attempt 2" 0 true \
  "log of shard 1 attempt 1|log of shard 2 attempt 1|log of shard 3 attempt 2" "shard 3 of 3: reading attempt 2"

fresh; result 1 1 failure true; result 1 2 success true
result 2 1 success true; result 3 1 success true
expect "only shard 1 ran again; the others keep attempt 1" 0 true \
  "log of shard 1 attempt 2|log of shard 2 attempt 1|log of shard 3 attempt 1"

fresh; result 1 1 success true; result 2 1 success true; result 3 1 skipped false
expect "a shard whose only result is skipped" 1 false "$all" "shard 3 of 3: tests ended 'skipped' (attempt 1)"

# The newest attempt decides, also when it is the worse one.
fresh; result 1 1 success true; result 2 1 success true
result 3 1 success true; result 3 2 failure true
expect "a shard that passed, then failed in a later attempt" 1 true \
  "log of shard 1 attempt 1|log of shard 2 attempt 1|log of shard 3 attempt 2" "tests ended 'failure' (attempt 2)"

fresh; result 1 1 success true; result 2 1 success true
result 3 9 skipped false; result 3 10 success true
expect "attempt 10 is newer than attempt 9" 0 true \
  "log of shard 1 attempt 1|log of shard 2 attempt 1|log of shard 3 attempt 10"

fresh; result 1 1 success true; result 2 1 success true
result 3 1 success false; result 3 2 success true
expect "the S3 store state comes from the attempt read (down, then up)" 0 true \
  "log of shard 1 attempt 1|log of shard 2 attempt 1|log of shard 3 attempt 2"

fresh; result 1 1 success true; result 2 1 success true
result 3 1 success true; result 3 2 success false
expect "the S3 store state comes from the attempt read (up, then down)" 0 false \
  "log of shard 1 attempt 1|log of shard 2 attempt 1|log of shard 3 attempt 2"

fresh; result 1 1 success true; result 3 1 success true
expect "a shard with no result" 1 false \
  "log of shard 1 attempt 1|log of shard 3 attempt 1" "shard 2 of 3 left no result"

fresh
expect "no result at all" 1 false "" "shard 1 of 3 left no result"

# download-artifact extracts a single matching artifact without its folder.
fresh; printf 'success\n' > "$work/in/outcome"; printf 'true\n' > "$work/in/s3-ready"
expect "one artifact in all, extracted flat" 1 "" "" "only one of 3 shards reported a result"

fresh; result 1 1 success true; result 2 1 success true; result 3 1 success true; result 4 1 success true
expect "a result for a shard past SHARD_COUNT" 1 true "$all" "found a result for shard 4"

fresh; result 1 1 success true; result 2 1 success true; result 3 1 success true
mkdir "$work/in/mysql-it-8.0-shard-3"; printf 'skipped\n' > "$work/in/mysql-it-8.0-shard-3/outcome"
expect "a folder named without an attempt" 1 true "$all" "unexpected result folder 'mysql-it-8.0-shard-3'"

fresh; result 1 1 success true; result 2 1 success true; result 3 1 success true
result 3 2 success true 8.4
expect "a result of another MySQL version" 1 true "$all" "unexpected result folder 'mysql-it-8.4-shard-3-attempt-2'"

fresh; result 1 1 success true; result 2 1 success true; result 3 1 success true
rm "$work/in/mysql-it-8.0-shard-2-attempt-1/outcome"
expect "a result without its outcome file" 1 false \
  "log of shard 1 attempt 1|log of shard 3 attempt 1" "shard 2 of 3: the result of attempt 1 has no outcome file"

fresh; result 1 1 success true; result 2 1 success true; result 3 1 success true
rm "$work/in/mysql-it-8.0-shard-2-attempt-1/s3-ready"
expect "a result without its S3 store state" 0 false "$all"

fresh; result 1 1 success true; result 2 1 success true; result 3 1 success true
rm "$work/in/mysql-it-8.0-shard-2-attempt-1/mysql-it.out"
expect "a result without its test log" 1 true \
  "log of shard 1 attempt 1|log of shard 3 attempt 1" "shard 2 of 3: the result of attempt 1 has no test log"

# The split configuration of the cases below replaces the real one in a copy
# of the 3-shard script: the real one names shards past 3.
# variant <rest entries, space-separated> <parts...>: writes that copy to
# $work/variant.sh, with SPLIT_REST and SPLIT_PARTS as given.
variant() {
  local rest="$1" entry parts="" rests=""
  shift
  for entry in "$@"; do parts="$parts  '$entry'"$'\n'; done
  for entry in $rest; do rests="$rests  '$entry'"$'\n'; done
  awk -v parts="$parts" -v rests="$rests" '
    /^SPLIT_PARTS=\($/ { print; printf "%s", parts; skip = 1; next }
    /^SPLIT_REST=\($/ { print; printf "%s", rests; skip = 1; next }
    skip && /^\)$/ { skip = 0 }
    skip { next }
    { print }
  ' "$script" > "$work/variant.sh"
}

# check-split over made-up logs: every listed test of each split package must
# have started exactly once, between the begin and end marks of one of that
# package's parts. Two packages, as in ci.yml: consoleapp in three parts and
# internal/console in two. Both hold a TestShared, as two real packages can.
mark="mysql-integration-shard: split"
variant 'consoleapp:3 internal/console:2' 'consoleapp:1:^TestA' 'consoleapp:2:^TestB' 'internal/console:1:^TestIntegration'
cp "$work/variant.sh" "$work/split.sh"

# split_log <file> <lines...>: a log, one argument per line.
split_log() {
  local f="$1"
  shift
  printf '%s\n' "$@" > "$f"
}

# expect_split <name> <want exit> <text the output must hold> [more texts]
expect_split() {
  local name="$1" want_rc="$2" out rc text bad=0
  shift 2
  out="$(bash "$work/split.sh" check-split "$work/split.log" 2>&1)"
  rc=$?
  [ "$rc" = "$want_rc" ] || bad=1
  for text in "$@"; do
    grep -qF -- "$text" <<<"$out" || bad=1
  done
  if [ "$bad" != 0 ]; then
    echo "FAIL: $name"
    echo "  exit got $rc, want $want_rc; output must hold: $*"
    echo "$out" | sed 's/^/  | /'
    failed=1
  else
    echo "ok: $name"
  fi
}

app=("$mark list consoleapp TestA" "$mark list consoleapp TestB" "$mark list consoleapp TestC" "$mark list consoleapp TestShared")
con=("$mark list internal/console TestIntegrationX" "$mark list internal/console TestShared")
# Each internal/console part once, as shards 1 and 2 of the variant run them.
con_ok=("${con[@]}" "$mark begin internal/console -test.run=(?:^TestIntegration)" "=== RUN   TestIntegrationX" "" "$mark end internal/console"
  "${con[@]}" "$mark begin internal/console -test.skip=(?:^TestIntegration)" "=== RUN   TestShared" "" "$mark end internal/console")

split_log "$work/split.log" "${app[@]}" \
  "$mark begin consoleapp -test.run=(?:^TestA)" "=== RUN   TestA" "$mark end consoleapp" \
  "${app[@]}" "$mark begin consoleapp -test.run=(?:^TestB)" "=== RUN   TestB" "$mark end consoleapp" \
  "${app[@]}" "$mark begin consoleapp -test.skip=(?:^TestA)|(?:^TestB)" "=== RUN   TestC" "=== RUN   TestShared" "$mark end consoleapp" \
  "${con_ok[@]}"
expect_split "two split packages, each test once" 0 \
  "each of the 4 tests of consoleapp ran exactly once" "each of the 2 tests of internal/console ran exactly once"

split_log "$work/split.log" "${app[@]}" \
  "$mark begin consoleapp -test.run=^TestA" "=== RUN   TestA" "=== RUN   TestB" "$mark end consoleapp" \
  "$mark begin consoleapp -test.run=^TestB" "=== RUN   TestB" "$mark end consoleapp" \
  "$mark begin consoleapp -test.skip=x" "=== RUN   TestC" "=== RUN   TestShared" "$mark end consoleapp" \
  "${con_ok[@]}"
expect_split "a test two parts ran" 1 "consoleapp TestB ran 2 times across the shards, want 1" \
  "each of the 2 tests of internal/console ran exactly once"

split_log "$work/split.log" "${app[@]}" \
  "$mark begin consoleapp -test.run=^TestA" "=== RUN   TestA" "$mark end consoleapp" \
  "$mark begin consoleapp -test.skip=x" "=== RUN   TestC" "=== RUN   TestShared" "$mark end consoleapp" \
  "${con_ok[@]}"
expect_split "a test no part ran" 1 "consoleapp TestB ran 0 times across the shards, want 1"

split_log "$work/split.log" "${app[@]}" \
  "$mark begin consoleapp -test.run=^TestA" "=== RUN   TestA" "=== RUN   TestC" "=== RUN   TestShared" "$mark end consoleapp" \
  "=== RUN   TestB" "${con_ok[@]}"
expect_split "a run line outside every part does not count" 1 "consoleapp TestB ran 0 times"

split_log "$work/split.log" "${app[@]}" \
  "$mark begin consoleapp -test.run=^TestA" "=== RUN   TestA" "=== RUN   TestA/sub" "=== RUN   TestB" "$mark end consoleapp" \
  "$mark begin consoleapp -test.skip=x" "unfinished output=== RUN   TestC" "=== RUN   TestShared" "$mark end consoleapp" \
  "${con_ok[@]}"
expect_split "subtests do not count; a name after unfinished output does" 0 "each of the 4 tests of consoleapp"

split_log "$work/split.log" "$mark begin consoleapp -test.run=^TestA" "=== RUN   TestA" "$mark end consoleapp" "${con_ok[@]}"
expect_split "a log no shard listed consoleapp's tests in" 1 "no shard listed the tests of consoleapp"

# The same name in the other package does not stand in for a missing run:
# internal/console's TestShared never ran, consoleapp's did.
split_log "$work/split.log" "${app[@]}" \
  "$mark begin consoleapp -test.run=^TestA" "=== RUN   TestA" "$mark end consoleapp" \
  "$mark begin consoleapp -test.run=^TestB" "=== RUN   TestB" "$mark end consoleapp" \
  "$mark begin consoleapp -test.skip=x" "=== RUN   TestC" "=== RUN   TestShared" "$mark end consoleapp" \
  "${con[@]}" "$mark begin internal/console -test.run=(?:^TestIntegration)" "=== RUN   TestIntegrationX" "$mark end internal/console"
expect_split "an internal/console test no part ran, under a name consoleapp also has" 1 \
  "internal/console TestShared ran 0 times across the shards, want 1" "each of the 4 tests of consoleapp ran exactly once"

# ... nor does a run of it inside the other package's part.
split_log "$work/split.log" "${app[@]}" \
  "$mark begin consoleapp -test.run=^TestA" "=== RUN   TestA" "$mark end consoleapp" \
  "$mark begin consoleapp -test.run=^TestB" "=== RUN   TestB" "$mark end consoleapp" \
  "$mark begin consoleapp -test.skip=x" "=== RUN   TestC" "=== RUN   TestShared" "=== RUN   TestIntegrationX" "$mark end consoleapp" \
  "${con[@]}" "$mark begin internal/console -test.skip=(?:^TestIntegration)" "=== RUN   TestShared" "$mark end internal/console"
expect_split "an internal/console test that ran only inside consoleapp's part" 1 \
  "internal/console TestIntegrationX ran 0 times across the shards, want 1"

split_log "$work/split.log" "${app[@]}" \
  "$mark begin consoleapp -test.run=^TestA" "=== RUN   TestA" "$mark end consoleapp" \
  "$mark begin consoleapp -test.run=^TestB" "=== RUN   TestB" "$mark end consoleapp" \
  "$mark begin consoleapp -test.skip=x" "=== RUN   TestC" "=== RUN   TestShared" "$mark end consoleapp" \
  "${con_ok[@]}" "$mark begin internal/console -test.run=(?:^TestIntegration)" "=== RUN   TestIntegrationX" "$mark end internal/console"
expect_split "an internal/console test two parts ran" 1 \
  "internal/console TestIntegrationX ran 2 times across the shards, want 1"

split_log "$work/split.log" "${app[@]}" \
  "$mark begin consoleapp -test.run=^TestA" "=== RUN   TestA" "$mark end consoleapp" \
  "$mark begin consoleapp -test.run=^TestB" "=== RUN   TestB" "$mark end consoleapp" \
  "$mark begin consoleapp -test.skip=x" "=== RUN   TestC" "=== RUN   TestShared" "$mark end consoleapp"
expect_split "a log with no part of internal/console" 1 "no shard listed the tests of internal/console"

# The split configuration is refused before any Go runs. Each case runs a
# copy of the script whose SPLIT_PARTS and SPLIT_REST are replaced.
# expect_refused <name> <text the refusal must hold>
expect_refused() {
  local name="$1" want_text="$2" out rc
  out="$(bash "$work/variant.sh" list 1 2>&1)"
  rc=$?
  if [ "$rc" = 0 ] || ! grep -qF -- "$want_text" <<<"$out"; then
    echo "FAIL: $name"
    echo "  exit got $rc, want non-zero; output must hold: $want_text"
    echo "$out" | sed 's/^/  | /'
    failed=1
  else
    echo "ok: $name"
  fi
}

variant 'consoleapp:3'
expect_refused "no part at all" "SPLIT_PARTS is empty"
variant '' 'consoleapp:1:^TestA'
expect_refused "no rest at all" "SPLIT_REST is empty"
variant 'consoleapp:3' 'consoleapp:1:'
expect_refused "an empty pattern" "has an empty pattern, which matches every test"
variant 'consoleapp:3' 'consoleapp:1:^TestA/sub'
expect_refused "a pattern with a slash" "must not contain '/'"
variant 'consoleapp:3' 'consoleapp:^TestA'
expect_refused "an entry without a shard" "is not <package>:<shard>:<pattern>"
variant 'consoleapp:3' '1:^TestA'
expect_refused "an entry without a package" "is not <package>:<shard>:<pattern>"
variant 'consoleapp:3' 'consoleapp:x:^TestA'
expect_refused "a shard that is not a number" "the shard must be a number"
variant 'consoleapp:3' 'consoleapp:01:^TestA'
expect_refused "a shard with a leading zero" "write the shard without a leading zero"
variant 'consoleapp:03' 'consoleapp:1:^TestA'
expect_refused "a rest shard with a leading zero" "write the shard without a leading zero"
variant 'consoleapp:3' 'consoleapp:4:^TestA'
expect_refused "a part past SHARD_COUNT" "shard 4 is not from 1 to 3"
variant 'consoleapp:0' 'consoleapp:1:^TestA'
expect_refused "a rest shard of 0" "shard 0 is not from 1 to 3"
variant 'consoleapp' 'consoleapp:1:^TestA'
expect_refused "a rest entry without a shard" "SPLIT_REST entry 'consoleapp' is not <package>:<shard>"
variant 'consoleapp:3:x' 'consoleapp:1:^TestA'
expect_refused "a rest entry with a pattern" "SPLIT_REST entry 'consoleapp:3:x' is not <package>:<shard>"
variant 'consoleapp:3' 'consoleapp:1:^TestA' 'consoleapp:1:^TestB'
expect_refused "two parts in one shard" "shard 1 runs two parts of consoleapp"
variant 'consoleapp:3' 'consoleapp:1:^TestA' 'consoleapp:3:^TestB'
expect_refused "a part in the rest shard" "shard 3 runs two parts of consoleapp"
variant 'consoleapp:3' 'consoleapp:1:^TestA'
sed -i.bak 's|^    2) echo "|    2) echo "consoleapp |' "$work/variant.sh"
expect_refused "the split package named in shard_list" "shard 2 names the split package consoleapp"
# Every rule holds for each split package, not only the first.
variant 'consoleapp:3 internal/console:2' 'consoleapp:1:^TestA' 'internal/console:1:^TestB' 'internal/console:1:^TestC'
expect_refused "two parts of the second package in one shard" "shard 1 runs two parts of internal/console"
variant 'consoleapp:3 internal/console:2' 'consoleapp:1:^TestA' 'internal/console:2:^TestB'
expect_refused "a part of the second package in its rest shard" "shard 2 runs two parts of internal/console"
variant 'consoleapp:3 internal/console:2' 'consoleapp:1:^TestA' 'internal/console:1:'
expect_refused "an empty pattern of the second package" "has an empty pattern, which matches every test"
variant 'consoleapp:3 internal/console:2' 'consoleapp:1:^TestA' 'internal/console:1:^TestB/sub'
expect_refused "a slash in a pattern of the second package" "must not contain '/'"
variant 'consoleapp:3 internal/console:2' 'consoleapp:1:^TestA'
expect_refused "a split package with no part" "SPLIT_PARTS names no part of internal/console"
variant 'consoleapp:3' 'consoleapp:1:^TestA' 'internal/console:1:^TestB'
expect_refused "a part of a package SPLIT_REST does not name" "names internal/console, which SPLIT_REST does not"
variant 'consoleapp:3 consoleapp:2' 'consoleapp:1:^TestA'
expect_refused "a package with two rests" "SPLIT_REST names consoleapp twice"
variant 'consoleapp:3 internal/console:2' 'consoleapp:1:^TestA' 'internal/console:1:^TestB'
sed -i.bak 's|^    2) echo "|    2) echo "internal/console |' "$work/variant.sh"
expect_refused "the second split package named in shard_list" "shard 2 names the split package internal/console"

if [ "$failed" != 0 ]; then
  echo "test-mysql-integration-collect: some cases failed" >&2
  exit 1
fi
echo "test-mysql-integration-collect: all cases passed"
