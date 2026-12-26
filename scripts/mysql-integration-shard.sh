#!/usr/bin/env bash
# Runs one shard of the MySQL integration tests (the `integration-shard` job in
# .github/workflows/ci.yml). Run from the repository root.
#
#   scripts/mysql-integration-shard.sh count            -> number of shards
#   scripts/mysql-integration-shard.sh list <shard>     -> that shard's packages
#   scripts/mysql-integration-shard.sh run <shard> <log> -> build and run them
#   scripts/mysql-integration-shard.sh check-split <log> -> over every shard's
#       log together: each test of each split package ran exactly once
#   scripts/mysql-integration-shard.sh collect <dir> <mysql> <log> -> what the
#       `integration` job does with the results its shards uploaded: one
#       result per shard, the newest attempt's, into one log
#
# Which packages: only those with integration-tagged test files, found by
# asking `go list` which packages see more test files under -tags integration.
# A package without any runs in the `unit` job (also with -race) and nowhere
# here: running it again under the integration tag only cost time.
#
# Which shard: shards 1..N-1 name their packages below, balanced on measured
# run times. The LAST shard has no list: it takes every integration package
# the others do not name, so a new package always runs somewhere. A named
# package that has no integration tests any more (renamed, moved, tests
# deleted) stops the run instead of quietly running nothing.
#
# Three packages run in more than one shard, split by test name: see
# SPLIT_PARTS below.
#
# How: every test binary of the shard is compiled first, in parallel
# (`go test -c`), then the binaries run ONE AT A TIME from their package
# directory, as `go test -p 1` would. They must not overlap: the packages
# share one MySQL server and its binlog, and the binlog tests count exact
# events. Each package ends with the same `ok`/`FAIL` line `go test` prints.
set -euo pipefail
# A failing `go list` inside $(...) must stop the script too, not shorten a
# list. bash 4.4+ (the CI runners); macOS's bash 3.2 lacks the option and
# runs without it, which only matters for a local `list`.
shopt -s inherit_errexit 2>/dev/null || true

SHARD_COUNT=5

# Five shards since 2026-11-29. With three, shards 1 and 3 took 24 to 27
# minutes and set the length of every CI run. Seconds of tests per shard in
# main's integration (8.0) run 46077408304 (2026-11-27), with this placement:
# about 820 / 940 / 640 / 615 / 620.
#   1: internal/console alone was 712 s;
#   2: what needs the GTID source (consoleapp's Flashback part, 632 s);
#   3: consoleapp's SQLCompare A-D part (458 s), test/e2e, internal/verify;
#   4: internal/reconstruct (453 s) and the next three largest;
#   5: every other package (about 250 s of small ones) and the rest of
#      consoleapp (370 s), with mydumper.
# Keep the catch-all shard the one with many small packages.
#
# internal/console then grew to 806-878 s of the 900 a package gets (main's
# runs of 2026-12-05, all three versions), so it runs in two parts since
# then (SPLIT_PARTS): its TestIntegration tests (412-458 s) in shard 1, the
# rest of it (378-418 s) in shard 4 (in shard 3 since #3793, see SPLIT_PARTS). internal/readrouter, internal/oracle and
# internal/pgshim (142-204 s) moved from shard 4 to shard 1 to make room.
# Seconds of tests per shard in the first run with this placement (run
# 47582278809, 8.0 / 8.4 / 9.7):
#   1: 607 / 745 / 716    2: 1002 / 1068 / 943    3: 834 / 891 / 864
#   4: 708 / 859 / 969    5: 928 / 885 / 809
# internal/console's parts took 392 / 453 / 438 s (shard 1) and
# 346 / 383 / 418 s (shard 4). Shard 4 swings with internal/reconstruct,
# which took 344 to 602 s between runs that week (551 s on 9.7 there). No
# sixth shard: the shards of main's runs already waited up to 7.5 minutes
# for a runner, and three more jobs would wait in the same queue.
#
# A split package is named in no shard here: SPLIT_PARTS and SPLIT_REST
# below decide where it runs.
shard_list() {
  case "$1" in
    1) echo "internal/cli internal/cascade internal/doctor internal/metadata internal/readrouter internal/oracle internal/pgshim" ;;
    2) echo "internal/streamrun cmd/bintrail-mcp internal/icebergexport internal/shim" ;;
    3) echo "test/e2e internal/verify" ;;
    4) echo "" ;;
    *) echo "" ;;
  esac
}

# A package too long for one run is split by test name. Each entry of
# SPLIT_PARTS is "<package>:<shard>:<pattern>": that shard runs the tests of
# the package whose name matches the pattern (-test.run). Each entry of
# SPLIT_REST is "<package>:<shard>": that shard runs every other test of the
# package (-test.skip with all its patterns joined). Every split package has
# exactly one SPLIT_REST entry and at least one part. Each part is its own
# run of the binary, with its own time limit (15 minutes, see run_shard).
#
# consoleapp alone reached 550 s of the 600 s a package gets (#2132), most of
# it tests that start one worker process per SQL statement. In two parts, the
# SQLCompare and Flashback tests together reached 588 s on their own (#2820),
# so it was split in three. Measured on 2026-11-14 (8.0): SQLCompare 394 s,
# Flashback 192 s, the rest 368 s. Keep each part under about 300 s. SQLCompare reached
# 543 s in main's run of the same day, and one more test of its own took it
# past the 600 s (#2849), so it runs in two parts: the tests whose name goes
# on with A to D (about 300 s in that run), and the others with the bare
# TestIntegrationSQLCompare (about 250 s), which run in the Flashback part
# (about 440 s together): a shard runs one part of the package.
#
# The rest of consoleapp then grew to 803-878 s of its 900 (main's two runs of
# 2026-12-23), and the ST_Distance_Sphere test (#3713, 44 s) took it past them.
# The spatial tests, about 210 s of it, run in shard 1 since then. They need
# nothing but the MySQL every shard has: they download DuckDB's extension.
# The binary-to-text test (#3741, 171 s on 8.0 over a rest of 784-795 s) runs
# with them for the same reason: that part took 259 s before it.
#
# Two parts were back near the 900 s on 2026-12-25 (main's runs 51741322902
# and 51747066074, all three versions): the rest took 787-824 s and the
# Flashback part 796-823 s. The day before, on a runner about a tenth slower
# all through, the rest ran out of its 900 s with no test failing (#3793). A
# fifth part, in shard 4, takes about 225 s from the rest (the PlainPort
# tests, 138 s in three tests, and the Update tests, 86 s) and about 260 s
# from the Flashback part (the SQLCompare tests whose name goes on with T to
# Z). That leaves about 590 s in the rest, 535 s in the Flashback part and
# 485 s in the new one. None of the moved tests needs the GTID source or
# mydumper. The time of a part is the sum of its top-level tests in the log
# (`--- PASS: TestName (12.34s)`): they run one after another.
#
# The rest was back at 849 s of its 900 on 2026-12-26 (main's run of a8481f9,
# 9.7), and the tests of #3851 took it past them with no test failing. What
# needs neither mydumper nor the rest's company left it, by the seconds of
# that run: the Copy, Router, Forwarded, Schemas and Terminal tests (155 s)
# to the part in shard 4; the capture-only tests of #3851 (CaptureBetween,
# CaptureRestart, about 85 s and as much again for their GTID cases) to the
# Flashback part, where the GTID source lets those cases run; the Boot,
# Monitor and Start tests (43 s) and the two admin login tests (42 s) to the
# spatial part. That leaves about 610 s
# in the rest before the #3851 tests that run mydumper (about 110 s). A test
# that runs mydumper must stay in the rest: anywhere else it skips. So a test
# of the rest must not be named TestIntegrationUpdate..., Copy... and so on.
#
# Flashback stays in shard 2: two of its tests need the GTID source, which
# ci.yml starts only in shard 2 (with internal/streamrun). The rest of
# consoleapp stays in shard 5, where ci.yml installs mydumper.
#
# internal/console: see the note above shard_list. Its two parts need no
# server of their own, so they can move freely. Its rest (389-494 s) moved
# from shard 4 to shard 3 with #3793, to make room for consoleapp's fifth
# part beside internal/reconstruct, which took 434 to 799 s that day. Shard 3
# was the shortest (787-890 s of tests). Seconds of tests per shard expected
# with this placement, from those two runs:
#   1: 1119-1447   2: 910-1010   3: 1180-1380   4: 920-1285   5: 880-945
#
# internal/reconstruct ran whole in shard 4 until #3818. It took 434 to 811 s
# of its 900 between runs of 2026-12-25 (811 s on 8.0 in run 51762716087),
# every test about twice as slow in the slow runs as in the fast ones, so a
# slower runner would have turned a run red with no test failing, as with
# consoleapp in #3793. It runs in two parts since then. Seconds per part in
# the two slowest runs measured (811 s on 8.0, 799 s on 8.4 in run
# 51747066074): the TestPG, TestStage and TestFind tests 388 and 399 s, the
# rest 421 and 398 s. The rest stays in shard 4; the named tests run in
# shard 5, the shortest (880-945 s of tests before them). Neither part needs
# more than the MySQL and the S3 store every shard has.
#
# Patterns of one package that do not overlap, used both ways, cannot leave a
# test out or run it twice as long as none has a "/" (with one, -test.run and
# -test.skip stop being opposites). Two checks do not take that on trust:
#   - before running, each part must hold at least one test, the rest too,
#     and no test may match two patterns of its package (split_guard), so a
#     pattern that stopped matching anything does not quietly move its tests
#     elsewhere;
#   - after every shard ran, the `integration` job reads their logs together
#     and fails unless each test each binary lists ran exactly once, inside
#     a run of its own package (check-split).
SPLIT_PARTS=(
  'consoleapp:3:^TestIntegrationSQLCompare[A-D]'
  'consoleapp:2:^TestIntegration(Flashback|SQLCompare($|[E-S])|CaptureBetween|CaptureRestart)'
  'consoleapp:1:^Test(Integration(Spatial|DistanceSphere|BinaryToText|Boot|Monitor|Start)|Admin(NotLockedOut|LoginEndToEnd))'
  'consoleapp:4:^TestIntegration(PlainPort|Update|SQLCompare[T-Z]|Copy|Router|Forwarded|Schemas|Terminal)'
  'internal/console:1:^TestIntegration'
  'internal/reconstruct:5:^Test(PG|Stage|Find)'
)
SPLIT_REST=(
  'consoleapp:5'
  'internal/console:3'
  'internal/reconstruct:4'
)

# What check-split reads in the logs. Every line names the package after the
# word (list, begin, end): two split packages can hold tests of the same
# name. scripts/pg-console-tests.sh reads the begin and end lines too, by
# their start: keep "<SPLIT_MARK> begin " and "<SPLIT_MARK> end" first. It
# reads every split package's parts that way, internal/console's too: a test
# there that skipped for want of a PostgreSQL would run in no job (the
# PostgreSQL job runs consoleapp only), and that check names it.
SPLIT_MARK="mysql-integration-shard: split"

now() { perl -MTime::HiRes=time -e 'printf "%.3f", time'; }

die() {
  echo "mysql-integration-shard: $*" >&2
  exit 1
}

check_shard() {
  case "$1" in
    '' | *[!0-9]*) die "shard must be a number from 1 to $SHARD_COUNT, got '$1'" ;;
  esac
  [ "$1" -ge 1 ] && [ "$1" -le "$SHARD_COUNT" ] \
    || die "shard must be from 1 to $SHARD_COUNT, got $1 (the ci.yml matrix and SHARD_COUNT must agree)"
}

# Import paths of every package with integration-tagged test files.
integration_packages() {
  local fmt='{{.ImportPath}} {{join .TestGoFiles ","}} {{join .XTestGoFiles ","}}'
  local plain tagged
  plain="$(go list -f "$fmt" ./... | sort)"
  tagged="$(go list -tags integration -f "$fmt" ./... | sort)"
  comm -13 <(printf '%s\n' "$plain") <(printf '%s\n' "$tagged") | awk '{print $1}'
}

# split_packages: each split package once, as SPLIT_REST names them.
split_packages() {
  local entry
  for entry in ${SPLIT_REST[@]+"${SPLIT_REST[@]}"}; do
    printf '%s\n' "${entry%%:*}"
  done
}

# split_rest_shard <package>: the shard that runs the rest of that package.
# Returns 1 when the package is not split.
split_rest_shard() {
  local entry
  for entry in ${SPLIT_REST[@]+"${SPLIT_REST[@]}"}; do
    if [ "${entry%%:*}" = "$1" ]; then
      printf '%s\n' "${entry#*:}"
      return 0
    fi
  done
  return 1
}

# split_parts <package>: "<shard>:<pattern>" for each part of that package.
split_parts() {
  local entry
  for entry in ${SPLIT_PARTS[@]+"${SPLIT_PARTS[@]}"}; do
    if [ "${entry%%:*}" = "$1" ]; then
      printf '%s\n' "${entry#*:}"
    fi
  done
}

# split_pattern <package> <shard>: the pattern of the part of that package
# the shard runs with -test.run. Returns 1 when the shard runs no such part.
split_pattern() {
  local part
  while IFS= read -r part; do
    if [ -n "$part" ] && [ "${part%%:*}" = "$2" ]; then
      printf '%s\n' "${part#*:}"
      return 0
    fi
  done <<<"$(split_parts "$1")"
  return 1
}

# split_skip <package>: every pattern of that package in one, for the rest's
# -test.skip. Each is wrapped in (?:...) so a flag such as (?i) at the start
# of one cannot reach the next.
split_skip() {
  local part out=""
  while IFS= read -r part; do
    [ -n "$part" ] || continue
    out="$out${out:+|}(?:${part#*:})"
  done <<<"$(split_parts "$1")"
  printf '%s\n' "$out"
}

# split_runs_in <package> <shard>: whether that shard runs a part of it.
split_runs_in() {
  [ "$2" = "$(split_rest_shard "$1")" ] || split_pattern "$1" "$2" >/dev/null
}

# split_check_shard <entry> <shard>: the shard of a SPLIT_PARTS or SPLIT_REST
# entry is one of the shards.
split_check_shard() {
  case "$2" in
    '' | *[!0-9]*) die "split entry '$1': the shard must be a number" ;;
    # Shards are matched as text ("01" is not shard 1), so only one
    # spelling of each number is accepted.
    0?*) die "split entry '$1': write the shard without a leading zero" ;;
  esac
  [ "$2" -ge 1 ] && [ "$2" -le "$SHARD_COUNT" ] \
    || die "split entry '$1': shard $2 is not from 1 to $SHARD_COUNT"
}

# Refuses a split configuration that cannot add up to its packages, before
# any Go runs: what can be told without the test binaries.
split_config_guard() {
  local entry pkg rest shard pattern part i pkgs=" " seen
  [ "${#SPLIT_REST[@]}" -gt 0 ] || die "SPLIT_REST is empty: name the shard that runs the rest of each split package"
  [ "${#SPLIT_PARTS[@]}" -gt 0 ] || die "SPLIT_PARTS is empty: name at least one part, or stop splitting $(split_packages | paste -sd' ' -)"
  for entry in "${SPLIT_REST[@]}"; do
    case "$entry" in
      *:*:*) die "SPLIT_REST entry '$entry' is not <package>:<shard>" ;;
      ?*:*) ;;
      *) die "SPLIT_REST entry '$entry' is not <package>:<shard>" ;;
    esac
    pkg="${entry%%:*}"
    case "$pkg" in
      *[[:space:]]*) die "SPLIT_REST entry '$entry': a package name has no spaces" ;;
    esac
    case "$pkgs" in
      *" $pkg "*) die "SPLIT_REST names $pkg twice: a split package has one rest" ;;
    esac
    pkgs="$pkgs$pkg "
    split_check_shard "$entry" "${entry#*:}"
  done
  for entry in "${SPLIT_PARTS[@]}"; do
    case "$entry" in
      ?*:*:*) ;;
      *) die "SPLIT_PARTS entry '$entry' is not <package>:<shard>:<pattern>" ;;
    esac
    pkg="${entry%%:*}"
    case "$pkgs" in
      *" $pkg "*) ;;
      *) die "SPLIT_PARTS entry '$entry' names $pkg, which SPLIT_REST does not: every split package needs the shard that runs its rest" ;;
    esac
  done
  for pkg in $pkgs; do
    seen=" $(split_rest_shard "$pkg") "
    part=0
    while IFS= read -r rest; do
      [ -n "$rest" ] || continue
      part=$((part + 1))
      entry="$pkg:$rest"
      shard="${rest%%:*}"
      pattern="${rest#*:}"
      split_check_shard "$entry" "$shard"
      case "$seen" in
        *" $shard "*) die "shard $shard runs two parts of $pkg (SPLIT_PARTS, SPLIT_REST); a shard runs a package once" ;;
      esac
      seen="$seen$shard "
      [ -n "$pattern" ] || die "SPLIT_PARTS entry '$entry' has an empty pattern, which matches every test"
      case "$pattern" in
        */*) die "SPLIT_PARTS pattern '$pattern' must not contain '/': with one, -test.run and -test.skip are not opposites" ;;
      esac
    done <<<"$(split_parts "$pkg")"
    [ "$part" -gt 0 ] || die "SPLIT_PARTS names no part of $pkg: name at least one, or take it out of SPLIT_REST"
    for ((i = 1; i < SHARD_COUNT; i++)); do
      case " $(shard_list "$i") " in
        *" $pkg "*) die "shard $i names the split package $pkg in shard_list; SPLIT_PARTS and SPLIT_REST decide where it runs" ;;
      esac
    done
  done
}

shard_packages() {
  local shard="$1" module all named="" pkg i seen=" "
  split_config_guard
  module="$(go list -m)"
  all="$(integration_packages)"
  [ -n "$all" ] || die "go list found no package with integration tests"
  # The split packages count as named, so the catch-all shard does not take
  # them whole.
  for pkg in $(split_packages); do
    grep -qxF "$module/$pkg" <<<"$all" \
      || die "the split package $pkg has no integration tests; update SPLIT_PARTS and SPLIT_REST"
    named="$named$module/$pkg"$'\n'
  done

  for ((i = 1; i < SHARD_COUNT; i++)); do
    for pkg in $(shard_list "$i"); do
      grep -qxF "$module/$pkg" <<<"$all" \
        || die "shard $i names $pkg, which has no integration tests; update shard_list"
      case "$seen" in *" $pkg "*) die "$pkg is named in two shards" ;; esac
      seen="$seen$pkg "
      named="$named$module/$pkg"$'\n'
    done
  done

  if [ "$shard" -lt "$SHARD_COUNT" ]; then
    for pkg in $(shard_list "$shard"); do echo "$module/$pkg"; done
  else
    comm -23 <(printf '%s\n' "$all" | sort) <(printf '%s' "$named" | sort)
  fi
  # This shard's part of each split package that runs one here.
  for pkg in $(split_packages); do
    if split_runs_in "$pkg" "$shard"; then
      echo "$module/$pkg"
    fi
  done
}

# The tests, examples and fuzz targets a test binary holds whose name matches
# a pattern, one per line. Run from the package directory, as the tests are.
list_tests() {
  local dir="$1" bin="$2" pattern="$3" out
  out="$(cd "$dir" && "$bin" -test.list "$pattern" </dev/null)" \
    || die "listing the tests of $bin failed"
  grep -E '^(Test|Example|Fuzz)' <<<"$out" || true
}

# split_guard <package> <dir> <bin>: refuses a split of that package that is
# not one, over its test binary: a part with no test in it, a test two of its
# patterns match, or no test left for the rest. Every shard that runs a part
# checks every part of the package, so each refuses the same way.
split_guard() {
  local pkg="$1" dir="$2" bin="$3" all part shard pattern names matched="" n twice rest
  all="$(list_tests "$dir" "$bin" '.*' | wc -l | tr -d ' ')"
  while IFS= read -r part; do
    [ -n "$part" ] || continue
    shard="${part%%:*}"
    pattern="${part#*:}"
    names="$(list_tests "$dir" "$bin" "$pattern")"
    n="$(printf '%s' "$names" | grep -c . || true)"
    [ "$n" -gt 0 ] \
      || die "SPLIT_PARTS pattern '$pattern' (shard $shard) matches none of the $all tests of $pkg: its shard would run nothing"
    echo "$pkg: shard $shard runs $n of $all tests ($pattern)"
    matched="$matched$names"$'\n'
  done <<<"$(split_parts "$pkg")"
  twice="$(printf '%s' "$matched" | grep . | sort | uniq -d | head -n 5 | paste -sd' ' -)"
  [ -z "$twice" ] \
    || die "two SPLIT_PARTS patterns match the same tests of $pkg ($twice): each would run twice"
  rest="$(list_tests "$dir" "$bin" '.*' | grep -cvxF -f <(printf '%s' "$matched" | grep .) || true)"
  [ "$rest" -gt 0 ] \
    || die "the SPLIT_PARTS patterns match all $all tests of $pkg: shard $(split_rest_shard "$pkg") would run nothing"
  echo "$pkg: shard $(split_rest_shard "$pkg") runs the other $rest"
}

# check-split: over the logs of every shard, concatenated. For each split
# package, each test its binary lists must have started exactly once, inside
# one of that package's runs: a test of the same name in another split
# package does not count for it.
check_split() {
  local log="$1" pkg listed ran name n bad=0 pkgbad total
  [ -f "$log" ] || die "check-split: no log at $log"
  [ "${#SPLIT_REST[@]}" -gt 0 ] || die "check-split: SPLIT_REST names no split package"
  while IFS= read -r pkg; do
    total=0
    listed="$(awk -v mark="$SPLIT_MARK list $pkg " 'index($0, mark) == 1 { print substr($0, length(mark) + 1) }' "$log" | sort -u)"
    [ -n "$listed" ] || die "check-split: no shard listed the tests of $pkg"
    # Top-level tests only (no "/"), between the begin and end marks of one
    # of the package's parts. The name may follow other output on its line:
    # a test that left a line unfinished does not hide the next one.
    ran="$(awk -v begin="$SPLIT_MARK begin " -v end="$SPLIT_MARK end" -v pkg="$pkg" '
      index($0, begin) == 1 { split(substr($0, length(begin) + 1), f, " "); inside = (f[1] == pkg); next }
      index($0, end) == 1 { inside = 0; next }
      inside && match($0, /=== RUN   [^ \/]+$/) { print substr($0, RSTART + 10) }
    ' "$log" | sort | uniq -c | awk '{ print $2 " " $1 }')"
    pkgbad=0
    while IFS= read -r name; do
      total=$((total + 1))
      n="$(awk -v t="$name" '$1 == t { print $2 }' <<<"$ran")"
      if [ "${n:-0}" != 1 ]; then
        echo "check-split: $pkg $name ran ${n:-0} times across the shards, want 1" >&2
        pkgbad=1
        bad=1
      fi
    done <<<"$listed"
    if [ "$pkgbad" = 0 ]; then
      echo "check-split: each of the $total tests of $pkg ran exactly once"
    fi
  done <<<"$(split_packages)"
  [ "$bad" = 0 ] || die "check-split: the parts of a split package do not add up to the package (SPLIT_PARTS, SPLIT_REST)"
}

# collect: reads the results the shards of one MySQL version uploaded, as
# download-artifact left them under <dir>, one folder per shard and attempt:
#
#   <dir>/mysql-it-<mysql>-shard-<shard>-attempt-<attempt>/{outcome,s3-ready,mysql-it.out}
#
# For each shard it takes the HIGHEST attempt and ignores the older ones.
# "Re-run failed jobs" runs a failed shard again under a new attempt number
# and leaves the shards that passed alone, so the newest result of each shard
# can come from a different attempt. Before the attempt was in the name, a
# rerun shard uploaded under the name it had already used and the download
# kept the upload with the higher artifact ID, which is not always the later
# one: a rerun that passed was read as the failure it replaced (#2299).
#
# Writes every chosen shard's test log to <log>, in shard order, and
# `ready=true` only when the S3 store started in every chosen result (to
# $GITHUB_OUTPUT when set, else to stdout). Returns 1 when a shard has no
# result, did not end in success, or a folder is not one it expects.
collect() {
  local dir="$1" mysql="$2" log="$3"
  local prefix="mysql-it-${mysql}-shard-" bad=0 ready=true
  local d name rest shard attempt i best best_dir seen outcome
  : > "$log"
  if [ -f "$dir/outcome" ]; then
    # download-artifact extracts flat when only ONE artifact matched.
    echo "::error::only one of $SHARD_COUNT shards reported a result"
    return 1
  fi
  for d in "$dir"/*/; do
    [ -d "$d" ] || continue
    name="$(basename "$d")"
    rest="${name#"$prefix"}"
    shard="${rest%%-attempt-*}"
    attempt="${rest##*-attempt-}"
    case "$name" in
      "$prefix"*-attempt-*) ;;
      *) shard="" ;;
    esac
    case "$shard" in '' | *[!0-9]*) shard="" ;; esac
    case "$attempt" in '' | *[!0-9]*) shard="" ;; esac
    if [ -z "$shard" ]; then
      echo "::error::unexpected result folder '$name': want ${prefix}<shard>-attempt-<attempt>"
      bad=1
    elif [ "$((10#$shard))" -lt 1 ] || [ "$((10#$shard))" -gt "$SHARD_COUNT" ]; then
      echo "::error::found a result for shard $shard, SHARD_COUNT is $SHARD_COUNT: the matrix and the script disagree"
      bad=1
    fi
  done
  for i in $(seq 1 "$SHARD_COUNT"); do
    best=0
    best_dir=""
    seen=""
    for d in "$dir/${prefix}${i}-attempt-"*/; do
      [ -d "$d" ] || continue
      attempt="${d%/}"
      attempt="${attempt##*-attempt-}"
      case "$attempt" in '' | *[!0-9]*) continue ;; esac
      attempt="$((10#$attempt))"
      seen="$seen $attempt"
      if [ "$attempt" -gt "$best" ]; then
        best="$attempt"
        best_dir="${d%/}"
      fi
    done
    if [ -z "$best_dir" ]; then
      echo "::error::shard $i of $SHARD_COUNT left no result (cancelled, crashed, or not in the matrix)"
      bad=1
      ready=false
      continue
    fi
    echo "shard $i of $SHARD_COUNT: reading attempt $best (results found for attempts:$seen)"
    if [ ! -f "$best_dir/outcome" ]; then
      echo "::error::shard $i of $SHARD_COUNT: the result of attempt $best has no outcome file"
      bad=1
      ready=false
      continue
    fi
    outcome="$(cat "$best_dir/outcome")"
    if [ "$outcome" != success ]; then
      echo "::error::shard $i of $SHARD_COUNT: tests ended '$outcome' (attempt $best); its log is in the integration-shard ($mysql, $i) job"
      bad=1
    fi
    if [ ! -f "$best_dir/s3-ready" ] || [ "$(cat "$best_dir/s3-ready")" != true ]; then
      ready=false
    fi
    if [ -f "$best_dir/mysql-it.out" ]; then
      cat "$best_dir/mysql-it.out" >> "$log"
    else
      echo "::error::shard $i of $SHARD_COUNT: the result of attempt $best has no test log"
      bad=1
    fi
  done
  if [ -n "${GITHUB_OUTPUT:-}" ]; then
    echo "ready=$ready" >> "$GITHUB_OUTPUT"
  else
    echo "ready=$ready"
  fi
  grep -E '^(ok  |FAIL)'$'\t' "$log" || true
  return "$bad"
}

run_shard() {
  local shard="$1" log="$2" bindir t0 status=0 pkg dir bin rc start elapsed ran=0 dirs
  local list module label name pattern rel
  local -a pkgs=() part=()
  # Not a process substitution: a refusal inside shard_packages must stop the
  # run, not leave it with a partial list.
  list="$(shard_packages "$shard")"
  while IFS= read -r pkg; do
    [ -n "$pkg" ] && pkgs+=("$pkg")
  done <<<"$list"
  [ "${#pkgs[@]}" -gt 0 ] || die "shard $shard has no packages"
  echo "shard $shard of $SHARD_COUNT: ${#pkgs[@]} packages"
  printf '  %s\n' "${pkgs[@]}"

  bindir="$(mktemp -d)"
  t0=$SECONDS
  go test -tags=integration -race -c -o "$bindir/" "${pkgs[@]}" \
    || die "building the test binaries failed"
  echo "built ${#pkgs[@]} test binaries in parallel in $((SECONDS - t0))s"

  dirs="$(go list -f '{{.ImportPath}} {{.Dir}}' "${pkgs[@]}")"
  module="$(go list -m)"
  : >"$log"
  while read -r pkg dir; do
    ran=$((ran + 1))
    bin="$bindir/${pkg##*/}.test"
    if [ ! -x "$bin" ]; then
      printf 'FAIL\t%s\t[no test binary at %s]\n' "$pkg" "$bin" | tee -a "$log"
      status=1
      continue
    fi
    # A split package: which part of its tests this shard runs, and what
    # check-split needs in the log (the full list goes to the log file only).
    part=()
    label=""
    rel="${pkg#"$module"/}"
    if split_rest_shard "$rel" >/dev/null; then
      split_guard "$rel" "$dir" "$bin"
      if pattern="$(split_pattern "$rel" "$shard")"; then
        # Wrapped as in split_skip: -test.run splits a pattern on a top-level
        # "|", which would change what a flag such as (?i) covers, while
        # -test.list (split_guard) reads the pattern whole.
        part=("-test.run=(?:$pattern)")
      elif [ "$shard" = "$(split_rest_shard "$rel")" ]; then
        part=("-test.skip=$(split_skip "$rel")")
      else
        die "shard $shard runs $rel but no part of it (SPLIT_PARTS, SPLIT_REST)"
      fi
      label=$'\t'"[${part[0]}]"
      list_tests "$dir" "$bin" '.*' | while IFS= read -r name; do
        printf '%s list %s %s\n' "$SPLIT_MARK" "$rel" "$name"
      done >>"$log"
      printf '%s begin %s %s\n' "$SPLIT_MARK" "$rel" "${part[0]}" | tee -a "$log"
    fi
    start="$(now)"
    set +e
    # The flags `go test -v -count=1` passes, with 15 minutes for a package
    # (or a part of a split one) where `go test` gives 10: internal/console
    # reached 558 s of 600 on 8.0 on 2026-11-21, and the next test of its own
    # would have failed every pull request on time alone. Shard 1, which runs
    # it, took about 1100 s of tests that day, inside the job's 40 minutes.
    # stdin is /dev/null: a test that read it would otherwise swallow the
    # package list this loop reads. `timeout` is the watchdog `go test` keeps
    # past the binary's own timer, for a hang that timer cannot interrupt.
    (cd "$dir" && timeout -s QUIT 16m "$bin" -test.paniconexit0 -test.timeout=15m0s -test.count=1 -test.v=true ${part[@]+"${part[@]}"} </dev/null) 2>&1 | tee -a "$log"
    rc=${PIPESTATUS[0]}
    set -e
    if [ -n "$label" ]; then
      # On its own line whatever the binary left unfinished.
      printf '\n%s end %s\n' "$SPLIT_MARK" "$rel" | tee -a "$log"
    fi
    elapsed="$(awk -v a="$start" -v b="$(now)" 'BEGIN { printf "%.3f", b - a }')"
    if [ "$rc" = 0 ]; then
      printf 'ok  \t%s\t%ss%s\n' "$pkg" "$elapsed" "$label" | tee -a "$log"
    else
      printf 'FAIL\t%s\t%ss%s\n' "$pkg" "$elapsed" "$label" | tee -a "$log"
      status=1
    fi
  done <<<"$dirs"
  rm -rf "$bindir"
  if [ "$ran" -ne "${#pkgs[@]}" ]; then
    printf 'FAIL\tshard %s ran %s of its %s packages\n' "$shard" "$ran" "${#pkgs[@]}" | tee -a "$log"
    status=1
  fi
  return "$status"
}

case "${1:-}" in
  count) echo "$SHARD_COUNT" ;;
  list)
    check_shard "${2:-}"
    shard_packages "$2"
    ;;
  run)
    check_shard "${2:-}"
    [ -n "${3:-}" ] || die "usage: $0 run <shard> <log file>"
    run_shard "$2" "$3"
    ;;
  check-split)
    [ -n "${2:-}" ] || die "usage: $0 check-split <log file>"
    check_split "$2"
    ;;
  collect)
    [ -n "${2:-}" ] && [ -n "${3:-}" ] && [ -n "${4:-}" ] \
      || die "usage: $0 collect <results dir> <mysql version> <log file>"
    collect "$2" "$3" "$4"
    ;;
  *) die "usage: $0 count | list <shard> | run <shard> <log file> | check-split <log file> | collect <results dir> <mysql version> <log file>" ;;
esac
