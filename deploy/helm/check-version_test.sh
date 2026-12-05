#!/usr/bin/env bash
# Tests for check-version.sh, on made-up files. No helm, no network.
#   bash deploy/helm/check-version_test.sh
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
fail=0

log='# Changelog

## [Unreleased]

## [0.164.0] - 2026-12-05

## [0.163.1] - 2026-12-04
'

# case_ <name> <want exit> <Chart.yaml text> [changelog text] [tag]
case_() {
  local name="$1" want="$2" chart="$3" changelog="${4-$log}" tag="${5:-}" got=0 out
  printf '%s' "$chart" >"$work/Chart.yaml"
  printf '%s' "$changelog" >"$work/CHANGELOG.md"
  out="$(CHART="$work/Chart.yaml" CHANGELOG="$work/CHANGELOG.md" bash "$here/check-version.sh" ${tag:+"$tag"} 2>&1)" || got=$?
  if [ "$got" = "$want" ]; then
    echo "ok   $name"
  else
    echo "FAIL $name: exit $got, want $want ($out)"
    fail=1
  fi
}

ok='name: dbtrail
version: 0.164.0
appVersion: "0.164.0"
kubeVersion: ">=1.29.0-0"
'
case_ "both are the newest release" 0 "$ok"
case_ "the tag matches" 0 "$ok" "$log" v0.164.0
case_ "the tag does not match" 1 "$ok" "$log" v0.165.0
case_ "appVersion unquoted, version quoted" 0 $'version: "0.164.0"\nappVersion: 0.164.0\n'
case_ "trailing spaces" 0 $'version: 0.164.0  \nappVersion: "0.164.0" \n'
case_ "Windows line ends" 0 $'version: 0.164.0\r\nappVersion: "0.164.0"\r\n' "${log//$'\n'/$'\r\n'}"
case_ "appVersion behind" 1 $'version: 0.164.0\nappVersion: "0.163.1"\n'
case_ "version behind" 1 $'version: 0.1.0\nappVersion: "0.164.0"\n'
case_ "appVersion missing" 1 $'version: 0.164.0\n'
case_ "appVersion twice" 1 $'version: 0.164.0\nappVersion: "0.164.0"\nappVersion: "0.164.0"\n'
case_ "an indented key is not the chart's" 1 $'version: 0.164.0\n  appVersion: "0.164.0"\n'
case_ "kubeVersion is not version" 1 $'kubeVersion: 0.164.0\nappVersion: "0.164.0"\n'
case_ "a number that is not a version" 1 $'version: 0.164\nappVersion: "0.164"\n'
case_ "no release in the changelog" 1 "$ok" $'# Changelog\n\n## [Unreleased]\n'
case_ "an empty changelog" 1 "$ok" ""
case_ "Unreleased is skipped, the first release counts" 1 "$ok" $'## [Unreleased]\n\n## [0.165.0] - x\n\n## [0.164.0] - y\n'
long="$log$(for i in $(seq 1 20000); do printf -- "- line %s of an old release\n" "$i"; done)"
case_ "a long changelog, read until the first release only" 0 "$ok" "$long"
case_ "a prerelease" 0 $'version: 0.165.0-rc1\nappVersion: "0.165.0-rc1"\n' $'## [0.165.0-rc1] - x\n' v0.165.0-rc1

[ "$fail" = 0 ] && echo "check-version tests OK"
exit "$fail"
