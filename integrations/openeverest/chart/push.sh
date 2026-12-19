#!/usr/bin/env bash
# Pushes a chart package made by package.sh to an OCI registry, reads the
# digest the registry gave it, and checks that the registry now serves that
# version at that digest. Prints the reference it checked,
# registry/path/<chart name>@sha256:..., the exact string to sign. The
# release job and the pull-request rehearsal (against a registry on
# localhost) both run it.
#
# Usage: chart/push.sh <tgz> <oci://registry/path> <X.Y.Z>
#   PLAIN_HTTP=1 talks to the registry over http (the local rehearsal only).
# Needs helm, logged in to the registry when it asks for a login.
set -euo pipefail

tgz=${1-}
repo=${2-}
version=${3-}

die() { echo "push: $*" >&2; exit 1; }

[ -f "$tgz" ] || die "no chart package at \"$tgz\" (usage: push.sh <tgz> <oci://...> <X.Y.Z>)"
[[ "$repo" == oci://* ]] || die "\"$repo\" is not an oci:// reference"
[ -n "$version" ] || die "no version given"

http=()
if [ "${PLAIN_HTTP-}" = 1 ]; then http=(--plain-http); fi

# The registry's answer is kept, and shown in full when the push fails.
if ! out=$(helm push "$tgz" "$repo" "${http[@]}" 2>&1); then
  echo "$out" >&2
  echo "::error::helm push of $tgz to $repo failed" >&2
  exit 1
fi
echo "$out" >&2

digest=$(sed -nE 's/^Digest: (sha256:[0-9a-f]{64})$/\1/p' <<<"$out")
[[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || die "helm push printed no digest"

# Read it back from the registry: the version, and the digest it is served at.
name=$(helm show chart "$tgz" | sed -nE 's/^name: *//p')
[ -n "$name" ] || die "$tgz has no chart name"
ref="$repo/$name"
if ! back=$(helm show chart "$ref" --version "$version" "${http[@]}" 2>&1); then
  echo "$back" >&2
  die "$ref version $version cannot be read back after the push"
fi
grep -qx "version: $version" <<<"$back" || die "$ref version $version reads back without version: $version"
grep -qx "Digest: $digest" <<<"$back" || die "$ref version $version is not served at $digest"

echo "push: $ref:$version is at $digest" >&2
echo "${ref#oci://}@$digest"
