#!/usr/bin/env bash
# check-release-binary.sh — fail the release if a Linux binary would not start
# on the oldest system DBTrail installs on.
#
# Invoked by GoReleaser as a post-build hook on each Linux build
# (build/.goreleaser.yaml), and usable standalone:
#
#   scripts/check-release-binary.sh <binary-path>
#
# The floor is RHEL 9 and its rebuilds (glibc 2.34, the C++ library of GCC 11),
# and Ubuntu 22.04 / Debian 12 are above it. Two things are checked, with
# readelf because it reads an arm64 binary on an amd64 runner:
#   - no libstdc++ or libgcc_s among the libraries the binary loads: the C++
#     library is linked in (scripts/static-libstdcxx.sh), so a binary that loads
#     one again needs whatever version the build machine had (#3391);
#   - no glibc symbol newer than GLIBC_2.34.
set -euo pipefail

MAX_GLIBC=2.34

if [ $# -ne 1 ]; then
    echo "usage: $0 <binary-path>" >&2
    exit 2
fi
BIN=$1

needed=$(readelf -d "$BIN" | sed -n 's/.*(NEEDED).*\[\(.*\)\]/\1/p')
bad=$(printf '%s\n' "$needed" | grep -E '^(libstdc\+\+|libgcc_s)' || true)
if [ -n "$bad" ]; then
    echo "check-release-binary: $BIN loads $(echo $bad) at start; the C++ library must be linked in (scripts/static-libstdcxx.sh)" >&2
    exit 1
fi

versions=$(readelf -V "$BIN" | grep -o 'GLIBC_[0-9][0-9.]*' | sed 's/^GLIBC_//' | sort -uV)
newest=$(printf '%s\n' "$versions" | tail -n 1)
if [ -z "$newest" ]; then
    echo "check-release-binary: $BIN asks for no glibc version at all; readelf could not read it" >&2
    exit 1
fi
if [ "$(printf '%s\n%s\n' "$newest" "$MAX_GLIBC" | sort -V | tail -n 1)" != "$MAX_GLIBC" ]; then
    echo "check-release-binary: $BIN needs GLIBC_$newest, newer than the GLIBC_$MAX_GLIBC of RHEL 9" >&2
    exit 1
fi
echo "check-release-binary: $BIN ok (loads: $(echo $needed); newest glibc symbol GLIBC_$newest)"
