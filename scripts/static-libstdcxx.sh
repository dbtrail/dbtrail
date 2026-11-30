#!/usr/bin/env bash
# static-libstdcxx.sh — put the C++ library inside the released Linux binaries.
#
# DuckDB is C++, and the binaries that link it (bintrail, bintrail-console,
# bintrail-pg) would otherwise load the system's libstdc++ at start. The
# release builds on ubuntu-22.04, whose libstdc++ is GCC 12's, so the binaries
# asked for GLIBCXX_3.4.30 and did not start on RHEL, Rocky Linux and
# AlmaLinux 9, which carry GCC 11's (#3391).
#
# -static-libstdc++ alone does not do it: Go links with gcc, not g++, and
# DuckDB's cgo flags name the library (-lstdc++), and gcc only makes the
# library g++ adds by itself static. So this makes a folder per architecture
# that holds nothing but that compiler's libstdc++.a; with the folder first in
# CGO_LDFLAGS (-L), the linker finds the .a there before the .so.
#
# Invoked by GoReleaser as a before hook (build/.goreleaser.yaml), which points
# each build's CGO_LDFLAGS at the folder of its architecture.
set -euo pipefail

DIR=/tmp/dbtrail-static-libstdcxx

make_dir() {
    local arch=$1 cc=$2 lib
    lib=$("$cc" -print-file-name=libstdc++.a 2>/dev/null) || lib=""
    # gcc prints the bare name back when it has no such file.
    if [ "${lib#/}" = "$lib" ] || [ ! -f "$lib" ]; then
        echo "static-libstdcxx: $cc gave no libstdc++.a (is it installed, with its g++ package?)" >&2
        exit 1
    fi
    rm -rf "${DIR:?}/$arch"
    mkdir -p "$DIR/$arch"
    ln -s "$lib" "$DIR/$arch/libstdc++.a"
    echo "static-libstdcxx: $arch links $lib"
}

make_dir amd64 "${CC_AMD64:-gcc}"
make_dir arm64 "${CC_ARM64:-aarch64-linux-gnu-gcc}"
