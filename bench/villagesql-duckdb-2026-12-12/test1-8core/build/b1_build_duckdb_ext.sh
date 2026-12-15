#!/bin/bash
# Builds vsql_duckdb following its README (tag 0.0.6), against the prebuilt VillageSQL installed with the official installer.
# In an earlier run, cmake with no variables stopped with "Could NOT find VillageSQL". Here -DVillageSQL_BUILD_DIR is passed from the start, which is what worked.
export DEBIAN_FRONTEND=noninteractive DO_NOT_TRACK=1
{ date -u; shutdown --show 2>&1 | head -2; grep DO_NOT_TRACK /etc/environment; s0=$(date +%s)
apt-get -o Acquire::http::Timeout=20 -o Acquire::Retries=5 -o Acquire::ForceIPv4=true update -qq; apt-get -o Acquire::http::Timeout=20 -o Acquire::Retries=5 -o Acquire::ForceIPv4=true install -y -qq libaio1t64 libnuma1 build-essential cmake git libssl-dev libcurl4-openssl-dev curl zip unzip tar pkg-config bc >/dev/null
echo "== packages installed at $(( $(date +%s) - s0 )) s"
sudo -u ubuntu -H bash -c 'cd ~; export DO_NOT_TRACK=1; curl -fsSL https://install.villagesql.com | VSQL_CODEBASE=mysql-8.4 INSTALL_METHOD=prebuilt bash' 2>&1 | grep -v -i passw | tail -32 | head -12
echo "== server installed at $(( $(date +%s) - s0 )) s"
sudo -u ubuntu -H bash -c '
cd ~; export DO_NOT_TRACK=1
git clone -q --branch 2026.10.16 https://github.com/microsoft/vcpkg "$HOME/vcpkg" && "$HOME/vcpkg/bootstrap-vcpkg.sh" -disableMetrics | tail -2
export VCPKG_ROOT="$HOME/vcpkg"
git clone -q https://github.com/villagesql/vsql-duckdb && cd vsql-duckdb && git tag | tail -5 | tr "\n" " "; echo; git checkout -q 0.0.6 && git log -1 --format="%H %cI %s"
gcc --version | head -1; cmake --version | head -1
s=$(date +%s)
echo "== cmake -S . -B build -DVillageSQL_BUILD_DIR=$HOME/.villagesql/prebuilt"
cmake -S . -B build -DVillageSQL_BUILD_DIR=$HOME/.villagesql/prebuilt > ~/cmake_configure.log 2>&1; echo "configure exit $?"; grep -A6 "CMake Error" ~/cmake_configure.log | head -20; tail -8 ~/cmake_configure.log
cmake --build build -j"$(getconf _NPROCESSORS_ONLN)" > ~/cmake_build.log 2>&1; echo "build exit $?"; tail -12 ~/cmake_build.log
echo "configure+build took $(( $(date +%s) - s )) s"
cmake --install build 2>&1 | tail -5
find ~ -name "vsql_duckdb.veb" -exec ls -la {} \;
'
mkdir -p /root/v4/www; cp /home/ubuntu/vsql-duckdb/build/vsql_duckdb.veb /root/v4/www/ && ( cd /root/v4/www; sha256sum vsql_duckdb.veb | tee /root/v4/veb.sha256; setsid nohup python3 -m http.server 8000 > /dev/null 2>&1 & )
for p in mysql mysqladmin; do ln -sf /home/ubuntu/.villagesql/prebuilt/bin/$p /usr/local/bin/$p; done
echo "total $(( $(date +%s) - s0 )) s"; date -u; echo BUILD_DONE; } > /root/v4/b1_build.log 2>&1
