#!/bin/bash
# build.sh <commit>: bintrail from the public repo at <commit>, CGO on (DuckDB), into /opt/bt-main/bintrail. Never in /usr/bin:
# `dbtrail export iceberg` runs only /usr/bin/bintrail of its own version (0.170.0), so this build is called directly.
cd /root/c; export HOME=/root PATH=/usr/local/go/bin:$PATH GOPATH=/root/go GOCACHE=/root/.cache/go-build CGO_ENABLED=1
{ date -u; s=$(date +%s)
rm -rf /root/src && git clone -q https://github.com/dbtrail/dbtrail.git /root/src && cd /root/src && git checkout -q $1
V=$(git describe --tags --always); C=$(git rev-parse HEAD); D=$(date -u +%FT%TZ)
echo "commit $C  describe $V"; git log -1 --format='%H %cI %s'; go version
mkdir -p /opt/bt-main
go build -trimpath -ldflags "-X main.Version=$V -X main.CommitSHA=$C -X main.BuildDate=$D" -o /opt/bt-main/bintrail ./cmd/bintrail
echo "build exit $?; took $(( $(date +%s) - s )) s"
/opt/bt-main/bintrail --version; git merge-base --is-ancestor 9acfd2016e959eb676b5a78cf0b6a3bf5aacc476 HEAD && echo "fix 9acfd2016 (PR #3627) is in this build"
date -u; echo BUILD_DONE; } > /root/c/logs/build.log 2>&1
