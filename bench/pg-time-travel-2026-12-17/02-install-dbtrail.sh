#!/bin/bash
# Install DBTrail for PostgreSQL servers on Ubuntu 24.04 (no Docker), as the
# public quickstart says (https://www.dbtrail.com/docs/postgresql/quickstart).
# Differences from the quickstart, both for this measurement only:
#   - DBTRAIL_REF pins the release being measured (the quickstart installs the newest);
#   - DO_NOT_TRACK=1 turns telemetry off for the installer and, through systemd
#     drop-ins written before the install, for the services it starts.
set -u
OUT=${OUT:-/root/pgtt}
mkdir -p "$OUT"

for u in bintrail-console bintrail-router bintrail-pg-router; do
  mkdir -p /etc/systemd/system/$u.service.d
  printf '[Service]\nEnvironment=DO_NOT_TRACK=1\nEnvironment=BINTRAIL_TELEMETRY=off\n' \
    > /etc/systemd/system/$u.service.d/notrack.conf
done

date -u +'start %Y-%m-%dT%H:%M:%SZ' > "$OUT/02-install.time"
s=$(date +%s.%N)
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh \
  | sudo DO_NOT_TRACK=1 DBTRAIL_REF=v0.171.0 DBTRAIL_FOR=postgres sh > "$OUT/02-install.log" 2>&1
rc=$?
e=$(date +%s.%N)
{ echo "exit=$rc"; echo "elapsed_s=$(echo "$e - $s" | bc)"; date -u +'end %Y-%m-%dT%H:%M:%SZ'; } >> "$OUT/02-install.time"

sudo DO_NOT_TRACK=1 dbtrail --version > "$OUT/02-version.txt" 2>&1
psql --version >> "$OUT/02-version.txt" 2>&1
systemctl show -p Environment bintrail-console bintrail-pg-router >> "$OUT/02-version.txt" 2>&1
