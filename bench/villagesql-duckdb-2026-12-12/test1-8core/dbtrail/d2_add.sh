#!/bin/bash
# d2_add.sh <name> <schema>: server add against VillageSQL ($SOURCE_HOST) with a forwarding user, then the first copy.
SOURCE_HOST=${SOURCE_HOST:?set SOURCE_HOST to the private address of the VillageSQL machine}
export HOME=/root DO_NOT_TRACK=1; cd /root/v4; N=$1; S=$2
umask 077; printf '[client]\nhost=%s\nport=3306\nuser=dbtrail\npassword=%s\n[dbtrail-forward]\nuser=shop_fwd\npassword=%s\n' "$SOURCE_HOST" "$(cat dbtrailpw)" "$(cat fwdpw)" > add.cnf; umask 022
{ date -u; dbtrail --version; echo "== dbtrail server add --defaults-file add.cnf --name $N --schemas $S --verbose"
dbtrail server add --defaults-file add.cnf --name $N --schemas $S --verbose 2>&1 | grep -v -i -E 'passw|token|secret|bfp_|dsn'
echo "exit ${PIPESTATUS[0]}"; echo "== dbtrail server list"; dbtrail server list 2>&1 | cut -c1-220
echo "== dbtrail snapshot run $N"; date -u +%T; s=$(date +%s.%N)
dbtrail snapshot run $N 2>&1
echo "exit $?"
echo "snapshot run took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s"; echo "== dbtrail snapshot status $N"; dbtrail snapshot status $N 2>&1 | head -20
echo "== dbtrail server list"; dbtrail server list 2>&1 | cut -c1-220
date -u; echo ADD_DONE; } > d2_add_$N.log 2>&1
