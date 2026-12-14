#!/bin/bash
# addserver.sh <schema> <source host>: add the server (copy only, no forwarding) and take the first copy, with DBTrail 0.170.0.
cd /root/c; export HOME=/root DO_NOT_TRACK=1; S=$1
{ date -u
echo "== dbtrail server add -h $2 -u dbtrail --password-stdin --name $S --schemas $S --no-forward"
dbtrail server add -h $2 -u dbtrail --password-stdin --name $S --schemas $S --no-forward < dbtrailpw 2>&1 | sed 's/bfp_[A-Za-z0-9_-]*/bfp_XXXX/g' | grep -v -i passw
echo "exit ${PIPESTATUS[0]}"
echo "== dbtrail snapshot run $S"; s=$(date +%s.%N)
dbtrail snapshot run $S 2>&1; echo "snapshot exit $?; took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-7) s"
date -u; echo ADD_DONE; } > logs/addserver_$S.log 2>&1
