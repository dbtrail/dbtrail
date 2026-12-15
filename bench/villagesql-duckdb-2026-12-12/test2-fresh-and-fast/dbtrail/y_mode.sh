#!/bin/bash
# y_mode.sh <server> <fast|fresh|show> <label>: new in test 2. Changes the MySQL port mode with the documented command (dbtrail port mode <server> fast|fresh)
# and saves what the same command says afterwards (dbtrail port mode <server>: the saved mode and what the router applies), the port status and the replica status.
cd /root/v4; export HOME=/root DO_NOT_TRACK=1; S=$1; M=$2; F="grep -v -i -E passw|token|secret|bfp_|dsn"
{ date -u; dbtrail --version | head -1
[ $M != show ] && { echo "== dbtrail port mode $S $M"; s=$(date +%s.%N); dbtrail port mode $S $M 2>&1 | $F; echo "exit ${PIPESTATUS[0]}, took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-5) s"; sleep 3; }
echo "== dbtrail port mode $S"; dbtrail port mode $S 2>&1 | $F
echo "== dbtrail port status"; dbtrail port status 2>&1 | $F | cut -c1-300
echo "== dbtrail snapshot status $S"; dbtrail snapshot status $S 2>&1 | $F | head -30 | cut -c1-300
date -u; } > y_mode_$3.log 2>&1
