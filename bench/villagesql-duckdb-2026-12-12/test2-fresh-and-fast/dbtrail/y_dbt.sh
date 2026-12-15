#!/bin/bash
# y_dbt.sh <T0> <label> <seconds> <server>: new in test 2. What the DBTrail machine records during a batch that starts at Unix second T0 (the sessions do NOT run here, they run on the "build" machine):
# the mode in effect and the replica state before and after, the machine's CPU and memory every 2 s (y_vm.sh), and the service log lines about replica refreshes.
cd /root/v4; export HOME=/root DO_NOT_TRACK=1; T0=$1; T=$2; D=$3; S=$4; F="grep -v -i -E passw|token|secret|bfp_|dsn"
while [ $(date +%s) -lt $T0 ]; do sleep 0.2; done
SINCE=$(date -u -d @$((T0-330)) '+%Y-%m-%d %H:%M:%S')
{ echo "== before batch $T"; date -u; echo "== dbtrail port mode $S"; dbtrail port mode $S 2>&1 | $F; echo "== dbtrail snapshot status $S"; dbtrail snapshot status $S 2>&1 | $F | head -30 | cut -c1-300; } > y_dbt_$T.log 2>&1
./y_vm.sh $D vm_dbtrail_$T.txt
{ echo "== after batch $T"; date -u; echo "== dbtrail port mode $S"; dbtrail port mode $S 2>&1 | $F; echo "== dbtrail snapshot status $S"; dbtrail snapshot status $S 2>&1 | $F | head -30 | cut -c1-300
echo "== SHOW ROUTER STATUS"; mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $S $S -t -e "SHOW ROUTER STATUS" 2>&1 | $F | head -60 | cut -c1-300
echo "== service log from 5.5 minutes before the batch: 'snapshot schedule' and 'snapshot' lines of this server"; journalctl -u bintrail-console -u bintrail-router --no-pager -o short-iso --since "$SINCE" 2>&1 | grep -i -E 'snapshot' | $F | cut -c1-420 | tail -40
echo "== service log during the batch: WARN or ERROR lines (count, and up to 20)"; journalctl -u bintrail-console -u bintrail-router --no-pager -o short-iso --since "$(date -u -d @$T0 '+%Y-%m-%d %H:%M:%S')" 2>&1 | grep -E 'level=(WARN|ERROR)' | $F | cut -c1-400 > /tmp/w_$T.txt; wc -l < /tmp/w_$T.txt; head -20 /tmp/w_$T.txt
free -m | head -2; date -u; } >> y_dbt_$T.log 2>&1
date -u > y_dbt_$T.done
