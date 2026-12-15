#!/bin/bash
# chain3.sh <unix_second>: on the DBTrail machine, overlapping the end of the small test: add shop and take its first copy. When the small test ends,
# the part D log, remove the small server, and the two shop reports through the port.
cd /root/v4; export HOME=/root DO_NOT_TRACK=1
while [ $(date +%s) -lt $1 ]; do sleep 0.5; done
./d2_add.sh shop shop
while [ ! -f drv_dbtrail_small.done ]; do sleep 1; done
./dD_tail.sh small
{ date -u; echo "== dbtrail server remove small --yes"; dbtrail server remove small --yes 2>&1 | grep -v -i -E 'passw|token|secret|bfp_|dsn'; echo "exit ${PIPESTATUS[0]}"; echo "== dbtrail server list"; dbtrail server list 2>&1 | cut -c1-220; date -u; } > d8_remove_small.log 2>&1
./d3_reports_port.sh shop
date -u > chain3.done
