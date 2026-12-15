#!/bin/bash
# d3_reports_port.sh [database] [label]: the two reports through the DBTrail MySQL port (3309), 3 times each. P = the mysql client with the file that "dbtrail port connect" writes.
cd /root/v4; export HOME=/root; DB=${1:-shop}; L=${2:-}
P="mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $DB $DB"
{ date -u; dbtrail --version
$P -t -e "SHOW ROUTER STATUS" 2>&1 | head -60
for q in r1 r2; do cat $q.sql; for n in 1 2 3; do s=$(date +%s.%N); $P -N < $q.sql > $q.port$L.out 2> $q.port$L.err; echo "$q port run $n: $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s ($(wc -l < $q.port$L.out) rows) $(head -c 300 $q.port$L.err)"; done; $P -t --show-warnings < $q.sql | head -16; echo "md5 $(md5sum < $q.port$L.out)"; echo "md5 sorted $(sort $q.port$L.out | md5sum)"; done
$P -t -e "SHOW ROUTER STATUS" 2>&1 | head -60
echo "== dbtrail server list"; dbtrail server list 2>&1 | cut -c1-220
date -u; echo PORT_DONE; } > d3_reports_port$L.log 2>&1
