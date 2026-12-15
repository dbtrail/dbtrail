#!/bin/bash
# d11_memory.sh [database] [label]: the same memory-hungry report, through the DBTrail port as <database>@copy (replica only, nothing is passed on to the source). Runs on the DBTrail machine.
cd /root/v4; export HOME=/root; DB=${1:-shop}; L=${2:-}
P="mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $DB@copy $DB -N --show-warnings"
mem() { free -m | awk '/Mem:/{print "box used " $3 " MB, available " $7 " MB"}'; }
run() { echo "---- $1"; mem; s=$(date +%s.%N); timeout 100 $P -e "$2" 2>&1 | cut -c1-900; echo "exit ${PIPESTATUS[0]}; took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s"; mem; }
{ date -u; $P -t -e "SHOW ROUTER STATUS" 2>&1 | grep -E 'pool_'
vmstat -t 2 60 > vmstat_mem$L.txt &
run "1: sort 60 million generated numbers" "SELECT max(rn + i) FROM (SELECT i, row_number() OVER (ORDER BY hash(i)) AS rn FROM range(60000000) t(i))"
run "2: sort 400 million generated numbers" "SELECT max(rn + i) FROM (SELECT i, row_number() OVER (ORDER BY hash(i)) AS rn FROM range(400000000) t(i))"
run "3: then, a normal report (r1)" "$(cat r1.sql)"
systemctl is-active bintrail-console bintrail-router | tr '\n' ' '; echo
journalctl -u bintrail-router -u bintrail-console --since "-3 min" --no-pager 2>/dev/null | grep -i -E 'memory|oom|killed|worker' | grep -v -i -E 'passw|token|secret|bfp_|dsn' | cut -c1-400 | tail -6
dmesg 2>/dev/null | grep -i -E 'out of memory|oom-kill' | tail -3
date -u; echo MEM_DONE; } > d11_memory$L.log 2>&1
