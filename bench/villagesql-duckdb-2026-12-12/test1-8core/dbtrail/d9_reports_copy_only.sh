#!/bin/bash
# d9_reports_copy_only.sh [database] [label]: the two reports through the port as <database>@copy (replica only, nothing is asked of the source), 3 times, while the application writes to the source (runs 24 s after batch a starts).
cd /root/v4; export HOME=/root; DB=${1:-shop}; L=${2:-}
P="mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $DB@copy $DB"
{ date -u
for q in r1 r2; do for n in 1 2 3; do s=$(date +%s.%N); $P -N --show-warnings < $q.sql > $q.copy$L.out 2> $q.copy$L.err; echo "$q $DB@copy run $n: $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s ($(grep -vc Note $q.copy$L.out) rows) $(grep Note $q.copy$L.out) $(head -c 300 $q.copy$L.err)"; done; done
date -u; } > d9_reports_copy_only$L.log 2>&1
