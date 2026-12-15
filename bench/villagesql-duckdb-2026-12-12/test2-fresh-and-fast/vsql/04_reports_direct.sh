#!/bin/bash
# 04_reports_direct.sh [database] [label]: the two reports directly on VillageSQL (InnoDB), 3 times each. Saves the result, the time and the md5.
cd /root/v4; export HOME=/root; DB=${1:-shop}; L=${2:-}
{ date -u; mysql -e "select version(), @@innodb_buffer_pool_size"
for q in r1 r2; do cat $q.sql; for n in 1 2 3; do s=$(date +%s.%N); mysql $DB -N < $q.sql > $q.direct$L.out; echo "$q direct run $n: $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s ($(wc -l < $q.direct$L.out) rows)"; done; mysql $DB -t < $q.sql | head -14; echo "md5 $(md5sum < $q.direct$L.out)"; echo "md5 sorted $(sort $q.direct$L.out | md5sum)"; mysql $DB -e "EXPLAIN FORMAT=TREE $(cat $q.sql)" ; done
mysql $DB -N -e "select 'orders', count(*), max(id) from orders; select 'customers', count(*) from customers"
date -u; echo DIRECT_DONE; } > 04_reports_direct$L.log 2>&1
