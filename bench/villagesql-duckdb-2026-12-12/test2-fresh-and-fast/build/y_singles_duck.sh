#!/bin/bash
# y_singles_duck.sh <label> [database]: new in test 2. The two reports, one at a time, with vsql_duckdb from the "build" machine (over the network, like the batch b sessions), 3 times each, with the md5 of the result.
cd /root/v4; export HOME=/root; L=$1; DB=${2:-shop}
{ date -u; for q in d1 d2; do for n in 1 2 3; do s=$(date +%s.%N); mysql --defaults-file=app.cnf $DB -N < $q.sql > y2.out 2> y2.err; d=$(echo "$(date +%s.%N) - $s" | bc | cut -c1-6)
  echo "$q vsql_duckdb run $n: $d s ($(wc -l < y2.out) rows) md5 $(md5sum < y2.out | cut -c1-32) md5-sorted $(sort y2.out | md5sum | cut -c1-32) $(head -c 300 y2.err)"; done; done
mysql --defaults-file=app.cnf $DB -N -e "SHOW VARIABLES LIKE 'vsql_duckdb.threads'; SHOW VARIABLES LIKE 'vsql_duckdb.memory_limit_mb'"
date -u; } > y_singles_duck_$L.log 2>&1
