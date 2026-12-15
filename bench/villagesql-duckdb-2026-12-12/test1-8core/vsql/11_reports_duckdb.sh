#!/bin/bash
# 11_reports_duckdb.sh [database] [label]: the two reports with vsql_duckdb on the exported Parquet files, 3 times each: with the defaults (2 threads, 1024 MB) and with 8 threads and 4096 MB.
# Compares with InnoDB at the same moment (no writes). At the end it puts the defaults back (2 threads, 1024 MB) for the batches.
cd /root/v4; export HOME=/root; DB=${1:-shop}; L=${2:-}
{ date -u
for cfg in "2 1024" "8 4096"; do set -- $cfg; mysql -e "SET PERSIST vsql_duckdb.threads = $1; SET PERSIST vsql_duckdb.memory_limit_mb = $2"; echo "#### vsql_duckdb.threads=$1 memory_limit_mb=$2"
for q in d1 d2; do for n in 1 2 3; do s=$(date +%s.%N); mysql $DB -N < $q.sql > $q.duck$L.out 2> $q.duck$L.err; echo "$q vsql_duckdb run $n: $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s ($(wc -l < $q.duck$L.out) rows) $(head -c 300 $q.duck$L.err)"; done; done; done
mysql -e "SET PERSIST vsql_duckdb.threads = 2; SET PERSIST vsql_duckdb.memory_limit_mb = 1024"; echo "#### back to the defaults: threads=2 memory_limit_mb=1024"
cat d1.sql; mysql $DB -t < d1.sql; cat d2.sql; mysql $DB -t < d2.sql
echo "== same result as InnoDB now (no writes in between)"
mysql $DB -N < r1.sql > r1.now$L.out; mysql $DB -N < r2.sql | sort > r2.now$L.out; sort d2.duck$L.out > d2.duck$L.sorted
echo "r1: innodb $(md5sum < r1.now$L.out) duckdb $(md5sum < d1.duck$L.out)"; echo "r2 (sorted): innodb $(md5sum < r2.now$L.out) duckdb $(md5sum < d2.duck$L.sorted)"
mysql -e "SHOW STATUS LIKE 'vsql_duckdb%'; SHOW VARIABLES LIKE 'vsql_duckdb.threads'; SHOW VARIABLES LIKE 'vsql_duckdb.memory_limit_mb'"
date -u; } > 11_reports_duckdb$L.log 2>&1
