#!/bin/bash
# 12_age_b.sh [database] [label]: when batch b ends, the newest order in the live table against the newest order in the Parquet file that vsql_duckdb read.
cd /root/v4; export HOME=/root; DB=${1:-shop}; L=${2:-}
{ echo "== age of the data vsql_duckdb read, at the end of batch b"; date -u
mysql $DB -N -e "SELECT 'innodb', COUNT(*), MAX(id), MAX(created_at) FROM orders"
mysql -N --raw -e "SELECT 'parquet', duckdb_query(\"SELECT count(*) AS n, max(id) AS max_id, max(created_at) AS newest FROM read_parquet('/home/ubuntu/export/orders.parquet')\")"
echo "orders.parquet written at $(date -u -r /home/ubuntu/export/orders.parquet +%T) UTC"
mysql -e "SHOW STATUS LIKE 'vsql_duckdb%'"; } > 12_age_b$L.log 2>&1
