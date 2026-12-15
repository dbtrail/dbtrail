#!/bin/bash
# 10_export.sh <label> [database]: writes the database to Parquet files WITHOUT leaving the server: SELECT ... INTO OUTFILE (CSV), then COPY ... TO parquet with vsql_duckdb.
# vsql_duckdb 0.0.6 does not read InnoDB tables (its README says so), so this script is how we gave it the data. The default database is shop.
cd /root/v4; export HOME=/root; DB=${2:-shop}; t() { s=$(date +%s.%N); "$@"; echo "   took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-7) s"; }
sed "s/shop\./$DB./g" export1.sql > export1.$DB.sql
{ date -u; rm -f /home/ubuntu/export/*
mysql -e "SET PERSIST vsql_duckdb.allow_local_files = ON" 2>&1
mysql $DB -N -e "SELECT 'max id at export start', MAX(id), NOW() FROM orders"
echo "== INTO OUTFILE (CSV)"; t mysql -vv < export1.$DB.sql 2>&1 | grep -E 'Query OK|ERROR|took'
echo "== COPY ... TO parquet with duckdb_scalar"; t mysql -t --show-warnings -f < export2.sql 2>&1 | cut -c1-600
date -u '+export done %T'; ls -la /home/ubuntu/export | awk '{print $5,$9}'
date -u; } > 10_export_$1.log 2>&1
