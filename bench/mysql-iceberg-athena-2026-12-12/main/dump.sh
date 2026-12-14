#!/bin/bash
# dump.sh: the alternative without DBTrail. Whole tables from MySQL to Parquet with DuckDB (mysql extension), upload to S3,
# external tables in Athena (database lakedump). The application runs the whole time (logs/app_dump.log).
cd /root/l2; export HOME=/root; mkdir -p pq; rm -f pq/*
B=${BUCKET:?set BUCKET}
el() { echo "$(date +%s.%N) - $1" | bc | cut -c1-7; }
{ date -u; duckdb -version
mysql lakeshop -N -e "SELECT 'before dump', COUNT(*), MAX(id), MAX(created_at), NOW() FROM orders"
./scripts/app.sh 3000 dump & sleep 30
echo "== dump started $(date -u +%T)"; s=$(date +%s.%N)
export MYSQL_HOST=$(awk -F= '/^host/{print $2}' /root/.my.cnf) MYSQL_USER=admin MYSQL_PWD=$(cat /root/l2/adminpw) MYSQL_DATABASE=lakeshop
taskset -c 8-15 duckdb < scripts/dump.sql 2>&1 | tail -5
unset MYSQL_PWD
echo "dump to local Parquet took $(el $s) s, done at $(date -u +%T)"; ls -l pq | awk 'NR>1{print $5,$9}'
u=$(date +%s.%N)
taskset -c 8-15 python3 - <<PY
import boto3
s3 = boto3.client("s3", region_name="us-west-2")
for t in ("customers", "orders"):
    s3.upload_file("/root/l2/pq/%s.parquet" % t, "$B", "dump/%s/%s.parquet" % (t, t))
PY
echo "upload to S3 took $(el $u) s; dump + upload $(el $s) s, done at $(date -u +%T)"
sleep 30; pkill -f app.sh; sleep 8
python3 scripts/athena.py default -e "CREATE DATABASE IF NOT EXISTS lakedump"
python3 scripts/athena.py lakedump -e "CREATE EXTERNAL TABLE IF NOT EXISTS orders (id bigint, customer_id int, created_at timestamp, status string, country string, amount decimal(10,2), note string) STORED AS PARQUET LOCATION 's3://$B/dump/orders/'"
python3 scripts/athena.py lakedump -e "CREATE EXTERNAL TABLE IF NOT EXISTS customers (id int, name string, country string, tier string, signed_up date) STORED AS PARQUET LOCATION 's3://$B/dump/customers/'"
echo "== age of the dump right after it finished"
mysql lakeshop -N -e "SELECT 'mysql', COUNT(*), MAX(id), MAX(created_at), NOW() FROM orders"
python3 scripts/athena.py lakedump -e "SELECT 'athena parquet', count(*), max(id), max(created_at) FROM orders"
date -u; echo DUMP_DONE; } > logs/dump.log 2>&1
