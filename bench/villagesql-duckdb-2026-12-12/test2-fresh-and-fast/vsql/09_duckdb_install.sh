#!/bin/bash
# Installs vsql_duckdb (built on the "build" machine, see build/b1_build_duckdb_ext.sh) on VillageSQL and shows what it is.
BUILD_HOST=${BUILD_HOST:?set BUILD_HOST to the private address of the machine that serves vsql_duckdb.veb}
cd /root/v4; export HOME=/root
{ date -u
curl -sS -o /tmp/vsql_duckdb.veb http://$BUILD_HOST:8000/vsql_duckdb.veb; sha256sum /tmp/vsql_duckdb.veb; ls -la /tmp/vsql_duckdb.veb | awk '{print $5}'
install -o ubuntu -g ubuntu -m 644 /tmp/vsql_duckdb.veb /home/ubuntu/.villagesql/prebuilt/lib/veb/vsql_duckdb.veb
mysql -t -vv --raw <<'SQL' 2>&1 | grep -v -E '^(Bye|--------------)$'
SELECT @@vsql_allow_preview_extensions;
INSTALL EXTENSION vsql_duckdb;
SELECT EXTENSION_NAME, EXTENSION_VERSION FROM INFORMATION_SCHEMA.EXTENSIONS;
SELECT duckdb_status()\G
SHOW VARIABLES LIKE 'vsql_duckdb%';
SELECT duckdb_scalar('SELECT 6*7');
SELECT duckdb_scalar('SELECT count(*) FROM shop.orders');
SELECT duckdb_query('SELECT count(*) AS n FROM read_parquet(''/home/ubuntu/export/x.parquet'')');
SQL
date -u; } > 09_duckdb_install.log 2>&1
