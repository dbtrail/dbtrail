#!/bin/bash
# check.sh <schema> <tag>: the numbers Athena is compared against.
cd /root/c; export HOME=/root; S=$1
{ echo "== $(date -u +%FT%TZ) $2 MySQL $S"
mysql $S -N -e "SELECT 'orders', COUNT(*), SUM(amount), MAX(id), SUM(status='cancelled') FROM orders; SELECT 'customers', COUNT(*) FROM customers; SHOW MASTER STATUS"; } >> logs/check_$S.log 2>&1
