#!/bin/bash
# smallcheck.sh <label>: the same counts on MySQL and on Athena for the small table
cd /root/l2; export HOME=/root
Q="SELECT COUNT(*), SUM(amount), SUM(IF(status='cancelled',1,0)), MAX(id) FROM orders"
echo "== $(date -u +%T) $1   (rows, sum of amount, cancelled, max id)"
echo "mysql:  $(mysql lakesmall -N -e "$Q" | tr '\t' ' ')"
python3 scripts/athena.py lakesmall -e "$Q"
