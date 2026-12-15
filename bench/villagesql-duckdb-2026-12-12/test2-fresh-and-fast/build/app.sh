#!/bin/bash
# app.sh <seconds> <label>: rounds of 20,000 statements over 8 connections against VillageSQL, one line per round. The database comes from the DB variable (default shop).
cd /root/v4; export HOME=/root; DB=${DB:-shop}
end=$(( $(date +%s) + $1 ))
while [ $(date +%s) -lt $end ]; do s=$(date +%s.%N)
  for f in 1 2 3 4 5 6 7 8; do mysql --defaults-file=app.cnf $DB < app$f.sql > /dev/null & done; wait
  echo "$(date -u +%T) round $(echo "$(date +%s.%N) - $s" | bc | cut -c1-5)"; done > app_$2.log 2>&1
