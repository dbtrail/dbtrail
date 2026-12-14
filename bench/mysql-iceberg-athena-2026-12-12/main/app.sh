#!/bin/bash
# app.sh <seconds> <tag>: rounds of 20,000 statements over 8 connections, one line per round
cd /root/l2; export HOME=/root
end=$(( $(date +%s) + $1 ))
while [ $(date +%s) -lt $end ]; do s=$(date +%s.%N)
  for f in 1 2 3 4 5 6 7 8; do taskset -c 0-7 mysql lakeshop < app$f.sql > /dev/null & done; wait
  echo "$(date -u +%T) round $(echo "$(date +%s.%N) - $s" | bc | cut -c1-5)"; done > logs/app_$2.log 2>&1
