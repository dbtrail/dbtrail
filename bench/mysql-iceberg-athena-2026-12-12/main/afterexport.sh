#!/bin/bash
# afterexport.sh <jsonl> <minutes>: each time the export loop prints a report (a run ended), ask MySQL and Athena for the newest order.
# Columns: utc when the run's report was seen | mysql max(id) | mysql max(created_at) | then athena.py's line and its row (max(id), max(created_at))
cd /root/l2; export HOME=/root
f=$1; end=$(( $(date +%s) + 60 * $2 )); n=$(wc -l < $f)
while [ $(date +%s) -lt $end ]; do m=$(wc -l < $f)
  if [ $m -gt $n ]; then n=$m
    echo "$(date -u +%T) run ended | mysql: $(mysql lakeshop -N -e 'SELECT MAX(id), MAX(created_at), NOW() FROM orders' | tr '\t' ' ') | $(python3 scripts/athena.py lakeshop -e 'SELECT max(id), max(created_at) FROM orders' | tr '\n\t' '  ')"
  fi; sleep 0.5; done >> logs/afterexport.log 2>&1
